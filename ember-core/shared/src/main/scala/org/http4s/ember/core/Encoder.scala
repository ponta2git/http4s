/*
 * Copyright 2019 http4s.org
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.http4s.ember.core

import cats.Applicative
import cats.ApplicativeThrow
import fs2._
import org.http4s._
import org.http4s.headers.Host
import org.http4s.headers.`Content-Length`
import org.http4s.headers.`Transfer-Encoding`
import org.http4s.internal.CharPredicate
import org.http4s.internal.appendSanitized

import java.nio.charset.StandardCharsets

private[ember] object Encoder {

  private[this] final val SPACE = " "
  private[this] final val CRLF = "\r\n"
  private[this] final val chunkedTransferEncodingHeaderRaw = "Transfer-Encoding: chunked"
  private[this] final val zeroContentLengthRaw = "Content-Length: 0"

  def respToBytes[F[_]: Applicative](
      resp: Response[F],
      writeBufferSize: Int = 32 * 1024,
  ): Stream[F, Byte] =
    respToBytes(resp, writeBufferSize, isHead = false)

  def respToBytes[F[_]: Applicative](
      request: Option[Request[F]],
      resp: Response[F],
  ): Stream[F, Byte] = respToBytes(resp, 32 * 1024, request.exists(_.method == Method.HEAD))

  def respToBytes[F[_]: Applicative](
      resp: Response[F],
      writeBufferSize: Int,
      isHead: Boolean,
  ): Stream[F, Byte] = {
    val suppressBody = isHead || !resp.status.isEntityAllowed ||
      resp.status.responseClass == Status.Informational ||
      resp.status == Status.NoContent || resp.status == Status.ResetContent ||
      resp.status == Status.NotModified
    val prohibitFraming =
      resp.status.responseClass == Status.Informational || resp.status == Status.NoContent
    // A custom bodyless status still requires message framing, unlike 1xx,
    // 204 and 304. HEAD retains the corresponding representation metadata.
    val zeroLengthContent = resp.status == Status.ResetContent ||
      (!isHead && !resp.status.isEntityAllowed && !prohibitFraming && resp.status != Status.NotModified)
    val hasTransferEncoding = resp.headers.headers.exists(_.name == `Transfer-Encoding`.name)
    var chunked = resp.isChunked && !prohibitFraming && !zeroLengthContent
    val initSection = {
      var appliedContentLength = false
      val stringBuilder = new StringBuilder()

      // Response Prelude: HTTP-Version SP STATUS CRLF
      stringBuilder
        .append(resp.httpVersion.renderString)
        .append(SPACE)
        .append(resp.status.renderString)
        .append(CRLF)

      // Apply each header followed by a CRLF
      resp.headers.foreach { h =>
        val framing = h.name == `Content-Length`.name || h.name == `Transfer-Encoding`.name
        if (
          h.isNameValid && !(framing && (prohibitFraming || zeroLengthContent)) &&
          !(hasTransferEncoding && h.name == `Content-Length`.name)
        ) {
          appliedContentLength = appliedContentLength || h.name == `Content-Length`.name

          stringBuilder.append(h.name).append(": ")
          appendSanitized(stringBuilder, h.value)
          stringBuilder.append(CRLF)
        }
      }

      def isEmptyBody = resp.body eq EmptyBody
      // HEAD metadata describes the corresponding GET representation. Its empty
      // wire body does not imply a representation length of zero (RFC 9110, 8.6).
      // RFC 9112 section 6.3 exempts 1xx, 204 and 304 from message framing, but not 205.
      def skipFramingHeader =
        isHead || resp.status.responseClass == Status.Informational ||
          resp.status == Status.NoContent || resp.status == Status.NotModified
      if (
        zeroLengthContent || (!hasTransferEncoding && !appliedContentLength && isEmptyBody && !skipFramingHeader)
      ) {
        stringBuilder.append(zeroContentLengthRaw).append(CRLF)
        chunked = false
      } else if (!chunked && !appliedContentLength && !skipFramingHeader) {
        stringBuilder.append(chunkedTransferEncodingHeaderRaw).append(CRLF)
        chunked = true
      }
      // Final CRLF terminates headers and signals body to follow.
      stringBuilder.append(CRLF)
      stringBuilder.toString.getBytes(StandardCharsets.ISO_8859_1)
    }

    if (suppressBody)
      Stream.chunk(Chunk.array(initSection))
    else if (chunked)
      Stream.chunk(Chunk.array(initSection)) ++ resp.body.through(
        ChunkedEncoding.encode[F](resp.trailerHeaders)
      )
    else
      (Stream.chunk(Chunk.array(initSection)) ++ resp.body)
        .chunkMin(writeBufferSize)
        .unchunks
  }

  private[this] val NoPayloadMethods: Set[Method] =
    Set(Method.GET, Method.DELETE, Method.CONNECT, Method.TRACE)

  def reqToBytes[F[_]: ApplicativeThrow](
      req: Request[F],
      writeBufferSize: Int = 32 * 1024,
  ): Stream[F, Byte] = {
    val requestTarget =
      if (req.method == Method.CONNECT)
        req.uri.authority
          .map { authority =>
            val defaultPort = req.uri.scheme.collect {
              case Uri.Scheme.http => 80
              case Uri.Scheme.https => 443
            }
            authority.copy(port = authority.port.orElse(defaultPort))
          }
          .filter(a =>
            a.userInfo.isEmpty && a.host.value.nonEmpty && a.port.exists(p => p > 0 && p <= 65535)
          )
          .map(_.renderString)
      else if (req.uri.path == Uri.Path.Asterisk)
        if (req.method == Method.OPTIONS && req.uri.query.isEmpty) Some("*") else None
      else Some(req.uri.toOriginForm.renderString)

    if (requestTarget.isEmpty || requestTarget.exists(_.exists(ForbiddenUriCharacters))) {
      Stream.raiseError(new IllegalArgumentException("Invalid HTTP request target"))
    } else {
      val hasTransferEncoding = req.headers.headers.exists(_.name == `Transfer-Encoding`.name)
      var chunked = req.isChunked
      val initSection = {
        var appliedContentLength = false
        val stringBuilder = new StringBuilder()

        // Request-Line   = Method SP Request-URI SP HTTP-Version CRLF
        stringBuilder
          .append(req.method.renderString)
          .append(SPACE)
          .append(requestTarget.get)
          .append(SPACE)
          .append(req.httpVersion.renderString)
          .append(CRLF)

        // Host From Uri Becomes Header if not already present in headers
        if (!req.headers.contains[Host]) {
          val authority = req.uri.authority.map(_.copy(userInfo = None).renderString)
          // HTTP/1.1 requires Host even when the target has no authority, such as
          // requests over Unix sockets (RFC 9112, 3.2).
          if (authority.isDefined || req.httpVersion >= HttpVersion.`HTTP/1.1`) {
            stringBuilder
              .append("Host: ")
              .append(authority.getOrElse(""))
              .append(CRLF)
            ()
          }
        }

        // Apply each header followed by a CRLF
        req.headers.foreach { h =>
          if (h.isNameValid && !(hasTransferEncoding && h.name == `Content-Length`.name)) {
            appliedContentLength = appliedContentLength || h.name == `Content-Length`.name

            stringBuilder.append(h.name).append(": ")
            appendSanitized(stringBuilder, h.value)
            stringBuilder.append(CRLF)
          }
        }

        def isEmptyBody = req.body eq EmptyBody
        def isNoPayloadMethod = NoPayloadMethods.contains(req.method)
        if (!hasTransferEncoding && !appliedContentLength && isEmptyBody && !isNoPayloadMethod) {
          stringBuilder.append(zeroContentLengthRaw).append(CRLF)
          chunked = false
        } else if (!chunked && !appliedContentLength && (!isEmptyBody || hasTransferEncoding)) {
          stringBuilder.append(chunkedTransferEncodingHeaderRaw).append(CRLF)
          chunked = true
        }

        // Final CRLF terminates headers and signals body to follow.
        stringBuilder.append(CRLF)
        stringBuilder.toString.getBytes(StandardCharsets.ISO_8859_1)
      }
      if (chunked)
        Stream.chunk(Chunk.array(initSection)) ++ req.body.through(
          ChunkedEncoding.encode[F](req.trailerHeaders)
        )
      else
        (Stream.chunk(Chunk.array(initSection)) ++ req.body)
          .chunkMin(writeBufferSize)
          .unchunks
    }
  }

  private[this] val ForbiddenUriCharacters = CharPredicate(0x0.toChar, '\r', '\n')
}
