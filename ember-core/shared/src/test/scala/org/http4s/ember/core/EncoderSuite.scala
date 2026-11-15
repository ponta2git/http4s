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

package org.http4s
package ember.core

import cats.effect.Concurrent
import cats.effect.IO
import cats.syntax.all._
import fs2._
import org.http4s.syntax.literals._

import scala.annotation.nowarn

class EncoderSuite extends Http4sSuite {
  List(Method.GET, Method.DELETE).foreach { method =>
    test(s"frame unknown-length $method content with chunked encoding") {
      val request = Request[IO](method).withBodyStream(Stream.emits("ok".getBytes()).covary[IO])
      Helpers.encodeRequestRig(request).map { wire =>
        assert(wire.contains("Transfer-Encoding: chunked\n"), wire)
        assert(wire.endsWith("\n\n2\nok\n0\n\n"), wire)
      }
    }
  }

  List(false, true).foreach { withLength =>
    test(s"an empty chunked message never also carries Content-Length (explicit=$withLength)") {
      val headers =
        if (withLength)
          Headers("Transfer-Encoding" -> "chunked", "Content-Length" -> "0")
        else Headers("Transfer-Encoding" -> "chunked")
      for {
        request <- Helpers.encodeRequestRig(Request[IO](Method.POST, headers = headers))
        response <- Helpers.encodeResponseRig(Response[IO](headers = headers))
      } yield List(request, response).foreach { wire =>
        assert(wire.contains("Transfer-Encoding: chunked\n"), wire)
        assert(!wire.contains("Content-Length:"), wire)
        assert(wire.endsWith("\n\n0\n\n"), wire)
      }
    }
  }

  test("other transfer codings exclude Content-Length and end with chunked framing") {
    val headers = Headers("Transfer-Encoding" -> "gzip", "Content-Length" -> "0")
    for {
      request <- Helpers.encodeRequestRig(Request[IO](Method.POST, headers = headers))
      response <- Helpers.encodeResponseRig(Response[IO](headers = headers))
    } yield List(request, response).foreach { wire =>
      assert(wire.contains("Transfer-Encoding: gzip\n"), wire)
      assert(wire.contains("Transfer-Encoding: chunked\n"), wire)
      assert(!wire.contains("Content-Length:"), wire)
      assert(wire.endsWith("\n\n0\n\n"), wire)
    }
  }

  List(Status.Continue, Status.NoContent, Status.ResetContent, Status.NotModified).foreach {
    status =>
      test(s"$status cannot emit content or trailers") {
        val response = Response[IO](status)
          .withBodyStream(Stream.raiseError[IO](new AssertionError("forbidden content evaluated")))
          .putHeaders("Transfer-Encoding" -> "chunked", "Content-Length" -> "42")
          .withTrailerHeaders(IO.raiseError(new AssertionError("forbidden trailers evaluated")))
        Helpers.encodeResponseRig(response).map { wire =>
          assertEquals(wire.indexOf("\n\n"), wire.length - 2)
          if (status != Status.NotModified) assert(!wire.contains("Transfer-Encoding:"), wire)
          if (status == Status.ResetContent) assert(wire.contains("Content-Length: 0\n"), wire)
          else assert(!wire.contains("Content-Length:"), wire)
        }
      }
  }

  List("Content-Length" -> "3", "Transfer-Encoding" -> "chunked").foreach { framing =>
    test(s"custom bodyless status replaces $framing with an empty framed response") {
      @nowarn("cat=deprecation")
      val response = Response[IO](Status(200, "OK", isEntityAllowed = false))
        .putHeaders(framing)
        .withBodyStream(Stream.raiseError[IO](new AssertionError("suppressed content evaluated")))
        .withTrailerHeaders(IO.raiseError(new AssertionError("suppressed trailers evaluated")))
      for {
        bytes <- Encoder.respToBytes(response).compile.to(Array)
        parsed <- Parser.Response.parser[IO](4096)(
          bytes,
          IO.raiseError(new AssertionError("bodyless response required more bytes")),
        )
        body <- parsed._1.body.compile.toVector
        rest <- parsed._2
      } yield {
        assertEquals(parsed._1.contentLength, Some(0L))
        assert(!parsed._1.isChunked)
        assertEquals(body, Vector.empty[Byte])
        assertEquals(rest.map(_.toVector), Some(Vector.empty[Byte]))
      }
    }

    test(s"HEAD preserves $framing metadata for a custom bodyless status") {
      @nowarn("cat=deprecation")
      val response = Response[IO](Status(200, "OK", isEntityAllowed = false))
        .putHeaders(framing)
        .withBodyStream(Stream.raiseError[IO](new AssertionError("HEAD content evaluated")))
      Helpers.encodeResponseRig(Request[IO](Method.HEAD), response).map { wire =>
        assert(wire.contains(s"${framing._1}: ${framing._2}\n"), wire)
        assertEquals(wire.indexOf("\n\n"), wire.length - 2)
      }
    }
  }

  test("OPTIONS preserves the asterisk-form target") {
    val request = Request[IO](Method.OPTIONS, Uri(path = Uri.Path.Asterisk))
    Helpers
      .encodeRequestRig(request)
      .map(wire => assert(wire.startsWith("OPTIONS * HTTP/1.1\n"), wire))
  }

  List("example.com:443", "[::1]:443").foreach { authority =>
    test(s"CONNECT uses authority-form for $authority") {
      val request = Request[IO](Method.CONNECT, Uri.unsafeFromString(s"http://$authority"))
      Helpers.encodeRequestRig(request).map { wire =>
        assert(wire.startsWith(s"CONNECT $authority HTTP/1.1\n"), wire)
        assert(wire.contains(s"Host: $authority\n"), wire)
      }
    }
  }

  test("CONNECT uses the target scheme's default port") {
    List(uri"http://example.com" -> 80, uri"https://example.com" -> 443).traverse_ {
      case (uri, port) =>
        Helpers.encodeRequestRig(Request[IO](Method.CONNECT, uri)).map { wire =>
          assert(wire.startsWith(s"CONNECT example.com:$port HTTP/1.1\n"), wire)
        }
    }
  }

  test("CONNECT rejects missing or invalid ports and userinfo") {
    List(
      uri"//example.com",
      uri"http://example.com:0",
      uri"http://example.com:65536",
      uri"http://user@example.com:443",
    ).traverse_ { uri =>
      Helpers.encodeRequestRig(Request[IO](Method.CONNECT, uri)).attempt.map { result =>
        assert(result.swap.exists(_.isInstanceOf[IllegalArgumentException]))
      }
    }
  }

  test("HTTP/1.1 without an authority emits an empty Host") {
    Helpers.encodeRequestRig(Request[IO]()).map { wire =>
      assert(wire.contains("Host: \n"), wire)
    }
  }

  test("automatic Host excludes URI userinfo") {
    Helpers
      .encodeRequestRig(Request[IO](Method.GET, uri"http://user:password@example.com:80/path"))
      .map { wire =>
        assert(wire.contains("Host: example.com:80\n"), wire)
        assert(!wire.contains("user"), wire)
        assert(!wire.contains("password"), wire)
      }
  }

  private object Helpers {
    def stripLines(s: String): String = s.replace("\r\n", "\n")

    // Only for Use with Text Requests
    def encodeRequestRig[F[_]: Concurrent](req: Request[F]): F[String] =
      Encoder
        .reqToBytes(req)
        .through(fs2.text.utf8.decode[F])
        .compile
        .string
        .map(stripLines)

    // Only for Use with Text Requests
    def encodeResponseRig[F[_]: Concurrent](resp: Response[F]): F[String] =
      Encoder
        .respToBytes(resp)
        .through(fs2.text.utf8.decode[F])
        .compile
        .string
        .map(stripLines)

    def encodeResponseRig[F[_]: Concurrent](req: Request[F], resp: Response[F]): F[String] =
      Encoder
        .respToBytes(req.some, resp)
        .through(fs2.text.utf8.decode[F])
        .compile
        .string
        .map(stripLines)
  }

  test("reqToBytes should encode a no body GET request correctly") {
    val req = Request[IO](Method.GET, uri"http://www.google.com")
    val expected =
      """GET / HTTP/1.1
      |Host: www.google.com
      |
      |""".stripMargin

    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("reqToBytes should encode a request with a body correctly") {
    val req = Request[IO](Method.POST, uri"http://www.google.com")
      .withEntity("Hello World!")
    val expected =
      """POST / HTTP/1.1
      |Host: www.google.com
      |Content-Length: 12
      |Content-Type: text/plain; charset=UTF-8
      |
      |Hello World!""".stripMargin

    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("reqToBytes should encode headers correctly") {
    val req = Request[IO](
      Method.GET,
      uri"http://www.google.com",
      headers = Headers("foo" -> "bar"),
    )
    val expected =
      """GET / HTTP/1.1
        |Host: www.google.com
        |foo: bar
        |
        |""".stripMargin
    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("reqToBytes strips the fragment") {
    val req = Request[IO](
      Method.GET,
      uri"https://www.example.com/path?query#fragment",
    )
    val expected =
      """GET /path?query HTTP/1.1
        |Host: www.example.com
        |
        |""".stripMargin
    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("reqToBytes respects the host header") {
    val req = Request[IO](
      Method.GET,
      uri"https://www.example.com/",
      headers = Headers(headers.Host("example.org", Some(8080))),
    )
    val expected =
      """GET / HTTP/1.1
        |Host: example.org:8080
        |
        |""".stripMargin
    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("reqToBytes should encode a no body POST request correctly") {
    val req = Request[IO](Method.POST)

    val expected =
      s"""POST / HTTP/1.1
      |Host: ${""}
      |Content-Length: 0
      |
      |""".stripMargin

    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("respToBytes should encode a no body response correctly") {
    val resp = Response[IO](Status.Ok)

    val expected =
      """HTTP/1.1 200 OK
      |Content-Length: 0
      |
      |""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }

  test("respToBytes should encode a 205 no body response correctly") {
    val resp = Response[IO](Status.ResetContent)

    val expected =
      """HTTP/1.1 205 Reset Content
      |Content-Length: 0
      |
      |""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }

  test("respToBytes should encode a no body response correctly with no header") {
    val resp = Response[IO](Status.Ok)

    val expected =
      """HTTP/1.1 200 OK
      |Content-Length: 0
      |
      |""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }

  test("reqToBytes should encode a no body request correctly with stream") {
    val req = Request[IO](Method.POST, body = Stream.chunk(Chunk.empty))

    val expected =
      s"""POST / HTTP/1.1
      |Host: ${""}
      |Transfer-Encoding: chunked
      |
      |0
      |
      |""".stripMargin

    Helpers.encodeRequestRig(req).assertEquals(expected)
  }

  test("respToBytes should encode a no body response correctly with stream") {
    val resp = Response[IO](Status.Ok, body = Stream.chunk(Chunk.empty))

    val expected =
      """HTTP/1.1 200 OK
      |Transfer-Encoding: chunked
      |
      |0
      |
      |""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }

  test("respToBytes should encode trailer headers") {
    val resp = Response[IO](Status.Ok)
      .withEntity(Stream[IO, String]("Mozilla", "Developer", "Network"))
      .putHeaders("Trailer" -> "Expires")
      .withTrailerHeaders(IO(Headers("Expires" -> "Wed, 21 Oct 2015 07:28:00 GMT")))

    val expected =
      """HTTP/1.1 200 OK
      |Content-Type: text/plain; charset=UTF-8
      |Transfer-Encoding: chunked
      |Trailer: Expires
      |
      |7
      |Mozilla
      |9
      |Developer
      |7
      |Network
      |0
      |Expires: Wed, 21 Oct 2015 07:28:00 GMT
      |
      |""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }

  test("encoder a response where entity is not allowed correctly") {
    val resp = Response[IO](Status.NoContent)
    val expected =
      """HTTP/1.1 204 No Content
      |
      |""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }

  test("encode an empty HEAD response correctly") {
    val req = Request[IO](Method.HEAD)
    val resp = Response[IO](Status.Ok)
    val expected =
      """HTTP/1.1 200 OK
      |
      |""".stripMargin

    Helpers.encodeResponseRig(req, resp).assertEquals(expected)
  }

  test("encode a response with a body correctly") {
    val resp = Response[IO](Status.NotFound)
      .withEntity("Not Found")

    val expected =
      """HTTP/1.1 404 Not Found
      |Content-Length: 9
      |Content-Type: text/plain; charset=UTF-8
      |
      |Not Found""".stripMargin

    Helpers.encodeResponseRig(resp).assertEquals(expected)
  }
}
