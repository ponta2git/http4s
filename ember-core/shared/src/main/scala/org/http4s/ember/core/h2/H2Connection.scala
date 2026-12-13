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

package org.http4s.ember.core.h2

import cats._
import cats.effect._
import cats.effect.kernel.Outcome
import cats.effect.std.Semaphore
import cats.effect.syntax.all._
import cats.syntax.all._
import com.comcast.ip4s.GenSocketAddress
import fs2._
import fs2.concurrent.Channel
import fs2.concurrent.SignallingRef
import fs2.io.net.Socket
import org.http4s.ember.core.EmberException
import org.http4s.ember.core.h2.H2Connection.ContinuationProgress
import org.typelevel.log4cats.Logger
import scodec.bits._

import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.duration.DurationInt

import H2Frame.Settings.SettingsInitialWindowSize

private[h2] class H2Connection[F[_]](
    address: GenSocketAddress,
    connectionType: H2Connection.ConnectionType,
    receiveHeadersTimeout: Duration,
    idleTimeout: Duration,
    localSettings: H2Frame.Settings.ConnectionSettings,
    val mapRef: Ref[F, Map[Int, H2Stream[F]]],
    val state: Ref[F, H2Connection.State[F]], // odd if client, even if server
    val pendingReadCredit: SignallingRef[F, Int],
    val outgoing: cats.effect.std.Queue[F, H2Write[F]],
    // val outgoingData: cats.effect.std.Queue[F, Frame.Data], // TODO split data rather than backpressuring frames totally

    val createdStreams: cats.effect.std.Queue[F, Int],
    val closedStreams: cats.effect.std.Queue[F, Int],
    hpack: Hpack[F],
    val streamCreateAndHeaders: Resource[F, Unit],
    val streamRegistration: Resource[F, Unit],
    val settingsAck: Deferred[F, Either[Throwable, H2Frame.Settings.ConnectionSettings]],
    acc: ByteVector, // Any Bytes Already Read
    socket: Socket[F],
    logger: Logger[F],
    control: Option[cats.effect.std.Queue[F, H2Write[F]]] = None,
)(implicit F: Temporal[F]) {

  private val controlQueue = control.getOrElse(outgoing)

  /** Queue the connection preface before starting either loop. Control replies use the
    * same FIFO, so they cannot overtake the mandatory initial SETTINGS frame.
    */
  def sendInitialSettings: F[Unit] =
    controlQueue.offer(H2Write.one(H2Frame.Settings.ConnectionSettings.toSettings(localSettings)))

  private[this] def addrStr = address.toString

  private[this] val maxHeaderBlockSize: Long =
    localSettings.maxHeaderListSize.fold(65536L)(_.listSize.toLong)

  // SETTINGS_INITIAL_WINDOW_SIZE only applies to stream-level flow control.
  private[this] val initialConnectionWindowSize: Int =
    H2Frame.Settings.ConnectionSettings.default.initialWindowSize.windowSize

  private[this] val readIdleTimeout: Duration = connectionType match {
    case H2Connection.ConnectionType.Server => idleTimeout
    case H2Connection.ConnectionType.Client => Duration.Inf
  }

  /** Whether the peer is waiting for local response handling or receive-window credit. */
  private[this] def peerAwaitingUs: F[Boolean] =
    (state.get, mapRef.get.flatMap(_.values.toList.traverse(_.state.get))).mapN {
      (connection, streams) =>
        streams.exists { stream =>
          stream.state match {
            case H2Stream.StreamState.Idle | H2Stream.StreamState.ReservedLocal |
                H2Stream.StreamState.HalfClosedRemote =>
              true
            case H2Stream.StreamState.Open | H2Stream.StreamState.HalfClosedLocal =>
              connection.advertisedReadWindow <= 0 || stream.advertisedReadWindow <= 0
            case _ => false
          }
        }
    }

  // An unauthenticated peer can open streams without limit.  The 4x
  // gives us slack to reap the closed streams in a graceful fashion,
  // while giving a hard upper bound to protect the server or client
  // in case of abuse.
  private[this] val maxConcurrentRemoteStreams: Long =
    (localSettings.maxConcurrentStreams.maxConcurrency.toLong & 0xffffffffL) * 4L + 16L

  private def awaitStreamCapacity: F[Unit] = state.get.flatMap { s =>
    if (s.closed || s.draining.isDefined || s.peerDraining)
      H2Connection.KillWithoutMessage().raiseError[F, Unit]
    else
      mapRef.get
        .flatMap(
          _.values.toList
            .filter(stream => isLocalStreamId(stream.id))
            .traverse(_.state.get.map(_.state))
        )
        .flatMap { states =>
          val active = states.count(st =>
            st == H2Stream.StreamState.Open ||
              st == H2Stream.StreamState.HalfClosedLocal || st == H2Stream.StreamState.HalfClosedRemote ||
              st == H2Stream.StreamState.ReservedLocal
          )
          if (
            active.toLong < (s.remoteSettings.maxConcurrentStreams.maxConcurrency.toLong & 0xffffffffL)
          ) F.unit
          else F.sleep(1.millis) >> awaitStreamCapacity
        }
  }

  // SETTINGS must see the new stream or supply its initial window, never both.
  // The header lock can be held while waiting for capacity or queue space, so
  // the reader must only synchronize with the registration itself.
  def initiateLocalStream: F[H2Stream[F]] =
    awaitStreamCapacity >> streamRegistration.surround(registerLocalStream)

  private def registerLocalStream: F[H2Stream[F]] = for {
    _ <- state.get.flatMap { s =>
      if (s.closed || s.draining.isDefined || s.peerDraining)
        H2Connection.KillWithoutMessage().raiseError[F, Unit]
      else goAway(H2Error.NoError).whenA(s.highestStream >= Int.MaxValue - 1)
    }
    t <- state.modify { s =>
      val highestIsEven = s.highestStream % 2 == 0
      val newHighest = connectionType match {
        case H2Connection.ConnectionType.Server =>
          if (highestIsEven) s.highestStream + 2 else s.highestStream + 1
        case H2Connection.ConnectionType.Client =>
          if (highestIsEven) s.highestStream + 1 else s.highestStream + 2
      }
      (
        s.copy(
          highestStream = newHighest
        ),
        (s.remoteSettings, newHighest),
      )
    }
    (settings, id) = t

    writeBlock <- Deferred[F, Either[Throwable, Unit]]
    canceled <- Deferred[F, Unit]
    discardData <- Deferred[F, Unit]
    request <- Deferred[F, Either[Throwable, org.http4s.Request[fs2.Pure]]]
    response <- Deferred[F, Either[Throwable, org.http4s.Response[fs2.Pure]]]
    trailers <- Deferred[F, Either[Throwable, org.http4s.Headers]]
    body <- Channel.unbounded[F, Either[Throwable, ByteVector]]
    bodyDone <- Deferred[F, Either[Throwable, Unit]]
    readBufferLock <- Semaphore[F](1)
    refState <- Ref.of[F, H2Stream.State[F]](
      H2Stream.State(
        H2Stream.StreamState.Idle,
        settings.initialWindowSize.windowSize,
        writeBlock,
        localSettings.initialWindowSize.windowSize,
        request,
        response,
        trailers,
        body,
        None,
        None,
        advertisedReadWindow = localSettings.initialWindowSize.windowSize.toLong,
      )
    )
    stream = new H2Stream(
      id,
      idleTimeout,
      localSettings,
      connectionType,
      state.get.map(_.remoteSettings),
      refState,
      bodyDone,
      readBufferLock,
      hpack,
      outgoing,
      closedStreams.offer(id),
      goAway,
      creditReadWindow,
      logger,
      control,
      Some(canceled),
      Some(discardData),
      Some(data => enqueueData(data, discardData, refState)),
    )
    _ <- mapRef.update(m => m + (id -> stream))
  } yield stream

  private def remoteStreamLimitReached: F[Boolean] =
    mapRef.get
      .flatMap(
        _.values.toList
          .filter(st => !isLocalStreamId(st.id))
          .traverse(_.state.get.map(_.state))
      )
      .map { states =>
        val active = states.count(st =>
          st == H2Stream.StreamState.Open ||
            st == H2Stream.StreamState.HalfClosedLocal || st == H2Stream.StreamState.HalfClosedRemote
        )
        active.toLong >= (localSettings.maxConcurrentStreams.maxConcurrency.toLong & 0xffffffffL)
      }

  def initiateRemoteStreamById(id: Int): F[H2Stream[F]] = for {
    openStreams <- mapRef.get.map(_.size)
    _ <-
      if (openStreams >= maxConcurrentRemoteStreams)
        logger.debug(
          s"Open remote streams ($openStreams) at concurrency ceiling: issuing GoAway"
        ) >> goAway(H2Error.EnhanceYourCalm)
      else F.unit
    t <- state.get.map(s => (s.remoteSettings, s.remoteHighestStream))
    (settings, _) = t
    writeBlock <- Deferred[F, Either[Throwable, Unit]]
    canceled <- Deferred[F, Unit]
    discardData <- Deferred[F, Unit]
    request <- Deferred[F, Either[Throwable, org.http4s.Request[fs2.Pure]]]
    response <- Deferred[F, Either[Throwable, org.http4s.Response[fs2.Pure]]]
    trailers <- Deferred[F, Either[Throwable, org.http4s.Headers]]
    body <- Channel.unbounded[F, Either[Throwable, ByteVector]]
    bodyDone <- Deferred[F, Either[Throwable, Unit]]
    readBufferLock <- Semaphore[F](1)
    refState <- Ref.of[F, H2Stream.State[F]](
      H2Stream.State(
        H2Stream.StreamState.Idle,
        settings.initialWindowSize.windowSize,
        writeBlock,
        localSettings.initialWindowSize.windowSize,
        request,
        response,
        trailers,
        body,
        None,
        None,
        advertisedReadWindow = localSettings.initialWindowSize.windowSize.toLong,
      )
    )
    stream = new H2Stream(
      id,
      idleTimeout,
      localSettings,
      connectionType,
      state.get.map(_.remoteSettings),
      refState,
      bodyDone,
      readBufferLock,
      hpack,
      outgoing,
      closedStreams.offer(id),
      goAway,
      creditReadWindow,
      logger,
      control,
      Some(canceled),
      Some(discardData),
      Some(data => enqueueData(data, discardData, refState)),
    )
    _ <- mapRef.update(m => m + (id -> stream))
    _ <- state.update(s =>
      s.copy(
        remoteHighestStream = Math.max(s.remoteHighestStream, id)
      )
    )
  } yield stream

  /** Records consumed or discarded bytes without waiting for the writer. */
  def creditReadWindow(n: Int): F[Unit] =
    pendingReadCredit.update(_ + n).whenA(n > 0)

  /** Coalesce grants independently of socket reads and application body consumption. */
  private def sendReadWindowUpdates: Stream[F, Nothing] =
    pendingReadCredit.discrete.filter(_ > 0).foreach { pending =>
      (pendingReadCredit.update(_ - pending) >>
        state.update(s => s.copy(readWindow = s.readWindow + pending)) >>
        controlQueue.offer(H2Write.one(H2Frame.WindowUpdate(0, pending))))
        .whenA(pending >= initialConnectionWindowSize / 2) >>
        mapRef.get.flatMap(_.values.toList.traverse_(_.sendReadWindowUpdate))
    }

  def goAway(error: H2Error): F[Unit] =
    state.get.map(s => s.draining.getOrElse(s.remoteHighestStream)).flatMap { i =>
      val g = error.toGoAway(i)
      controlQueue.offer(H2Write.one(g))
    } >>
      H2Connection.KillWithoutMessage().raiseError

  private def closeWithGoAway(frame: H2Frame.GoAway): F[Unit] =
    streamRegistration
      .surround(state.update(_.copy(closed = true)) >> mapRef.get)
      .flatMap(_.values.toList.traverse_(_.receiveGoAway(frame)))

  // The queue is stalled. Even if the direct write also times out, release all waiters.
  def goAwayImmediately[A](error: H2Error): F[A] =
    state.get.flatMap { s =>
      val frame = error.toGoAway(s.draining.getOrElse(s.remoteHighestStream))
      F.timeout(socket.write(Chunk.byteVector(H2Frame.toByteVector(frame))), idleTimeout)
        .handleErrorWith(e => logger.warn(e)("Failed to send GOAWAY"))
        .guarantee(closeWithGoAway(frame))
    } >> H2Connection.KillWithoutMessage().raiseError[F, A]

  /** Stop accepting new streams while allowing accepted requests to finish. */
  def beginGracefulShutdown: F[Unit] =
    Deferred[F, Unit].flatMap { sent =>
      state
        .modify { s =>
          if (s.closed || s.draining.isDefined) (s, None)
          else
            (
              s.copy(draining = Some(s.remoteHighestStream), goAwayWritten = Some(sent)),
              Some(s.remoteHighestStream),
            )
        }
        .flatMap {
          case Some(id) =>
            controlQueue.offer(H2Write.one(H2Error.NoError.toGoAway(id))) >> sent.get
          case None => F.unit
        }
    }

  /** Wait until all response frames enqueued before this call reach the socket. */
  def flushWrites: F[Unit] =
    Deferred[F, Unit].flatMap { done =>
      state.update(_.copy(writeBarrier = Some(done))) >>
        outgoing.offer(
          H2Write(
            state.update(_.copy(writeBarrier = None)) >> done.complete(()).as(Chunk.empty[H2Frame])
          )
        ) >> done.get
    }

  private def isLocalStreamId(id: Int): Boolean =
    connectionType match {
      case H2Connection.ConnectionType.Server => id % 2 == 0
      case H2Connection.ConnectionType.Client => id % 2 != 0
    }

  // Skipped IDs below either endpoint's high-water mark have implicitly transitioned to closed.
  private def isClosedStreamId(id: Int, s: H2Connection.State[F]): Boolean =
    if (id <= 0) false
    else if (isLocalStreamId(id)) id <= s.highestStream
    else id <= s.remoteHighestStream

  private def discardHeaders(
      headers: H2Frame.Headers,
      continuations: List[H2Frame.Continuation],
  ): F[Unit] = {
    val block = headers.headerBlock ++ continuations.foldLeft(ByteVector.empty) {
      case (acc, continuation) => acc ++ continuation.headerBlockFragment
    }
    hpack
      .discardHeaders(block)
      .onError {
        case e @ EmberException.MessageTooLong(_) =>
          logger.debug(e)("Headers too large") >> goAway(H2Error.EnhanceYourCalm)
        case e =>
          logger.error(e)("Issue in discarded headers") >> goAway(H2Error.CompressionError)
      }
  }

  private def receiveConnectionData(dataSize: Int): F[Unit] =
    state
      .modify { s =>
        val remaining = s.readWindow - dataSize
        if (remaining < 0) (s, false)
        else
          (
            s.copy(
              readWindow = remaining,
              advertisedReadWindow = s.advertisedReadWindow - dataSize,
            ),
            true,
          )
      }
      .flatMap(valid => goAway(H2Error.FlowControlError).unlessA(valid))

  // Retain reset notification only while DATA is queued or being written, independently
  // of request-handler cleanup. The bounded outgoing queue bounds the retained backlog.
  private def enqueueData(
      data: H2Frame.Data,
      canceled: Deferred[F, Unit],
      streamState: Ref[F, H2Stream.State[F]],
  ): F[Unit] =
    F.uncancelable { poll =>
      val release = releasePendingData(data.identifier)
      state.update { s =>
        val count = s.pendingData.get(data.identifier).fold(0)(_.count)
        s.copy(pendingData =
          s.pendingData
            .updated(data.identifier, H2Connection.PendingData(canceled, count + 1, streamState))
        )
      } >> poll(outgoing.offer(H2Write.one(data)))
        .onCancel(release)
        .onError { case _ => release }
    }

  private def releasePendingData(id: Int): F[Unit] =
    state.update { s =>
      s.pendingData.get(id) match {
        case Some(pending) if pending.count > 1 =>
          s.copy(pendingData = s.pendingData.updated(id, pending.copy(count = pending.count - 1)))
        case _ => s.copy(pendingData = s.pendingData - id)
      }
    }

  private def adjustPendingWindow(
      pending: H2Connection.PendingData[F],
      amount: Int,
      onError: H2Error => F[Unit],
  ): F[Unit] =
    pending.canceled.tryGet.flatMap {
      case Some(_) => F.unit
      case None =>
        Deferred[F, Either[Throwable, Unit]].flatMap { next =>
          pending.streamState
            .modify { current =>
              val size = current.writeWindow.toLong + amount.toLong
              if (
                current.pendingWriteBytes == 0L &&
                (current.state == H2Stream.StreamState.Closed || current.state == H2Stream.StreamState.HalfClosedLocal)
              )
                (current, Right(None))
              else if (size + current.pendingWriteBytes > Int.MaxValue || size < Int.MinValue)
                (current, Left(H2Error.FlowControlError))
              else
                (
                  current.copy(writeWindow = size.toInt, writeBlock = next),
                  Right(Some(current.writeBlock)),
                )
            }
            .flatMap(_.fold(onError, _.traverse_(_.complete(Either.unit).void)))
        }
    }

  private def discardCanceledData(chunk: Chunk[H2Frame]): F[Chunk[H2Frame]] =
    state.get.flatMap { s =>
      chunk.toList
        .filterA {
          case data: H2Frame.Data =>
            s.pendingData.get(data.identifier).fold(F.pure(true)) { pending =>
              pending.canceled.tryGet.flatMap {
                case None => F.pure(true)
                case Some(_) =>
                  pending.streamState
                    .update(st =>
                      st.copy(
                        writeWindow = st.writeWindow + data.flowControlledSize,
                        pendingWriteBytes = st.pendingWriteBytes - data.flowControlledSize,
                      )
                    )
                    .as(false)
              }
            }
          case _ => F.pure(true)
        }
        .map(Chunk.from)
    }

  private[this] def writeChunk(chunk: Chunk[H2Frame]): F[Unit] = {
    def withStallTimeout[A](fa: F[A]): F[A] =
      Temporal[F].monotonic
        .flatMap { now =>
          state.modify { st =>
            val start = st.stallStart.getOrElse(now)
            (st.copy(stallStart = Some(start)), now - start)
          }
        }
        .flatMap { elapsed =>
          val remaining = idleTimeout - elapsed
          if (remaining <= Duration.Zero)
            logger.debug(s"connection stall timeout exceeded ($elapsed)") >>
              goAwayImmediately(H2Error.ProtocolError)
          else
            Temporal[F].timeoutTo(
              fa,
              remaining,
              logger.debug(s"stream stall timeout exceeded") >>
                goAwayImmediately(H2Error.ProtocolError),
            )
        }

    // Reserved grants accept a fast peer reply; idle detection tracks only transmitted credit.
    def recordReadCredit(frames: Chunk[H2Frame]): F[Unit] =
      frames.traverse_ {
        case H2Frame.WindowUpdate(0, size) =>
          state.update(s => s.copy(advertisedReadWindow = s.advertisedReadWindow + size))
        case H2Frame.WindowUpdate(id, size) =>
          mapRef.get.flatMap(
            _.get(id).traverse_(
              _.state.update(s => s.copy(advertisedReadWindow = s.advertisedReadWindow + size))
            )
          )
        case _ => F.unit
      }

    def writeFrames(frames: Chunk[H2Frame], bytes: Int): F[Unit] = {
      val bv = frames.foldLeft(ByteVector.empty)((acc, frame) => acc ++ H2Frame.toByteVector(frame))
      // Reserve before writing: WINDOW_UPDATE can arrive before socket.write returns.
      frames.traverse_ {
        case data: H2Frame.Data =>
          state.get.flatMap(_.pendingData.get(data.identifier).traverse_ { p =>
            p.streamState.update(st =>
              st.copy(pendingWriteBytes = st.pendingWriteBytes - data.flowControlledSize)
            )
          })
        case _ => F.unit
      } >> state.update(s => s.copy(writeWindow = s.writeWindow - bytes)) >>
        withStallTimeout(socket.write(Chunk.byteVector(bv))) >>
        recordReadCredit(frames) >>
        state.update(_.copy(stallStart = None)) >>
        frames.traverse_(frame => logger.debug(s"$addrStr Write - $frame"))
    }

    def waitForCredit(creditOrReset: F[Unit]): F[Unit] = control match {
      case None => creditOrReset
      case Some(queue) =>
        // A completed losing take has already removed its work. Preserve it on cancellation.
        F.uncancelable { poll =>
          def writeControl(write: H2Write[F]): F[Unit] =
            state.get.map(_.stallStart).flatMap { start =>
              write.frames.flatMap(writeChunk) >> state.update(_.copy(stallStart = start))
            }
          poll(F.racePair(creditOrReset, queue.take)).flatMap {
            case Left((credit, pending)) =>
              pending.cancel >> pending.join.flatMap {
                case Outcome.Succeeded(write) => write.flatMap(w => poll(writeControl(w)))
                case _ => F.unit
              } >> credit.embedNever
            case Right((pending, write)) =>
              pending.cancel >> write.embedNever.flatMap(w => poll(writeControl(w)))
          }
        }
    }

    def go(queued: Chunk[H2Frame]): F[Unit] = discardCanceledData(queued).flatMap { chunk =>
      val (nonData, after) = chunk.indexWhere(_.isInstanceOf[H2Frame.Data]) match {
        case None => (chunk, Chunk.empty[H2Frame])
        case Some(ix) => chunk.splitAt(ix)
      }
      // A field section remains contiguous, including all its CONTINUATION frames.
      writeFrames(nonData, 0).whenA(nonData.nonEmpty) >> (after.toList.headOption match {
        case Some(data: H2Frame.Data) =>
          state.get.flatMap { s =>
            val pending = s.pendingData.get(data.identifier)
            pending.traverse(_.streamState.get).flatMap { stream =>
              val streamCredit = stream.fold(Int.MaxValue)(st =>
                math.min(Int.MaxValue.toLong, st.writeWindow.toLong + st.pendingWriteBytes).toInt
              )
              val credit = math.min(s.writeWindow, streamCredit)
              val maxFrame = s.remoteSettings.maxFrameSize.frameSize
              val limit = math.min(math.max(0, credit), maxFrame)
              val size = data.flowControlledSize
              val writable = size == 0 || (credit > 0 && (data.data.nonEmpty || size <= limit))
              if (writable) {
                val (next, rest) =
                  if (size <= limit || size == 0) (data, after.drop(1))
                  else {
                    val (head, tail) = data.data.splitAt(limit.toLong)
                    (
                      data.copy(data = head, pad = None, endStream = false),
                      Chunk.singleton[H2Frame](data.copy(data = tail)) ++ after.drop(1),
                    )
                  }
                val count = next.flowControlledSize
                writeFrames(Chunk.singleton(next), count) >> go(rest)
              } else {
                val needed = if (data.data.isEmpty) size else 1
                val connectionCredit =
                  if (s.writeWindow < needed) s.writeBlock.get.rethrow else F.never[Unit]
                val streamUpdate = stream
                  .filter(_ => streamCredit < needed)
                  .fold(F.never[Unit])(_.writeBlock.get.rethrow)
                val reset = pending.fold(F.never[Unit])(_.canceled.get)
                val wake = F.race(F.race(connectionCredit, streamUpdate), reset).void
                withStallTimeout(waitForCredit(wake)) >> go(after)
              }
            }
          }
        case _ => state.update(_.copy(stallStart = None))
      })
    }

    val firstGoAway = chunk.collectFirst { case g: H2Frame.GoAway =>
      state.get.flatMap { s =>
        if (g.errorCode == H2Error.NoError.value && s.draining.contains(g.lastStreamId)) F.unit
        else closeWithGoAway(g)
      }
    }

    val write =
      if (chunk.isEmpty) F.unit
      else
        firstGoAway.getOrElse(F.unit) >> go(chunk) >>
          chunk.traverse_ {
            case g: H2Frame.GoAway if g.errorCode == H2Error.NoError.value =>
              state.get.flatMap(s =>
                s.goAwayWritten
                  .traverse_(_.complete(()).void)
                  .whenA(s.draining.contains(g.lastStreamId))
              )
            case _ => F.unit
          }
    write.guarantee(chunk.traverse_ {
      case data: H2Frame.Data => releasePendingData(data.identifier)
      case _ => F.unit
    })
  }

  def writeLoop: Stream[F, Nothing] =
    Stream
      .repeatEval(control match {
        case None => outgoing.take.map(List(_))
        case Some(queue) =>
          queue.tryTake.flatMap {
            case Some(frames) => F.pure(List(frames))
            case None =>
              F.uncancelable { poll =>
                poll(F.racePair(queue.take, outgoing.take)).flatMap {
                  case Left((controls, pending)) =>
                    pending.cancel >> pending.join.flatMap {
                      case Outcome.Succeeded(data) =>
                        (controls.embedNever, data).mapN((c, d) => List(c, d))
                      case _ => controls.embedNever.map(List(_))
                    }
                  case Right((pending, data)) =>
                    pending.cancel >> pending.join.flatMap {
                      case Outcome.Succeeded(controls) =>
                        (controls, data.embedNever).mapN((c, d) => List(c, d))
                      case _ => data.embedNever.map(List(_))
                    }
                }
              }
          }
      })
      .flatMap(Stream.emits)
      .foreach(_.frames.flatMap(writeChunk))
      .concurrently(sendReadWindowUpdates)
      .handleErrorWith(ex =>
        Stream.exec(
          logger.debug(ex)("writeLoop terminated") >>
            state.update(_.copy(closed = true))
        )
      )

  def readLoop: F[Unit] = {

    def connectionTerminated: String = s"Connection $addrStr readLoop Terminated"
    val readFromSocket: F[Option[Chunk[Byte]]] = {
      val read = socket.read(32768)
      readIdleTimeout match {
        case timeout: FiniteDuration =>
          // Allow a full interval after local backpressure is released.
          def awaitIdle: F[Unit] =
            F.untilM_(F.whileM_(peerAwaitingUs)(F.sleep(timeout)) >> F.sleep(timeout))(
              peerAwaitingUs.map(!_)
            )
          F.race(read, awaitIdle).flatMap {
            case Left(chunk) => F.pure(chunk)
            case Right(_) =>
              logger.debug(s"$addrStr readLoop idle timeout exceeded ($timeout)") >>
                goAway(H2Error.ProtocolError).as(Option.empty[Chunk[Byte]])
          }
        case _ => read
      }
    }

    def readNextFrame(acc: ByteVector): F[Option[(H2Frame, ByteVector)]] =
      if (acc.isEmpty) {
        readFromSocket.flatMap {
          case Some(chunk) => readNextFrame(chunk.toByteVector)
          case None =>
            logger.debug(s"$connectionTerminated with empty").as(None)
        }
      } else if (
        H2Frame.RawFrame.peekDeclaredLength(acc).exists(_ > localSettings.maxFrameSize.frameSize)
      ) {
        logger.warn(
          "Received Frame Size Larger than Allowed Frame Size - Frame Size Error - Issuing GoAway"
        ) >> goAway(H2Error.FrameSizeError) >> F.pure(None)
      } else
        H2Frame.RawFrame.fromByteVector(acc) match {
          case Some((raw, leftover)) =>
            H2Frame.fromRaw(raw) match {
              case Right(frame) => F.pure(Some((frame, leftover)))
              case Left(H2Error.FrameSizeError)
                  if raw.`type` == H2Frame.Priority.`type` && raw.identifier != 0 =>
                (settingsAck.tryGet, state.get).tupled.flatMap { case (initial, s) =>
                  // Stream-error recovery must not skip the mandatory connection preface.
                  if (
                    initial.isEmpty || s.headersInProgress.isDefined || s.pushPromiseInProgress.isDefined
                  )
                    goAway(H2Error.ProtocolError)
                  else
                    mapRef.get.flatMap(
                      _.get(raw.identifier).fold(
                        controlQueue
                          .offer(H2Write.one(H2Error.FrameSizeError.toRst(raw.identifier)))
                      )(_.rstStream(H2Error.FrameSizeError))
                    )
                } >> readNextFrame(leftover)
              case Left(e) =>
                logger.warn(s"$connectionTerminated invalid Raw to Frame $e") >>
                  goAway(e) >> F.pure(None)
            }
          case None =>
            readFromSocket.flatMap {
              case Some(chunk) => readNextFrame(acc ++ chunk.toByteVector)
              case None => logger.debug(s"$connectionTerminated with $acc").as(None)
            }
        }

    def processHeaders(
        headers: H2Frame.Headers,
        continuations: List[H2Frame.Continuation],
        s: H2Connection.State[F],
    ): F[Unit] =
      mapRef.get.map(_.get(headers.identifier)).flatMap {
        case Some(stream) =>
          stream.state.get.flatMap { current =>
            if (current.state == H2Stream.StreamState.ReservedRemote)
              remoteStreamLimitReached.ifM(
                discardHeaders(headers, continuations) >> stream.rstStream(H2Error.RefusedStream),
                stream.receiveHeaders(headers, continuations),
              )
            else stream.receiveHeaders(headers, continuations)
          }
        case None if isClosedStreamId(headers.identifier, s) =>
          discardHeaders(headers, continuations)
        case None if s.draining.exists(headers.identifier > _) =>
          discardHeaders(headers, continuations) >>
            controlQueue.offer(H2Write.one(H2Error.RefusedStream.toRst(headers.identifier)))
        case None =>
          val isValidToCreate = connectionType match {
            case H2Connection.ConnectionType.Server => headers.identifier % 2 != 0
            case H2Connection.ConnectionType.Client => false // Push streams must first be reserved.
          }
          if (
            !isValidToCreate || headers.identifier <= 0 || headers.identifier <= s.remoteHighestStream
          ) {
            logger.warn(
              s"Not Valid Stream to Create ${headers.identifier} - $isValidToCreate, " +
                s"${s.remoteHighestStream} - Protocol Error - Issuing GoAway"
            ) >> goAway(H2Error.ProtocolError)
          } else {
            for {
              stream <- initiateRemoteStreamById(headers.identifier)
              exceeded <- remoteStreamLimitReached
              draining <- state.get.map(_.draining.exists(headers.identifier > _))
              _ <-
                if (exceeded || draining)
                  discardHeaders(headers, continuations) >> stream
                    .rstStream(H2Error.RefusedStream)
                else
                  stream.receiveHeaders(headers, continuations) >> createdStreams
                    .offer(headers.identifier)
            } yield ()
          }
      }

    def processPushPromise(
        pushPromise: H2Frame.PushPromise,
        continuations: List[H2Frame.Continuation],
        s: H2Connection.State[F],
    ): F[Unit] = {
      val originatingStreamId = pushPromise.identifier
      val promisedStreamId = pushPromise.promisedStreamId

      def originatingStreamIsValid: F[Boolean] =
        if (originatingStreamId <= 0 || !isLocalStreamId(originatingStreamId)) F.pure(false)
        else
          mapRef.get.map(_.get(originatingStreamId)).flatMap {
            case Some(stream) =>
              stream.state.get.map { streamState =>
                streamState.state match {
                  case H2Stream.StreamState.Open | H2Stream.StreamState.HalfClosedLocal |
                      H2Stream.StreamState.Closed =>
                    true
                  case _ => false
                }
              }
            case None => F.pure(isClosedStreamId(originatingStreamId, s))
          }

      if (
        connectionType == H2Connection.ConnectionType.Server || !localSettings.enablePush.isEnabled
      ) {
        logger.warn(
          "Encountered Push Promise Frame as a Server - Protocol Error - Issuing GoAway"
        ) >> goAway(H2Error.ProtocolError)
      } else
        originatingStreamIsValid.ifM(
          mapRef.get.map(_.contains(promisedStreamId)).flatMap { promisedStreamExists =>
            val promisedStreamIsValid =
              promisedStreamId > 0 &&
                !isLocalStreamId(promisedStreamId) &&
                promisedStreamId > s.remoteHighestStream &&
                !promisedStreamExists

            if (!promisedStreamIsValid) {
              logger.warn(
                s"Not Valid Promised Stream to Create $promisedStreamId, " +
                  s"${s.remoteHighestStream} - Protocol Error - Issuing GoAway"
              ) >> goAway(H2Error.ProtocolError)
            } else {
              for {
                stream <- initiateRemoteStreamById(promisedStreamId)
                _ <- stream.receivePushPromise(pushPromise, continuations)
                _ <- createdStreams.offer(promisedStreamId)
              } yield ()
            }
          },
          logger.warn(
            s"Push Promise on invalid originating stream $originatingStreamId - Issuing GoAway"
          ) >> goAway(H2Error.ProtocolError),
        )
    }

    def processFrame(frame: H2Frame, s: H2Connection.State[F]): F[Unit] = (frame, s) match {
      // Headers and Continuation Frames are Stateful
      // Headers if not closed MUST
      case (
            c @ H2Frame.Continuation(id, true, _),
            H2Connection.State(_, _, _, _, _, _, _, Some(headers), None, _, _, _, _, _, _, _),
          ) =>
        if (headers.first.identifier == id) {
          if (
            headers.frameCount >= 1024 || headers.size + c.headerBlockFragment.size > maxHeaderBlockSize
          )
            logger.debug("Header block exceeds maxHeaderListSize - Issuing GoAway") >>
              goAway(H2Error.EnhanceYourCalm)
          else
            state.update(s => s.copy(headersInProgress = None)) >>
              headers.complete(c).flatMap { case (first, rest) =>
                state.get.flatMap(s => processHeaders(first, rest, s))
              }
        } else {
          logger.warn("Invalid Continuation - Protocol Error - Issuing GoAway") >>
            goAway(H2Error.ProtocolError)
        }
      case (
            c @ H2Frame.Continuation(id, true, _),
            H2Connection.State(_, _, _, _, _, _, _, None, Some(pushPromise), _, _, _, _, _, _, _),
          ) =>
        if (pushPromise.first.identifier == id) {
          if (
            pushPromise.frameCount >= 1024 || pushPromise.size + c.headerBlockFragment.size > maxHeaderBlockSize
          )
            logger.debug("Header block exceeds maxHeaderListSize - Issuing GoAway") >>
              goAway(H2Error.EnhanceYourCalm)
          else
            state.update(s => s.copy(pushPromiseInProgress = None)) >>
              pushPromise.complete(c).flatMap { case (first, rest) =>
                state.get.flatMap(s => processPushPromise(first, rest, s))
              }
        } else {
          logger.warn("Invalid Continuation - Protocol Error - Issuing GoAway") >>
            goAway(H2Error.ProtocolError)
        }
      case (
            c @ H2Frame.Continuation(id, false, _),
            H2Connection.State(_, _, _, _, _, _, _, None, Some(pushPromise), _, _, _, _, _, _, _),
          ) =>
        if (pushPromise.first.identifier != id) {
          logger.warn("Invalid Continuation - Protocol Error - Issuing GoAway") >>
            goAway(H2Error.ProtocolError)
        } else if (
          pushPromise.frameCount >= 1024 || pushPromise.size + c.headerBlockFragment.size > maxHeaderBlockSize
        ) {
          logger.debug("Header block exceeds maxHeaderListSize - Issuing GoAway") >>
            goAway(H2Error.EnhanceYourCalm)
        } else {
          state.update(s => s.copy(pushPromiseInProgress = pushPromise.addContinuation(c).some))
        }

      case (
            c @ H2Frame.Continuation(id, false, _),
            H2Connection.State(_, _, _, _, _, _, _, Some(headers), None, _, _, _, _, _, _, _),
          ) =>
        if (headers.first.identifier != id) {
          logger.warn("Invalid Continuation - Protocol Error - Issuing GoAway") >>
            goAway(H2Error.ProtocolError)
        } else if (
          headers.frameCount >= 1024 || headers.size + c.headerBlockFragment.size > maxHeaderBlockSize
        ) {
          logger.debug("Header block exceeds maxHeaderListSize - Issuing GoAway") >>
            goAway(H2Error.EnhanceYourCalm)
        } else {
          state.update(s => s.copy(headersInProgress = headers.addContinuation(c).some))
        }
      case (f, H2Connection.State(_, _, _, _, _, _, _, Some(_), None, _, _, _, _, _, _, _)) =>
        // Only Continuation Frames Are Valid While there is a value
        logger.warn(
          s"Continuation for headers in process, retrieved unexpected frame $f -  Protocol Error - Issuing GoAway"
        ) >>
          goAway(H2Error.ProtocolError)
      case (f, H2Connection.State(_, _, _, _, _, _, _, None, Some(_), _, _, _, _, _, _, _)) =>
        // Only Continuation Frames Are Valid While there is a value
        logger.warn(
          s"Continuation for push promise in process, retrieved unexpected frame $f -  Protocol Error - Issuing GoAway"
        ) >>
          goAway(H2Error.ProtocolError)

      case (h @ H2Frame.Headers(_, _, _, true, _, _), s) =>
        if (h.headerBlock.size > maxHeaderBlockSize) goAway(H2Error.EnhanceYourCalm)
        else processHeaders(h, List.empty, s)
      case (h @ H2Frame.Headers(_, _, _, false, headerBlock, _), _) =>
        if (headerBlock.size > maxHeaderBlockSize)
          logger.debug("Header block exceeds maxHeaderListSize - Issuing GoAway") >>
            goAway(H2Error.EnhanceYourCalm)
        else {
          ContinuationProgress
            .start(h, headerBlock.size, receiveHeadersTimeout, goAway(H2Error.EnhanceYourCalm))
            .flatMap(headers => state.update(s => s.copy(headersInProgress = Some(headers))))
        }
      case (h @ H2Frame.PushPromise(_, true, _, _, _), s) =>
        if (h.headerBlock.size > maxHeaderBlockSize) goAway(H2Error.EnhanceYourCalm)
        else processPushPromise(h, List.empty, s)
      case (h @ H2Frame.PushPromise(_, false, _, headerBlock, _), _) =>
        if (
          connectionType == H2Connection.ConnectionType.Server || !localSettings.enablePush.isEnabled
        ) {
          logger.warn(
            "Encountered Push Promise Frame as a Server - Protocol Error - Issuing GoAway"
          ) >> goAway(H2Error.ProtocolError)
        } else if (headerBlock.size > maxHeaderBlockSize)
          logger.debug("Header block exceeds maxHeaderListSize - Issuing GoAway") >>
            goAway(H2Error.EnhanceYourCalm)
        else {
          ContinuationProgress
            .start(h, headerBlock.size, receiveHeadersTimeout, goAway(H2Error.EnhanceYourCalm))
            .flatMap(pushPromise =>
              state.update(s => s.copy(pushPromiseInProgress = Some(pushPromise)))
            )
        }

      case (H2Frame.Continuation(_, _, _), _) =>
        goAway(H2Error.ProtocolError)

      case (settings @ H2Frame.Settings(0, false, _), _) =>
        streamRegistration.use { _ =>
          // Apply every occurrence in wire order; a later value cannot hide an overflowing window.
          settings.list.traverse_ { setting =>
            if (
              connectionType == H2Connection.ConnectionType.Client &&
              setting == H2Frame.Settings.SettingsEnablePush(true)
            ) goAway(H2Error.ProtocolError)
            else
              for {
                difference <- state.modify { s =>
                  val updated = H2Frame.Settings.updateSettings(
                    settings.copy(list = List(setting)),
                    s.remoteSettings,
                  )
                  (
                    s.copy(remoteSettings = updated),
                    updated.initialWindowSize.windowSize - s.remoteSettings.initialWindowSize.windowSize,
                  )
                }
                _ <- (state.get, mapRef.get).tupled
                  .flatMap { case (current, streams) =>
                    current.pendingData.values.toList.traverse_(
                      adjustPendingWindow(_, difference, goAway)
                    ) >>
                      streams.toList
                        .filterNot { case (id, _) => current.pendingData.contains(id) }
                        .traverse_ { case (_, stream) => stream.modifyWriteWindow(difference) }
                  }
                  .whenA(difference != 0)
              } yield ()
          }
        } >> controlQueue.offer(
          H2Write(
            settings.list
              .traverse_ {
                case H2Frame.Settings.SettingsHeaderTableSize(size) =>
                  hpack.updateEncoderTableSize(size)
                case _ => F.unit
              }
              .as(Chunk.singleton[H2Frame](H2Frame.Settings.Ack))
          )
        ) >>
          state.get.flatMap(s => settingsAck.complete(Right(s.remoteSettings)).void)
      case (H2Frame.Settings(0, true, _), _) => Applicative[F].unit
      case (H2Frame.Settings(_, _, _), _) =>
        logger.warn("Received Settings Not Oriented at Identifier 0 - Issuing goAway") >>
          goAway(H2Error.ProtocolError)
      case (g @ H2Frame.GoAway(0, _, _, _), _) =>
        if (g.errorCode.toInt != H2Error.NoError.value) closeWithGoAway(g)
        else
          // The peer can still finish streams it accepted before graceful shutdown.
          streamRegistration
            .surround(state.update(_.copy(peerDraining = true)) >> mapRef.get)
            .flatMap(
              _.values.toList
                .filter(stream => isLocalStreamId(stream.id) && stream.id > g.lastStreamId)
                .traverse_(_.receiveGoAway(g))
            )
      case (_: H2Frame.GoAway, _) =>
        goAway(H2Error.ProtocolError)
      case (H2Frame.Ping(0, false, bv), _) =>
        controlQueue.offer(H2Write.one(H2Frame.Ping.ack.copy(data = bv)))
      case (H2Frame.Ping(0, true, _), _) => Applicative[F].unit
      case (H2Frame.Ping(_, _, _), _) =>
        goAway(H2Error.ProtocolError)

      case (H2Frame.WindowUpdate(0, 0), _) =>
        logger.warn(
          "Encountered 0 Sized Connection Window Update - Protocol Error - Issuing GoAway"
        ) >>
          goAway(H2Error.ProtocolError)
      case (H2Frame.WindowUpdate(0, size), _) =>
        for {
          newWriteBlock <- Deferred[F, Either[Throwable, Unit]]
          result <- state.modify { s =>
            val newSize = s.writeWindow.toLong + size.toLong
            if (s.writeWindow < 0 || newSize > Int.MaxValue)
              (s, Left(H2Error.FlowControlError))
            else
              (
                s.copy(writeBlock = newWriteBlock, writeWindow = newSize.toInt),
                Right(s.writeBlock),
              )
          }
          _ <- result.fold(goAway, _.complete(Either.unit).void)
        } yield ()
      case (w @ H2Frame.WindowUpdate(i, _), s) =>
        s.pendingData.get(i) match {
          case Some(pending) =>
            def fail(error: H2Error): F[Unit] =
              pending.canceled.complete(()).void >>
                mapRef.get.flatMap(_.get(i).traverse_(_.receiveRstStream(error.toRst(i)))) >>
                controlQueue.offer(H2Write.one(error.toRst(i)))
            if (w.windowSizeIncrement == 0) fail(H2Error.ProtocolError)
            else adjustPendingWindow(pending, w.windowSizeIncrement, fail)
          case None =>
            mapRef.get.map(_.get(i)).flatMap {
              case Some(stream) => stream.receiveWindowUpdate(w)
              case None if isClosedStreamId(i, s) =>
                logger.debug(s"Discarding WindowUpdate for closed stream $i")
              case None =>
                logger.warn(s"Received WindowUpdate for idle stream $i - Issuing GoAway") >>
                  goAway(H2Error.ProtocolError)
            }

        }

      case (d @ H2Frame.Data(i, _, _, _), s) =>
        val size = d.flowControlledSize
        mapRef.get.map(_.get(i)).flatMap {
          case Some(stream) => receiveConnectionData(size) >> stream.receiveData(d)
          case None if isClosedStreamId(i, s) =>
            receiveConnectionData(size) >> creditReadWindow(size)
          case None =>
            logger.warn(
              s"Received Data Frame for idle stream $i - Protocol Error - Issuing GoAway"
            ) >>
              goAway(H2Error.ProtocolError)
        }

      case (rst @ H2Frame.RstStream(i, _), s) =>
        s.pendingData
          .get(i)
          .traverse_(_.canceled.complete(()).void) >> mapRef.get.map(_.get(i)).flatMap {
          case Some(s) =>
            s.receiveRstStream(rst)
          case None if isClosedStreamId(i, s) =>
            logger.debug(s"Discarding RstStream for closed stream $i")
          case None =>
            logger.warn(
              s"Received RstStream for idle stream $i - Protocol Error - Issuing GoAway"
            ) >>
              goAway(H2Error.ProtocolError)
        }
      case (_: H2Frame.Priority, _) => Applicative[F].unit
      case (H2Frame.Unknown(_), _) => Applicative[F].unit // Ignore Unknown Frames
    }

    def readLoopAux(acc: ByteVector): F[Unit] =
      readNextFrame(acc).flatMap {
        case Some((frame, nacc)) =>
          logger.debug(s"$addrStr Read - $frame") >>
            settingsAck.tryGet.flatMap { initial =>
              if (initial.isEmpty && !frame.isInstanceOf[H2Frame.Settings])
                goAway(H2Error.ProtocolError)
              else if (initial.isEmpty && frame == H2Frame.Settings.Ack)
                goAway(H2Error.ProtocolError)
              else state.get.flatMap(processFrame(frame, _))
            } >>
            readLoopAux(nacc)
        case None => F.unit
      }

    readLoopAux(acc)
      .recoverWith { case H2Connection.KillWithoutMessage() =>
        logger.debug(s"ReadLoop has received that is should kill")
      }
      .guarantee(
        state.get.flatMap(s =>
          s.headersInProgress.traverse_(_.cancelTimeout) >> s.pushPromiseInProgress
            .traverse_(_.cancelTimeout) >>
            settingsAck.complete(Left(H2Connection.KillWithoutMessage())).void >>
            s.writeBlock.complete(Left(H2Connection.KillWithoutMessage())).void >>
            closeWithGoAway(H2Error.InternalError.toGoAway(s.remoteHighestStream))
        )
      )
      .guaranteeCase {
        case Outcome.Errored(e) =>
          logger.error(e)(s"ReadLoop has errored") >>
            goAway(H2Error.InternalError).attempt.void
        case _ => F.unit
      }
  }

}

private[h2] object H2Connection {
  // An unsent encoded header block leaves the encoder ahead of its peer. Stop using the
  // connection and unblock its readers without depending on a possibly full outgoing queue.
  def abort[F[_]: Concurrent](
      state: Ref[F, State[F]],
      streams: Ref[F, Map[Int, H2Stream[F]]],
  ): F[Unit] =
    state.modify(s => (s.copy(closed = true), s)).flatMap { previous =>
      previous.writeBlock.complete(Left(KillWithoutMessage())).void >>
        streams.get.flatMap { open =>
          val goAway = H2Error.CompressionError.toGoAway(previous.remoteHighestStream)
          open.values.toList.traverse_(_.receiveGoAway(goAway))
        }
    }

  final case class PendingData[F[_]](
      canceled: Deferred[F, Unit],
      count: Int,
      streamState: Ref[F, H2Stream.State[F]],
  )

  final case class State[F[_]](
      remoteSettings: H2Frame.Settings.ConnectionSettings,
      writeWindow: Int,
      writeBlock: Deferred[F, Either[Throwable, Unit]],
      readWindow: Int,
      highestStream: Int, // Highest locally initiated stream ID; remote uses a separate high-water.
      remoteHighestStream: Int,
      closed: Boolean,
      headersInProgress: Option[ContinuationProgress[F, H2Frame.Headers]],
      pushPromiseInProgress: Option[ContinuationProgress[F, H2Frame.PushPromise]],
      stallStart: Option[FiniteDuration],
      draining: Option[Int] = None,
      writeBarrier: Option[Deferred[F, Unit]] = None,
      goAwayWritten: Option[Deferred[F, Unit]] = None,
      pendingData: Map[Int, PendingData[F]] = Map.empty[Int, PendingData[F]],
      advertisedReadWindow: Long = 65535L,
      peerDraining: Boolean = false,
  )

  final class ContinuationProgress[F[_], A](
      val first: A,
      rest: List[H2Frame.Continuation],
      val size: Long,
      timeout: Fiber[F, Throwable, Unit],
      val frameCount: Int,
  )(implicit F: Applicative[F]) {
    def this(
        first: A,
        rest: List[H2Frame.Continuation],
        size: Long,
        timeout: Fiber[F, Throwable, Unit],
    )(implicit
        F: Applicative[F]
    ) = this(first, rest, size, timeout, rest.size + 1)(F)

    def cancelTimeout: F[Unit] = timeout.cancel

    def addContinuation(next: H2Frame.Continuation): ContinuationProgress[F, A] =
      new ContinuationProgress(
        first,
        next :: rest,
        size + next.headerBlockFragment.size,
        timeout,
        frameCount + 1,
      )

    def complete(last: H2Frame.Continuation): F[(A, List[H2Frame.Continuation])] =
      timeout.cancel *> Applicative[F].pure(first -> (last :: rest).reverse)
  }

  object ContinuationProgress {
    def start[F[_]: Temporal, A](
        first: A,
        initialSize: Long,
        timeout: Duration,
        cancel: F[Unit],
    ): F[ContinuationProgress[F, A]] =
      (Temporal[F].sleep(timeout) >> cancel.attempt.void).start
        .map(new ContinuationProgress(first, List.empty, initialSize, _))

  }

  def initState[F[_]](
      remoteSettings: H2Frame.Settings.ConnectionSettings,
      writeWindow: SettingsInitialWindowSize,
      readWindow: SettingsInitialWindowSize,
  )(implicit F: Async[F]): F[Ref[F, State[F]]] =
    Deferred[F, Either[Throwable, Unit]].flatMap { writeBlock =>
      val state = H2Connection.State[F](
        remoteSettings,
        writeWindow.windowSize,
        writeBlock,
        readWindow.windowSize,
        highestStream = 0,
        remoteHighestStream = 0,
        closed = false,
        headersInProgress = None,
        pushPromiseInProgress = None,
        stallStart = None,
        pendingData = Map.empty,
        advertisedReadWindow = readWindow.windowSize.toLong,
      )
      F.ref(state)
    }

  final case class KillWithoutMessage()
      extends RuntimeException
      with scala.util.control.NoStackTrace

  sealed trait ConnectionType
  object ConnectionType {
    case object Server extends ConnectionType
    case object Client extends ConnectionType
  }

}
