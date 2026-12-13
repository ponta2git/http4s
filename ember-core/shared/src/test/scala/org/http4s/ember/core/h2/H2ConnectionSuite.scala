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

import cats.data.NonEmptyList
import cats.effect._
import cats.effect.std.Queue
import cats.effect.std.Semaphore
import cats.effect.testkit.TestControl
import cats.syntax.all._
import com.comcast.ip4s._
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import fs2.concurrent.SignallingRef
import fs2.io.net.Socket
import fs2.io.net.SocketOption
import org.http4s.Http4sSuite
import org.typelevel.log4cats.noop.NoOpFactory
import scodec.bits.ByteVector

import scala.concurrent.duration.Duration
import scala.concurrent.duration.DurationInt

class H2ConnectionSuite extends Http4sSuite {

  private val addr = SocketAddress(ip"127.0.0.1", port"0")

  private def testSocket(
      bytes: ByteVector,
      onWrite: Chunk[Byte] => IO[Unit],
      onRead: Option[IO[Option[Chunk[Byte]]]] = None,
  ): IO[Socket[IO]] =
    Ref[IO].of(bytes).map { ref =>
      new Socket[IO] {
        def read(maxBytes: Int): IO[Option[Chunk[Byte]]] =
          onRead.getOrElse(ref.modify { bv =>
            if (bv.isEmpty) (bv, None)
            else {
              val (h, t) = bv.splitAt(maxBytes.toLong)
              (t, Some(Chunk.byteVector(h)))
            }
          })
        // Implement only as necessary...
        def endOfInput: IO[Unit] = ???
        def endOfOutput: IO[Unit] = ???
        def isOpen: IO[Boolean] = ???
        def localAddress: IO[SocketAddress[IpAddress]] = ???
        def peerAddress: GenSocketAddress = ???
        def readN(numBytes: Int): IO[Chunk[Byte]] = ???
        def reads: Stream[IO, Byte] = ???
        def remoteAddress: IO[SocketAddress[IpAddress]] = ???
        def write(bytes: Chunk[Byte]): IO[Unit] = onWrite(bytes)
        def writes: Pipe[IO, Byte, Nothing] = ???
        def address: GenSocketAddress = ???
        def getOption[A](key: SocketOption.Key[A]): IO[Option[A]] = ???
        def setOption[A](key: SocketOption.Key[A], value: A): IO[Unit] = ???
        def supportedOptions: IO[Set[SocketOption.Key[_]]] = ???
      }
    }

  private def readOnlySocket(bytes: ByteVector): IO[Socket[IO]] =
    testSocket(bytes, _ => IO.raiseError(new UnsupportedOperationException("read-only socket")))

  private def mkConnection(
      localSettings: H2Frame.Settings.ConnectionSettings,
      input: ByteVector,
      connectionType: H2Connection.ConnectionType = H2Connection.ConnectionType.Server,
      socketOverride: Option[Socket[IO]] = None,
      idleTimeout: Duration = Duration.Inf,
      outgoingOverride: Option[Queue[IO, H2Write[IO]]] = None,
      handshakeComplete: Boolean = true,
      controlOverride: Option[Queue[IO, H2Write[IO]]] = None,
  ): IO[H2Connection[IO]] =
    for {
      socket <- socketOverride.fold(readOnlySocket(input))(_.pure[IO])
      mapRef <- Ref[IO].of(Map.empty[Int, H2Stream[IO]])
      stateRef <- H2Connection.initState[IO](
        H2Frame.Settings.ConnectionSettings.default,
        H2Frame.Settings.ConnectionSettings.default.initialWindowSize,
        H2Frame.Settings.ConnectionSettings.default.initialWindowSize,
      )
      pendingReadCredit <- SignallingRef[IO, Int](0)
      outgoing <- outgoingOverride.fold(Queue.unbounded[IO, H2Write[IO]])(IO.pure)
      created <- Queue.unbounded[IO, Int]
      closed <- Queue.unbounded[IO, Int]
      hpack <- Hpack.create[IO](
        localSettings.maxHeaderListSize.fold(Int.MaxValue)(_.listSize),
        H2Connection.abort(stateRef, mapRef),
      )
      lock <- Semaphore[IO](1)
      registration <- Semaphore[IO](1)
      ack <- Deferred[IO, Either[Throwable, H2Frame.Settings.ConnectionSettings]]
      _ <- ack.complete(Right(H2Frame.Settings.ConnectionSettings.default)).whenA(handshakeComplete)
      logger <- NoOpFactory[IO].fromClass(classOf[H2ConnectionSuite])
    } yield new H2Connection[IO](
      addr,
      connectionType,
      Duration.Inf,
      idleTimeout,
      localSettings,
      mapRef,
      stateRef,
      pendingReadCredit,
      outgoing,
      created,
      closed,
      hpack,
      lock.permit,
      registration.permit,
      ack,
      ByteVector.empty,
      socket,
      logger,
      controlOverride,
    )

  private def mkConnection(
      localSettings: H2Frame.Settings.ConnectionSettings,
      input: ByteVector,
      idleTimeout: Duration,
      writes: Ref[IO, ByteVector],
  ): IO[H2Connection[IO]] =
    testSocket(input, bytes => writes.update(_ ++ bytes.toByteVector)).flatMap { socket =>
      mkConnection(localSettings, input, socketOverride = Some(socket), idleTimeout = idleTimeout)
    }

  private def decodeFrames(bv: ByteVector): Vector[H2Frame] = {
    @annotation.tailrec
    def go(rest: ByteVector, acc: Vector[H2Frame]): Vector[H2Frame] =
      H2Frame.RawFrame.fromByteVector(rest) match {
        case Some((raw, tail)) =>
          H2Frame.fromRaw(raw) match {
            case Right(frame) => go(tail, acc :+ frame)
            case Left(_) => acc
          }
        case None => acc
      }
    go(bv, Vector.empty)
  }

  private def dataFrame(size: Int): Chunk[H2Frame] =
    Chunk.singleton(H2Frame.Data(1, ByteVector.fill(size.toLong)(0), None, endStream = false))

  private def increaseWindowSize(h2: H2Connection[IO], size: Int): IO[Unit] =
    Deferred[IO, Either[Throwable, Unit]].flatMap { next =>
      h2.state
        .modify(s => (s.copy(writeBlock = next, writeWindow = s.writeWindow + size), s.writeBlock))
        .flatMap(_.complete(Right(())).void)
    }

  private def drainOutgoing(h2: H2Connection[IO]): IO[Vector[H2Frame]] =
    h2.outgoing.tryTake.flatMap {
      case Some(write) => write.frames.flatMap(c => drainOutgoing(h2).map(c.toVector ++ _))
      case None => IO.pure(Vector.empty)
    }

  private def settingsWithMaxHeaderListSize(
      maxHeaderListSize: Int
  ): H2Frame.Settings.ConnectionSettings =
    H2Frame.Settings.ConnectionSettings.default
      .copy(maxHeaderListSize = Some(H2Frame.Settings.SettingsMaxHeaderListSize(maxHeaderListSize)))

  private def frameBytes(frames: H2Frame*): ByteVector =
    frames.foldLeft(ByteVector.empty) { case (acc, frame) =>
      acc ++ H2Frame.toByteVector(frame)
    }

  test("SETTINGS serializes with stream registration without waiting for queued HEADERS") {
    TestControl.executeEmbed {
      for {
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          frameBytes(
            H2Frame.Settings(0, false, List(H2Frame.Settings.SettingsInitialWindowSize(0)))
          ),
          H2Connection.ConnectionType.Client,
          handshakeComplete = false,
        )
        existing <- h2.initiateLocalStream
        _ <- existing.state.update(_.copy(state = H2Stream.StreamState.Open))
        _ <- h2.streamCreateAndHeaders.use { _ =>
          h2.streamRegistration
            .use { _ =>
              for {
                reader <- h2.readLoop.start
                _ <- IO.sleep(1.second)
                ack <- h2.settingsAck.tryGet
                _ = assertEquals(ack, None)
              } yield reader
            }
            .flatMap(_.joinWithNever)
        }
        ack <- h2.settingsAck.get.rethrow
        window <- existing.state.get.map(_.writeWindow)
      } yield {
        assertEquals(ack.initialWindowSize.windowSize.toInt, 0)
        assertEquals(window, 0)
      }
    }
  }

  test("unread DATA does not block a subsequent connection WINDOW_UPDATE") {
    val data = H2Frame.toByteVector(H2Frame.Data(1, ByteVector(1.toByte), None, endStream = false))
    val input = ByteVector.concat(List.fill(200)(data)) ++
      H2Frame.toByteVector(H2Frame.WindowUpdate(0, 1))
    for {
      remaining <- Ref[IO].of(Option(Chunk.byteVector(input)))
      parsed <- Deferred[IO, Unit]
      socket <- testSocket(
        ByteVector.empty,
        _ => IO.unit,
        Some(
          remaining.getAndSet(None).flatMap {
            case Some(bytes) => IO.pure(Some(bytes))
            case None => parsed.complete(()) >> IO.never
          }
        ),
      )
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        input,
        socketOverride = Some(socket),
      )
      stream <- h2.initiateRemoteStreamById(1)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Open))
      _ <- stream.state.get.flatMap(_.request.complete(Right(org.http4s.Request[fs2.Pure]())))
      _ <- h2.state.update(_.copy(writeWindow = 0))
      _ <- h2.readLoop.background.use { _ =>
        for {
          _ <- parsed.get.timeout(2.seconds)
          connectionState <- h2.state.get
          streamState <- stream.state.get
        } yield {
          assertEquals(connectionState.writeWindow, 1)
          assertEquals(streamState.unreadBytes, 200)
        }
      }
    } yield ()
  }

  test("data exceeding the connection window is a flow control error") {
    val window = H2Frame.Settings.ConnectionSettings.default.initialWindowSize.windowSize
    val settings = H2Frame.Settings.ConnectionSettings.default
      .copy(maxFrameSize = H2Frame.Settings.SettingsMaxFrameSize(window))
    val input =
      H2Frame.toByteVector(H2Frame.Data(1, ByteVector.fill(window.toLong)(0), None, false)) ++
        H2Frame.toByteVector(H2Frame.Data(1, ByteVector.fill(1)(0), None, false))
    for {
      h2 <- mkConnection(settings, input)
      stream <- h2.initiateRemoteStreamById(1)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Open))
      _ <- stream.state.get.flatMap(_.request.complete(Right(org.http4s.Request[fs2.Pure]())))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.FlowControlError.value),
      clue(frames),
    )
  }

  test("window update for an answered stream is ignored") {
    val w = H2Frame.WindowUpdate(1, 10)
    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, H2Frame.toByteVector(w))
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.set(Map.empty)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
  }

  test("HEADERS for stream 0 terminates the connection") {
    for {
      hpack <- Hpack.create[IO](4096)
      request <- hpack.encodeHeaders(
        NonEmptyList.of(
          (":method", "GET", false),
          (":scheme", "http", false),
          (":path", "/", false),
          (":authority", "localhost", false),
          ("x-checksum", "abc", false),
        )
      )
      input = H2Frame.toByteVector(H2Frame.Headers(0, None, true, true, request, None))
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, input)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.ProtocolError.value),
      clue(frames),
    )
  }

  test("rst for a stream that has already been answered is ignored") {
    val rst = H2Frame.RstStream(1, H2Error.Cancel.value)
    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, H2Frame.toByteVector(rst))
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.set(Map.empty)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
  }

  test("rst for an idle stream is a protocol error") {
    val rst = H2Frame.RstStream(3, H2Error.Cancel.value)
    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, H2Frame.toByteVector(rst))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.ProtocolError.value),
      clue(frames),
    )
  }

  test("continunation frames within maxHeaderListSize accumulate without GoAway") {
    val headers =
      H2Frame.Headers(1, None, endStream = false, endHeaders = false, ByteVector.fill(40)(0), None)
    val cont = H2Frame.Continuation(1, endHeaders = false, ByteVector.fill(40)(0))
    val input = H2Frame.toByteVector(headers) ++ H2Frame.toByteVector(cont)
    for {
      // input is 40+40, max is 100 ... it fits
      h2 <- mkConnection(settingsWithMaxHeaderListSize(100), input)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      _ = assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
      st <- h2.state.get
      _ = assertEquals(st.headersInProgress.map(_.size), Some(80L))
    } yield ()
  }

  test("continuation frames exceeding maxHeaderListSize trigger GoAway(EnhanceYourCalm)") {
    val headers =
      H2Frame.Headers(1, None, endStream = false, endHeaders = false, ByteVector.fill(60)(0), None)
    val cont = H2Frame.Continuation(1, endHeaders = false, ByteVector.fill(60)(0))
    val input = H2Frame.toByteVector(headers) ++ H2Frame.toByteVector(cont)
    for {
      h2 <- mkConnection(settingsWithMaxHeaderListSize(100), input)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      goAways = frames.collectFirst { case g: H2Frame.GoAway => g }
      _ = assert(goAways.nonEmpty, clue(frames))
      _ = assertEquals(goAways.get.errorCode.toInt, H2Error.EnhanceYourCalm.value)
      closed <- h2.state.get.map(_.closed)
      _ = assert(closed)
    } yield ()
  }

  test("a final continuation exceeding maxHeaderListSize triggers GoAway(EnhanceYourCalm)") {
    val headers =
      H2Frame.Headers(1, None, endStream = false, endHeaders = false, ByteVector.fill(60)(0), None)
    val cont = H2Frame.Continuation(1, endHeaders = true, ByteVector.fill(60)(0))

    for {
      h2 <- mkConnection(settingsWithMaxHeaderListSize(100), frameBytes(headers, cont))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      goAway = frames.collectFirst { case frame: H2Frame.GoAway => frame }
    } yield assertEquals(
      goAway.map(_.errorCode.toInt),
      Some(H2Error.EnhanceYourCalm.value),
      clue(frames),
    )
  }

  test("late WindowUpdate for a closed stream is discarded") {
    val input = frameBytes(H2Frame.WindowUpdate(1, 1), H2Frame.Ping.default)

    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, input)
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.update(_ - 1)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield {
      assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
      assert(frames.contains(H2Frame.Ping.ack), clue(frames))
    }
  }

  test("remote stream IDs do not advance the local stream sequence") {
    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, ByteVector.empty)
      _ <- h2.initiateRemoteStreamById(101)
      first <- h2.initiateLocalStream
      second <- h2.initiateLocalStream
    } yield assertEquals((first.id, second.id), (2, 4))
  }

  test("connection flow control starts at the protocol default window") {
    val settings = H2Frame.Settings.ConnectionSettings.default.copy(
      initialWindowSize = H2Frame.Settings.SettingsInitialWindowSize(1024)
    )

    for {
      h2 <- mkConnection(settings, ByteVector.empty)
      readWindow <- h2.state.get.map(_.readWindow)
    } yield assertEquals(
      readWindow,
      H2Frame.Settings.ConnectionSettings.default.initialWindowSize.windowSize.intValue,
    )
  }

  test("write loop sends an empty DATA frame when the connection window is zero") {
    TestControl.executeEmbed {
      for {
        writes <- Queue.unbounded[IO, Chunk[Byte]]
        socket <- testSocket(ByteVector.empty, writes.offer)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        writeFiber <- h2.writeLoop.compile.drain.start
        expected = H2Frame.Data(1, ByteVector.empty, None, endStream = true)
        _ <- h2.outgoing.offer(H2Write.now(Chunk.singleton(expected)))
        bytes <- writes.take.timeout(1.second)
        _ <- writeFiber.cancel
        actual = H2Frame.RawFrame
          .fromByteVector(bytes.toByteVector)
          .flatMap { case (raw, _) => H2Frame.fromRaw(raw).toOption }
      } yield assertEquals(actual, Some(expected))
    }
  }

  test("WindowUpdate for an idle stream still triggers GoAway") {
    val input = frameBytes(H2Frame.WindowUpdate(1, 1))

    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, input)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assert(frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
  }

  test("zero stream WindowUpdate is a stream error") {
    val input = frameBytes(H2Frame.WindowUpdate(1, 0), H2Frame.Ping.default)

    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, input)
      stream <- h2.initiateRemoteStreamById(1)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Open))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      rst = frames.collectFirst { case r: H2Frame.RstStream => r }
    } yield {
      assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
      assertEquals(rst.map(_.identifier), Some(1), clue(frames))
      assertEquals(rst.map(_.value.toInt), Some(H2Error.ProtocolError.value), clue(frames))
      assert(frames.contains(H2Frame.Ping.ack), clue(frames))
    }
  }

  test("late DATA for a closed stream is discarded and counts against the connection window") {
    val settings = H2Frame.Settings.ConnectionSettings.default.copy(
      maxFrameSize = H2Frame.Settings.SettingsMaxFrameSize(65535)
    )
    val input = frameBytes(
      H2Frame.Data(
        1,
        ByteVector.fill(32767)(0),
        Some(ByteVector.fill(1)(0)),
        endStream = false,
      ),
      H2Frame.Ping.default,
    )

    for {
      h2 <- mkConnection(settings, input)
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.update(_ - 1)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      pendingCredit <- h2.pendingReadCredit.get
      remainingWindow <- h2.state.get.map(_.readWindow)
    } yield {
      assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
      assertEquals(pendingCredit, 32769)
      assertEquals(remainingWindow, 65535 - 32769)
      assert(frames.contains(H2Frame.Ping.ack), clue(frames))
    }
  }

  test("frame size validation includes DATA padding") {
    val input = frameBytes(
      H2Frame.Data(
        1,
        ByteVector.fill(16380)(0),
        Some(ByteVector.fill(4)(0)),
        endStream = false,
      )
    )

    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, input)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      goAway = frames.collectFirst { case frame: H2Frame.GoAway => frame }
    } yield assertEquals(
      goAway.map(_.errorCode.toInt),
      Some(H2Error.FrameSizeError.value),
      clue(frames),
    )
  }

  test("an oversized declared frame is rejected before its payload is buffered") {
    val oversizedDataHeader = ByteVector.fromValidHex("004001000000000001")

    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, oversizedDataHeader)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      goAway = frames.collectFirst { case frame: H2Frame.GoAway => frame }
    } yield assertEquals(
      goAway.map(_.errorCode.toInt),
      Some(H2Error.FrameSizeError.value),
      clue(frames),
    )
  }

  test("an empty late HEADERS block for a closed stream is discarded") {
    val frames = for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.Headers(
            1,
            None,
            endStream = true,
            endHeaders = true,
            ByteVector.empty,
            None,
          ),
          H2Frame.Ping.default,
        ),
      )
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.update(_ - 1)
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
    } yield outgoing

    frames.map { outgoing =>
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing))
      assert(outgoing.contains(H2Frame.Ping.ack), clue(outgoing))
    }
  }

  test("HEADERS after the remote side closes update HPACK and reset only the stream") {
    val result = for {
      encoder <- Hpack.create[IO](1024)
      first <- encoder.encodeHeaders(NonEmptyList.one(("x-dynamic", "value", false)))
      second <- encoder.encodeHeaders(NonEmptyList.one(("x-dynamic", "value", false)))
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.Headers(1, None, endStream = false, endHeaders = true, first, None),
          H2Frame.Headers(1, None, endStream = false, endHeaders = true, second, None),
          H2Frame.Ping.default,
        ),
      )
      stream <- h2.initiateRemoteStreamById(1)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.HalfClosedRemote))
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
    } yield outgoing

    result.map { outgoing =>
      val resets = outgoing.collect { case frame: H2Frame.RstStream => frame }
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing))
      assertEquals(resets.map(_.identifier), Vector(1), clue(outgoing))
      assertEquals(resets.map(_.value.toInt), Vector(H2Error.StreamClosed.value), clue(outgoing))
      assert(outgoing.contains(H2Frame.Ping.ack), clue(outgoing))
    }
  }

  test("late HEADERS continuation for a closed stream is minimally processed") {
    val frames = for {
      encoder <- Hpack.create[IO](1024)
      headerBlock <- encoder.encodeHeaders(
        NonEmptyList.of((":method", "GET", false), (":path", "/", false))
      )
      first = headerBlock.take(1)
      rest = headerBlock.drop(1)
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.Headers(1, None, endStream = true, endHeaders = false, first, None),
          H2Frame.Continuation(1, endHeaders = true, rest),
          H2Frame.Ping.default,
        ),
      )
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.update(_ - 1)
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
    } yield outgoing

    frames.map { outgoing =>
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing))
      assert(outgoing.contains(H2Frame.Ping.ack), clue(outgoing))
    }
  }

  test("PUSH_PROMISE on a closed stream still reserves its promised stream") {
    val result = for {
      encoder <- Hpack.create[IO](1024)
      headerBlock <- encoder.encodeHeaders(
        NonEmptyList.of(
          (":method", "GET", false),
          (":path", "/", false),
          (":scheme", "https", false),
          (":authority", "example.com", false),
        )
      )
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.PushPromise(1, endHeaders = true, 2, headerBlock, None),
          H2Frame.Ping.default,
        ),
        H2Connection.ConnectionType.Client,
      )
      source <- h2.initiateLocalStream
      _ <- source.state.update(_.copy(state = H2Stream.StreamState.Closed))
      _ <- h2.mapRef.update(_ - source.id)
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
      promised <- h2.mapRef.get.map(_.get(2)).flatMap(_.traverse(_.state.get.map(_.state)))
    } yield (outgoing, promised)

    result.map { case (outgoing, promisedState) =>
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing))
      assert(outgoing.contains(H2Frame.Ping.ack), clue(outgoing))
      // EOF closes the reserved stream and releases its response waiter.
      assertEquals(promisedState, Some(H2Stream.StreamState.Closed))
    }
  }

  test("PUSH_PROMISE continuation uses the originating stream ID") {
    val result = for {
      encoder <- Hpack.create[IO](1024)
      headerBlock <- encoder.encodeHeaders(
        NonEmptyList.of(
          (":method", "GET", false),
          (":path", "/", false),
          (":scheme", "https", false),
          (":authority", "example.com", false),
        )
      )
      first = headerBlock.take(1)
      rest = headerBlock.drop(1)
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.PushPromise(1, endHeaders = false, 2, first, None),
          H2Frame.Continuation(1, endHeaders = true, rest),
          H2Frame.Ping.default,
        ),
        H2Connection.ConnectionType.Client,
      )
      source <- h2.initiateLocalStream
      _ <- source.state.update(_.copy(state = H2Stream.StreamState.Closed))
      _ <- h2.mapRef.update(_ - source.id)
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
      promised <- h2.mapRef.get.map(_.get(2)).flatMap(_.traverse(_.state.get.map(_.state)))
    } yield (outgoing, promised)

    result.map { case (outgoing, promisedState) =>
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing))
      // EOF closes the reserved stream and releases its response waiter.
      assertEquals(promisedState, Some(H2Stream.StreamState.Closed))
      assert(outgoing.contains(H2Frame.Ping.ack), clue(outgoing))
    }
  }

  test("PUSH_PROMISE on an idle originating stream triggers GoAway") {
    val result = for {
      encoder <- Hpack.create[IO](1024)
      headerBlock <- encoder.encodeHeaders(
        NonEmptyList.of((":method", "GET", false), (":path", "/", false))
      )
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(H2Frame.PushPromise(1, endHeaders = true, 2, headerBlock, None)),
        H2Connection.ConnectionType.Client,
      )
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
    } yield outgoing

    result.map(outgoing => assert(outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing)))
  }

  test("WindowUpdate on a reserved remote stream triggers GoAway") {
    val input = frameBytes(H2Frame.WindowUpdate(2, 1))

    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        input,
        H2Connection.ConnectionType.Client,
      )
      stream <- h2.initiateRemoteStreamById(2)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.ReservedRemote))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assert(frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
  }

  test("late RST_STREAM for a closed stream is discarded") {
    val input = frameBytes(
      H2Frame.RstStream(1, H2Error.Cancel.value),
      H2Frame.Ping.default,
    )

    for {
      h2 <- mkConnection(H2Frame.Settings.ConnectionSettings.default, input)
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.update(_ - 1)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield {
      assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
      assert(!frames.exists(_.isInstanceOf[H2Frame.RstStream]), clue(frames))
      assert(frames.contains(H2Frame.Ping.ack), clue(frames))
    }
  }

  test("late frames for a retained closed stream are discarded") {
    val result = for {
      encoder <- Hpack.create[IO](1024)
      headerBlock <- encoder.encodeHeaders(
        NonEmptyList.of((":method", "GET", false), (":path", "/", false))
      )
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.WindowUpdate(1, 1),
          H2Frame.Data(1, ByteVector.view(Array[Byte](1, 2, 3)), None, endStream = false),
          H2Frame.Headers(1, None, endStream = true, endHeaders = true, headerBlock, None),
          H2Frame.RstStream(1, H2Error.Cancel.value),
          H2Frame.Ping.default,
        ),
      )
      stream <- h2.initiateRemoteStreamById(1)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Closed))
      _ <- h2.readLoop
      outgoing <- drainOutgoing(h2)
    } yield outgoing

    result.map { outgoing =>
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.GoAway]), clue(outgoing))
      assert(!outgoing.exists(_.isInstanceOf[H2Frame.RstStream]), clue(outgoing))
      assert(outgoing.contains(H2Frame.Ping.ack), clue(outgoing))
    }
  }

  test("data for a stream that has already been answered is ignored") {
    val data = H2Frame.Data(1, ByteVector.empty, None, endStream = true)
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        H2Frame.toByteVector(data),
      )
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.set(Map.empty)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      _ = assert(
        !frames.exists(_.isInstanceOf[H2Frame.GoAway]),
        clue(
          s"a peer that sends END_STREAM after we have answered and dropped the " +
            s"stream must not take the whole connection down, got $frames"
        ),
      )
    } yield ()
  }

  test("terminal continuation frame exceeding maxHeaderListSize triggers GoAway(EnhanceYourCalm)") {
    // small HEADERS (endHeaders=false), then a large terminal CONTINUATION (endHeaders=true)
    val headers =
      H2Frame.Headers(1, None, endStream = false, endHeaders = false, ByteVector.fill(10)(0), None)
    val cont = H2Frame.Continuation(1, endHeaders = true, ByteVector.fill(200)(0))
    val input = H2Frame.toByteVector(headers) ++ H2Frame.toByteVector(cont)
    for {
      // 10 + 200 = 210 > 100
      h2 <- mkConnection(settingsWithMaxHeaderListSize(100), input)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      goAway = frames.collectFirst { case g: H2Frame.GoAway => g }
      _ = assert(goAway.nonEmpty, clue(frames))
      _ = assertEquals(goAway.get.errorCode.toInt, H2Error.EnhanceYourCalm.value)
      closed <- h2.state.get.map(_.closed)
      _ = assert(closed)
    } yield ()
  }

  test("terminal continuation frame within maxHeaderListSize does not GoAway on size") {
    val headers =
      H2Frame.Headers(1, None, endStream = false, endHeaders = false, ByteVector.fill(10)(0), None)
    val cont = H2Frame.Continuation(1, endHeaders = true, ByteVector.fill(30)(0))
    val input = H2Frame.toByteVector(headers) ++ H2Frame.toByteVector(cont)
    for {
      // 10 + 30 <= 100; will fail HPACK decode but must not GoAway(EnhanceYourCalm)
      h2 <- mkConnection(settingsWithMaxHeaderListSize(100), input)
      _ <- h2.readLoop.attempt
      frames <- drainOutgoing(h2)
      _ = assert(
        !frames
          .collect { case g: H2Frame.GoAway => g }
          .exists(_.errorCode.toInt == H2Error.EnhanceYourCalm.value),
        clue(frames),
      )
    } yield ()
  }

  test("connection write stall past idleTimeout emits GoAway and closes") {
    val idle = 1.second
    TestControl.executeEmbed(
      for {
        writes <- Ref[IO].of(ByteVector.empty)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          idle,
          writes,
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        loop <- h2.writeLoop.compile.drain.start
        _ <- h2.outgoing.offer(H2Write.now(dataFrame(16)))
        _ <- loop.join
        st <- h2.state.get
        out <- writes.get
        frames = decodeFrames(out)
      } yield {
        assert(st.closed, clue(st.closed))
        assertEquals(
          frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
          Some(H2Error.ProtocolError.value),
          clue(frames),
        )
      }
    )
  }

  test("connection write stall resolved by a window update does not GoAway") {
    val idle = 1.second
    TestControl.executeEmbed(
      for {
        writes <- Ref[IO].of(ByteVector.empty)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          idle,
          writes,
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        loop <- h2.writeLoop.compile.drain.start
        _ <- h2.outgoing.offer(H2Write.now(dataFrame(16)))
        _ <- IO.sleep(idle / 2)
        _ <- increaseWindowSize(h2, 1 << 20)
        _ <- IO.sleep(idle)
        st <- h2.state.get
        _ <- loop.cancel
        out <- writes.get
        frames = decodeFrames(out)
      } yield {
        assert(!st.closed, clue(st.closed))
        assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
        assertEquals(frames.collect { case d: H2Frame.Data => d.data.size }, Vector(16L))
      }
    )
  }

  test("idle time between writes does not consume the stall budget") {
    val idle = 1.second
    TestControl.executeEmbed(
      for {
        writes <- Ref[IO].of(ByteVector.empty)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          idle,
          writes,
        )
        loop <- h2.writeLoop.compile.drain.start
        _ <- h2.outgoing.offer(H2Write.now(dataFrame(16)))
        _ <- IO.sleep(idle * 10)
        _ <- h2.state.update(_.copy(writeWindow = 0))
        _ <- h2.outgoing.offer(H2Write.now(dataFrame(16)))
        _ <- IO.sleep(idle / 2)
        midway <- h2.state.get
        _ <- increaseWindowSize(h2, 1 << 20)
        _ <- IO.sleep(idle / 2)
        st <- h2.state.get
        _ <- loop.cancel
        out <- writes.get
        frames = decodeFrames(out)
      } yield {
        assert(!midway.closed, "connection closed before its stall budget elapsed")
        assert(!st.closed, clue(st.closed))
        assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
      }
    )
  }

  test("a control frame does not trigger a stall") {
    val idle = 1.second
    TestControl.executeEmbed(
      for {
        writes <- Ref[IO].of(ByteVector.empty)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          idle,
          writes,
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        loop <- h2.writeLoop.compile.drain.start
        _ <- h2.outgoing.offer(H2Write.now(Chunk.singleton(H2Frame.Ping.ack)))
        _ <- IO.sleep(idle * 10)
        _ <- loop.cancel
        st <- h2.state.get
        out <- writes.get
        frames = decodeFrames(out)
      } yield {
        assert(frames.exists(_.isInstanceOf[H2Frame.Ping]), clue(frames))
        assert(!st.closed, clue(st.closed))
      }
    )
  }

  test("an empty unpadded DATA frame at zero credit does not start an idle stall") {
    TestControl.executeEmbed {
      for {
        writes <- Ref[IO].of(ByteVector.empty)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          1.second,
          writes,
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        expected = H2Frame.Data(1, ByteVector.empty, None, endStream = true)
        st <- h2.writeLoop.compile.drain.background.use { _ =>
          h2.outgoing.offer(H2Write.now(Chunk.singleton(expected))) >> IO.sleep(
            10.seconds
          ) >> h2.state.get
        }
        out <- writes.get
      } yield {
        assert(!st.closed)
        assertEquals(st.writeWindow, 0)
        assertEquals(st.stallStart, None)
        assertEquals(decodeFrames(out), Vector(expected))
      }
    }
  }

  test("padding-only DATA at zero credit is bounded by the connection stall timeout") {
    TestControl.executeEmbed {
      for {
        writes <- Ref[IO].of(ByteVector.empty)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          1.second,
          writes,
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        _ <- h2.writeLoop.compile.drain.background.use { completed =>
          h2.outgoing.offer(
            H2Write.now(
              Chunk.singleton(
                H2Frame.Data(1, ByteVector.empty, Some(ByteVector.empty), endStream = true)
              )
            )
          ) >> completed.void
        }
        st <- h2.state.get
        out <- writes.get
        frames = decodeFrames(out)
      } yield {
        assert(st.closed)
        assertEquals(st.writeWindow, 0)
        assert(!frames.exists(_.isInstanceOf[H2Frame.Data]), clue(frames))
        assertEquals(
          frames.collectFirst { case goAway: H2Frame.GoAway => goAway.errorCode.toInt },
          Some(H2Error.ProtocolError.value),
        )
      }
    }
  }

  test("an in-flight socket write reserves connection credit before peer WINDOW_UPDATE") {
    TestControl.executeEmbed {
      for {
        writing <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        input = frameBytes(H2Frame.WindowUpdate(0, 1))
        socket <- testSocket(input, _ => writing.complete(()).void >> release.get)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          input,
          socketOverride = Some(socket),
          idleTimeout = 1.second,
        )
        _ <- h2.state.update(_.copy(writeWindow = Int.MaxValue))
        frames <- h2.writeLoop.compile.drain.background.use { _ =>
          h2.outgoing.offer(
            H2Write.now(dataFrame(1))
          ) >> writing.get >> h2.readLoop >> drainOutgoing(h2)
        }
        st <- h2.state.get
      } yield {
        assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]), clue(frames))
        assertEquals(st.writeWindow, Int.MaxValue)
      }
    }
  }

  test("a terminal continuation on closed HEADERS cannot bypass the header block budget") {
    val input = frameBytes(
      H2Frame.Headers(1, None, endStream = true, endHeaders = false, ByteVector.fill(60)(0), None),
      H2Frame.Continuation(1, endHeaders = true, ByteVector.fill(60)(0)),
    )
    for {
      h2 <- mkConnection(settingsWithMaxHeaderListSize(100), input)
      _ <- h2.initiateRemoteStreamById(1)
      _ <- h2.mapRef.update(_ - 1)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case goAway: H2Frame.GoAway => goAway.errorCode.toInt },
      Some(H2Error.EnhanceYourCalm.value),
    )
  }

  test("PUSH_PROMISE terminal continuation uses the origin ID and enforces the header budget") {
    val input = frameBytes(
      H2Frame.PushPromise(1, endHeaders = false, 2, ByteVector.fill(60)(0), None),
      H2Frame.Continuation(1, endHeaders = true, ByteVector.fill(60)(0)),
    )
    for {
      h2 <- mkConnection(
        settingsWithMaxHeaderListSize(100),
        input,
        H2Connection.ConnectionType.Client,
      )
      source <- h2.initiateLocalStream
      _ <- source.state.update(_.copy(state = H2Stream.StreamState.Closed))
      _ <- h2.mapRef.update(_ - source.id)
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case goAway: H2Frame.GoAway => goAway.errorCode.toInt },
      Some(H2Error.EnhanceYourCalm.value),
    )
  }

  test("canceling an unencoded header offer leaves the connection compression state usable") {
    TestControl.executeEmbed {
      val headers = NonEmptyList.of(
        (":method", "GET", false),
        (":scheme", "https", false),
        (":path", "/", false),
        ("x-dynamic", "value", false),
      )
      for {
        outgoing <- Queue.bounded[IO, H2Write[IO]](1)
        _ <- outgoing.offer(H2Write.one(H2Frame.Ping.default))
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          H2Connection.ConnectionType.Client,
          outgoingOverride = Some(outgoing),
        )
        stream <- h2.initiateLocalStream
        _ <- stream.sendHeaders(headers, endStream = false).background.use(_ => IO.sleep(1.second))
        closed <- h2.state.get.map(_.closed)
        queued <- drainOutgoing(h2)
        next <- h2.initiateLocalStream
        _ <- next.sendHeaders(headers, endStream = true)
        frames <- drainOutgoing(h2)
        decoder <- Hpack.create[IO](4096)
        fields <- decoder.decodeHeaders(
          frames
            .collect { case h: H2Frame.Headers => h.headerBlock }
            .foldLeft(ByteVector.empty)(_ ++ _)
        )
      } yield {
        assert(!closed)
        assertEquals(queued, Vector(H2Frame.Ping.default))
        assertEquals(fields, headers.toList.map { case (name, value, _) => (name, value) })
      }
    }
  }

  List[H2Frame](H2Frame.Ping.default, H2Frame.Settings.Ack, H2Frame.WindowUpdate(0, 1)).foreach {
    first =>
      test(s"connection preface must start with non-ACK SETTINGS: $first") {
        for {
          h2 <- mkConnection(
            H2Frame.Settings.ConnectionSettings.default,
            frameBytes(first),
            handshakeComplete = false,
          )
          _ <- h2.readLoop
          frames <- drainOutgoing(h2)
        } yield assertEquals(
          frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
          Some(H2Error.ProtocolError.value),
        )
      }
  }

  List(H2Connection.ConnectionType.Client, H2Connection.ConnectionType.Server).foreach { role =>
    test(s"$role rejects malformed PRIORITY before the SETTINGS preface") {
      val malformed = H2Frame.RawFrame.toByteVector(
        H2Frame.RawFrame(0, H2Frame.Priority.`type`.toByte, 0, 1, ByteVector.empty)
      )
      val settings = H2Frame.Settings(0, false, Nil)
      for {
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          malformed ++ frameBytes(settings, H2Frame.Ping.default),
          role,
          handshakeComplete = false,
        )
        _ <- h2.readLoop
        frames <- drainOutgoing(h2)
      } yield assertEquals(frames, Vector(H2Error.ProtocolError.toGoAway(0)))
    }
  }

  List(H2Connection.ConnectionType.Client, H2Connection.ConnectionType.Server).foreach { role =>
    test(s"$role initial SETTINGS precede control replies queued before the writer starts") {
      val settings = H2Frame.Settings.ConnectionSettings.default
      for {
        controls <- Queue.unbounded[IO, H2Write[IO]]
        written <- Ref[IO].of(ByteVector.empty)
        pingWritten <- Deferred[IO, Unit]
        socket <- testSocket(
          frameBytes(H2Frame.Settings(0, false, Nil), H2Frame.Ping.default),
          bytes =>
            written.update(_ ++ bytes.toByteVector) >>
              pingWritten
                .complete(())
                .void
                .whenA(decodeFrames(bytes.toByteVector).contains(H2Frame.Ping.ack)),
        )
        h2 <- mkConnection(
          settings,
          ByteVector.empty,
          role,
          socketOverride = Some(socket),
          handshakeComplete = false,
          controlOverride = Some(controls),
        )
        _ <- h2.sendInitialSettings
        // Force the reader to enqueue all replies before the writer is scheduled.
        _ <- h2.readLoop
        _ <- h2.writeLoop.compile.drain.background.use(_ => pingWritten.get.timeout(2.seconds))
        bytes <- written.get
      } yield assertEquals(
        decodeFrames(bytes),
        Vector(
          H2Frame.Settings.ConnectionSettings.toSettings(settings),
          H2Frame.Settings.Ack,
          H2Frame.Ping.ack,
        ),
      )
    }
  }

  test("unsolicited server HEADERS cannot open an unreserved push stream") {
    for {
      hpack <- Hpack.create[IO](1024)
      block <- hpack.encodeHeaders(NonEmptyList.one((":status", "200", false)))
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(H2Frame.Headers(2, None, true, true, block, None)),
        H2Connection.ConnectionType.Client,
      )
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.ProtocolError.value),
    )
  }

  test("a stalled GOAWAY write still closes the connection and streams") {
    TestControl.executeEmbed {
      for {
        socket <- testSocket(ByteVector.empty, _ => IO.never)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          idleTimeout = 1.second,
        )
        stream <- h2.initiateRemoteStreamById(1)
        _ <- h2.goAwayImmediately[Unit](H2Error.ProtocolError).attempt
        streamState <- stream.state.get.map(_.state)
        closed <- h2.state.get.map(_.closed)
      } yield {
        assertEquals(streamState, H2Stream.StreamState.Closed)
        assert(closed)
      }
    }
  }

  test("a graceful GOAWAY allows the peer to finish an accepted response before EOF") {
    for {
      hpack <- Hpack.create[IO](1024)
      block <- hpack.encodeHeaders(NonEmptyList.one((":status", "200", false)))
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(H2Error.NoError.toGoAway(1), H2Frame.Headers(1, None, true, true, block, None)),
        H2Connection.ConnectionType.Client,
      )
      accepted <- h2.initiateLocalStream
      _ <- accepted.state.update(_.copy(state = H2Stream.StreamState.HalfClosedLocal))
      rejected <- h2.initiateLocalStream
      _ <- h2.readLoop
      response <- accepted.getResponse
      canceled <- rejected.getResponse.attempt
    } yield {
      assertEquals(response.status, org.http4s.Status.Ok)
      assert(canceled.isLeft)
    }
  }

  test("GOAWAY prevents subsequent stream creation") {
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(H2Frame.GoAway(0, 0, 0, None)),
        H2Connection.ConnectionType.Client,
      )
      _ <- h2.readLoop
      next <- h2.initiateLocalStream.attempt
    } yield assert(next.isLeft)
  }

  test("server SETTINGS_ENABLE_PUSH=1 is a protocol error") {
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(H2Frame.Settings(0, false, List(H2Frame.Settings.SettingsEnablePush(true)))),
        H2Connection.ConnectionType.Client,
      )
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.ProtocolError.value),
    )
  }

  test("a zero initial stream window does not prevent reading control frames") {
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default
          .copy(initialWindowSize = H2Frame.Settings.SettingsInitialWindowSize(0)),
        frameBytes(H2Frame.Ping.default),
      )
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assert(frames.contains(H2Frame.Ping.ack))
  }

  test("SETTINGS applies repeated initial window values in wire order") {
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.Settings(
            0,
            false,
            List(
              H2Frame.Settings.SettingsInitialWindowSize(Int.MaxValue),
              H2Frame.Settings.SettingsInitialWindowSize(65535),
            ),
          )
        ),
      )
      stream <- h2.initiateLocalStream
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Open, writeWindow = 65536))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.FlowControlError.value),
    )
  }

  test("empty CONTINUATION flooding is bounded even without a header timeout") {
    val initial = H2Frame.Headers(1, None, false, false, ByteVector.empty, None)
    val continuation = H2Frame.Continuation(1, false, ByteVector.empty)
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes((initial :: List.fill(1024)(continuation)): _*),
      )
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield assertEquals(
      frames.collectFirst { case g: H2Frame.GoAway => g.errorCode.toInt },
      Some(H2Error.EnhanceYourCalm.value),
    )
  }

  test("PRIORITY with an invalid length is a stream error and PING still works") {
    val malformed = H2Frame.RawFrame.toByteVector(H2Frame.RawFrame(0, 2, 0, 1, ByteVector.empty))
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        malformed ++ frameBytes(H2Frame.Ping.default),
      )
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
    } yield {
      assert(frames.contains(H2Error.FrameSizeError.toRst(1)))
      assert(frames.contains(H2Frame.Ping.ack))
      assert(!frames.exists(_.isInstanceOf[H2Frame.GoAway]))
    }
  }

  test("connection preface survives one-byte socket reads") {
    for {
      remaining <- Ref[IO].of(Preface.clientBV)
      base <- testSocket(ByteVector.empty, _ => IO.unit)
      fragmented = new Socket[IO] {
        def read(maxBytes: Int): IO[Option[Chunk[Byte]]] = remaining.modify(b =>
          (b.drop(1), if (b.isEmpty) None else Some(Chunk.byteVector(b.take(1))))
        )
        def endOfInput = base.endOfInput
        def endOfOutput = base.endOfOutput
        def isOpen = IO.pure(true)
        def localAddress = IO.pure(addr)
        def peerAddress = addr
        def readN(numBytes: Int) = base.readN(numBytes)
        def reads = base.reads
        def remoteAddress = IO.pure(addr)
        def write(bytes: Chunk[Byte]) = base.write(bytes)
        def writes = base.writes
        def address = addr
        def getOption[A](key: SocketOption.Key[A]) = base.getOption(key)
        def setOption[A](key: SocketOption.Key[A], value: A) = base.setOption(key, value)
        def supportedOptions = base.supportedOptions
      }
      result <- H2Server.checkConnectionPreface(fragmented, 1.second)
    } yield assertEquals(result, Right(()))
  }

  test("control frames remain writable while connection DATA is flow controlled") {
    TestControl.executeEmbed {
      for {
        output <- Queue.unbounded[IO, Chunk[Byte]]
        control <- Queue.unbounded[IO, H2Write[IO]]
        socket <- testSocket(ByteVector.empty, output.offer)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          idleTimeout = 5.seconds,
          controlOverride = Some(control),
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          h2.outgoing.offer(H2Write.now(dataFrame(1))) >> IO.sleep(1.second) >>
            control.offer(H2Write.now(Chunk.singleton(H2Frame.Ping.ack))) >>
            Stream
              .repeatEval(output.take)
              .filter(_.nonEmpty)
              .take(1)
              .compile
              .lastOrError
              .timeout(1.second)
              .map(bytes =>
                assertEquals(decodeFrames(bytes.toByteVector), Vector(H2Frame.Ping.ack))
              )
        }
      } yield ()
    }
  }

  test("large DATA uses available connection credit before waiting for an update") {
    TestControl.executeEmbed {
      for {
        output <- Queue.unbounded[IO, Chunk[Byte]]
        socket <- testSocket(ByteVector.empty, output.offer)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          idleTimeout = 5.seconds,
        )
        _ <- h2.state.update(_.copy(writeWindow = 5))
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          for {
            _ <- h2.outgoing.offer(H2Write.now(dataFrame(10)))
            first <- output.take.timeout(1.second)
            _ = assertEquals(
              decodeFrames(first.toByteVector).collect { case d: H2Frame.Data => d.data.size },
              Vector(5L),
            )
            _ <- increaseWindowSize(h2, 5)
            rest <- Stream
              .repeatEval(output.take)
              .filter(_.nonEmpty)
              .take(1)
              .compile
              .lastOrError
              .timeout(1.second)
            _ = assertEquals(
              decodeFrames(rest.toByteVector).collect { case d: H2Frame.Data => d.data.size },
              Vector(5L),
            )
          } yield ()
        }
      } yield ()
    }
  }

  test("socket EOF completes response and body waiters") {
    for {
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        ByteVector.empty,
        H2Connection.ConnectionType.Client,
      )
      stream <- h2.initiateLocalStream
      _ <- h2.readLoop
      response <- stream.getResponse.attempt.timeout(1.second)
      body <- stream.readBody.compile.drain.attempt.timeout(1.second)
    } yield {
      assert(response.isLeft)
      assert(body.isLeft)
    }
  }

  test("remote concurrency limits refuse excess streams before application delivery") {
    for {
      encoder <- Hpack.create[IO](1024)
      fields = NonEmptyList.of(
        (":method", "GET", false),
        (":scheme", "https", false),
        (":path", "/", false),
      )
      first <- encoder.encodeHeaders(fields)
      second <- encoder.encodeHeaders(fields)
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default
          .copy(maxConcurrentStreams = H2Frame.Settings.SettingsMaxConcurrentStreams(1)),
        frameBytes(
          H2Frame.Headers(1, None, false, true, first, None),
          H2Frame.Headers(3, None, true, true, second, None),
        ),
      )
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      created <- h2.createdStreams.tryTake
      extra <- h2.createdStreams.tryTake
    } yield {
      assert(frames.contains(H2Error.RefusedStream.toRst(3)))
      assertEquals(created, Some(1))
      assertEquals(extra, None)
    }
  }

  test("graceful GOAWAY bypasses stalled DATA without canceling accepted streams") {
    TestControl.executeEmbed {
      for {
        output <- Ref.of[IO, ByteVector](ByteVector.empty)
        control <- Queue.unbounded[IO, H2Write[IO]]
        socket <- testSocket(ByteVector.empty, bytes => output.update(_ ++ bytes.toByteVector))
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          idleTimeout = 5.seconds,
          controlOverride = Some(control),
        )
        stream <- h2.initiateRemoteStreamById(1)
        _ <- stream.state.update(_.copy(state = H2Stream.StreamState.HalfClosedRemote))
        _ <- h2.state.update(_.copy(writeWindow = 0))
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          for {
            _ <- h2.outgoing.offer(H2Write.now(dataFrame(1)))
            _ <- IO.sleep(1.second)
            _ <- h2.beginGracefulShutdown.timeout(1.second)
            frames <- output.get.map(decodeFrames)
            active <- stream.state.get.map(_.state)
            closed <- h2.state.get.map(_.closed)
            _ = assertEquals(frames, Vector(H2Error.NoError.toGoAway(1)))
            _ = assertEquals(active, H2Stream.StreamState.HalfClosedRemote)
            _ = assert(!closed)
            _ <- increaseWindowSize(h2, 1)
            _ <- h2.flushWrites.timeout(1.second)
            sent <- output.get.map(decodeFrames)
            _ = assert(sent.exists(_.isInstanceOf[H2Frame.Data]))
          } yield ()
        }
      } yield ()
    }
  }

  test("write flush waits for the socket write, not merely an empty outgoing queue") {
    TestControl.executeEmbed {
      for {
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        flushed <- Deferred[IO, Unit]
        socket <- testSocket(ByteVector.empty, _ => started.complete(()).void >> release.get)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
        )
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          h2.outgoing.offer(H2Write.now(dataFrame(1))) >> started.get >>
            (h2.flushWrites >> flushed.complete(())).background.use { _ =>
              IO.sleep(1.second) >> flushed.tryGet.flatMap(value =>
                IO(assertEquals(value, None))
              ) >>
                release.complete(()) >> flushed.get.timeout(1.second)
            }
        }
      } yield ()
    }
  }

  test("graceful shutdown refuses new requests while still decoding their HPACK blocks") {
    for {
      encoder <- Hpack.create[IO](1024)
      fields = NonEmptyList.of(
        (":method", "GET", false),
        (":scheme", "https", false),
        (":path", "/", false),
        ("x-dynamic", "value", false),
      )
      first <- encoder.encodeHeaders(fields)
      second <- encoder.encodeHeaders(fields)
      h2 <- mkConnection(
        H2Frame.Settings.ConnectionSettings.default,
        frameBytes(
          H2Frame.Headers(1, None, true, true, first, None),
          H2Frame.Headers(3, None, true, true, second, None),
        ),
      )
      _ <- h2.state.update(_.copy(draining = Some(0)))
      _ <- h2.readLoop
      frames <- drainOutgoing(h2)
      created <- h2.createdStreams.tryTake
    } yield {
      assertEquals(frames, Vector(H2Error.RefusedStream.toRst(1), H2Error.RefusedStream.toRst(3)))
      assertEquals(created, None)
    }
  }

  test("simultaneous normal and control queue arrivals are both written") {
    TestControl.executeEmbed {
      for {
        written <- Queue.unbounded[IO, H2Frame]
        control <- Queue.unbounded[IO, H2Write[IO]]
        socket <- testSocket(
          ByteVector.empty,
          bytes => decodeFrames(bytes.toByteVector).toList.traverse_(written.offer),
        )
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          controlOverride = Some(control),
        )
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          (for {
            _ <- (
              control.offer(H2Write.now(Chunk.singleton(H2Frame.Ping.ack))),
              h2.outgoing.offer(H2Write.now(dataFrame(1))),
            ).parTupled
            first <- written.take.timeout(1.second)
            second <- written.take.timeout(1.second)
            _ = assertEquals(Set(first, second), Set[H2Frame](H2Frame.Ping.ack, dataFrame(1)(0)))
          } yield ()).replicateA_(100)
        }
      } yield ()
    }
  }

  test("reset discards held and queued DATA after request cleanup without consuming new credit") {
    TestControl.executeEmbed {
      for {
        output <- Ref.of[IO, ByteVector](ByteVector.empty)
        control <- Queue.unbounded[IO, H2Write[IO]]
        socket <- testSocket(ByteVector.empty, bytes => output.update(_ ++ bytes.toByteVector))
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          idleTimeout = 10.seconds,
          controlOverride = Some(control),
        )
        first <- h2.initiateRemoteStreamById(1)
        next <- h2.initiateRemoteStreamById(3)
        _ <- List(first, next).traverse_(
          _.state.update(_.copy(state = H2Stream.StreamState.HalfClosedRemote))
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          for {
            _ <- first.sendData(ByteVector.fill(2)(1), endStream = false)
            _ <- IO.sleep(1.second)
            _ <- first.sendData(ByteVector.fill(3)(1), endStream = false)
            _ <- first.sendData(ByteVector.fill(4)(1), endStream = false)
            _ <- first.receiveRstStream(H2Error.Cancel.toRst(1))
            _ <- h2.mapRef.update(_ - 1)
            _ <- control.offer(H2Write.now(Chunk.singleton(H2Frame.Ping.ack)))
            _ <- next.sendHeaders(NonEmptyList.one((":status", "200", false)), endStream = false)
            _ <- next.sendData(ByteVector.fill(2)(3), endStream = true)
            _ <- increaseWindowSize(h2, 2)
            _ <- h2.flushWrites.timeout(1.second)
            frames <- output.get.map(decodeFrames)
            pending <- h2.state.get.map(_.pendingData)
            _ = assert(frames.contains(H2Frame.Ping.ack), clue(frames))
            _ = assertEquals(
              frames.collect { case d: H2Frame.Data => (d.identifier, d.data) },
              Vector((3, ByteVector.fill(2)(3))),
            )
            _ = assert(frames.exists {
              case h: H2Frame.Headers => h.identifier == 3; case _ => false
            })
            _ = assert(pending.isEmpty)
            _ <- first.state.get.map(s => assertEquals(s.pendingWriteBytes, 0L))
          } yield ()
        }
      } yield ()
    }
  }

  test("NO_ERROR reset preserves a normally completed response queued before request cleanup") {
    TestControl.executeEmbed {
      for {
        output <- Ref.of[IO, ByteVector](ByteVector.empty)
        control <- Queue.unbounded[IO, H2Write[IO]]
        socket <- testSocket(ByteVector.empty, bytes => output.update(_ ++ bytes.toByteVector))
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          controlOverride = Some(control),
        )
        stream <- h2.initiateRemoteStreamById(1)
        _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Open))
        _ <- stream.sendData(ByteVector.fill(3)(1), endStream = true)
        _ <- stream.rstStream(H2Error.NoError)
        _ <- h2.mapRef.update(_ - 1)
        _ <- h2.writeLoop.compile.drain.background.use(_ => h2.flushWrites.timeout(1.second))
        frames <- output.get.map(decodeFrames)
        pending <- h2.state.get.map(_.pendingData)
      } yield {
        assertEquals(
          frames,
          Vector[H2Frame](
            H2Frame.Data(1, ByteVector.fill(3)(1), None, true),
            H2Error.NoError.toRst(1),
          ),
        )
        assert(pending.isEmpty)
      }
    }
  }

  test("canceling a DATA offer to a full queue releases its pending bookkeeping") {
    TestControl.executeEmbed {
      for {
        outgoing <- Queue.bounded[IO, H2Write[IO]](1)
        _ <- outgoing.offer(H2Write.now(Chunk.singleton(H2Frame.Ping.ack)))
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          outgoingOverride = Some(outgoing),
        )
        stream <- h2.initiateRemoteStreamById(1)
        _ <- stream.state.update(_.copy(state = H2Stream.StreamState.HalfClosedRemote))
        _ <- stream.sendData(ByteVector.fill(1)(1), endStream = false).background.use { _ =>
          IO.sleep(1.second) >> h2.state.get
            .map(s => assertEquals(s.pendingData.get(1).map(_.count), Some(1)))
        }
        pending <- h2.state.get.map(_.pendingData)
      } yield assert(pending.isEmpty)
    }
  }

  test("SETTINGS ACK bypasses stalled DATA and queued fields use the acknowledged HPACK limit") {
    TestControl.executeEmbed {
      val fields = NonEmptyList.of((":status", "200", false), ("x-dynamic", "value", false))
      for {
        input <- Queue.unbounded[IO, Chunk[Byte]]
        output <- Queue.unbounded[IO, H2Frame]
        control <- Queue.unbounded[IO, H2Write[IO]]
        outgoing <- Queue.bounded[IO, H2Write[IO]](1)
        socket <- testSocket(
          ByteVector.empty,
          bytes => decodeFrames(bytes.toByteVector).toList.traverse_(output.offer),
          Some(input.take.map(Some(_))),
        )
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          outgoingOverride = Some(outgoing),
          controlOverride = Some(control),
          idleTimeout = 10.seconds,
        )
        first <- h2.initiateRemoteStreamById(1)
        next <- h2.initiateRemoteStreamById(3)
        _ <- List(first, next).traverse_(
          _.state.update(_.copy(state = H2Stream.StreamState.HalfClosedRemote))
        )
        _ <- h2.state.update(_.copy(writeWindow = 0))
        decoder <- Hpack.create[IO](4096)
        _ <- (h2.writeLoop.compile.drain, h2.readLoop).parTupled.background.use { _ =>
          for {
            _ <- first.sendHeaders(fields, endStream = false)
            seed <- output.take.timeout(1.second)
            _ <- seed match {
              case h: H2Frame.Headers => decoder.decodeHeaders(h.headerBlock).void
              case other =>
                IO.raiseError(new AssertionError(s"Expected initial headers, received $other"))
            }
            _ <- h2.outgoing.offer(H2Write.now(dataFrame(1)))
            _ <- IO.sleep(1.second)
            _ <- next.sendHeaders(fields, endStream = true)
            _ <- input.offer(
              Chunk.byteVector(
                frameBytes(
                  H2Frame.Settings(0, false, List(H2Frame.Settings.SettingsHeaderTableSize(0)))
                )
              )
            )
            ack <- output.take.timeout(1.second)
            _ = assertEquals(ack, H2Frame.Settings.Ack)
            _ <- increaseWindowSize(h2, 1)
            _ <- h2.flushWrites.timeout(1.second)
            data <- output.take.timeout(1.second)
            header <- output.take.timeout(1.second)
            decoded <- header match {
              case h: H2Frame.Headers =>
                IO(assertEquals(h.headerBlock.take(1), ByteVector(0x20.toByte))) >>
                  decoder.decodeHeaders(h.headerBlock)
              case other =>
                IO.raiseError(new AssertionError(s"Expected queued headers, received $other"))
            }
            _ = assert(data.isInstanceOf[H2Frame.Data])
            _ = assertEquals(decoded, fields.toList.map { case (name, value, _) => (name, value) })
          } yield ()
        }
      } yield ()
    }
  }

  test("padded DATA resumes when positive but insufficient connection credit is increased") {
    TestControl.executeEmbed {
      val expected = H2Frame.Data(1, ByteVector.empty, Some(ByteVector(1.toByte)), true)
      for {
        output <- Ref.of[IO, ByteVector](ByteVector.empty)
        socket <- testSocket(ByteVector.empty, bytes => output.update(_ ++ bytes.toByteVector))
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
          idleTimeout = 10.seconds,
        )
        _ <- h2.state.update(_.copy(writeWindow = 1))
        _ <- h2.writeLoop.compile.drain.background.use { _ =>
          h2.outgoing.offer(H2Write.one(expected)) >> IO.sleep(1.second) >>
            increaseWindowSize(h2, 1) >> h2.flushWrites.timeout(1.second)
        }
        frames <- output.get.map(decodeFrames)
      } yield assertEquals(frames, Vector(expected))
    }
  }

  test("an unrelated empty write cannot complete a later flush barrier") {
    TestControl.executeEmbed {
      for {
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        flushed <- Deferred[IO, Unit]
        socket <- testSocket(ByteVector.empty, _ => started.complete(()).void >> release.get)
        h2 <- mkConnection(
          H2Frame.Settings.ConnectionSettings.default,
          ByteVector.empty,
          socketOverride = Some(socket),
        )
        _ <- h2.outgoing.offer(H2Write.now(Chunk.empty))
        _ <- h2.outgoing.offer(H2Write.now(dataFrame(1)))
        _ <- (h2.flushWrites >> flushed.complete(())).background.use { _ =>
          IO.sleep(1.second) >> h2.writeLoop.compile.drain.background.use { _ =>
            started.get >> flushed.tryGet.flatMap(result => IO(assertEquals(result, None))) >>
              release.complete(()) >> flushed.get.timeout(1.second)
          }
        }
      } yield ()
    }
  }

}
