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
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Outcome
import cats.effect.Ref
import cats.effect.std.Queue
import cats.effect.std.Semaphore
import cats.effect.testkit.TestControl
import cats.syntax.all._
import fs2.Chunk
import fs2.Stream
import fs2.concurrent.Channel
import fs2.text.utf8
import org.http4s.Headers
import org.http4s.Http4sSuite
import org.http4s.HttpVersion
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.typelevel.log4cats
import scodec.bits.ByteVector

import java.util.concurrent.CancellationException
import scala.concurrent.duration._

class H2StreamSuite extends Http4sSuite {
  val defaultSettings = H2Frame.Settings.ConnectionSettings.default

  private def streamAndQueue(
      config: H2Frame.Settings.ConnectionSettings,
      connectionType: H2Connection.ConnectionType = H2Connection.ConnectionType.Server,
      onClosed: IO[Unit] = IO.unit,
      hpackOverride: Option[Hpack[IO]] = None,
      id: Int = 1,
      outgoingOverride: Option[Queue[IO, H2Write[IO]]] = None,
      controlOverride: Option[Queue[IO, H2Write[IO]]] = None,
      discardDataOverride: Option[Deferred[IO, Unit]] = None,
      remoteSettingsOverride: Option[IO[H2Frame.Settings.ConnectionSettings]] = None,
      onGoAway: H2Error => IO[Unit] = _ => IO.unit,
      creditConnection: Int => IO[Unit] = _ => IO.unit,
      outgoingQueue: IO[Queue[IO, H2Write[IO]]] = Queue.unbounded[IO, H2Write[IO]],
  ): IO[(H2Stream[IO], Queue[IO, H2Write[IO]])] =
    for {
      writeBlock <- Deferred[IO, Either[Throwable, Unit]]
      req <- Deferred[IO, Either[Throwable, Request[fs2.Pure]]]
      resp <- Deferred[IO, Either[Throwable, Response[fs2.Pure]]]
      trailers <- Deferred[IO, Either[Throwable, Headers]]
      canceled <- Deferred[IO, Unit]
      readBuffer <- Channel.unbounded[IO, Either[Throwable, ByteVector]]
      bodyDone <- Deferred[IO, Either[Throwable, Unit]]
      readBufferLock <- Semaphore[IO](1)

      state <- Ref[IO].of(
        H2Stream.State[IO](
          state = H2Stream.StreamState.Open,
          writeWindow = defaultSettings.initialWindowSize.windowSize,
          writeBlock = writeBlock,
          readWindow = config.initialWindowSize.windowSize,
          request = req,
          response = resp,
          trailers = trailers,
          readBuffer = readBuffer,
          contentLengthCheck = None,
          stallStart = None,
        )
      )
      hpack <- hpackOverride.fold(Hpack.create[IO](1024))(IO.pure)
      logger <- log4cats.noop.NoOpFactory[IO].fromClass(classOf[H2StreamSuite])
      outgoing <- outgoingOverride.fold(outgoingQueue)(IO.pure)
      stream = new H2Stream[IO](
        id,
        60.seconds,
        defaultSettings,
        connectionType,
        remoteSettingsOverride.getOrElse(IO.pure(config)),
        state,
        bodyDone,
        readBufferLock,
        hpack,
        outgoing,
        onClosed,
        onGoAway,
        creditConnection,
        logger,
        controlOverride,
        Some(canceled),
        discardDataOverride,
      )
    } yield (stream, outgoing)

  private def closeTwice(name: String)(close: H2Stream[IO] => IO[Unit]): Unit =
    test(s"$name runs onClosed only on the first close") {
      for {
        closed <- Ref[IO].of(0)
        sq <- streamAndQueue(defaultSettings, onClosed = closed.update(_ + 1))
        (stream, _) = sq
        _ <- close(stream).replicateA_(2)
        count <- closed.get
      } yield assertEquals(count, 1)
    }

  closeTwice("receiveRstStream")(_.receiveRstStream(H2Frame.RstStream(1, H2Error.Cancel.value)))
  closeTwice("rstStream")(_.rstStream(H2Error.Cancel))
  closeTwice("receiveGoAway")(_.receiveGoAway(H2Frame.GoAway(0, 1, H2Error.NoError.value, None)))

  test("RST_STREAM bypasses a full DATA queue and notifies cancellation") {
    for {
      outgoing <- Queue.bounded[IO, H2Write[IO]](1)
      control <- Queue.bounded[IO, H2Write[IO]](1)
      blocked = Chunk.singleton[H2Frame](H2Frame.Data(1, ByteVector(1), None, false))
      _ <- outgoing.offer(H2Write.now(blocked))
      pair <- streamAndQueue(
        defaultSettings,
        outgoingOverride = Some(outgoing),
        controlOverride = Some(control),
      )
      (stream, _) = pair
      _ <- stream.rstStream(H2Error.Cancel).timeout(2.seconds)
      _ <- stream.awaitCancellation.timeout(2.seconds)
      reset <- control.take.flatMap(_.frames)
      queued <- outgoing.take.flatMap(_.frames)
      _ = assertEquals(reset, Chunk.singleton[H2Frame](H2Error.Cancel.toRst(1)))
      _ = assertEquals(queued, blocked)
    } yield ()
  }

  test("a received reset notifies cancellation without a request body consumer") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, _) = pair
      _ <- stream.receiveRstStream(H2Error.Cancel.toRst(1))
      _ <- stream.awaitCancellation.timeout(2.seconds)
    } yield ()
  }

  test("NO_ERROR after an early response preserves queued response DATA") {
    for {
      discard <- Deferred[IO, Unit]
      pair <- streamAndQueue(defaultSettings, discardDataOverride = Some(discard))
      (stream, _) = pair
      _ <- stream.rstStream(H2Error.NoError)
      discarded <- discard.tryGet
      _ = assertEquals(discarded, None)
    } yield ()
  }

  test("only a peer reset discards DATA after normal local completion") {
    for {
      discard <- Deferred[IO, Unit]
      pair <- streamAndQueue(defaultSettings, discardDataOverride = Some(discard))
      (stream, _) = pair
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Closed))
      _ <- stream.rstStream(H2Error.Cancel)
      afterCleanup <- discard.tryGet
      _ = assertEquals(afterCleanup, None)
      _ <- stream.receiveRstStream(H2Error.Cancel.toRst(1))
      afterPeerReset <- discard.tryGet
      _ = assertEquals(afterPeerReset, Some(()))
    } yield ()
  }

  test("WINDOW_UPDATE counts queued reservations toward the maximum stream window") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, outgoing) = pair
      _ <- stream.state.update(_.copy(writeWindow = Int.MaxValue - 5, pendingWriteBytes = 5L))
      _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 1))
      frames <- drainFrames(outgoing)
      _ = assertEquals(frames, Vector[H2Frame](H2Error.FlowControlError.toRst(1)))
    } yield ()
  }

  test("SETTINGS counts queued reservations toward the maximum stream window") {
    for {
      error <- Deferred[IO, H2Error]
      pair <- streamAndQueue(defaultSettings, onGoAway = e => error.complete(e).void)
      (stream, _) = pair
      _ <- stream.state.update(_.copy(writeWindow = Int.MaxValue - 5, pendingWriteBytes = 5L))
      _ <- stream.modifyWriteWindow(1)
      actual <- error.tryGet
      _ = assertEquals(actual, Some(H2Error.FlowControlError))
    } yield ()
  }

  List(false, true).foreach { cancelQueued =>
    test(s"disabling push suppresses its queued promise and reset (canceled=$cancelQueued)") {
      val headers = NonEmptyList.of(
        (":method", "GET", false),
        (":scheme", "http", false),
        (":authority", "localhost", false),
        (":path", "/push", false),
      )
      for {
        remote <- Ref[IO].of(defaultSettings)
        encoder <- Hpack.create[IO](1024)
        fresh <- Hpack.create[IO](1024)
        pair <- streamAndQueue(
          defaultSettings,
          id = 2,
          hpackOverride = Some(encoder),
          remoteSettingsOverride = Some(remote.get),
        )
        (stream, outgoing) = pair
        _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Idle))
        sending <- stream
          .sendPushPromise(1, headers)
          .onCancel(stream.rstStream(H2Error.Cancel))
          .attempt
          .start
        queued <- outgoing.take
        _ <- sending.cancel.whenA(cancelQueued)
        _ <- remote.update(_.copy(enablePush = H2Frame.Settings.SettingsEnablePush(false)))
        promise <- queued.frames
        result <-
          if (cancelQueued) IO.pure(Option.empty[Either[Throwable, Unit]])
          else sending.joinWithNever.map(Some(_))
        remaining <- drainFrames(outgoing)
        state <- stream.state.get
        encoded <- encoder.encodeHeaders(headers)
        expected <- fresh.encodeHeaders(headers)
        _ = assertEquals(promise, Chunk.empty[H2Frame])
        _ = assertEquals(remaining, Vector.empty[H2Frame])
        _ = assertEquals(state.state, H2Stream.StreamState.Closed)
        _ = assert(state.pushSuppressed)
        _ = assertEquals(encoded, expected)
        _ = assert(
          result.forall(_.left.exists(_.isInstanceOf[java.util.concurrent.CancellationException]))
        )
      } yield ()
    }
  }

  def clientStream(
      config: H2Frame.Settings.ConnectionSettings
  ): IO[H2Stream[IO]] =
    for {
      writeBlock <- Deferred[IO, Either[Throwable, Unit]]
      req <- Deferred[IO, Either[Throwable, Request[fs2.Pure]]]
      resp <- Deferred[IO, Either[Throwable, Response[fs2.Pure]]]
      trailers <- Deferred[IO, Either[Throwable, Headers]]
      readBuffer <- Channel.unbounded[IO, Either[Throwable, ByteVector]]
      bodyDone <- Deferred[IO, Either[Throwable, Unit]]
      readBufferLock <- Semaphore[IO](1)

      state <- Ref[IO].of(
        H2Stream.State[IO](
          state = H2Stream.StreamState.Idle,
          writeWindow = defaultSettings.initialWindowSize.windowSize,
          writeBlock = writeBlock,
          readWindow = config.initialWindowSize.windowSize,
          request = req,
          response = resp,
          trailers = trailers,
          readBuffer = readBuffer,
          contentLengthCheck = None,
          stallStart = None,
        )
      )
      hpack <- Hpack.create[IO](1024)
      logger <- log4cats.noop.NoOpFactory[IO].fromClass(classOf[H2StreamSuite])
      enqueue <- Queue.unbounded[IO, H2Write[IO]]
      stream = new H2Stream[IO](
        1,
        60.seconds,
        defaultSettings,
        H2Connection.ConnectionType.Client,
        IO.pure(config),
        state,
        bodyDone,
        readBufferLock,
        hpack,
        enqueue,
        IO.unit,
        _ => IO.unit,
        _ => IO.unit,
        logger,
      )
    } yield stream

  private def testMessageSize(
      stream: H2Stream[IO],
      outgoing: Queue[IO, H2Write[IO]],
      frameSize: Int,
      messageSize: Int,
      numFrames: Int,
  ) = {
    val sample = Response[IO](Status.Ok, HttpVersion.`HTTP/2`)
      .withEntity("0" * messageSize)

    for {
      _ <- stream.sendMessageBody(sample)
      chunks <- outgoing.take.flatMap(_.frames).replicateA(numFrames).map(_.flatMap(_.toList))
      data = chunks.collect { case H2Frame.Data(_, data, _, _) => data }
      _ <- assertIO(IO(data.size), numFrames)
      _ <- assertIO(IO(data.map(_.size).sum), messageSize.toLong)
      _ <- data.traverse_(c => IO(assert(clue(c.size) <= clue(frameSize))))
    } yield ()
  }

  test("H2Stream sendMessageBody empty message should send one empty Data frame and half-close") {
    val config = defaultSettings

    for {
      sq <- streamAndQueue(config)
      (stream, queue) = sq
      _ <- testMessageSize(stream, queue, 0, messageSize = 0, numFrames = 1)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedLocal)
    } yield ()
  }

  test(
    "client should not hang when endStream is sent by H2Frame.Headers as trailers"
  ) {
    for {
      stream <- clientStream(defaultSettings)
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Open))
      headers <- stream.hpack.encodeHeaders(
        NonEmptyList.of(
          (":status", "200", false)
        )
      )
      init = H2Frame.Headers(
        0,
        None,
        endStream = false,
        endHeaders = false,
        headers,
        None,
      )
      headers <- stream.hpack.encodeHeaders(
        NonEmptyList.of(
          ("grpc-status", "0", false)
        )
      )
      trailers = H2Frame.Headers(
        1,
        None,
        endStream = true,
        endHeaders = true,
        headers,
        None,
      )

      source = fs2.Stream.repeatEval(IO(42.toByte)).take(10000).chunkN(100)
      actual <- Queue.unbounded[IO, Chunk[Byte]]

      _ <- stream.receiveHeaders(init, List.empty)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.Open)
      _ <- (
        // Taken from `sendMessageBody` to emulate messages sent from server.
        source.zipWithNext
          .foreach { case (c, nextChunk) =>
            val noTrailers = false
            val isEndStream = nextChunk.isEmpty && noTrailers
            stream.receiveData(H2Frame.Data(0, c.toByteVector, None, isEndStream)) >>
              actual.offer(c)
          }
          .compile
          .drain >>
          // Taken from `sendTrailerHeaders` to emulate trailers headers sent from server.
          stream
            .receiveHeaders(trailers, List.empty)
      )
        // Note: Without closing `readBuffer` on headers with `endStream=true`, `readBody` hangs forever.
        .both(stream.readBody.compile.drain)
      expect <- source.compile.count
      _ <- assertIO(
        actual.size,
        expect.toInt,
        "expect the client to consume all the elements in the streaming response body before closing",
      )
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedRemote)
    } yield ()
  }

  test(
    "H2Stream sendMessageBody body=16kb frameSize=16kb should send one Data frame and half-close"
  ) {
    val frameSize = 16384
    val config = defaultSettings.copy(
      maxFrameSize = H2Frame.Settings.SettingsMaxFrameSize(frameSize)
    )

    for {
      sq <- streamAndQueue(config)
      (stream, queue) = sq
      _ <- testMessageSize(stream, queue, frameSize, messageSize = frameSize, numFrames = 1)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedLocal)
    } yield ()
  }

  test(
    "H2Stream sendMessageBody body=50kb frameSize=16kb should send four Data frames and half-close"
  ) {
    val frameSize = 16384
    val config = defaultSettings.copy(
      maxFrameSize = H2Frame.Settings.SettingsMaxFrameSize(frameSize)
    )

    for {
      sq <- streamAndQueue(config)
      (stream, queue) = sq
      _ <- testMessageSize(stream, queue, frameSize, messageSize = 51200, numFrames = 4)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedLocal)
    } yield ()
  }

  test(
    "H2Stream sendMessageBody body=50kb frameSize=32kb should send two Data frames and half-close"
  ) {
    val frameSize = 32768
    val config = defaultSettings.copy(
      maxFrameSize = H2Frame.Settings.SettingsMaxFrameSize(frameSize)
    )

    for {
      sq <- streamAndQueue(config)
      (stream, queue) = sq
      _ <- testMessageSize(stream, queue, frameSize, messageSize = 51200, numFrames = 2)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedLocal)
    } yield ()
  }

  test("H2Stream sendMessageBody empty message without 'Trailer' header closes Stream") {
    val config = defaultSettings

    for {
      sq <- streamAndQueue(config)
      (stream, _) = sq
      resp = Response[IO](Status.Ok, HttpVersion.`HTTP/2`)
      _ <- stream.sendMessageBody(resp)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedLocal)
    } yield ()
  }

  test("H2Stream sendMessageBody empty message with 'Trailer' header keeps stream open") {
    val config = defaultSettings

    for {
      sq <- streamAndQueue(config)
      (stream, _) = sq
      resp = Response[IO](Status.Ok, HttpVersion.`HTTP/2`)
        .withTrailerHeaders(IO.pure(Headers("Trailer" -> "Expires")))
      _ <- stream.sendMessageBody(resp)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.Open)
    } yield ()
  }

  test("H2Stream sendMessageBody non-empty message with 'Trailer' header keeps stream open") {
    val frameSize = 16384
    val config = defaultSettings.copy(
      maxFrameSize = H2Frame.Settings.SettingsMaxFrameSize(frameSize)
    )

    for {
      sq <- streamAndQueue(config)
      (stream, _) = sq
      resp = Response[IO](Status.Ok, HttpVersion.`HTTP/2`)
        .withTrailerHeaders(IO.pure(Headers("Trailer" -> "Expires")))
        .withEntity("0" * frameSize * 2)
      _ <- stream.sendMessageBody(resp)
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.Open)
    } yield ()
  }

  test(
    "H2Stream sendMessageBody should flush data without waiting for the next chunk"
  ) {

    def bodyStream(gate: Deferred[IO, Unit]): Stream[IO, Byte] =
      Stream("hello").through(utf8.encode) ++
        Stream.eval(gate.get).drain ++
        Stream("world").through(utf8.encode)

    def assertFrame(chunk: Chunk[H2Frame], expected: String, endStream: Boolean) = {
      assert(chunk.size == 1)
      val frame = chunk.collectFirst { case data: H2Frame.Data => data }.get

      assertEquals(frame.data.decodeUtf8, Right(expected))
      assertEquals(frame.endStream, endStream)
    }

    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      gate <- Deferred[IO, Unit]
      resp = Response[IO](Status.Ok, HttpVersion.`HTTP/2`).withBodyStream(bodyStream(gate))
      fiber <- stream.sendMessageBody(resp).start
      firstChunk <- queue.take.flatMap(_.frames)
      _ <- IO(assertFrame(firstChunk, "hello", endStream = false))
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.Open)
      _ <- gate.complete(())
      secondChunk <- queue.take.flatMap(_.frames)
      _ <- IO(assertFrame(secondChunk, "world", endStream = false))
      lastChunk <- queue.take.flatMap(_.frames)
      _ <- IO(assertFrame(lastChunk, "", endStream = true))
      _ <- fiber.joinWithNever
      _ <- assertIO(stream.state.get.map(_.state), H2Stream.StreamState.HalfClosedLocal)
    } yield ()
  }

  test("sendData clears stallStart when peer grants enough credit for a full chunk") {
    TestControl.executeEmbed {
      for {
        sq <- streamAndQueue(defaultSettings)
        (stream, _) = sq
        _ <- stream.state.update(_.copy(writeWindow = 0))
        fiber <- stream.sendData(ByteVector.fill(10)(0), endStream = false).start
        _ <- IO.sleep(10.seconds)
        stalled <- stream.state.get.map(_.stallStart)
        _ = assert(stalled.isDefined)
        _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 10))
        _ <- fiber.joinWithNever
        st <- stream.state.get
      } yield assertEquals(st.stallStart, None)
    }
  }

  test("sendData can end a stream with an empty DATA frame when the window is zero") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      _ <- stream.state.update(_.copy(writeWindow = 0))
      _ <- stream.sendData(ByteVector.empty, endStream = true)
      outgoing <- queue.take.flatMap(_.frames)
      updated <- stream.state.get
      data = outgoing.collectFirst { case frame: H2Frame.Data => frame }
    } yield {
      assertEquals(data.map(_.data), Some(ByteVector.empty))
      assertEquals(data.map(_.endStream), Some(true))
      assertEquals(updated.state, H2Stream.StreamState.HalfClosedLocal)
    }
  }

  test("sendData preserves stallStart across a sub-chunk drip") {
    TestControl.executeEmbed {
      for {
        sq <- streamAndQueue(defaultSettings)
        (stream, _) = sq
        _ <- stream.state.update(_.copy(writeWindow = 0))
        fiber <- stream.sendData(ByteVector.fill(10)(0), endStream = false).start
        _ <- IO.sleep(10.seconds)
        stalled0 <- stream.state.get.map(_.stallStart)
        _ = assert(stalled0.isDefined)
        _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 1))
        _ <- IO.sleep(10.seconds)
        stalled1 <- stream.state.get.map(_.stallStart)
        _ <- fiber.cancel
      } yield assertEquals(stalled1, stalled0)
    }
  }

  test("receiveWindowUpdate ignores updates after the local side has closed") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      _ <- stream.state.update(
        _.copy(state = H2Stream.StreamState.HalfClosedLocal, writeWindow = 0)
      )
      _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 10))
      _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 0))
      halfClosed <- stream.state.get
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Closed, writeWindow = 0))
      _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 10))
      closed <- stream.state.get
      outgoing <- queue.tryTake.flatMap(_.traverse(_.frames))
    } yield {
      assertEquals(halfClosed.writeWindow, 0)
      assertEquals(closed.writeWindow, 0)
      assertEquals(outgoing, None)
    }
  }

  test("SETTINGS_INITIAL_WINDOW_SIZE does not adjust inactive send windows") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, _) = sq
      _ <- stream.state.update(
        _.copy(state = H2Stream.StreamState.HalfClosedLocal, writeWindow = 10)
      )
      _ <- stream.modifyWriteWindow(5)
      updated <- stream.state.get
    } yield assertEquals(updated.writeWindow, 10)
  }

  test("receiveWindowUpdate restores a negative stream window") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      _ <- stream.state.update(_.copy(writeWindow = -10))
      _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 5))
      updated <- stream.state.get
      outgoing <- queue.tryTake.flatMap(_.traverse(_.frames))
    } yield {
      assertEquals(updated.state, H2Stream.StreamState.Open)
      assertEquals(updated.writeWindow, -5)
      assertEquals(outgoing, None)
    }
  }

  test("receiveWindowUpdate does not wrap an overflowing stream window") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      _ <- stream.state.update(_.copy(writeWindow = Int.MaxValue))
      _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 1))
      updated <- stream.state.get
      outgoing <- queue.take.flatMap(_.frames)
      reset = outgoing.collectFirst { case frame: H2Frame.RstStream => frame }
    } yield {
      assertEquals(updated.state, H2Stream.StreamState.Closed)
      assertEquals(updated.writeWindow, Int.MaxValue)
      assertEquals(reset.map(_.value.toInt), Some(H2Error.FlowControlError.value))
    }
  }

  test("receiveData counts padding against the stream flow-control window") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.state.update(_.copy(readWindow = 2))
      _ <- stream.receiveData(
        H2Frame.Data(1, ByteVector.empty, Some(ByteVector.fill(2)(0)), endStream = false)
      )
      updated <- stream.state.get
      outgoing <- queue.take.flatMap(_.frames)
      reset = outgoing.collectFirst { case frame: H2Frame.RstStream => frame }
    } yield {
      assertEquals(updated.state, H2Stream.StreamState.Closed)
      assertEquals(reset.map(_.value.toInt), Some(H2Error.FlowControlError.value))
    }
  }

  test("rstStream is a no-op after the stream is closed") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, queue) = sq
      _ <- stream.state.update(_.copy(state = H2Stream.StreamState.Closed))
      _ <- stream.rstStream(H2Error.StreamClosed)
      outgoing <- queue.tryTake.flatMap(_.traverse(_.frames))
    } yield assertEquals(outgoing, None)
  }

  test("sendData can end an empty stream after SETTINGS makes its window negative") {
    TestControl.executeEmbed {
      for {
        sq <- streamAndQueue(defaultSettings)
        (stream, queue) = sq
        _ <- stream.state.update(_.copy(writeWindow = -10))
        _ <- stream.sendData(ByteVector.empty, endStream = true).timeout(1.seconds)
        frames <- drainFrames(queue)
        updated <- stream.state.get
      } yield {
        assertEquals(frames, Vector(H2Frame.Data(1, ByteVector.empty, None, endStream = true)))
        assertEquals(updated.writeWindow, -10)
        assertEquals(updated.state, H2Stream.StreamState.HalfClosedLocal)
      }
    }
  }

  test("empty nonterminal DATA waits for credit when the stream window is negative") {
    TestControl.executeEmbed {
      for {
        sq <- streamAndQueue(defaultSettings)
        (stream, queue) = sq
        _ <- stream.state.update(_.copy(writeWindow = -10))
        sentBeforeUpdate <- stream.sendData(ByteVector.empty, endStream = false).background.use {
          completed =>
            for {
              _ <- IO.sleep(1.seconds)
              premature <- queue.tryTake.flatMap(_.traverse(_.frames))
              _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 11))
              _ <- completed.flatMap(_.embedNever)
            } yield premature
        }
        frames <- drainFrames(queue)
      } yield {
        assertEquals(sentBeforeUpdate, None)
        assertEquals(frames, Vector(H2Frame.Data(1, ByteVector.empty, None, endStream = false)))
      }
    }
  }

  List(2L, 3L).foreach { declaredLength =>
    test(s"final DATA checks content-length $declaredLength before closing the local half") {
      for {
        closed <- Ref[IO].of(0)
        sq <- streamAndQueue(defaultSettings, onClosed = closed.update(_ + 1))
        (stream, queue) = sq
        _ <- stream.state.update(
          _.copy(
            state = H2Stream.StreamState.HalfClosedLocal,
            contentLengthCheck = Some((declaredLength, 0L)),
          )
        )
        _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
        data = H2Frame.Data(1, ByteVector.fromValidHex("0001"), None, endStream = true)
        _ <- stream.receiveData(data)
        body <- stream.readBody.compile.toVector.attempt
        _ <- stream.receiveData(data)
        _ <- stream.rstStream(H2Error.ProtocolError)
        frames <- drainFrames(queue)
        state <- stream.state.get
        count <- closed.get
      } yield {
        val resets = frames.collect { case rst: H2Frame.RstStream => rst.value.toInt }
        if (declaredLength == 2L) {
          assertEquals(body, Right(Vector[Byte](0, 1)))
          assertEquals(resets, Vector.empty)
        } else {
          assert(body.isLeft, clue(body))
          assertEquals(resets, Vector(H2Error.ProtocolError.value))
        }
        assertEquals(state.state, H2Stream.StreamState.Closed)
        assertEquals(count, 1)
      }
    }
  }

  test("invalid terminal response HEADERS reset and complete waiters before closing") {
    TestControl.executeEmbed {
      for {
        closed <- Ref[IO].of(0)
        sq <- streamAndQueue(
          defaultSettings,
          H2Connection.ConnectionType.Client,
          closed.update(_ + 1),
        )
        (stream, queue) = sq
        _ <- stream.state.update(_.copy(state = H2Stream.StreamState.HalfClosedLocal))
        block <- stream.hpack.encodeHeaders(NonEmptyList.one(("x-not-status", "value", false)))
        _ <- stream.receiveHeaders(
          H2Frame.Headers(1, None, endStream = true, endHeaders = true, block, None),
          Nil,
        )
        response <- stream.getResponse.attempt.timeout(1.seconds)
        body <- stream.readBody.compile.toVector.attempt.timeout(1.seconds)
        _ <- stream.rstStream(H2Error.ProtocolError)
        frames <- drainFrames(queue)
        count <- closed.get
      } yield {
        assert(response.isLeft, clue(response))
        assert(body.isLeft, clue(body))
        assertEquals(
          frames.collect { case rst: H2Frame.RstStream => rst.value.toInt },
          Vector(H2Error.ProtocolError.value),
        )
        assertEquals(count, 1)
      }
    }
  }

  List(false, true).foreach { reset =>
    val action = if (reset) "reset" else "local END_STREAM"
    test(s"remote header decode cannot undo $action while it is suspended") {
      TestControl.executeEmbed {
        for {
          entered <- Deferred[IO, Unit]
          resume <- Deferred[IO, Unit]
          delegate <- Hpack.create[IO](1024)
          gated = new Hpack[IO] {
            def encodeHeaders(headers: NonEmptyList[(String, String, Boolean)]): IO[ByteVector] =
              delegate.encodeHeaders(headers)
            def encodeHeadersWith[A](headers: NonEmptyList[(String, String, Boolean)])(
                send: ByteVector => IO[A]
            ): IO[A] = delegate.encodeHeadersWith(headers)(send)
            def updateEncoderTableSize(size: Int): IO[Unit] = delegate.updateEncoderTableSize(size)
            def decodeHeaders(bytes: ByteVector): IO[List[(String, String)]] =
              entered.complete(()).void >> resume.get >> delegate.decodeHeaders(bytes)
            def discardHeaders(bytes: ByteVector): IO[Unit] =
              delegate.discardHeaders(bytes)
          }
          closed <- Ref[IO].of(0)
          sq <- streamAndQueue(
            defaultSettings,
            H2Connection.ConnectionType.Client,
            closed.update(_ + 1),
            Some(gated),
          )
          (stream, queue) = sq
          block <- delegate.encodeHeaders(NonEmptyList.one((":status", "200", false)))
          _ <- stream
            .receiveHeaders(
              H2Frame.Headers(1, None, endStream = true, endHeaders = true, block, None),
              Nil,
            )
            .background
            .use { completed =>
              entered.get >>
                (if (reset) stream.rstStream(H2Error.Cancel)
                 else stream.sendData(ByteVector.empty, endStream = true)) >>
                resume.complete(()) >> completed.flatMap(_.embedNever)
            }
          response <- stream.getResponse.attempt.timeout(1.seconds)
          body <- stream.readBody.compile.toVector.attempt.timeout(1.seconds)
          frames <- drainFrames(queue)
          state <- stream.state.get
          count <- closed.get
        } yield {
          assertEquals(state.state, H2Stream.StreamState.Closed)
          assertEquals(count, 1)
          val resets = frames.collect { case rst: H2Frame.RstStream => rst.value.toInt }
          if (reset) {
            assert(response.isLeft, clue(response))
            assert(body.isLeft, clue(body))
            assertEquals(resets, Vector(H2Error.Cancel.value))
          } else {
            assertEquals(response.map(_.status), Right(Status.Ok))
            assertEquals(body, Right(Vector.empty[Byte]))
            assertEquals(resets, Vector.empty)
          }
        }
      }
    }
  }

  test("reset releases DATA waiting on a full body buffer and preserves its failure") {
    TestControl.executeEmbed {
      for {
        closed <- Ref[IO].of(0)
        sq <- streamAndQueue(defaultSettings, onClosed = closed.update(_ + 1))
        (stream, queue) = sq
        _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
        buffer <- Channel.bounded[IO, Either[Throwable, ByteVector]](128)
        _ <- buffer.send(Right(ByteVector.empty)).replicateA_(128)
        _ <- stream.state.update(_.copy(readBuffer = buffer, readWindow = 1))
        _ <- stream
          .receiveData(H2Frame.Data(1, ByteVector.fromValidHex("01"), None, endStream = false))
          .background
          .use { completed =>
            // Let receiveData fill its stream window and block before resetting it.
            IO.sleep(1.seconds) >> stream.rstStream(H2Error.Cancel).timeout(1.seconds) >>
              completed.flatMap(_.embedNever).timeout(1.seconds)
          }
        _ <- buffer.closed.timeout(1.seconds)
        body <- stream.readBody.compile.toVector.attempt.timeout(1.seconds)
        frames <- drainFrames(queue)
        count <- closed.get
      } yield {
        assert(body.isLeft, clue(body))
        assertEquals(frames, Vector(H2Error.Cancel.toRst(1)))
        assertEquals(count, 1)
      }
    }
  }

  List(false, true).foreach { requestEnded =>
    test(s"NO_ERROR reset preserves a complete response with request ended $requestEnded") {
      TestControl.executeEmbed {
        for {
          closed <- Ref[IO].of(0)
          sq <- streamAndQueue(
            defaultSettings,
            H2Connection.ConnectionType.Client,
            closed.update(_ + 1),
          )
          (stream, queue) = sq
          _ <- stream.state.update(
            _.copy(state =
              if (requestEnded) H2Stream.StreamState.HalfClosedLocal else H2Stream.StreamState.Open
            )
          )
          block <- stream.hpack.encodeHeaders(
            NonEmptyList.of((":status", "200", false), ("content-length", "2", false))
          )
          _ <- stream.receiveHeaders(
            H2Frame.Headers(1, None, endStream = false, endHeaders = true, block, None),
            Nil,
          )
          _ <- stream.receiveData(
            H2Frame.Data(1, ByteVector.fromValidHex("0001"), None, endStream = true)
          )
          _ <- stream.receiveRstStream(H2Error.NoError.toRst(1))
          response <- stream.getResponse.timeout(1.seconds)
          body <- stream.readBody.compile.toVector.timeout(1.seconds)
          frames <- drainFrames(queue)
          count <- closed.get
        } yield {
          assertEquals(response.status, Status.Ok)
          assertEquals(body, Vector[Byte](0, 1))
          assertEquals(frames, Vector.empty)
          assertEquals(count, 1)
        }
      }
    }
  }

  private def drainFrames(queue: Queue[IO, H2Write[IO]]): IO[Vector[H2Frame]] =
    queue.tryTake.flatMap(_.traverse(_.frames)).flatMap {
      case Some(chunk) => drainFrames(queue).map(chunk.toVector ++ _)
      case None => IO.pure(Vector.empty)
    }

  List(
    ("headers", "headers"),
    ("headers", "trailers"),
    ("trailers", "headers"),
    ("headers", "push promise"),
    ("push promise", "headers"),
  ).foreach { case (firstBlock, secondBlock) =>
    test(s"concurrent $firstBlock then $secondBlock follows the connection's HPACK encoding order") {
      TestControl.executeEmbed {
        val headers = NonEmptyList.one(("x-dynamic", "value", false))
        def send(stream: H2Stream[IO], block: String): IO[Unit] = block match {
          case "push promise" =>
            stream.state.update(_.copy(state = H2Stream.StreamState.Idle)) >>
              stream.sendPushPromise(1, headers)
          case "trailers" =>
            stream.sendTrailerHeaders(
              Response[IO]().withTrailerHeaders(IO.pure(Headers("x-dynamic" -> "value")))
            )
          case _ => stream.sendHeaders(headers, endStream = false)
        }
        for {
          delegate <- Hpack.create[IO](1024)
          decoder <- Hpack.create[IO](1024)
          outgoing <- Queue.unbounded[IO, H2Write[IO]]
          firstPair <- streamAndQueue(
            defaultSettings,
            hpackOverride = Some(delegate),
            id = if (firstBlock == "push promise") 2 else 1,
            outgoingOverride = Some(outgoing),
          )
          secondPair <- streamAndQueue(
            defaultSettings,
            hpackOverride = Some(delegate),
            id = if (secondBlock == "push promise") 4 else 3,
            outgoingOverride = Some(outgoing),
          )
          (first, _) = firstPair
          (second, _) = secondPair
          chunks <- send(first, firstBlock).background.use { firstDone =>
            IO.sleep(1.millis).untilM_(outgoing.size.map(_ == 1)) >>
              send(second, secondBlock).background.use { secondDone =>
                outgoing.take.flatMap(_.frames).replicateA(2).flatTap { _ =>
                  firstDone.flatMap(_.embedNever) >> secondDone.flatMap(_.embedNever)
                }
              }
          }
          frames = chunks.flatMap(_.toList)
          blocks = frames.collect {
            case frame: H2Frame.Headers => frame.headerBlock
            case frame: H2Frame.PushPromise => frame.headerBlock
          }
          decoded <- blocks.traverse(decoder.decodeHeaders)
        } yield {
          assertEquals(
            frames.headOption.collect {
              case frame: H2Frame.Headers => frame.identifier
              case frame: H2Frame.PushPromise => frame.identifier
            },
            Some(1),
          )
          assertEquals(blocks.size, 2)
          assertEquals(decoded, List.fill(2)(headers.toList.map(h => (h._1, h._2))))
        }
      }
    }
  }

  private def responseBodyOwnership(cancelAtHandoff: Boolean): IO[Unit] =
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, _) = sq
      effects <- Ref[IO].of(0)
      releases <- Ref[IO].of(List.empty[Int])
      firstScope = Stream
        .eval(effects.update(_ + 1))
        .as(1.toByte)
        .onFinalize(releases.update(1 :: _))
      body = if (cancelAtHandoff) firstScope else firstScope.onFinalize(releases.update(2 :: _))
      response = Response[IO](Status.Ok).withBodyStream(body)
      result <- H2Server
        .responseResource(IO.pure(response))
        .use { case (resp, beforeBody) =>
          stream.sendMessageBody(resp, beforeBody >> IO.canceled.whenA(cancelAtHandoff))
        }
        .start
        .flatMap(_.join)
      evaluated <- effects.get
      finalized <- releases.get
      _ = assertEquals(evaluated, if (cancelAtHandoff) 0 else 1)
      _ = assertEquals(finalized, if (cancelAtHandoff) List(1) else List(2, 1))
      _ <- result match {
        case cats.effect.Outcome.Canceled() => IO(assert(cancelAtHandoff))
        case cats.effect.Outcome.Succeeded(done) => done >> IO(assert(!cancelAtHandoff))
        case cats.effect.Outcome.Errored(error) => IO.raiseError(error)
      }
    } yield ()

  test("cancellation at response body ownership handoff finalizes the leading scope exactly once") {
    responseBodyOwnership(cancelAtHandoff = true)
  }

  test("response body completion releases ownership without repeating finalizers") {
    responseBodyOwnership(cancelAtHandoff = false)
  }

  test("a mapped response body waiting for data remains cancelable after ownership handoff") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, _) = sq
      waiting <- Deferred[IO, Unit]
      releases <- Ref[IO].of(List.empty[Int])
      body = Stream
        .eval(waiting.complete(()).void >> IO.never[Byte])
        .map(identity)
        .onFinalize(releases.update(1 :: _))
        .onFinalize(releases.update(2 :: _))
      response = Response[IO](Status.Ok).withBodyStream(body)
      fiber <- H2Server
        .responseResource(IO.pure(response))
        .use { case (resp, beforeBody) => stream.sendMessageBody(resp, beforeBody) }
        .start
      _ <- waiting.get
      // Joining separately keeps this regression bounded if cancellation cannot finish.
      _ <- fiber.cancel.start
      result <- fiber.join.timeout(2.seconds)
      finalized <- releases.get
      _ = assertEquals(finalized, List(2, 1))
      _ = assert(result.isCanceled)
    } yield ()
  }

  private def receiveFields(
      stream: H2Stream[IO],
      fields: List[(String, String)],
      end: Boolean,
  ): IO[Unit] =
    (if (fields.isEmpty) IO.pure(ByteVector.empty)
     else
       stream.hpack.encodeHeaders(NonEmptyList.fromListUnsafe(fields.map { case (n, v) =>
         (n, v, false)
       })))
      .flatMap(bytes =>
        stream.receiveHeaders(H2Frame.Headers(1, None, end, true, bytes, None), Nil)
      )

  test("informational responses precede the final response") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- receiveFields(stream, List(":status" -> "103"), false)
      pending <- stream.state.get.flatMap(_.response.tryGet)
      _ <- receiveFields(stream, List(":status" -> "200"), true)
      response <- stream.getResponse
      frames <- drainFrames(queue)
    } yield {
      assertEquals(pending, None)
      assertEquals(response.status, Status.Ok)
      assertEquals(frames, Vector.empty)
    }
  }

  test("informational response with END_STREAM is a protocol error") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- receiveFields(stream, List(":status" -> "103"), true)
      frames <- drainFrames(queue)
    } yield assertEquals(frames, Vector(H2Error.ProtocolError.toRst(1)))
  }

  List(List(":status" -> "200"), List("x" -> "bad\r\nvalue")).foreach { fields =>
    test(s"invalid response trailers are rejected: $fields") {
      for {
        pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
        (stream, queue) = pair
        _ <- receiveFields(stream, List(":status" -> "200"), false)
        _ <- receiveFields(stream, fields, true)
        frames <- drainFrames(queue)
      } yield assertEquals(frames, Vector(H2Error.ProtocolError.toRst(1)))
    }
  }

  test("empty trailing HEADERS complete the body") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- receiveFields(stream, List(":status" -> "200"), false)
      _ <- receiveFields(stream, Nil, true)
      body <- stream.readBody.compile.toVector
      frames <- drainFrames(queue)
    } yield {
      assertEquals(body, Vector.empty)
      assertEquals(frames, Vector.empty)
    }
  }

  List(false, true).foreach { trailers =>
    test(s"content-length is checked when HEADERS ends the message, trailers=$trailers") {
      for {
        pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
        (stream, queue) = pair
        _ <- receiveFields(stream, List(":status" -> "200", "content-length" -> "1"), !trailers)
        _ <- if (trailers) receiveFields(stream, Nil, true) else IO.unit
        frames <- drainFrames(queue)
      } yield assertEquals(frames, Vector(H2Error.ProtocolError.toRst(1)))
    }
  }

  test("DATA cannot precede final response headers") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- receiveFields(stream, List(":status" -> "100"), false)
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector(1), None, false))
      frames <- drainFrames(queue)
    } yield assertEquals(frames, Vector(H2Error.ProtocolError.toRst(1)))
  }

  test("HEAD response content-length describes the representation, not a body") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- stream.state.get.flatMap(
        _.request.complete(Right(Request[fs2.Pure](method = org.http4s.Method.HEAD)))
      )
      _ <- receiveFields(stream, List(":status" -> "200", "content-length" -> "123"), true)
      response <- stream.getResponse
      frames <- drainFrames(queue)
    } yield {
      assertEquals(response.contentLength, Some(123L))
      assertEquals(frames, Vector.empty)
    }
  }

  test("large headers are split into adjacent frames within the peer limit") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, queue) = pair
      fields = NonEmptyList.one(("x-large", "~" * 40000, false))
      _ <- stream.sendHeaders(fields, endStream = true)
      frames <- drainFrames(queue)
      bytes = frames.foldLeft(ByteVector.empty) {
        case (acc, h: H2Frame.Headers) => acc ++ h.headerBlock
        case (acc, c: H2Frame.Continuation) => acc ++ c.headerBlockFragment
        case (acc, _) => acc
      }
      decoder <- Hpack.create[IO](100000)
      decoded <- decoder.decodeHeaders(bytes)
    } yield {
      assert(frames.size > 1)
      assert(frames.forall(_.toRaw.length <= 16384))
      assert(frames.head.asInstanceOf[H2Frame.Headers].endStream)
      assert(!frames.head.asInstanceOf[H2Frame.Headers].endHeaders)
      assert(frames.last.asInstanceOf[H2Frame.Continuation].endHeaders)
      assertEquals(decoded, fields.toList.map(h => (h._1, h._2)))
    }
  }

  test("an empty trailer effect still sends END_STREAM") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, queue) = pair
      message = Response[IO]()
        .withAttribute(org.http4s.Message.Keys.TrailerHeaders[IO], IO.pure(Headers.empty))
      _ <- stream.sendMessageBody(message) >> stream.sendTrailerHeaders(message)
      frames <- drainFrames(queue)
    } yield assertEquals(frames, Vector(H2Frame.Data(1, ByteVector.empty, None, true)))
  }

  test("stream receive credit is restored only when the application consumes data") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, queue) = pair
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(40000)(0), None, false))
      before <- drainFrames(queue)
      window <- stream.state.get.map(_.readWindow)
      _ <- stream.readBody.take(40000).compile.drain
      _ <- stream.sendReadWindowUpdate
      update <- queue.take.flatMap(_.frames)
    } yield {
      assertEquals(before, Vector.empty)
      assertEquals(window, 25535)
      assertEquals(update.toVector, Vector(H2Frame.WindowUpdate(1, 40000)))
    }
  }

  test("stream credit is reserved before a blocked DATA queue offer") {
    TestControl.executeEmbed {
      for {
        outgoing <- Queue.bounded[IO, H2Write[IO]](1)
        _ <- outgoing.offer(H2Write.one(H2Frame.Ping.default))
        pair <- streamAndQueue(defaultSettings, outgoingOverride = Some(outgoing))
        (stream, _) = pair
        _ <- stream.state.update(_.copy(writeWindow = Int.MaxValue))
        sending <- stream.sendData(ByteVector(1), endStream = false).start
        _ <- IO.sleep(1.seconds)
        _ <- stream.receiveWindowUpdate(H2Frame.WindowUpdate(1, 1))
        reserved <- stream.state.get
        _ <- outgoing.take.flatMap(_.frames)
        _ <- sending.joinWithNever
        frames <- drainFrames(outgoing)
      } yield {
        assertEquals(reserved.writeWindow, Int.MaxValue)
        assertEquals(reserved.state, H2Stream.StreamState.Open)
        assertEquals(frames, Vector(H2Frame.Data(1, ByteVector(1), None, false)))
      }
    }
  }

  private def emptyData(endStream: Boolean = false): H2Frame.Data =
    H2Frame.Data(1, ByteVector.empty, None, endStream)

  private def rstCodes(outgoing: Queue[IO, H2Write[IO]]): IO[List[Int]] =
    drainFrames(outgoing).map(_.collect { case H2Frame.RstStream(_, code) => code.toInt }.toList)

  test("onClosed runs and the reset is sent when cleanup fails during close") {
    for {
      closed <- Ref[IO].of(0)
      failure = new RuntimeException("credit failed")
      pair <- streamAndQueue(
        defaultSettings,
        creditConnection = _ => IO.raiseError(failure),
        onClosed = closed.update(_ + 1),
      )
      (stream, outgoing) = pair
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(10)(0), None, false))
      result <- stream.rstStream(H2Error.Cancel).attempt
      _ <- stream.awaitCancellation
      _ <- stream.rstStream(H2Error.Cancel)
      count <- closed.get
      codes <- rstCodes(outgoing)
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(count, 1)
      assertEquals(codes, List(H2Error.Cancel.value))
    }
  }

  test("finish does not reset a stream the peer has already closed") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, outgoing) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(emptyData(endStream = true))
      _ <- stream.sendData(ByteVector.empty, endStream = true)
      _ <- stream.finish(H2Error.NoError)
      st <- stream.state.get.map(_.state)
      codes <- rstCodes(outgoing)
    } yield {
      assertEquals(st, H2Stream.StreamState.Closed)
      assertEquals(codes, Nil)
    }
  }

  List[(String, H2Stream[IO] => IO[Unit])](
    "RST_STREAM" -> (_.receiveRstStream(H2Error.Cancel.toRst(1))),
    "GOAWAY" -> (_.receiveGoAway(H2Error.NoError.toGoAway(1))),
    "local reset" -> (_.rstStream(H2Error.Cancel)),
  ).foreach { case (name, cancel) =>
    test(s"$name preserves completed bodies and releases aborted bodies exactly once") {
      List(false, true).traverse_ { completed =>
        for {
          credited <- Ref[IO].of(0)
          sq <- streamAndQueue(defaultSettings, creditConnection = n => credited.update(_ + n))
          (stream, _) = sq
          _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
          _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(10)(0), None, completed))
          _ <- cancel(stream).replicateA_(2)
          before <- credited.get
          _ <- stream.state.get
            .flatMap(_.readBuffer.stream.compile.count)
            .assertEquals(0L)
            .unlessA(completed)
          body <- stream.readBody.compile.toVector.attempt
          _ <- stream.finish(H2Error.Cancel)
          after <- credited.get
        } yield {
          assertEquals(before, if (completed) 0 else 10)
          if (completed) assertEquals(body, Right(Vector.fill[Byte](10)(0)))
          else assert(body.left.exists(_.isInstanceOf[CancellationException]), clue(body))
          assertEquals(after, 10)
        }
      }
    }

    test(s"$name lets an active reader release its buffered bytes without blocking the reset") {
      TestControl.executeEmbed {
        for {
          credited <- Ref[IO].of(0)
          creditStarted <- Deferred[IO, Unit]
          resumeCredit <- Deferred[IO, Unit]
          sq <- streamAndQueue(
            defaultSettings,
            creditConnection = n =>
              creditStarted.complete(()).flatMap { first =>
                resumeCredit.get.whenA(first) >> credited.update(_ + n)
              },
          )
          (stream, _) = sq
          _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
          _ <- stream
            .receiveData(H2Frame.Data(1, ByteVector.fill(10)(0), None, false))
            .replicateA_(2)
          _ <- stream.readBody.compile.drain.attempt.background.use { reader =>
            (for {
              _ <- creditStarted.get
              _ <- cancel(stream).replicateA_(2).timeout(2.seconds)
              _ <- resumeCredit.complete(())
              result <- reader.flatMap(_.embedNever).timeout(2.seconds)
              _ = assert(result.left.exists(_.isInstanceOf[CancellationException]), clue(result))
              buffered <- stream.state.get.flatMap(_.readBuffer.stream.compile.count)
              after <- credited.get
            } yield {
              assertEquals(buffered, 0L)
              assertEquals(after, 20)
            }).guarantee(resumeCredit.complete(()).void)
          }
        } yield ()
      }
    }
  }

  test("END_STREAM releases the stream credit sender and preserves the body") {
    TestControl.executeEmbed {
      for {
        sq <- streamAndQueue(
          defaultSettings,
          outgoingQueue = Queue.bounded[IO, H2Write[IO]](1),
        )
        (stream, outgoing) = sq
        _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
        _ <- outgoing.offer(H2Write.one(H2Frame.Ping.ack))
        _ <- stream
          .receiveData(H2Frame.Data(1, ByteVector.fill(16384)(0), None, false))
          .replicateA_(2)
        count <- stream.readBody.compile.count.background.use { reader =>
          IO.sleep(1.second) >>
            stream.sendReadWindowUpdate.background.use { sender =>
              IO.sleep(1.second) >>
                stream.receiveData(emptyData(endStream = true)) >>
                sender.flatMap(_.embedNever).timeout(2.seconds) >>
                reader.flatMap(_.embedNever).timeout(2.seconds)
            }
        }
      } yield assertEquals(count, 32768L)
    }
  }

  test("a content-length mismatch on the final data frame still resets the stream") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, outgoing) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.state.update(
        _.copy(state = H2Stream.StreamState.HalfClosedLocal, contentLengthCheck = Some((10L, 0L)))
      )
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(5)(1), None, endStream = true))
      codes <- rstCodes(outgoing)
      read <- stream.readBody.compile.drain.attempt
    } yield {
      assertEquals(codes, List(H2Error.ProtocolError.value))
      assert(read.left.exists(_.isInstanceOf[CancellationException]), clue(read))
    }
  }

  test("sendTrailerHeaders with an empty trailer set still ends the stream") {
    val resp = Response[IO](Status.Ok, HttpVersion.`HTTP/2`)
      .withAttribute(org.http4s.Message.Keys.TrailerHeaders[IO], IO.pure(Headers.empty))
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, outgoing) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.sendMessageBody(resp)
      _ <- stream.sendTrailerHeaders(resp)
      frames <- drainFrames(outgoing)
      st <- stream.state.get.map(_.state)
    } yield {
      assert(
        frames.exists { case H2Frame.Data(1, _, _, true) => true; case _ => false },
        clue(frames),
      )
      assertEquals(st, H2Stream.StreamState.HalfClosedLocal)
    }
  }

  test("data exceeding the stream window is a flow control error") {
    val window: Int = defaultSettings.initialWindowSize.windowSize
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, outgoing) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(window.toLong)(0), None, false))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(1)(0), None, false))
      codes <- rstCodes(outgoing)
    } yield assertEquals(codes, List(H2Error.FlowControlError.value))
  }

  test("stream window is granted on consumption, not on receipt") {
    val window: Int = defaultSettings.initialWindowSize.windowSize
    val size = window / 2 + 1
    for {
      credited <- Ref[IO].of(0)
      sq <- streamAndQueue(defaultSettings, creditConnection = n => credited.update(_ + n))
      (stream, outgoing) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(size.toLong)(0), None, false))
      onReceipt <- outgoing.tryTakeN(None)
      _ <- stream.readBody.take(size.toLong).compile.drain
      _ <- stream.sendReadWindowUpdate
      onConsume <- drainFrames(outgoing)
      toConnection <- credited.get
    } yield {
      assertEquals(onReceipt, Nil)
      assertEquals(onConsume, Vector(H2Frame.WindowUpdate(1, size)))
      assertEquals(toConnection, size)
    }
  }

  test("padding counts against the window and is returned to the connection") {
    for {
      credited <- Ref[IO].of(0)
      sq <- streamAndQueue(defaultSettings, creditConnection = n => credited.update(_ + n))
      (stream, _) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(
        H2Frame.Data(1, ByteVector.fill(5)(0), Some(ByteVector.fill(10)(0)), false)
      )
      st <- stream.state.get
      toConnection <- credited.get
    } yield {
      assertEquals(defaultSettings.initialWindowSize.windowSize - st.readWindow, 16)
      assertEquals(st.unreadBytes, 5)
      assertEquals(toConnection, 11)
    }
  }

  test("empty data frames are not buffered") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, _) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(emptyData()).replicateA_(1000)
      _ <- stream.receiveData(emptyData(endStream = true))
      st <- stream.state.get
      buffered <- st.readBuffer.stream.compile.count
    } yield {
      assertEquals(st.unreadBytes, 0)
      assertEquals(buffered, 0L)
    }
  }

  test("unread bytes are returned to the connection when the stream is finished") {
    for {
      credited <- Ref[IO].of(0)
      sq <- streamAndQueue(defaultSettings, creditConnection = n => credited.update(_ + n))
      (stream, _) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(1000)(0), None, false))
      _ <- stream.finish(H2Error.NoError)
      toConnection <- credited.get
    } yield assertEquals(toConnection, 1000)
  }

  test("finish interrupts a reader still on the body") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, _) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector.fill(10)(0), None, false))
      reader <- stream.readBody.compile.drain.start
      _ <- IO.sleep(100.millis)
      _ <- stream.finish(H2Error.NoError).timeout(5.seconds)
      outcome <- reader.join.timeout(5.seconds)
    } yield outcome match {
      case Outcome.Errored(_: CancellationException) => ()
      case other => fail(s"expected the reader to end with the reset, got $other")
    }
  }

  test("padding-only DATA must replenish the stream window") {
    for {
      sq <- streamAndQueue(defaultSettings)
      (stream, outgoing) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream.readBody.compile.drain.background.use { _ =>
        stream
          .receiveData(
            H2Frame.Data(1, ByteVector.empty, Some(ByteVector.fill(127)(0)), false)
          )
          .replicateA_(511) >>
          stream.receiveData(
            H2Frame.Data(1, ByteVector.empty, Some(ByteVector.fill(126)(0)), false)
          ) >> stream.sendReadWindowUpdate
      }
      frames <- drainFrames(outgoing)
      state <- stream.state.get
    } yield {
      assertEquals(state.unreadBytes, 0)
      assert(
        frames.exists { case H2Frame.WindowUpdate(1, n) => n > 0; case _ => false },
        s"Padding exhausted the stream window (${state.readWindow}) without a WINDOW_UPDATE",
      )
    }
  }

  test("finish must credit final DATA arriving during discardUnread") {
    for {
      credited <- Ref[IO].of(0)
      creditStarted <- Deferred[IO, Unit]
      resumeCredit <- Deferred[IO, Unit]
      sq <- streamAndQueue(
        defaultSettings,
        creditConnection = n =>
          credited.update(_ + n) >> creditStarted.complete(()).flatMap { first =>
            if (first) resumeCredit.get else IO.unit
          },
      )
      (stream, _) = sq
      _ <- stream.state.get.flatMap(_.request.complete(Right(Request[fs2.Pure]())))
      _ <- stream
        .receiveData(H2Frame.Data(1, ByteVector.fill(16384)(0), None, false))
        .replicateA_(2)
      _ <- stream.sendData(ByteVector.empty, endStream = true)
      _ <- stream.finish(H2Error.NoError).background.use { done =>
        (creditStarted.get.timeout(2.seconds) >>
          stream.receiveData(H2Frame.Data(1, ByteVector.fill(100)(0), None, true)) >>
          resumeCredit.complete(()) >> done.flatMap(_.embedNever))
          .guarantee(resumeCredit.complete(()).void)
      }
      total <- credited.get
      state <- stream.state.get
    } yield {
      assertEquals(state.state, H2Stream.StreamState.Closed)
      assertEquals(total, 32868)
      assertEquals(state.unreadBytes, 0)
    }
  }

  List(false, true).foreach { request =>
    List(0L, 2L, 4L).foreach { length =>
      test(
        s"outgoing body length mismatch resets without END_STREAM: request=$request length=$length"
      ) {
        for {
          pair <- streamAndQueue(
            defaultSettings,
            if (request) H2Connection.ConnectionType.Client else H2Connection.ConnectionType.Server,
          )
          (stream, queue) = pair
          body = Stream.emits(Vector[Byte](1, 2, 3)).covary[IO]
          message =
            if (request)
              Request[IO]().withBodyStream(body).putHeaders("Content-Length" -> length.toString)
            else Response[IO]().withBodyStream(body).putHeaders("Content-Length" -> length.toString)
          result <- stream.sendMessageBody(message).attempt
          frames <- drainFrames(queue)
          state <- stream.state.get
        } yield {
          assert(result.left.exists(_.isInstanceOf[org.http4s.InvalidBodyException]), clue(result))
          assertEquals(
            frames.collect { case reset: H2Frame.RstStream => reset },
            Vector(H2Error.InternalError.toRst(1)),
          )
          assert(!frames.exists { case data: H2Frame.Data => data.endStream; case _ => false })
          assertEquals(state.state, H2Stream.StreamState.Closed)
        }
      }
    }
  }

  test("outgoing body length accepts exact chunked content and finalizes on a mismatch") {
    List(3L, 4L).traverse_ { length =>
      for {
        released <- Ref[IO].of(false)
        pair <- streamAndQueue(defaultSettings)
        (stream, queue) = pair
        message = Response[IO]()
          .withBodyStream(
            (Stream.emit(1.toByte) ++ Stream.emits(Vector[Byte](2, 3)))
              .covary[IO]
              .onFinalize(released.set(true))
          )
          .putHeaders("Content-Length" -> length.toString)
        result <- stream.sendMessageBody(message).attempt
        frames <- drainFrames(queue)
        finalized <- released.get
      } yield {
        assert(finalized)
        assertEquals(result.isRight, length == 3L)
        val data = frames.collect { case data: H2Frame.Data => data }
        assertEquals(data.foldLeft(ByteVector.empty)(_ ++ _.data), ByteVector(1, 2, 3))
        assertEquals(data.exists(_.endStream), length == 3L)
      }
    }
  }

  List("200", "204").foreach { status =>
    test(s"CONNECT $status accepts tunnel DATA regardless of Content-Length and rejects trailers") {
      for {
        pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
        (stream, queue) = pair
        _ <- stream.state.get.flatMap(
          _.request.complete(Right(Request[fs2.Pure](method = org.http4s.Method.CONNECT)))
        )
        _ <- receiveFields(stream, List(":status" -> status, "content-length" -> "0"), false)
        _ <- stream.receiveData(H2Frame.Data(1, ByteVector(1), None, false))
        before <- drainFrames(queue)
        _ <- receiveFields(stream, List("x-trailer" -> "value"), true)
        frames <- drainFrames(queue)
        body <- stream.readBody.compile.drain.attempt
      } yield {
        assertEquals(before, Vector.empty)
        assertEquals(frames, Vector(H2Error.ProtocolError.toRst(1)))
        assert(body.isLeft)
      }
    }
  }

  test("a server rejects request trailers once CONNECT establishes a tunnel") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, queue) = pair
      _ <- receiveFields(
        stream,
        List(":method" -> "CONNECT", ":authority" -> "localhost:443", "content-length" -> "0"),
        false,
      )
      _ <- stream.sendHeaders(NonEmptyList.one((":status", "200", false)), false)
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector(1), None, false))
      _ <- receiveFields(stream, List("x-trailer" -> "value"), true)
      frames <- drainFrames(queue)
    } yield assertEquals(
      frames.collect { case reset: H2Frame.RstStream => reset },
      Vector(H2Error.ProtocolError.toRst(1)),
    )
  }

  test("an unsuccessful CONNECT response retains HTTP body and trailer framing") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- stream.state.get.flatMap(
        _.request.complete(Right(Request[fs2.Pure](method = org.http4s.Method.CONNECT)))
      )
      _ <- receiveFields(stream, List(":status" -> "400", "content-length" -> "1"), false)
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector(1), None, false))
      _ <- receiveFields(stream, List("x-trailer" -> "value"), true)
      body <- stream.readBody.compile.toVector
      frames <- drainFrames(queue)
    } yield {
      assertEquals(body, Vector[Byte](1))
      assertEquals(frames, Vector.empty)
    }
  }

  test("outgoing CONNECT DATA is not bounded by request Content-Length") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      request = Request[IO](method = org.http4s.Method.CONNECT)
        .withBodyStream(Stream.emit(1.toByte))
        .putHeaders("Content-Length" -> "0")
      _ <- stream.sendMessageBody(request)
      frames <- drainFrames(queue)
    } yield {
      val data = frames.collect { case data: H2Frame.Data => data }
      assertEquals(data.foldLeft(ByteVector.empty)(_ ++ _.data), ByteVector(1))
      assert(data.exists(_.endStream))
    }
  }

  test("outgoing tunnel trailers are rejected before encoding") {
    for {
      pair <- streamAndQueue(defaultSettings)
      (stream, queue) = pair
      _ <- stream.state.get.flatMap(
        _.request.complete(Right(Request[fs2.Pure](method = org.http4s.Method.CONNECT)))
      )
      _ <- stream.sendHeaders(NonEmptyList.one((":status", "200", false)), false)
      result <- stream
        .sendTrailerHeaders(
          Response[IO]().withAttribute(
            org.http4s.Message.Keys.TrailerHeaders[IO],
            IO.pure(Headers("x-trailer" -> "value")),
          )
        )
        .attempt
      frames <- drainFrames(queue)
    } yield {
      assert(result.isLeft)
      assertEquals(frames.collect { case _: H2Frame.Headers => () }, Vector(()))
      assertEquals(
        frames.collect { case reset: H2Frame.RstStream => reset },
        Vector(H2Error.InternalError.toRst(1)),
      )
    }
  }

  test("205 responses cannot contain DATA") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      _ <- receiveFields(stream, List(":status" -> "205"), false)
      _ <- stream.receiveData(H2Frame.Data(1, ByteVector(1), None, true))
      frames <- drainFrames(queue)
    } yield assertEquals(frames, Vector(H2Error.ProtocolError.toRst(1)))
  }

  test("a failed outgoing trailer effect resets the stream and releases the response waiter") {
    for {
      pair <- streamAndQueue(defaultSettings, H2Connection.ConnectionType.Client)
      (stream, queue) = pair
      failure = new RuntimeException("trailer effect failed")
      request = Request[IO]()
        .withAttribute(org.http4s.Message.Keys.TrailerHeaders[IO], IO.raiseError[Headers](failure))
      result <- stream.sendTrailerHeaders(request).attempt
      response <- stream.getResponse.attempt.timeout(1.second)
      frames <- drainFrames(queue)
    } yield {
      assertEquals(result, Left(failure))
      assert(response.isLeft)
      assertEquals(frames, Vector(H2Error.InternalError.toRst(1)))
    }
  }

}
