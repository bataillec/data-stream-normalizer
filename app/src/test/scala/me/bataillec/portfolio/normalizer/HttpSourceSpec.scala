package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.*
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import zio.*

import scala.util.chaining.*

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

/** The HTTP source without Kafka: the writer is a stand-in that the test can hold back. */
class HttpSourceSpec extends AnyFunSuite with BeforeAndAfterAll:
  private val cust   = "0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10"
  private val good   = (n: Int) =>
    s"""{"customer_id":"$cust","feature_key":"STORAGE_GB","amount":$n,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"h-$n"}"""
  private val client = HttpClient.newHttpClient()

  private def config(capacity: Int) = AppConfig(
    "unused",
    "unused",
    "in",
    "out",
    "dlq",
    2,
    10,
    20.millis,
    List("API_CALLS_MONTHLY", "STORAGE_GB"),
    65536,
    PostgresConfig("unused", 0, "unused", "unused", "unused", 1),
    DedupConfig(10.minutes, 1000, 0.01, 3.days, 1.hour),
    CsvConfig(enabled = false, "unused", 1.second),
    HttpConfig(enabled = true, 0, capacity, 2.seconds, 4096)
  )

  private def run[A](z: Task[A]): A = Unsafe.unsafe(implicit u => Runtime.default.unsafe.run(z).getOrThrowFiberFailure())

  private final case class Reply(status: Int, retryAfter: Option[String], body: String)

  private def post(port: Int, body: String, headers: (String, String)*): Reply =
    val b = HttpRequest.newBuilder(URI.create(s"http://localhost:$port/ingest")).POST(HttpRequest.BodyPublishers.ofString(body))
    headers.foreach((k, v) => b.header(k, v))
    val r = client.send(b.build, HttpResponse.BodyHandlers.ofString)
    Reply(r.statusCode, Option(r.headers.firstValue("Retry-After").orElse(null)), r.body)

  /** Starts the server with a writer that waits for `latch`, and records what it was given. */
  private def withServer(capacity: Int)(test: (Int, Promise[Nothing, Unit], Ref[List[Routed[Unit]]]) => Unit): Unit =
    val (latch, written, port, fiber) = run(
      for
        latch   <- Promise.make[Nothing, Unit]
        written <- Ref.make(List.empty[Routed[Unit]])
        port    <- Promise.make[Nothing, Int]
        write    = (batch: Chunk[Routed[Unit]]) => latch.await *> written.update(_ ++ batch).as(batch.map(_ => ()))
        fiber   <- HttpSource.serve(config(capacity), write, port.succeed(_).unit).forkDaemon
        p       <- port.await
      yield (latch, written, p, fiber)
    )
    try test(port, latch, written)
    finally run(fiber.interrupt.unit)

  /** Evaluates `cond` once per attempt (it may have side effects, like a POST) until it holds or 10 s have passed. */
  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = java.lang.System.nanoTime + 10_000_000_000L
    var ok       = cond
    while !ok && java.lang.System.nanoTime < deadline do
      Thread.sleep(50)
      ok = cond
    assert(ok, what)

  test("202 while there is room, 503 with Retry-After when the queue is full, accepted again once records are written"):
    withServer(3): (port, latch, written) =>
      (1 to 3).foreach(n => assert(post(port, good(n)).status == 202))
      val full = post(port, good(4))
      assert(full.status == 503 && full.retryAfter == Some("2"), full)
      latch.succeed(()).pipe(run)
      eventually("the queue drains")(post(port, good(5)).status == 202)
      eventually("every accepted record is written")(run(written.get).size == 4)
      assert(run(written.get).collect { case Routed(Outcome.Valid(_, e, _), _, _) => e.source }.forall(_ == Source.Http))

  test("a request that does not fit is refused as a whole: nothing of it is queued"):
    withServer(3): (port, latch, written) =>
      assert(post(port, s"[${good(1)},${good(2)}]").status == 202)
      assert(post(port, s"[${good(3)},${good(4)}]").status == 503) // one slot left, two needed
      assert(post(port, good(5)).status == 202)                    // the one slot is still free
      latch.succeed(()).pipe(run)
      eventually("three records are written")(run(written.get).size == 3)
      Thread.sleep(300)
      assert(run(written.get).size == 3)

  test("a body that is not JSON is a 400; a bad record is accepted and becomes a dead letter keyed by X-Source-Id; traceparent is propagated"):
    withServer(10): (port, latch, written) =>
      latch.succeed(()).pipe(run)
      assert(post(port, "{oops").status == 400)
      assert(post(port, "").status == 400)
      assert(post(port, """{"nope":1}""", "X-Source-Id" -> "feed-9").status == 202)
      assert(post(port, good(1), "traceparent" -> "00-abc-def-01").status == 202)
      eventually("both are written")(run(written.get).size == 2)
      run(written.get).map(_.outcome) match
        case List(Outcome.Dead(key, letter), Outcome.Valid(_, _, trace)) =>
          assert(key == "feed-9" && letter.error.code == "MISSING_FIELD" && letter.raw.payload == """{"nope":1}""")
          assert(trace == Some("00-abc-def-01"))
        case other                                                       => fail(other.toString)

  test("an empty array is accepted and queues nothing"):
    withServer(1): (port, latch, written) =>
      latch.succeed(()).pipe(run)
      assert(post(port, "[]").body == """{"accepted":0}""")
      Thread.sleep(200)
      assert(run(written.get).isEmpty)
