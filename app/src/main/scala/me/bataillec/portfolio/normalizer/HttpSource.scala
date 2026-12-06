package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.*
import zio.*
import zio.http.*
import zio.stream.*

import java.util.concurrent.atomic.AtomicLong

/** Counts the records that were accepted but are not yet written to Kafka. Reserving is all or nothing, so a request is never half accepted. */
final class IngestGate private (capacity: Int, used: Ref[Int]):
  def tryReserve(n: Int): UIO[Boolean] = used.modify(u => if u + n <= capacity then (true, u + n) else (false, u))
  def release(n: Int): UIO[Unit]       = used.update(_ - n)

object IngestGate:
  def make(capacity: Int): UIO[IngestGate] = Ref.make(0).map(new IngestGate(capacity, _))

/** The HTTP source: `POST /ingest` takes one JSON object or an array of them.
  *
  *   - `202` once the records are queued (they are written to Kafka afterwards, so this is not a delivery guarantee: retry on a timeout, the ids are stable)
  *   - `503` with `Retry-After` when the request does not fit in the queue (`http.queue-capacity` records not yet written, including those in flight)
  *   - `400` when the body is not JSON, `413` when it exceeds `http.max-body-bytes`
  *
  * Optional headers: `traceparent` is propagated to the events, `X-Source-Id` becomes the dead-letter key (default `http`).
  */
object HttpSource:
  type Write = Chunk[Routed[Unit]] => Task[Chunk[Unit]]

  private val DedupKey = "http"

  private def json(status: Status, body: String, extra: Headers = Headers.empty): Response =
    Response(status, Headers(Header.Custom("Content-Type", "application/json")) ++ extra, Body.fromString(body))

  private def accept(config: AppConfig, gate: IngestGate, queue: Queue[RawRecord], seq: AtomicLong, req: Request, payloads: List[String]): UIO[Response] =
    gate
      .tryReserve(payloads.size)
      .flatMap:
        case false =>
          val retry = Header.Custom("Retry-After", math.max(1L, config.http.retryAfter.toSeconds).toString)
          ZIO.succeed(json(Status.ServiceUnavailable, """{"error":"the queue is full, retry later"}""", Headers(retry)))
        case true  =>
          val first = seq.getAndAdd(payloads.size.toLong)
          val key   = req.rawHeader("X-Source-Id")
          val trace = req.rawHeader("traceparent")
          val raws  = payloads.zipWithIndex.map((p, i) => RawRecord("http", 0, first + i, key, p, trace, Source.Http))
          queue.offerAll(raws).as(json(Status.Accepted, s"""{"accepted":${payloads.size}}"""))

  private def routes(config: AppConfig, gate: IngestGate, queue: Queue[RawRecord], seq: AtomicLong): Routes[Any, Nothing] =
    Routes(
      Method.POST / "ingest" -> handler: (req: Request) =>
        req.body.asString.foldZIO(
          _ => ZIO.succeed(json(Status.BadRequest, """{"error":"the body cannot be read"}""")),
          body =>
            Ingest.payloads(body) match
              case Left(why)       => ZIO.succeed(json(Status.BadRequest, Json.JObj(List("error" -> Json.JStr(why))).render))
              case Right(payloads) => accept(config, gate, queue, seq, req, payloads)
        )
    )

  /** Normalizes the queued records and hands them to `write` in batches. A failing write is retried (so a Kafka outage fills the queue and clients see `503`).
    */
  private def drain(config: AppConfig, gate: IngestGate, queue: Queue[RawRecord], write: Write): Task[Unit] =
    val retry = Schedule.exponential(500.millis).jittered || Schedule.spaced(10.seconds)
    ZStream
      .fromQueue(queue, config.batchSize)
      .mapZIOPar(config.parallelism): raw =>
        Clock.instant.map(now => Routed[Unit](Normalizer.process(raw, config.normalizer, now), (), DedupKey))
      .groupedWithin(config.batchSize, config.batchWindow)
      .mapZIO: batch =>
        write(batch).tapError(e => ZIO.logWarning(s"HTTP batch write failed, retrying: ${e.getMessage}")).retry(retry) *> gate.release(batch.size)
      .runDrain

  /** Serves until interrupted. `onPort` is told the port that was bound (useful with port 0). */
  def serve(config: AppConfig, write: Write, onPort: Int => UIO[Unit] = _ => ZIO.unit): Task[Unit] =
    for
      gate  <- IngestGate.make(config.http.queueCapacity)
      queue <- Queue.unbounded[RawRecord] // bounded by the gate, which counts records until they are written
      seq    = new AtomicLong(0)
      server = Server
                 .install(routes(config, gate, queue, seq))
                 .flatMap(port => ZIO.logInfo(s"HTTP ingest on port $port") *> onPort(port) *> ZIO.never)
                 .provide(Server.live, ZLayer.succeed(Server.Config.default.port(config.http.port).disableRequestStreaming(config.http.maxBodyBytes)))
      _     <- server.unit <&> drain(config, gate, queue, write)
    yield ()
