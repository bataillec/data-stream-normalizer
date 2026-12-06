package me.bataillec.portfolio.normalizer

import com.networknt.schema.dialect.Dialects
import com.networknt.schema.{ExecutionContext, InputFormat, SchemaLocation, SchemaRegistry}
import me.bataillec.portfolio.IntegrationTest
import me.bataillec.portfolio.normalizer.domain.Json
import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import zio.*

import java.nio.file.{Files, Path, StandardCopyOption}
import java.time.Duration as JDuration
import java.util.{Properties, UUID}
import scala.jdk.CollectionConverters.*

/** A dropped CSV file reaches the canonical topic (valid rows, once) and the DLQ (bad rows); the file is archived; dropping it again adds nothing. */
class CsvSourceIT extends AnyFunSuite with BeforeAndAfterAll:
  private val kafka    = KafkaContainer("apache/kafka:4.0.0")
  private val postgres = PostgreSQLContainer("postgres:18")

  override def beforeAll(): Unit =
    kafka.start()
    postgres.start()
  override def afterAll(): Unit  =
    kafka.stop()
    postgres.stop()

  private val cust1 = "0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10"
  private val cust2 = "7c9e6679-7425-40de-944b-e07fc1f90ae7"

  private val content = List(
    "customer_id,feature,quantity,timestamp,id",               // line 1
    s"$cust1,API_CALLS_MONTHLY,1200,2026-11-25T10:00:00Z,r-1", // 2
    s"""$cust2,storage-gb,"1,200",1764065000,r-2""",           // 3
    s"$cust1,api calls monthly, 7 ,1764065000123,",            // 4: no id, so usage-1.csv:4
    s"$cust1,API_CALLS_MONTHLY,1200,2026-11-25T10:00:00Z,r-1", // 5: repeats line 2
    s"$cust1,cpu,1,0,x",                                       // 6: unknown feature
    "",                                                        // 7: ignored
    "a,b"                                                      // 8: wrong number of cells
  ).mkString("\n") + "\n"

  private val schema =
    val registry = SchemaRegistry.withDialect(
      Dialects.getDraft202012,
      b => b.schemaIdResolvers(r => r.mapPrefix("https://portfolio.dev/events/", "classpath:contracts/events/"))
    )
    registry.getSchema(SchemaLocation.of("classpath:contracts/events/usage-recorded.v1.schema.json"))

  private def props(extra: (String, String)*): Properties =
    val p = Properties()
    p.put("bootstrap.servers", kafka.getBootstrapServers)
    extra.foreach((k, v) => p.put(k, v))
    p

  private def readAll(topic: String, expected: Int, settle: JDuration = JDuration.ZERO): List[(String, String)] =
    val c = KafkaConsumer[String, String](
      props(
        "group.id"           -> s"it-${UUID.randomUUID}",
        "auto.offset.reset"  -> "earliest",
        "key.deserializer"   -> classOf[StringDeserializer].getName,
        "value.deserializer" -> classOf[StringDeserializer].getName
      )
    )
    try
      c.subscribe(List(topic).asJava)
      val deadline = java.lang.System.nanoTime + JDuration.ofSeconds(60).toNanos
      var out      = List.empty[(String, String)]
      while out.size < expected && java.lang.System.nanoTime < deadline do out ++= c.poll(JDuration.ofMillis(500)).asScala.map(r => r.key -> r.value)
      val settled  = java.lang.System.nanoTime + settle.toNanos
      while java.lang.System.nanoTime < settled do out ++= c.poll(JDuration.ofMillis(500)).asScala.map(r => r.key -> r.value)
      out
    finally c.close()

  private def field(j: Json, name: String): Json = j.asInstanceOf[Json.JObj].fields.toMap.apply(name)

  /** Files must appear atomically: write elsewhere, then move in. */
  private def drop(dir: Path, name: String): Unit =
    val tmp = Files.createTempFile("csv-it", ".tmp")
    Files.writeString(tmp, content)
    Files.move(tmp, dir.resolve(name), StandardCopyOption.ATOMIC_MOVE)

  private def waitFor(what: String)(cond: => Boolean): Unit =
    val deadline = java.lang.System.nanoTime + JDuration.ofSeconds(60).toNanos
    while !cond && java.lang.System.nanoTime < deadline do Thread.sleep(200)
    assert(cond, what)

  test("a CSV file produces canonical events and dead letters, is archived, and dropping it again adds nothing", IntegrationTest):
    val (in, out, dlq) = ("usage.raw.csv", "usage.recorded.csv", "normalizer.dlq.csv")
    val admin          = Admin.create(props())
    admin.createTopics(List(in, out, dlq).map(NewTopic(_, 3, 1.toShort)).asJava).all.get()
    val dir            = Files.createTempDirectory("csv-input")
    val config         = AppConfig(
      kafka.getBootstrapServers,
      "csv-group",
      in,
      out,
      dlq,
      4,
      50,
      50.millis,
      List("API_CALLS_MONTHLY", "STORAGE_GB"),
      65536,
      PostgresConfig(postgres.getHost, postgres.getMappedPort(5432), postgres.getDatabaseName, postgres.getUsername, postgres.getPassword, 2),
      DedupConfig(10.minutes, 10000, 0.01, 3.days, 1.hour),
      CsvConfig(enabled = true, dir.toString, 200.millis),
      HttpConfig(enabled = false, 0, 10, 1.second, 1024)
    )
    val program        = ZIO.scoped(Pipeline.deduplicator(config).flatMap(CsvSource.run(config, _)))
    val fiber          = Unsafe.unsafe(implicit u => Runtime.default.unsafe.runToFuture(program.provide(Main.layers(config))))
    def processed      = Files.list(dir.resolve("processed")).iterator.asScala.toList
    try
      drop(dir, "usage-1.csv")

      val canonical = readAll(out, 3)
      assert(canonical.size == 3, canonical)
      canonical.foreach: (key, value) =>
        val errors =
          schema.validate(value, InputFormat.JSON, (ctx: ExecutionContext) => ctx.executionConfig(c => c.formatAssertionsEnabled(true))).asScala.toList
        assert(errors.isEmpty, s"$value: $errors")
        assert(value.contains(s""""customer_id":"$key"""") && value.contains(""""source":"CSV""""))
      val events    = canonical.map(r => Json.parse(r._2).toOption.get)
      assert(events.map(field(_, "source_record_id")).toSet == Set(Json.JStr("r-1"), Json.JStr("r-2"), Json.JStr("usage-1.csv:4")))
      assert(events.map(field(_, "amount")).toSet == Set(Json.JNum(1200), Json.JNum(7)))

      val dead   = readAll(dlq, 2).map(r => r._1 -> Json.parse(r._2).toOption.get)
      assert(dead.size == 2 && dead.map(_._1).toSet == Set("usage-1.csv"), dead)
      val byLine = dead.map(_._2).map(l => field(l, "source_offset") -> l).toMap
      assert(field(byLine(Json.JNum(6)), "error_code") == Json.JStr("UNKNOWN_FEATURE"))
      assert(field(byLine(Json.JNum(8)), "error_code") == Json.JStr("INVALID_CSV"))
      assert(field(byLine(Json.JNum(8)), "payload") == Json.JStr("a,b"))

      waitFor("the file is archived")(processed.size == 1 && Files.list(dir).iterator.asScala.forall(!_.toString.endsWith(".csv")))

      // the same file again: same event_ids, all dropped by the dedup (the two bad rows go to the DLQ again)
      drop(dir, "usage-1.csv")
      waitFor("the second drop is archived")(processed.size == 2)
      assert(readAll(out, 3, settle = JDuration.ofSeconds(3)).size == 3)
    finally
      scala.concurrent.Await.result(fiber.cancel(), scala.concurrent.duration.Duration(30, "s"))
      admin.close()
