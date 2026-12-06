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

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration as JDuration
import java.util.{Properties, UUID}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Records posted over HTTP reach the canonical topic (once) and the DLQ, through the whole app wiring (`Main.sources`). */
class HttpSourceIT extends AnyFunSuite with BeforeAndAfterAll:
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

  private val valid   =
    s"""{"customer_id":"$cust1","feature_key":"API_CALLS_MONTHLY","amount":1200,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"h-1"}"""
  private val valid2  = s"""{"customerId":"$cust2","feature":"storage-gb","quantity":"1,200","timestamp":1764065000,"id":"h-2"}"""
  private val invalid = s"""{"customer_id":"$cust1","feature_key":"CPU_HOURS","amount":1,"ts":0}"""

  private def post(port: Int, body: String): Int =
    val r =
      HttpRequest.newBuilder(URI.create(s"http://localhost:$port/ingest")).header("X-Source-Id", "feed-1").POST(HttpRequest.BodyPublishers.ofString(body)).build
    HttpClient.newHttpClient().send(r, HttpResponse.BodyHandlers.ofString).statusCode

  test("records posted over HTTP are normalized once, bad ones are dead-lettered, a repeated post adds nothing", IntegrationTest):
    val (in, out, dlq) = ("usage.raw.http", "usage.recorded.http", "normalizer.dlq.http")
    val admin          = Admin.create(props())
    admin.createTopics(List(in, out, dlq).map(NewTopic(_, 3, 1.toShort)).asJava).all.get()
    val port           = Using.resource(java.net.ServerSocket(0))(_.getLocalPort)
    val config         = AppConfig(
      kafka.getBootstrapServers,
      "http-group",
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
      CsvConfig(enabled = false, "unused", 1.second),
      HttpConfig(enabled = true, port, 1000, 1.second, 65536)
    )
    val fiber          = Unsafe.unsafe(implicit u => Runtime.default.unsafe.runToFuture(Main.sources(config).provide(Main.layers(config))))
    try
      val deadline = java.lang.System.nanoTime + JDuration.ofSeconds(30).toNanos
      def up       = try { post(port, "[]") == 202 }
      catch case _: java.io.IOException => false
      while !up && java.lang.System.nanoTime < deadline do Thread.sleep(200)

      // h-1 twice in one request, h-2, and one record with an unknown feature
      assert(post(port, s"[$valid,$valid2,$valid,$invalid]") == 202)
      val canonical = readAll(out, 2)
      assert(canonical.size == 2, canonical)
      canonical.foreach: (key, value) =>
        val errors =
          schema.validate(value, InputFormat.JSON, (ctx: ExecutionContext) => ctx.executionConfig(c => c.formatAssertionsEnabled(true))).asScala.toList
        assert(errors.isEmpty, s"$value: $errors")
        assert(value.contains(s""""customer_id":"$key"""") && value.contains(""""source":"HTTP""""))
      val dead      = readAll(dlq, 1)
      assert(dead.size == 1 && dead.head._1 == "feed-1", dead)
      val letter    = Json.parse(dead.head._2).toOption.get
      assert(field(letter, "error_code") == Json.JStr("UNKNOWN_FEATURE") && field(letter, "payload") == Json.JStr(invalid))

      // the same request again: the valid records are duplicates now (the invalid one is dead-lettered again)
      assert(post(port, s"[$valid,$valid2]") == 202)
      assert(readAll(out, 2, settle = JDuration.ofSeconds(3)).size == 2)
    finally
      scala.concurrent.Await.result(fiber.cancel(), scala.concurrent.duration.Duration(30, "s"))
      admin.close()
