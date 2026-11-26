package me.bataillec.portfolio.normalizer

import com.networknt.schema.dialect.Dialects
import com.networknt.schema.{ExecutionContext, InputFormat, SchemaLocation, SchemaRegistry}
import me.bataillec.portfolio.IntegrationTest
import me.bataillec.portfolio.normalizer.domain.Json
import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.kafka.KafkaContainer
import zio.*

import java.time.Duration as JDuration
import java.util.{Properties, UUID}
import scala.jdk.CollectionConverters.*

/** Valid raw records reach the canonical topic and satisfy the JSON Schema; invalid ones reach the DLQ with their original payload. */
class KafkaPipelineIT extends AnyFunSuite with BeforeAndAfterAll:
  private val kafka = KafkaContainer("apache/kafka:4.0.0")

  override def beforeAll(): Unit = kafka.start()
  override def afterAll(): Unit  = kafka.stop()

  private val cust1 = "0b1f6c1e-3c1d-4f8e-9d7a-5a2c8e4b7f10"
  private val cust2 = "7c9e6679-7425-40de-944b-e07fc1f90ae7"

  private val valid   = List(
    s"""{"customer_id":"$cust1","feature_key":"API_CALLS_MONTHLY","amount":1200,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"a-1"}""",
    s"""{"customerId":"$cust2","feature":"storage-gb","quantity":"1,200","timestamp":1764065000,"id":"a-2"}""",
    s"""{"Account":"$cust1","Metric":"api calls monthly","Value":" 7.0 ","time":1764065000123}"""
  )
  private val invalid = List(
    "this is not json",
    s"""{"customer_id":"not-a-uuid","feature_key":"STORAGE_GB","amount":1,"ts":0}""",
    s"""{"customer_id":"$cust1","feature_key":"CPU_HOURS","amount":1,"ts":0}""",
    s"""{"customer_id":"$cust1","feature_key":"STORAGE_GB","amount":-4,"ts":0}"""
  )

  private val schema =
    val registry = SchemaRegistry.withDialect(
      Dialects.getDraft202012,
      b => b.schemaIdResolvers(r => r.mapPrefix("https://portfolio.dev/events/", "classpath:contracts/events/"))
    )
    registry.getSchema(SchemaLocation.of("classpath:contracts/events/usage-recorded.v1.schema.json"))

  private def assertFormats(ctx: ExecutionContext): Unit = ctx.executionConfig(c => c.formatAssertionsEnabled(true))

  private def props(extra: (String, String)*): Properties =
    val p = Properties()
    p.put("bootstrap.servers", kafka.getBootstrapServers)
    extra.foreach((k, v) => p.put(k, v))
    p

  private def readAll(topic: String, expected: Int): List[(String, String)] =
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
      out
    finally c.close()

  test("valid records reach the canonical topic, invalid ones the DLQ, and offsets are committed", IntegrationTest):
    val in    = "usage.raw.v1"
    val out   = "usage.recorded.v1"
    val dlq   = "normalizer.dlq.v1"
    val admin = Admin.create(props())
    admin.createTopics(List(in, out, dlq).map(NewTopic(_, 3, 1.toShort)).asJava).all.get()

    val producer =
      KafkaProducer[String, String](props("key.serializer" -> classOf[StringSerializer].getName, "value.serializer" -> classOf[StringSerializer].getName))
    (valid ++ invalid).zipWithIndex.foreach((p, i) => producer.send(ProducerRecord(in, s"src-$i", p)).get())
    producer.close()

    val config = AppConfig(kafka.getBootstrapServers, "it-group", in, out, dlq, 4, 50, 50.millis, List("API_CALLS_MONTHLY", "STORAGE_GB"), 65536)
    val fiber  = Unsafe.unsafe(implicit u => Runtime.default.unsafe.runToFuture(NormalizerStream.run(config).provide(Main.layers(config))))

    try
      val canonical = readAll(out, valid.size)
      val dead      = readAll(dlq, invalid.size)

      assert(canonical.size == valid.size, canonical)
      canonical.foreach: (key, value) =>
        val errors = schema.validate(value, InputFormat.JSON, (ctx: ExecutionContext) => assertFormats(ctx)).asScala.toList
        assert(errors.isEmpty, s"$value: $errors")
        assert(value.contains(s""""customer_id":"$key"""")) // keyed by customer_id
      assert(canonical.map(_._1).toSet == Set(cust1, cust2))

      assert(dead.size == invalid.size, dead)
      val letters                            = dead.map((k, v) => k -> Json.parse(v).toOption.get).toMap
      assert(letters.keySet == Set("src-3", "src-4", "src-5", "src-6"))
      def field(j: Json, name: String): Json = j.asInstanceOf[Json.JObj].fields.toMap.apply(name)
      assert(field(letters("src-3"), "error_code") == Json.JStr("NOT_JSON"))
      assert(field(letters("src-3"), "payload") == Json.JStr(invalid(0)))
      assert(field(letters("src-4"), "error_code") == Json.JStr("INVALID_CUSTOMER_ID"))
      assert(field(letters("src-5"), "error_code") == Json.JStr("UNKNOWN_FEATURE"))
      assert(field(letters("src-6"), "error_code") == Json.JStr("INVALID_AMOUNT"))

      // every record is covered by a committed offset: valid + invalid land on 3 partitions, sum of committed offsets = total
      val total           = valid.size + invalid.size
      val deadline        = java.lang.System.nanoTime + JDuration.ofSeconds(30).toNanos
      def committed: Long =
        admin.listConsumerGroupOffsets("it-group").partitionsToOffsetAndMetadata.get.asScala.values.map(_.offset).sum
      while committed < total && java.lang.System.nanoTime < deadline do Thread.sleep(200)
      assert(committed == total)

      // a second raw copy of a record yields the same event_id: replays are idempotent downstream
      val p2            =
        KafkaProducer[String, String](props("key.serializer" -> classOf[StringSerializer].getName, "value.serializer" -> classOf[StringSerializer].getName))
      p2.send(ProducerRecord(in, "src-replay", valid.head)).get()
      p2.close()
      val again         = readAll(out, valid.size + 1)
      def id(s: String) = field(Json.parse(s).toOption.get, "event_id")
      assert(again.map(r => id(r._2)).count(_ == id(canonical.find(_._2.contains("a-1")).get._2)) == 2)
    finally
      scala.concurrent.Await.result(fiber.cancel(), scala.concurrent.duration.Duration(30, "s"))
      admin.close()
