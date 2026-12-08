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
import org.testcontainers.postgresql.PostgreSQLContainer
import zio.*

import java.nio.file.Files
import java.time.Duration as JDuration
import java.util.{Properties, UUID}
import scala.jdk.CollectionConverters.*

/** Valid raw records reach the canonical topic and satisfy the JSON Schema; invalid ones reach the DLQ with their original payload; duplicates are dropped. */
class KafkaPipelineIT extends AnyFunSuite with BeforeAndAfterAll:
  private val kafka    = KafkaContainer("apache/kafka:4.0.0")
  private val postgres = PostgreSQLContainer("postgres:18")

  override def beforeAll(): Unit =
    kafka.start()
    postgres.start()
  override def afterAll(): Unit  =
    kafka.stop()
    postgres.stop()

  private def appConfig(group: String, in: String, out: String, dlq: String) =
    AppConfig(
      kafka.getBootstrapServers,
      group,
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
      HttpConfig(enabled = false, 0, 10, 1.second, 1024)
    )

  private def start(config: AppConfig) =
    Unsafe.unsafe(implicit u => Runtime.default.unsafe.runToFuture(NormalizerStream.run(config).provide(Main.layers(config))))

  private def stop(fiber: CancelableFuture[Unit]): Unit = scala.concurrent.Await.result(fiber.cancel(), scala.concurrent.duration.Duration(30, "s"))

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

  private def schemaOf(name: String) =
    val registry = SchemaRegistry.withDialect(
      Dialects.getDraft202012,
      b => b.schemaIdResolvers(r => r.mapPrefix("https://portfolio.dev/events/", "classpath:contracts/events/"))
    )
    registry.getSchema(SchemaLocation.of(s"classpath:contracts/events/$name.v1.schema.json"))

  private val schema = schemaOf("usage-recorded")

  private def assertFormats(ctx: ExecutionContext): Unit = ctx.executionConfig(c => c.formatAssertionsEnabled(true))

  private def props(extra: (String, String)*): Properties =
    val p = Properties()
    p.put("bootstrap.servers", kafka.getBootstrapServers)
    extra.foreach((k, v) => p.put(k, v))
    p

  /** Reads until `expected` records arrived, then keeps listening for `settle` more to catch unexpected extras. */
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

    val config = appConfig("it-group", in, out, dlq)
    val fiber  = start(config)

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

      // a second raw copy of a record (same source key, so same partition) is a duplicate: it is dropped, and its offset is still committed
      val p2            =
        KafkaProducer[String, String](props("key.serializer" -> classOf[StringSerializer].getName, "value.serializer" -> classOf[StringSerializer].getName))
      p2.send(ProducerRecord(in, "src-0", valid.head)).get()
      p2.close()
      val deadline2     = java.lang.System.nanoTime + JDuration.ofSeconds(30).toNanos
      while committed < total + 1 && java.lang.System.nanoTime < deadline2 do Thread.sleep(200)
      assert(committed == total + 1)
      val again         = readAll(out, valid.size, settle = JDuration.ofSeconds(3))
      def id(s: String) = field(Json.parse(s).toOption.get, "event_id")
      assert(again.size == valid.size, again)
      assert(again.map(r => id(r._2)).distinct.size == valid.size)
    finally
      stop(fiber)
      admin.close()

  test("after a restart (empty Bloom filter) the same input produces no new event_id", IntegrationTest):
    val in    = "usage.raw.v2"
    val out   = "usage.recorded.v2"
    val dlq   = "normalizer.dlq.v2"
    val admin = Admin.create(props())
    admin.createTopics(List(in, out, dlq).map(NewTopic(_, 3, 1.toShort)).asJava).all.get()

    val records  =
      (1 to 5).map(i => s"""{"customer_id":"$cust1","feature_key":"STORAGE_GB","amount":$i,"occurred_at":"2026-11-25T10:00:00Z","source_record_id":"b-$i"}""")
    val producer =
      KafkaProducer[String, String](props("key.serializer" -> classOf[StringSerializer].getName, "value.serializer" -> classOf[StringSerializer].getName))
    records.zipWithIndex.foreach((p, i) => producer.send(ProducerRecord(in, s"src-$i", p)).get())
    producer.close()

    def committed(group: String): Long         =
      admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata.get.asScala.values.map(_.offset).sum
    def runUntilCommitted(group: String): Unit =
      val fiber    = start(appConfig(group, in, out, dlq))
      val deadline = java.lang.System.nanoTime + JDuration.ofSeconds(60).toNanos
      try while committed(group) < records.size && java.lang.System.nanoTime < deadline do Thread.sleep(200)
      finally stop(fiber)
      assert(committed(group) == records.size)

    try
      runUntilCommitted("restart-1")
      val first = readAll(out, records.size)
      assert(first.size == records.size)

      // a new group id re-reads the whole raw topic, like a restart that lost its offsets, with a brand new in-memory filter
      runUntilCommitted("restart-2")
      val all = readAll(out, records.size, settle = JDuration.ofSeconds(3))
      assert(all.size == records.size, all)
    finally admin.close()

  test("sales and usage share the raw topic and each reaches its own canonical topic", IntegrationTest):
    val in    = "usage.raw.v3"
    val out   = "usage.recorded.v3"
    val sales = "sales.transaction.it"
    val dlq   = "normalizer.dlq.v3"
    val admin = Admin.create(props())
    admin.createTopics(List(in, out, sales, dlq).map(NewTopic(_, 3, 1.toShort)).asJava).all.get()

    def sale(kind: String, currency: String) =
      s"""{"record_type":"$kind","customer_id":"$cust1","amount_minor":4999,"currency":"$currency","occurred_at":"2026-12-07T10:00:00Z","transaction_id":"c-1"}"""
    // same record id for the usage record, the sale and its refund, and the sale sent twice: one key, so one partition and one dedup window
    val usage                                = s"""{"customer_id":"$cust1","feature_key":"STORAGE_GB","amount":1,"ts":0,"id":"c-1"}"""
    val records                              = List(usage, sale("sale", "EUR"), sale("refund", "EUR"), sale("sale", "EUR"), sale("sale", "XXX"))
    val producer                             =
      KafkaProducer[String, String](props("key.serializer" -> classOf[StringSerializer].getName, "value.serializer" -> classOf[StringSerializer].getName))
    records.foreach(p => producer.send(ProducerRecord(in, "src", p)).get())
    producer.close()

    val fiber = start(appConfig("it-sales", in, out, dlq).copy(salesTopic = sales))
    try
      val events   = readAll(sales, 2, settle = JDuration.ofSeconds(3))
      assert(events.size == 2, events)
      val contract = schemaOf("sales-transaction")
      events.foreach: (key, value) =>
        val errors = contract.validate(value, InputFormat.JSON, (ctx: ExecutionContext) => assertFormats(ctx)).asScala.toList
        assert(errors.isEmpty, s"$value: $errors")
        assert(key == cust1)
      assert(events.count(_._2.contains(""""transaction_type":"REFUND"""")) == 1)
      assert(readAll(out, 1, settle = JDuration.ofSeconds(3)).size == 1)
      val dead     = readAll(dlq, 1)
      assert(dead.size == 1 && dead.head._2.contains("UNKNOWN_CURRENCY"), dead)
    finally
      stop(fiber)
      admin.close()

  test("a dead letter fixed by hand goes through again", IntegrationTest):
    val in    = "usage.raw.v4"
    val out   = "usage.recorded.v4"
    val dlq   = "normalizer.dlq.v4"
    val admin = Admin.create(props())
    admin.createTopics(List(in, out, dlq).map(NewTopic(_, 3, 1.toShort)).asJava).all.get()

    val broken   = s"""{"customer_id":"$cust1","feature_key":"CPU_HOURS","amount":3,"ts":0,"id":"d-1"}"""
    val producer =
      KafkaProducer[String, String](props("key.serializer" -> classOf[StringSerializer].getName, "value.serializer" -> classOf[StringSerializer].getName))
    List(broken, "not json").foreach(p => producer.send(ProducerRecord(in, "src", p)).get())
    producer.close()

    val config                       = appConfig("it-replay", in, out, dlq)
    val folder                       = Files.createTempDirectory("replay")
    val file                         = folder.resolve("dead.jsonl")
    def cli(args: String*): ExitCode =
      Unsafe.unsafe(implicit u => Runtime.default.unsafe.run(ReplayCli.run(args.toList, config)).getOrThrowFiberFailure())
    val fiber                        = start(config)
    try
      assert(readAll(dlq, 2).size == 2)

      assert(cli("export", file.toString, "--code", "UNKNOWN_FEATURE") == ExitCode.success)
      val exported = Files.readString(file)
      assert(exported.linesIterator.size == 1 && exported.contains("CPU_HOURS"), exported)

      // unfixed, it is refused and nothing is sent
      assert(cli("send", file.toString) == ExitCode.failure)

      Files.writeString(file, exported.replace(""""feature_key":"CPU_HOURS"""", """"feature_key":"STORAGE_GB""""))
      assert(cli("send", file.toString) == ExitCode.success)
      val events = readAll(out, 1)
      assert(events.size == 1 && events.head._2.contains(""""source_record_id":"d-1""""), events)

      // sending the same file again is dropped by the dedup, and the fixed record produced no new dead letter
      assert(cli("send", file.toString) == ExitCode.success)
      assert(readAll(out, 1, settle = JDuration.ofSeconds(3)).size == 1)
      assert(readAll(dlq, 2, settle = JDuration.ofSeconds(1)).size == 2)
    finally
      stop(fiber)
      admin.close()
      Files.deleteIfExists(file)
      Files.delete(folder)
