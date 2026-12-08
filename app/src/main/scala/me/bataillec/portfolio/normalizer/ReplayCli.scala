package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.Replay
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.serialization.StringDeserializer
import zio.*
import zio.kafka.producer.{Producer, ProducerSettings}
import zio.kafka.serde.Serde

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.Properties
import scala.jdk.CollectionConverters.*

/** `replay export <file> [--code CODE]` copies the dead letters into a file, one per line; after fixing the payloads by hand, `replay send <file> [--dry-run]`
  * puts them back on the raw topic. Only Kafka is needed, and no consumer group is used: nothing is committed or removed from the dead-letter topic.
  */
object ReplayCli:
  enum Command:
    case Export(file: Path, code: Option[String])
    case Send(file: Path, dryRun: Boolean)

  val Usage = "usage: replay export <file> [--code CODE] | replay send <file> [--dry-run]"

  def parse(args: List[String]): Either[String, Command] = args match
    case List("export", file)                 => Right(Command.Export(Path.of(file), None))
    case List("export", file, "--code", code) => Right(Command.Export(Path.of(file), Some(code)))
    case List("send", file)                   => Right(Command.Send(Path.of(file), dryRun = false))
    case List("send", file, "--dry-run")      => Right(Command.Send(Path.of(file), dryRun = true))
    case _                                    => Left(Usage)

  /** The exit code is a failure on a bad command line, and when `send` refused at least one record. */
  def run(args: List[String], config: AppConfig): Task[ExitCode] =
    parse(args) match
      case Left(usage)                       => ZIO.logError(usage).as(ExitCode.failure)
      case Right(Command.Export(file, code)) => exportTo(config, file, code).as(ExitCode.success)
      case Right(Command.Send(file, dryRun)) => send(config, file, dryRun).map(refused => if refused == 0 then ExitCode.success else ExitCode.failure)

  /** Writes the dead letters present when it starts and returns how many. The file must not exist: it may hold edits that were not sent yet. */
  def exportTo(config: AppConfig, file: Path, code: Option[String]): Task[Int] =
    ZIO.scoped:
      for
        consumer <- ZIO.fromAutoCloseable(ZIO.attemptBlocking(dlqConsumer(config)))
        writer   <- ZIO.fromAutoCloseable(ZIO.attemptBlocking(Files.newBufferedWriter(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)))
        count    <- ZIO.attemptBlocking:
                      val partitions = consumer.partitionsFor(config.dlqTopic).asScala.map(p => TopicPartition(p.topic, p.partition)).toList
                      if partitions.isEmpty then throw IllegalStateException(s"topic ${config.dlqTopic} does not exist")
                      consumer.assign(partitions.asJava)
                      consumer.seekToBeginning(partitions.asJava)
                      val end        = consumer.endOffsets(partitions.asJava).asScala
                      var written    = 0
                      while end.exists((p, offset) => consumer.position(p) < offset) do
                        consumer
                          .poll(java.time.Duration.ofMillis(500))
                          .asScala
                          .foreach: r =>
                            if r.offset < end(TopicPartition(r.topic, r.partition)) then
                              Replay.exportLine(Option(r.value).getOrElse("")) match
                                case Right((errorCode, line)) if code.forall(_ == errorCode) =>
                                  writer.write(line)
                                  writer.newLine()
                                  written += 1
                                case _                                                       => ()
                      written
        _        <- ZIO.logInfo(s"wrote $count dead letters from ${config.dlqTopic} to $file")
      yield count

  /** Sends every line the normalizer accepts and logs the others with their line number. Returns the number of refused lines. */
  def send(config: AppConfig, file: Path, dryRun: Boolean): Task[Int] =
    for
      lines   <- ZIO.attemptBlocking(Files.readAllLines(file).asScala.toList)
      prepared = lines.zipWithIndex.collect { case (line, i) if line.trim.nonEmpty => (i + 1) -> Replay.prepare(line, config.normalizer) }
      refused  = prepared.collect { case (n, Left(why)) => n -> why }
      messages = Chunk.fromIterable(prepared.collect { case (_, Right(message)) => message })
      _       <- ZIO.foreachDiscard(refused)((n, why) => ZIO.logWarning(s"$file line $n not sent: $why"))
      _       <- ZIO.unless(dryRun || messages.isEmpty)(produce(config, messages))
      verb     = if dryRun then "would send" else "sent"
      _       <- ZIO.logInfo(s"$verb ${messages.size} records to ${config.inputTopic}, refused ${refused.size}")
    yield refused.size

  private def produce(config: AppConfig, messages: Chunk[Replay.Message]): Task[Unit] =
    val records = messages.map: m =>
      val record = ProducerRecord(config.inputTopic, m.key, m.payload)
      m.traceparent.foreach(t => record.headers.add(RecordHeader("traceparent", t.getBytes(StandardCharsets.UTF_8))))
      record
    ZIO
      .serviceWithZIO[Producer](_.produceChunk(records, Serde.string, Serde.string))
      .unit
      .provide(ZLayer.succeed(ProducerSettings(config.bootstrapServers.split(',').toList)), Producer.live)

  private def dlqConsumer(config: AppConfig): KafkaConsumer[String, String] =
    val props = Properties()
    props.put("bootstrap.servers", config.bootstrapServers)
    props.put("key.deserializer", classOf[StringDeserializer].getName)
    props.put("value.deserializer", classOf[StringDeserializer].getName)
    props.put("enable.auto.commit", "false")
    props.put("allow.auto.create.topics", "false")
    KafkaConsumer[String, String](props)
