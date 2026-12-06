package me.bataillec.portfolio.normalizer

import me.bataillec.portfolio.normalizer.domain.*
import zio.*
import zio.kafka.producer.Producer
import zio.metrics.Metric
import zio.stream.*

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardCopyOption}
import scala.jdk.CollectionConverters.*

/** The CSV source: files dropped in `csv.input-dir` are read as streams of rows, and go through the same pipeline as Kafka records.
  *
  * Files must appear atomically (write elsewhere, then rename into the folder, or use another extension until complete). A file whose rows were all
  * acknowledged moves to `processed/`; one without a usable header moves to `failed/`. When the write fails (Kafka down), the file stays and is read again on
  * the next poll: rows have stable `event_id`s, so that is at-least-once, like Kafka.
  */
object CsvSource:
  private val files = Metric.counter("normalizer_csv_files_total")

  /** Polls forever. Errors are logged and retried on the next poll. */
  def run(config: AppConfig, dedup: Deduplicator): ZIO[Producer, Nothing, Unit] =
    val dir = Path.of(config.csv.inputDir)
    ZIO
      .attemptBlocking(List("processed", "failed").foreach(d => Files.createDirectories(dir.resolve(d))))
      .zipRight(pass(config, dedup, dir).repeat(Schedule.spaced(config.csv.pollInterval)))
      .unit
      .catchAll(e => ZIO.logError(s"CSV source stopped: ${e.getMessage}"))

  private def pass(config: AppConfig, dedup: Deduplicator, dir: Path): ZIO[Producer, Nothing, Unit] =
    ZIO
      .attemptBlocking(Files2.list(dir))
      .flatMap(
        ZIO.foreachDiscard(_)(f =>
          processFile(config, dedup, dir, f).catchAll(e => ZIO.logWarning(s"CSV file ${f.getFileName} will be retried: ${e.getMessage}"))
        )
      )
      .catchAll(e => ZIO.logWarning(s"listing ${config.csv.inputDir} failed: ${e.getMessage}"))

  private object Files2:
    def list(dir: Path): List[Path] =
      val s = Files.list(dir)
      try s.iterator.asScala.filter(f => Files.isRegularFile(f) && f.getFileName.toString.toLowerCase.endsWith(".csv")).toList.sortBy(_.getFileName.toString)
      finally s.close()

    /** The first line, without a byte order mark. */
    def firstLine(file: Path): Option[String] =
      val r = Files.newBufferedReader(file, StandardCharsets.UTF_8)
      try Option(r.readLine()).map(_.stripPrefix("\uFEFF"))
      finally r.close()

  private def firstLine(file: Path): IO[IOException, Option[String]] =
    ZIO.attemptBlocking(Files2.firstLine(file)).refineToOrDie[IOException]

  private def processFile(config: AppConfig, dedup: Deduplicator, dir: Path, file: Path): ZIO[Producer, Throwable, Unit] =
    val name = file.getFileName.toString
    firstLine(file).flatMap:
      case Some(line) if line.trim.nonEmpty && Csv.parseLine(line).isRight =>
        val header = Csv.parseLine(line).toOption.get.map(_.trim)
        rows(config, dedup, file, name, header) *> archive(dir, file, "processed")
      case _                                                               =>
        ZIO.logWarning(s"CSV file $name has no usable header, moved to failed/") *> archive(dir, file, "failed")

  private def rows(config: AppConfig, dedup: Deduplicator, file: Path, name: String, header: List[String]): ZIO[Producer, Throwable, Unit] =
    val key = s"csv:$name"
    ZStream
      .fromPath(file)
      .via(ZPipeline.utf8Decode >>> ZPipeline.splitLines)
      .zipWithIndex
      // line numbers start at 1, line 1 is the header
      .filter((line, i) => i > 0 && line.trim.nonEmpty)
      .mapZIOPar(config.parallelism): (line, i) =>
        Clock.instant.map: now =>
          val raw = RawRecord(key, 0, i + 1, Some(name), line, None, Source.Csv)
          Routed[Unit](Normalizer.processCsv(raw, header, config.normalizer, now), (), key)
      .groupedWithin(config.batchSize, config.batchWindow)
      .mapZIO(Pipeline.write(config, dedup, _))
      .runDrain

  /** The target gets a timestamp, so the same file name can be dropped again. */
  private def archive(dir: Path, file: Path, folder: String): Task[Unit] =
    Clock.instant.flatMap: now =>
      ZIO.attemptBlocking(Files.move(file, dir.resolve(folder).resolve(s"${file.getFileName}.${now.toEpochMilli}"), StandardCopyOption.ATOMIC_MOVE)).unit *>
        files.tagged("result", folder).increment *> ZIO.logInfo(s"CSV file ${file.getFileName} -> $folder/")
