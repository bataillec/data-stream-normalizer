package me.bataillec.portfolio.normalizer.domain

/** The pure part of replaying dead letters: what to write to the file an operator edits, and what to send back to the raw topic. */
object Replay:
  /** One record to put back on the raw topic. */
  final case class Message(key: String, payload: String, traceparent: Option[String])

  /** A dead letter as it goes into the file. A payload that is a JSON object is written as an object, not as an escaped string, so it can be edited by hand.
    * Returns the error code too, to filter on it.
    */
  def exportLine(deadLetter: String): Either[String, (String, String)] =
    for
      fields <- obj(deadLetter)
      code   <- string(fields, "error_code").toRight("no error_code: not a dead letter")
    yield
      val edited = fields.map:
        case ("payload", Json.JStr(raw)) => "payload" -> Json.parse(raw).toOption.collect { case o: Json.JObj => o }.getOrElse(Json.JStr(raw))
        case other                       => other
      code -> Json.JObj(edited).render

  /** One line of the file, after editing. Only `payload` and the origin fields are read. A record the normalizer would reject again is refused here, so it does
    * not just come back as a new dead letter.
    */
  def prepare(line: String, config: NormalizerConfig): Either[String, Message] =
    for
      fields  <- obj(line)
      payload <- fields.toMap
                   .get("payload")
                   .map:
                     case Json.JStr(raw) => raw
                     case other          => other.render
                   .toRight("no payload")
      origin  <- string(fields, "source_topic").toRight("no source_topic")
      key     <- string(fields, "source_key")
                   .orElse(fields.toMap.get("source_partition").collect { case Json.JNum(p) => s"$origin-$p" })
                   .toRight("no source_key and no source_partition")
      _       <- Normalizer.normalize(payload, config).left.map(e => s"${e.code}: ${e.reason}")
    yield Message(key, keepCsvRecordId(payload, origin, key, fields, config), string(fields, "traceparent"))

  /** A CSV row without an id is identified by `<file>:<line>`. Replayed over Kafka it would fall back to a content hash, and two identical rows would collapse
    * into one, so the id is written into the payload.
    */
  private def keepCsvRecordId(payload: String, origin: String, file: String, fields: List[(String, Json)], config: NormalizerConfig): String =
    val rowId = fields.toMap.get("source_offset").collect { case Json.JNum(line) if origin.startsWith("csv:") => s"$file:$line" }
    rowId
      .flatMap: id =>
        Normalizer.normalize(payload, config, defaultRecordId = Some(id)) match
          case Right(event: UsageEvent) if event.sourceRecordId == id =>
            Json.parse(payload).toOption.collect { case Json.JObj(fs) => Json.JObj(fs :+ ("source_record_id" -> Json.JStr(id))).render }
          case _                                                      => None
      .getOrElse(payload)

  private def obj(text: String): Either[String, List[(String, Json)]] =
    Json
      .parse(text)
      .flatMap:
        case Json.JObj(fields) => Right(fields)
        case _                 => Left("not a JSON object")

  private def string(fields: List[(String, Json)], name: String): Option[String] =
    fields.toMap.get(name).collect { case Json.JStr(s) => s }
