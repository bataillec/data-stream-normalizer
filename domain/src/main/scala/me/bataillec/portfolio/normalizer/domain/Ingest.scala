package me.bataillec.portfolio.normalizer.domain

/** The body of an HTTP ingest request. */
object Ingest:
  /** One JSON value, or an array of them: the payload of each record, rendered as JSON. Fails only when the body is not JSON at all. What each element contains
    * is judged later by the normalizer, so a bad element becomes a dead letter and not a rejected request.
    */
  def payloads(body: String): Either[String, List[String]] =
    Json
      .parse(body)
      .map:
        case Json.JArr(items) => items.map(_.render)
        case single           => List(single.render)
