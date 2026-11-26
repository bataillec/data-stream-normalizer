package me.bataillec.portfolio.normalizer.domain

import fastparse.*
import fastparse.MultiLineWhitespace.*

/** Minimal JSON tree, parsed with FastParse. Numbers keep their exact decimal value. */
enum Json:
  case JNull
  case JBool(value: Boolean)
  case JNum(value: BigDecimal)
  case JStr(value: String)
  case JArr(items: List[Json])
  case JObj(fields: List[(String, Json)])

  /** Compact rendering. Object fields keep their order. */
  def render: String =
    val sb = new StringBuilder
    Json.write(this, sb)
    sb.toString

object Json:
  /** Parse one JSON document. Never throws: failures, including pathological nesting, come back as `Left`. */
  def parse(text: String): Either[String, Json] =
    try
      fastparse.parse(text, p => document(using p)) match
        case Parsed.Success(json, _) => Right(json)
        case f: Parsed.Failure       => Left(s"invalid JSON at index ${f.index}: ${f.msg}")
    catch case _: StackOverflowError => Left("JSON nested too deeply")

  private def document[$: P]: P[Json] = P(Start ~ value ~ End)

  private def value[$: P]: P[Json] =
    P(obj | array | string.map(Json.JStr(_)) | number | literal)

  private def literal[$: P]: P[Json] =
    P(
      LiteralStr("true").map(_ => Json.JBool(true)) | LiteralStr("false").map(_ => Json.JBool(false)) | LiteralStr("null").map(_ => Json.JNull)
    )

  private def digits[$: P]: P[Unit]   = P(CharsWhileIn("0-9"))
  private def integer[$: P]: P[Unit]  = P("0" | (CharIn("1-9") ~~ CharsWhileIn("0-9", 0)))
  private def fraction[$: P]: P[Unit] = P("." ~~ digits)
  private def exponent[$: P]: P[Unit] = P(CharIn("eE") ~~ CharIn("+\\-").? ~~ digits)

  private def number[$: P]: P[Json] =
    P(("-".? ~~ integer ~~ fraction.? ~~ exponent.?).!).map(s => Json.JNum(BigDecimal(s)))

  private def hexDigit[$: P]: P[Unit] = P(CharIn("0-9a-fA-F"))
  private def escape[$: P]: P[Unit]   = P("\\" ~~ (CharIn("\"/\\\\bfnrt") | ("u" ~~ hexDigit ~~ hexDigit ~~ hexDigit ~~ hexDigit)))
  private def plain[$: P]: P[Unit]    = P(CharsWhile(c => c != '"' && c != '\\' && c >= ' '))

  private def string[$: P]: P[String] =
    P("\"" ~~/ (plain | escape).repX.! ~~ "\"").map(unescape)

  private def pair[$: P]: P[(String, Json)] = P(string ~/ ":" ~/ value)
  private def obj[$: P]: P[Json]            = P("{" ~/ pair.rep(sep = ","./) ~ "}").map(fs => Json.JObj(fs.toList))
  private def array[$: P]: P[Json]          = P("[" ~/ value.rep(sep = ","./) ~ "]").map(vs => Json.JArr(vs.toList))

  private def unescape(raw: String): String =
    if !raw.contains('\\') then raw
    else
      val sb = new StringBuilder
      var i  = 0
      while i < raw.length do
        val c = raw.charAt(i)
        if c != '\\' then
          sb.append(c)
          i += 1
        else
          raw.charAt(i + 1) match
            case 'b'   => sb.append('\b'); i += 2
            case 'f'   => sb.append('\f'); i += 2
            case 'n'   => sb.append('\n'); i += 2
            case 'r'   => sb.append('\r'); i += 2
            case 't'   => sb.append('\t'); i += 2
            case 'u'   => sb.append(Integer.parseInt(raw.substring(i + 2, i + 6), 16).toChar); i += 6
            case other => sb.append(other); i += 2
      sb.toString

  private[domain] def write(json: Json, sb: StringBuilder): Unit = json match
    case Json.JNull        => sb.append("null")
    case Json.JBool(b)     => sb.append(b)
    case Json.JNum(n)      => sb.append(n.bigDecimal.toPlainString)
    case Json.JStr(s)      => quote(s, sb)
    case Json.JArr(items)  =>
      sb.append('[')
      items.zipWithIndex.foreach { (item, i) =>
        if i > 0 then sb.append(',')
        write(item, sb)
      }
      sb.append(']')
    case Json.JObj(fields) =>
      sb.append('{')
      fields.zipWithIndex.foreach { case ((k, v), i) =>
        if i > 0 then sb.append(',')
        quote(k, sb)
        sb.append(':')
        write(v, sb)
      }
      sb.append('}')

  private def quote(s: String, sb: StringBuilder): Unit =
    sb.append('"')
    s.foreach {
      case '"'          => sb.append("\\\"")
      case '\\'         => sb.append("\\\\")
      case '\n'         => sb.append("\\n")
      case '\r'         => sb.append("\\r")
      case '\t'         => sb.append("\\t")
      case c if c < ' ' => sb.append(f"\\u${c.toInt}%04x")
      case c            => sb.append(c)
    }
    sb.append('"')
