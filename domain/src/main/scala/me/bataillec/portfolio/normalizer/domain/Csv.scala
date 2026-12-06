package me.bataillec.portfolio.normalizer.domain

import fastparse.*
import fastparse.NoWhitespace.*

/** One CSV line (RFC 4180 without multi-line fields): comma separated, fields may be quoted, `""` is a quote inside a quoted field. */
object Csv:
  /** The cells of one line, or why it is not CSV. Never throws. */
  def parseLine(line: String): Either[String, List[String]] =
    fastparse.parse(line, p => record(using p)) match
      case Parsed.Success(cells, _) => Right(cells.toList)
      case f: Parsed.Failure        => Left(s"invalid CSV at column ${f.index + 1}")

  private def record[$: P]: P[Seq[String]] = P(Start ~ field.rep(1, sep = ",") ~ End)

  private def field[$: P]: P[String] = P(quoted | plain)

  private def plain[$: P]: P[String] = P(CharsWhile(c => c != ',' && c != '"', 0).!)

  private def quoted[$: P]: P[String] =
    P("\"" ~ (CharsWhile(_ != '"').! | P("\"\"").map(_ => "\"")).rep ~ "\"").map(_.mkString)
