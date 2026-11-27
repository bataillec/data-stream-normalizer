package me.bataillec.portfolio.normalizer

import org.flywaydb.core.Flyway
import zio.*
import zio.jdbc.*

import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

/** The durable record of event ids already written to the canonical topic (second dedup tier). */
trait SeenStore:
  /** The subset of `ids` that is already recorded. */
  def filterSeen(ids: Chunk[UUID]): Task[Set[UUID]]

  /** Record `ids`; ids that are already there are left alone. */
  def markSeen(ids: Chunk[UUID]): Task[Unit]

  /** Delete the records first seen before `cutoff`; returns how many. */
  def purgeBefore(cutoff: Instant): Task[Long]

object SeenStore:
  /** Postgres through zio-jdbc. The schema is created by Flyway before the pool is used. */
  val postgres: ZLayer[PostgresConfig, Throwable, SeenStore] =
    ZLayer.scoped:
      for
        config    <- ZIO.service[PostgresConfig]
        url        = s"jdbc:postgresql://${config.host}:${config.port}/${config.database}"
        _         <- ZIO.logInfo(s"migrating $url")
        _         <- ZIO.attemptBlocking(Flyway.configure().dataSource(url, config.user, config.password).load().migrate())
        // Short retries: when Postgres is down a lookup fails fast and the pipeline degrades to the in-memory tier
        poolConfig = ZConnectionPoolConfig(1, config.maxConnections, Schedule.recurs(2) && Schedule.exponential(50.millis), 5.minutes)
        pool      <- ZConnectionPool
                       .postgres(config.host, config.port, config.database, Map("user" -> config.user, "password" -> config.password))
                       .build
                       .provideSome[Scope](ZLayer.succeed(poolConfig))
      yield Postgres(pool.get[ZConnectionPool])

  /** For tests and for running without a database. */
  def inMemory: UIO[SeenStore] =
    Ref
      .make(Map.empty[UUID, Instant])
      .map: ref =>
        new SeenStore:
          def filterSeen(ids: Chunk[UUID]): Task[Set[UUID]] = ref.get.map(m => ids.filter(m.contains).toSet)
          def markSeen(ids: Chunk[UUID]): Task[Unit]        =
            Clock.instant.flatMap(now => ref.update(m => ids.foldLeft(m)((acc, id) => if acc.contains(id) then acc else acc.updated(id, now))))
          def purgeBefore(cutoff: Instant): Task[Long]      = ref.modify(m => (m.count(_._2.isBefore(cutoff)).toLong, m.filterNot(_._2.isBefore(cutoff))))

  final class Postgres(pool: ZConnectionPool) extends SeenStore:
    // Both statements stay far below the 32767 bind parameter limit because batches are bounded by `batch-size`
    private def run[A](effect: ZIO[ZConnection, Throwable, A]): Task[A] = effect.provideLayer(pool.transaction)

    def filterSeen(ids: Chunk[UUID]): Task[Set[UUID]] =
      if ids.isEmpty then ZIO.succeed(Set.empty)
      else run(sql"SELECT event_id FROM seen_events WHERE event_id".in(ids).query[UUID].selectAll.map(_.toSet))

    def markSeen(ids: Chunk[UUID]): Task[Unit] =
      if ids.isEmpty then ZIO.unit
      else run((sql"INSERT INTO seen_events (event_id)".values(ids) ++ sql" ON CONFLICT (event_id) DO NOTHING").insert.unit)

    def purgeBefore(cutoff: Instant): Task[Long] =
      val ts = Timestamp.from(cutoff)
      run(sql"DELETE FROM seen_events WHERE first_seen_at < $ts".delete)
