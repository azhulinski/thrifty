package resalemarket.common.metrics

import cats.effect.IO
import io.prometheus.metrics.core.metrics.{Counter, Gauge, Histogram}
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics
import io.prometheus.metrics.model.registry.PrometheusRegistry

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8

/** One registry per service instance, holding the metrics shared by all services. A service registers its own metrics
  * (saga, reconciliation) on `registry`. Each metric family must be created exactly once per registry.
  */
final class Metrics private (val registry: PrometheusRegistry):

  /** Request rate, error rate and latency percentiles all come from this one histogram. */
  val httpRequests: Histogram = Histogram
    .builder()
    .name("http_server_request_duration_seconds")
    .help("HTTP requests served, by route template (ids replaced by {id}) and status")
    .labelNames("method", "route", "status")
    .classicOnly()
    .classicUpperBounds(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
    .register(registry)

  val outboxBacklog: Gauge = Gauge
    .builder()
    .name("outbox_backlog_events")
    .help("Outbox rows not yet published to Kafka")
    .labelNames("table")
    .register(registry)

  val outboxOldestAge: Gauge = Gauge
    .builder()
    .name("outbox_oldest_unpublished_age_seconds")
    .help("Age of the oldest unpublished outbox row; 0 when the backlog is empty")
    .labelNames("table")
    .register(registry)

  val outboxPublished: Counter = Counter
    .builder()
    .name("outbox_published_events")
    .help("Events published from the outbox to Kafka")
    .labelNames("topic")
    .register(registry)

  val consumerRecords: Counter = Counter
    .builder()
    .name("consumer_records")
    .help("Records consumed, by outcome: applied, duplicate or dead_lettered")
    .labelNames("topic", "group", "outcome")
    .register(registry)

  val consumerLag: Gauge = Gauge
    .builder()
    .name("consumer_lag_records")
    .help("Records not yet committed on the partitions this instance owns (end offset minus committed offset)")
    .labelNames("topic", "group")
    .register(registry)

  /** Sampled from HikariCP: `pending` > 0 means requests are waiting for a connection. */
  val dbPool: Gauge = Gauge
    .builder()
    .name("db_pool_connections")
    .help("Database connections by state: active, idle, pending (threads waiting for a connection), max")
    .labelNames("pool", "state")
    .register(registry)

  def scrape: IO[String] = IO.blocking {
    val out = ByteArrayOutputStream()
    PrometheusTextFormatWriter.create().write(out, registry.scrape())
    out.toString(UTF_8)
  }

object Metrics:

  val ContentType: String = PrometheusTextFormatWriter.CONTENT_TYPE

  /** With JVM metrics (memory, GC, threads), for a running service. */
  def create: IO[Metrics] = IO {
    val registry = PrometheusRegistry()
    JvmMetrics.builder().register(registry)
    new Metrics(registry)
  }

  /** A fresh registry each time, so tests and components can be built repeatedly in one JVM. */
  def unregistered(): Metrics = new Metrics(PrometheusRegistry())
