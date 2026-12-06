package resalemarket.orders.saga

import io.prometheus.metrics.core.metrics.{Counter, Gauge}
import io.prometheus.metrics.model.registry.PrometheusRegistry

final class SagaMetrics(registry: PrometheusRegistry):

  /** Outcomes over time: every status change, including into PAYMENT_UNKNOWN. */
  val statusChanges: Counter = Counter
    .builder()
    .name("saga_status_changes")
    .help("Order status changes made by the saga, by new status")
    .labelNames("status")
    .register(registry)

  val stepFailures: Counter = Counter
    .builder()
    .name("saga_step_failures")
    .help("Saga steps that failed and will be retried, by step")
    .labelNames("step")
    .register(registry)

  /** What is in flight right now; a growing PAYMENT_UNKNOWN count means the provider is not answering. */
  val openOrders: Gauge = Gauge
    .builder()
    .name("saga_open_orders")
    .help("Orders whose saga has not finished, by status")
    .labelNames("status")
    .register(registry)

object SagaMetrics:
  def unregistered(): SagaMetrics = SagaMetrics(PrometheusRegistry())
