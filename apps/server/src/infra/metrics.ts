import { collectDefaultMetrics, Counter, Histogram, Registry } from 'prom-client'

// =========================================================================
// Phase 3 Step 1：Prometheus 可观测性指标（GET /metrics）
// =========================================================================

export const metricsRegistry = new Registry()
collectDefaultMetrics({ register: metricsRegistry, prefix: 'metergw_' })

export const requestsTotal = new Counter({
  name: 'metergw_requests_total',
  help: 'Total HTTP proxy requests handled by MeterGW',
  labelNames: ['model', 'upstream', 'status', 'mode'] as const,
  registers: [metricsRegistry],
})

export const ttftHistogram = new Histogram({
  name: 'metergw_ttft_ms',
  help: 'Time to first token in milliseconds',
  labelNames: ['model', 'upstream'] as const,
  buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000],
  registers: [metricsRegistry],
})

export const latencyHistogram = new Histogram({
  name: 'metergw_request_latency_ms',
  help: 'Total request latency in milliseconds',
  labelNames: ['model', 'upstream', 'status'] as const,
  buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 15000],
  registers: [metricsRegistry],
})

export const circuitBreakerTripsTotal = new Counter({
  name: 'metergw_circuit_breaker_trips_total',
  help: 'Number of times an upstream circuit breaker tripped to OPEN',
  labelNames: ['upstream'] as const,
  registers: [metricsRegistry],
})

export const clientAbortsTotal = new Counter({
  name: 'metergw_client_aborts_total',
  help: 'Number of SSE streams aborted early by downstream clients',
  labelNames: ['model'] as const,
  registers: [metricsRegistry],
})

export const backpressureTimeoutsTotal = new Counter({
  name: 'metergw_backpressure_timeouts_total',
  help: 'Number of slow SSE clients disconnected due to backpressure timeout',
  labelNames: ['model'] as const,
  registers: [metricsRegistry],
})

export const billingDlqTotal = new Counter({
  name: 'metergw_billing_dlq_total',
  help: 'Number of billing events moved to dead-letter stream',
  registers: [metricsRegistry],
})
