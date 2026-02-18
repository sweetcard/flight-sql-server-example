use std::sync::Arc;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{exponential_buckets, Histogram};
use prometheus_client::registry::Registry;

/// Label set for request-level metrics.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RequestLabels {
    pub method: String,
    pub status: String,
}

/// Label set for error metrics.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct ErrorLabels {
    pub error_type: String,
}

/// Core server metrics exposed via Prometheus /metrics endpoint.
#[derive(Clone)]
pub struct ServerMetrics {
    /// Total gRPC requests by method and status.
    pub requests_total: Family<RequestLabels, Counter>,
    /// Request latency histogram (seconds) by method.
    pub request_duration_seconds: Family<RequestLabels, Histogram>,
    /// Currently active gRPC requests.
    pub active_requests: Gauge,
    /// Total errors by type.
    pub errors_total: Family<ErrorLabels, Counter>,

    // ---- Connection pool ----
    /// Active connections borrowed from pool.
    pub pool_active_connections: Gauge,
    /// Total pool borrow count.
    pub pool_borrows_total: Counter,
    /// Pool borrow failures.
    pub pool_borrow_errors_total: Counter,
    /// Pool size (configured max).
    pub pool_size: Gauge,

    // ---- Prepared statements ----
    /// Current count of prepared statements.
    pub prepared_statements_active: Gauge,

    // ---- Transactions ----
    /// Current count of open transactions.
    pub transactions_active: Gauge,
    /// Total transactions created.
    pub transactions_total: Counter,
    /// Transactions that timed out (TTL cleanup).
    pub transactions_expired_total: Counter,

    // ---- Auth ----
    /// Total auth attempts.
    pub auth_attempts_total: Counter,
    /// Auth failures.
    pub auth_failures_total: Counter,
    /// Rate limiter lockout events.
    pub auth_lockouts_total: Counter,

    // ---- Catalog sync ----
    /// Catalog version currently applied.
    pub catalog_version: Gauge,
    /// Total catalog sync attempts.
    pub catalog_syncs_total: Counter,
    /// Catalog sync failures.
    pub catalog_sync_errors_total: Counter,

    // ---- Query ----
    /// Queries that hit the timeout.
    pub query_timeouts_total: Counter,
    /// Query concurrency semaphore rejections (at capacity).
    pub query_gate_rejections_total: Counter,
}

impl ServerMetrics {
    /// Create a new ServerMetrics and register all metrics with the given registry.
    pub fn new(registry: &mut Registry) -> Self {
        let requests_total = Family::<RequestLabels, Counter>::default();
        registry.register(
            "flight_sql_requests_total",
            "Total gRPC requests",
            requests_total.clone(),
        );

        // Latency buckets: 1ms, 2ms, 4ms, ..., ~16s
        let request_duration_seconds = Family::<RequestLabels, Histogram>::new_with_constructor(
            || Histogram::new(exponential_buckets(0.001, 2.0, 15)),
        );
        registry.register(
            "flight_sql_request_duration_seconds",
            "Request latency in seconds",
            request_duration_seconds.clone(),
        );

        let active_requests = Gauge::default();
        registry.register(
            "flight_sql_active_requests",
            "Currently active gRPC requests",
            active_requests.clone(),
        );

        let errors_total = Family::<ErrorLabels, Counter>::default();
        registry.register(
            "flight_sql_errors_total",
            "Total errors by type",
            errors_total.clone(),
        );

        let pool_active_connections = Gauge::default();
        registry.register(
            "flight_sql_pool_active_connections",
            "Active pool connections",
            pool_active_connections.clone(),
        );

        let pool_borrows_total = Counter::default();
        registry.register(
            "flight_sql_pool_borrows_total",
            "Total pool borrows",
            pool_borrows_total.clone(),
        );

        let pool_borrow_errors_total = Counter::default();
        registry.register(
            "flight_sql_pool_borrow_errors_total",
            "Pool borrow failures",
            pool_borrow_errors_total.clone(),
        );

        let pool_size = Gauge::default();
        registry.register(
            "flight_sql_pool_size",
            "Configured pool size",
            pool_size.clone(),
        );

        let prepared_statements_active = Gauge::default();
        registry.register(
            "flight_sql_prepared_statements_active",
            "Active prepared statements",
            prepared_statements_active.clone(),
        );

        let transactions_active = Gauge::default();
        registry.register(
            "flight_sql_transactions_active",
            "Active transactions",
            transactions_active.clone(),
        );

        let transactions_total = Counter::default();
        registry.register(
            "flight_sql_transactions_total",
            "Total transactions created",
            transactions_total.clone(),
        );

        let transactions_expired_total = Counter::default();
        registry.register(
            "flight_sql_transactions_expired_total",
            "Transactions expired by TTL",
            transactions_expired_total.clone(),
        );

        let auth_attempts_total = Counter::default();
        registry.register(
            "flight_sql_auth_attempts_total",
            "Total auth attempts",
            auth_attempts_total.clone(),
        );

        let auth_failures_total = Counter::default();
        registry.register(
            "flight_sql_auth_failures_total",
            "Auth failures",
            auth_failures_total.clone(),
        );

        let auth_lockouts_total = Counter::default();
        registry.register(
            "flight_sql_auth_lockouts_total",
            "Rate limiter lockouts",
            auth_lockouts_total.clone(),
        );

        let catalog_version = Gauge::default();
        registry.register(
            "flight_sql_catalog_version",
            "Current catalog version",
            catalog_version.clone(),
        );

        let catalog_syncs_total = Counter::default();
        registry.register(
            "flight_sql_catalog_syncs_total",
            "Total catalog sync attempts",
            catalog_syncs_total.clone(),
        );

        let catalog_sync_errors_total = Counter::default();
        registry.register(
            "flight_sql_catalog_sync_errors_total",
            "Catalog sync failures",
            catalog_sync_errors_total.clone(),
        );

        let query_timeouts_total = Counter::default();
        registry.register(
            "flight_sql_query_timeouts_total",
            "Queries that hit timeout",
            query_timeouts_total.clone(),
        );

        let query_gate_rejections_total = Counter::default();
        registry.register(
            "flight_sql_query_gate_rejections_total",
            "Queries rejected at concurrency gate",
            query_gate_rejections_total.clone(),
        );

        Self {
            requests_total,
            request_duration_seconds,
            active_requests,
            errors_total,
            pool_active_connections,
            pool_borrows_total,
            pool_borrow_errors_total,
            pool_size,
            prepared_statements_active,
            transactions_active,
            transactions_total,
            transactions_expired_total,
            auth_attempts_total,
            auth_failures_total,
            auth_lockouts_total,
            catalog_version,
            catalog_syncs_total,
            catalog_sync_errors_total,
            query_timeouts_total,
            query_gate_rejections_total,
        }
    }

    /// Record a completed request.
    pub fn record_request(&self, method: &str, status: &str, duration_secs: f64) {
        let labels = RequestLabels {
            method: method.to_string(),
            status: status.to_string(),
        };
        self.requests_total.get_or_create(&labels).inc();
        self.request_duration_seconds
            .get_or_create(&labels)
            .observe(duration_secs);
    }

    /// Record an error.
    pub fn record_error(&self, error_type: &str) {
        let labels = ErrorLabels {
            error_type: error_type.to_string(),
        };
        self.errors_total.get_or_create(&labels).inc();
    }
}

/// Shared handle to the metrics registry, used by the /metrics endpoint.
#[derive(Clone)]
pub struct MetricsState {
    pub registry: Arc<std::sync::Mutex<Registry>>,
    pub metrics: ServerMetrics,
}

impl MetricsState {
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let metrics = ServerMetrics::new(&mut registry);
        Self {
            registry: Arc::new(std::sync::Mutex::new(registry)),
            metrics,
        }
    }

    /// Encode all metrics in OpenMetrics text format.
    pub fn encode(&self) -> String {
        let registry = self.registry.lock().unwrap();
        let mut buf = String::new();
        prometheus_client::encoding::text::encode(&mut buf, &registry).unwrap();
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_state_new() {
        let state = MetricsState::new();
        let output = state.encode();
        // Should contain at least the EOF marker
        assert!(output.contains("flight_sql_requests"));
    }

    #[test]
    fn test_record_request() {
        let state = MetricsState::new();
        state.metrics.record_request("GetFlightInfo", "ok", 0.015);
        state.metrics.record_request("GetFlightInfo", "ok", 0.025);
        state.metrics.record_request("DoGet", "error", 0.100);

        let output = state.encode();
        assert!(output.contains("flight_sql_requests_total"));
        assert!(output.contains("flight_sql_request_duration_seconds"));
    }

    #[test]
    fn test_record_error() {
        let state = MetricsState::new();
        state.metrics.record_error("timeout");
        state.metrics.record_error("auth");

        let output = state.encode();
        assert!(output.contains("flight_sql_errors_total"));
    }

    #[test]
    fn test_gauge_inc_dec() {
        let state = MetricsState::new();
        state.metrics.active_requests.inc();
        state.metrics.active_requests.inc();
        state.metrics.active_requests.dec();

        let output = state.encode();
        assert!(output.contains("flight_sql_active_requests"));
    }

    #[test]
    fn test_pool_metrics() {
        let state = MetricsState::new();
        state.metrics.pool_size.set(8);
        state.metrics.pool_borrows_total.inc();
        state.metrics.pool_active_connections.inc();

        let output = state.encode();
        assert!(output.contains("flight_sql_pool_size"));
        assert!(output.contains("flight_sql_pool_borrows_total"));
    }

    #[test]
    fn test_auth_metrics() {
        let state = MetricsState::new();
        state.metrics.auth_attempts_total.inc();
        state.metrics.auth_failures_total.inc();

        let output = state.encode();
        assert!(output.contains("flight_sql_auth_attempts_total"));
        assert!(output.contains("flight_sql_auth_failures_total"));
    }
}
