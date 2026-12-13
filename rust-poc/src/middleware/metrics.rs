use std::sync::Arc;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{exponential_buckets, Histogram};
use prometheus_client::registry::Registry;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RequestLabels {
    pub method: String,
    pub status: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct ErrorLabels {
    pub error_type: String,
}

/// Core server metrics exposed via Prometheus `/metrics`.
#[derive(Clone)]
pub struct ServerMetrics {
    pub requests_total: Family<RequestLabels, Counter>,
    pub request_duration_seconds: Family<RequestLabels, Histogram>,
    pub active_requests: Gauge,
    pub errors_total: Family<ErrorLabels, Counter>,

    pub pool_active_connections: Gauge,
    pub pool_borrows_total: Counter,
    pub pool_borrow_errors_total: Counter,
    pub pool_size: Gauge,

    pub prepared_statements_active: Gauge,

    pub transactions_active: Gauge,
    pub transactions_total: Counter,
    pub transactions_expired_total: Counter,

    pub auth_attempts_total: Counter,
    pub auth_failures_total: Counter,

    pub catalog_version: Gauge,
    pub catalog_syncs_total: Counter,
    pub catalog_sync_errors_total: Counter,
    pub catalog_broken_views_count: Gauge,
    pub catalog_sync_lag_seconds: Gauge,

    pub query_timeouts_total: Counter,
    pub query_gate_rejections_total: Counter,
    pub binder_prepare_starts: Counter,
    pub spool_bytes: Gauge,
}

impl ServerMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let requests_total = Family::<RequestLabels, Counter>::default();
        // prometheus-client 0.22 automatically appends `_total` to Counter names on text encode (FA-P2-06)
        registry.register("flight_sql_requests", "Total gRPC requests", requests_total.clone());

        let request_duration_seconds = Family::<RequestLabels, Histogram>::new_with_constructor(
            || Histogram::new(exponential_buckets(0.001, 2.0, 15)),
        );
        registry.register(
            "flight_sql_request_duration_seconds",
            "Request latency in seconds",
            request_duration_seconds.clone(),
        );

        let active_requests = Gauge::default();
        registry.register("flight_sql_active_requests", "Currently active gRPC requests", active_requests.clone());

        let errors_total = Family::<ErrorLabels, Counter>::default();
        registry.register("flight_sql_errors", "Total errors by type", errors_total.clone());

        let pool_active_connections = Gauge::default();
        registry.register("flight_sql_pool_active_connections", "Active pool connections", pool_active_connections.clone());

        let pool_borrows_total = Counter::default();
        registry.register("flight_sql_pool_borrows", "Total pool borrows", pool_borrows_total.clone());

        let pool_borrow_errors_total = Counter::default();
        registry.register("flight_sql_pool_borrow_errors", "Pool borrow failures", pool_borrow_errors_total.clone());

        let pool_size = Gauge::default();
        registry.register("flight_sql_pool_size", "Configured pool size", pool_size.clone());

        let prepared_statements_active = Gauge::default();
        registry.register("flight_sql_prepared_statements_active", "Active prepared statements", prepared_statements_active.clone());

        let transactions_active = Gauge::default();
        registry.register("flight_sql_transactions_active", "Active transactions", transactions_active.clone());

        let transactions_total = Counter::default();
        registry.register("flight_sql_transactions", "Total transactions created", transactions_total.clone());

        let transactions_expired_total = Counter::default();
        registry.register("flight_sql_transactions_expired", "Transactions expired by TTL", transactions_expired_total.clone());

        let auth_attempts_total = Counter::default();
        registry.register("flight_sql_auth_attempts", "Total auth attempts", auth_attempts_total.clone());

        let auth_failures_total = Counter::default();
        registry.register("flight_sql_auth_failures", "Auth failures", auth_failures_total.clone());

        let catalog_version = Gauge::default();
        registry.register("flight_sql_catalog_version", "Current catalog revision", catalog_version.clone());

        let catalog_syncs_total = Counter::default();
        registry.register("flight_sql_catalog_syncs", "Total catalog sync attempts", catalog_syncs_total.clone());

        let catalog_sync_errors_total = Counter::default();
        registry.register("flight_sql_catalog_sync_errors", "Catalog sync failures", catalog_sync_errors_total.clone());

        let catalog_broken_views_count = Gauge::default();
        registry.register(
            "flight_sql_catalog_broken_views_count",
            "Quarantined broken views during catalog sync",
            catalog_broken_views_count.clone(),
        );

        let catalog_sync_lag_seconds = Gauge::default();
        registry.register(
            "flight_sql_catalog_sync_lag_seconds",
            "Seconds since last successful catalog sync",
            catalog_sync_lag_seconds.clone(),
        );

        let query_timeouts_total = Counter::default();
        registry.register("flight_sql_query_timeouts", "Queries that hit timeout", query_timeouts_total.clone());

        let binder_prepare_starts = Counter::default();
        registry.register("flight_sql_binder_prepare_starts", "Restricted statements entering the DuckDB binder", binder_prepare_starts.clone());

        let query_gate_rejections_total = Counter::default();
        registry.register("flight_sql_query_gate_rejections", "Queries rejected at concurrency gate", query_gate_rejections_total.clone());

        let spool_bytes = Gauge::default();
        registry.register("flight_sql_spool_bytes", "Current bytes held in unpreparable query result spool", spool_bytes.clone());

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
            catalog_version,
            catalog_syncs_total,
            catalog_sync_errors_total,
            catalog_broken_views_count,
            catalog_sync_lag_seconds,
            query_timeouts_total,
            query_gate_rejections_total,
            binder_prepare_starts,
            spool_bytes,
        }
    }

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

    pub fn record_error(&self, error_type: &str) {
        let labels = ErrorLabels {
            error_type: error_type.to_string(),
        };
        self.errors_total.get_or_create(&labels).inc();
    }
}

#[derive(Clone)]
pub struct MetricsState {
    pub execution_budget: Option<Arc<crate::engine::spool::MemoryBudget>>,
    execution_bytes: Gauge,
    pub registry: Arc<std::sync::Mutex<Registry>>,
    pub metrics: ServerMetrics,
}

impl MetricsState {
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let metrics = ServerMetrics::new(&mut registry);
        let execution_bytes = Gauge::default();
        registry.register(
            "flight_sql_execution_bytes",
            "Current execution memory reservations in bytes",
            execution_bytes.clone(),
        );
        Self {
            execution_budget: None,
            execution_bytes,
            registry: Arc::new(std::sync::Mutex::new(registry)),
            metrics,
        }
    }

    pub fn encode(&self) -> String {
        let registry = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(budget) = &self.execution_budget {
            self.execution_bytes.set(budget.used_bytes() as i64);
        }
        let mut buf = String::new();
        let _ = prometheus_client::encoding::text::encode(&mut buf, &registry);
        buf
    }
}
