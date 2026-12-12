use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;

use crate::middleware::metrics::MetricsState;

/// Combined state for health (`/healthz`, `/ready`) and Prometheus `/metrics`.
/// Starts with `ready = false` until extensions, initial catalog sync, and gRPC listener are up.
#[derive(Clone)]
pub struct HealthState {
    pub ready: Arc<AtomicBool>,
    pub catalog_unhealthy: Arc<AtomicBool>,
    pub metrics: Option<MetricsState>,
}

impl HealthState {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self {
            ready: Arc::new(AtomicBool::new(false)),
            catalog_unhealthy: Arc::new(AtomicBool::new(false)),
            metrics: None,
        }
    }

    pub fn with_metrics(metrics: MetricsState) -> Self {
        Self {
            ready: Arc::new(AtomicBool::new(false)),
            catalog_unhealthy: Arc::new(AtomicBool::new(false)),
            metrics: Some(metrics),
        }
    }

    pub fn set_ready(&self, val: bool) {
        self.ready.store(val, Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst) && !self.catalog_unhealthy.load(Ordering::SeqCst)
    }
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

async fn ready(State(state): State<HealthState>) -> StatusCode {
    if state.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics_handler(State(state): State<HealthState>) -> impl IntoResponse {
    match &state.metrics {
        Some(m) => {
            let body = m.encode();
            (
                StatusCode::OK,
                [(
                    "content-type",
                    "application/openmetrics-text; version=1.0.0; charset=utf-8",
                )],
                body,
            )
        }
        None => (
            StatusCode::NOT_FOUND,
            [("content-type", "text/plain; charset=utf-8")],
            "metrics not configured".to_string(),
        ),
    }
}

pub fn health_router(state: HealthState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
}

pub async fn serve_health(
    port: u16,
    state: HealthState,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let app = health_router(state);
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("Health check server listening on {}", addr);
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_health_starts_not_ready() {
        let state = HealthState::new();
        assert!(!state.is_ready());
        state.set_ready(true);
        assert!(state.is_ready());
    }
}
