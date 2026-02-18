use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;

use crate::metrics::MetricsState;

/// Combined state for health + metrics endpoints.
#[derive(Clone)]
pub struct HealthState {
    pub ready: Arc<AtomicBool>,
    pub metrics: Option<MetricsState>,
}

impl HealthState {
    pub fn new() -> Self {
        Self {
            ready: Arc::new(AtomicBool::new(true)),
            metrics: None,
        }
    }

    pub fn with_metrics(metrics: MetricsState) -> Self {
        Self {
            ready: Arc::new(AtomicBool::new(true)),
            metrics: Some(metrics),
        }
    }

    pub fn set_ready(&self, val: bool) {
        self.ready.store(val, Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }
}

/// GET /healthz — liveness probe. Always returns 200.
async fn healthz() -> StatusCode {
    StatusCode::OK
}

/// GET /ready — readiness probe. Returns 200 if ready, 503 otherwise.
async fn ready(State(state): State<HealthState>) -> StatusCode {
    if state.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// GET /metrics — Prometheus OpenMetrics text format.
async fn metrics_handler(State(state): State<HealthState>) -> impl IntoResponse {
    match &state.metrics {
        Some(m) => {
            let body = m.encode();
            (
                StatusCode::OK,
                [("content-type", "application/openmetrics-text; version=1.0.0; charset=utf-8")],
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

/// Build the health check + metrics router.
pub fn health_router(state: HealthState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
}

/// Start the health check HTTP server on the specified port.
pub async fn serve_health(port: u16, state: HealthState) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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
    use axum::body::Body;
    use http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_healthz_always_200() {
        let state = HealthState::new();
        let app = health_router(state);

        let req = Request::builder()
            .uri("/healthz")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_ready_200_when_ready() {
        let state = HealthState::new();
        state.set_ready(true);
        let app = health_router(state);

        let req = Request::builder()
            .uri("/ready")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_ready_503_when_not_ready() {
        let state = HealthState::new();
        state.set_ready(false);
        let app = health_router(state);

        let req = Request::builder()
            .uri("/ready")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn test_health_state_default_ready() {
        let state = HealthState::new();
        assert!(state.is_ready());
    }

    #[test]
    fn test_health_state_toggle() {
        let state = HealthState::new();
        state.set_ready(false);
        assert!(!state.is_ready());
        state.set_ready(true);
        assert!(state.is_ready());
    }

    #[tokio::test]
    async fn test_metrics_endpoint_with_metrics() {
        let metrics_state = MetricsState::new();
        metrics_state.metrics.auth_attempts_total.inc();

        let state = HealthState::with_metrics(metrics_state);
        let app = health_router(state);

        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("flight_sql_auth_attempts_total"));
    }

    #[tokio::test]
    async fn test_metrics_endpoint_without_metrics() {
        let state = HealthState::new();
        let app = health_router(state);

        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}
