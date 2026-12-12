use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use futures::Future;
use tower::{Layer, Service};

use crate::middleware::metrics::ServerMetrics;

#[derive(Clone)]
pub struct MetricsLayer {
    metrics: ServerMetrics,
}

impl MetricsLayer {
    pub fn new(metrics: ServerMetrics) -> Self {
        Self { metrics }
    }
}

impl<S> Layer<S> for MetricsLayer {
    type Service = MetricsMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        MetricsMiddleware {
            inner: service,
            metrics: self.metrics.clone(),
        }
    }
}

#[derive(Clone)]
pub struct MetricsMiddleware<S> {
    inner: S,
    metrics: ServerMetrics,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// RAII guard so `active_requests` is decremented even if a request future is cancelled mid-flight (FA-P2-06).
struct ActiveRequestGuard {
    metrics: ServerMetrics,
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.metrics.active_requests.dec();
    }
}

impl<S, ReqBody> Service<http::Request<ReqBody>> for MetricsMiddleware<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<tonic::body::Body>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<ReqBody>) -> Self::Future {
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let metrics = self.metrics.clone();
        let method = normalize_registered_grpc_method(req.uri().path());

        metrics.active_requests.inc();
        // FA-P2-06: Construct ActiveRequestGuard BEFORE returning the future so even a future
        // dropped before its first poll ALWAYS decrements `active_requests`!
        let active_guard = ActiveRequestGuard {
            metrics: metrics.clone(),
        };
        let start = Instant::now();

        Box::pin(async move {
            let _active_guard = active_guard;
            let response = inner.call(req).await;
            let duration = start.elapsed().as_secs_f64();

            match &response {
                Ok(resp) => {
                    let header_status = resp
                        .headers()
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok());
                    // FA-P2-06: For active server-streaming `DoGet` responses (no `grpc-status`
                    // header yet — final status arrives in HTTP/2 trailers when the stream ends),
                    // `GuardedDoGetStream` records the single authoritative final status (`OK`,
                    // `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `CANCELLED`, etc.) once!
                    if method == "DoGet" && header_status.is_none() {
                        // Recorded once by the outer DoGet FlightData stream on completion/error/drop
                    } else {
                        let grpc_status = header_status.unwrap_or("0");
                        let status_str = grpc_status_name(grpc_status);
                        metrics.record_request(method, status_str, duration);
                        if grpc_status != "0" {
                            metrics.record_error(status_str);
                        }
                    }
                }
                Err(_) => {
                    metrics.record_request(method, "transport_error", duration);
                    metrics.record_error("transport_error");
                }
            }

            response
        })
    }
}

/// Whitelist ONLY registered Arrow Flight / Flight SQL gRPC methods (closes FA-P1-11 unbounded cardinality).
/// Any unauthenticated probe to arbitrary unknown paths collapses to `"__unknown__"`.
fn normalize_registered_grpc_method(path: &str) -> &'static str {
    match path {
        "/arrow.flight.protocol.FlightService/Handshake" => "Handshake",
        "/arrow.flight.protocol.FlightService/ListFlights" => "ListFlights",
        "/arrow.flight.protocol.FlightService/GetFlightInfo" => "GetFlightInfo",
        "/arrow.flight.protocol.FlightService/PollFlightInfo" => "PollFlightInfo",
        "/arrow.flight.protocol.FlightService/GetSchema" => "GetSchema",
        "/arrow.flight.protocol.FlightService/DoGet" => "DoGet",
        "/arrow.flight.protocol.FlightService/DoPut" => "DoPut",
        "/arrow.flight.protocol.FlightService/DoExchange" => "DoExchange",
        "/arrow.flight.protocol.FlightService/DoAction" => "DoAction",
        "/arrow.flight.protocol.FlightService/ListActions" => "ListActions",
        _ => "__unknown__",
    }
}

/// Canonical UPPER_SNAKE gRPC status code name shared by HTTP header metrics AND streaming
/// `DoGet` trailer error metrics (closes FA-P2-06 label split between `DeadlineExceeded` and
/// `DEADLINE_EXCEEDED`).
pub fn tonic_code_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "CANCELLED",
        tonic::Code::Unknown => "UNKNOWN",
        tonic::Code::InvalidArgument => "INVALID_ARGUMENT",
        tonic::Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        tonic::Code::NotFound => "NOT_FOUND",
        tonic::Code::AlreadyExists => "ALREADY_EXISTS",
        tonic::Code::PermissionDenied => "PERMISSION_DENIED",
        tonic::Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        tonic::Code::FailedPrecondition => "FAILED_PRECONDITION",
        tonic::Code::Aborted => "ABORTED",
        tonic::Code::OutOfRange => "OUT_OF_RANGE",
        tonic::Code::Unimplemented => "UNIMPLEMENTED",
        tonic::Code::Internal => "INTERNAL",
        tonic::Code::Unavailable => "UNAVAILABLE",
        tonic::Code::DataLoss => "DATA_LOSS",
        tonic::Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

fn grpc_status_name(code: &str) -> &'static str {
    match code {
        "0" => "OK",
        "1" => "CANCELLED",
        "2" => "UNKNOWN",
        "3" => "INVALID_ARGUMENT",
        "4" => "DEADLINE_EXCEEDED",
        "5" => "NOT_FOUND",
        "6" => "ALREADY_EXISTS",
        "7" => "PERMISSION_DENIED",
        "8" => "RESOURCE_EXHAUSTED",
        "9" => "FAILED_PRECONDITION",
        "10" => "ABORTED",
        "11" => "OUT_OF_RANGE",
        "12" => "UNIMPLEMENTED",
        "13" => "INTERNAL",
        "14" => "UNAVAILABLE",
        "15" => "DATA_LOSS",
        "16" => "UNAUTHENTICATED",
        _ => "UNKNOWN",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::middleware::metrics::MetricsState;

    #[test]
    fn test_fa_p1_11_unknown_paths_collapse_to_fixed_series() {
        let state = MetricsState::new();
        for i in 0..500 {
            let path = format!("/evil.service/random_method_{i}");
            let m = normalize_registered_grpc_method(&path);
            assert_eq!(m, "__unknown__");
            state.metrics.record_request(m, "UNAUTHENTICATED", 0.001);
        }
        assert_eq!(
            normalize_registered_grpc_method("/arrow.flight.protocol.FlightService/DoGet"),
            "DoGet"
        );
        state.metrics.record_request("DoGet", "OK", 0.01);

        let text = state.encode();
        // No `_total_total` double suffix (FA-P2-06)
        assert!(text.contains("flight_sql_requests_total{"), "Missing flight_sql_requests_total: {text}");
        assert!(!text.contains("_total_total"), "Double _total suffix leaked: {text}");
        assert!(!text.contains("random_method_0"));
        assert!(text.contains("method=\"__unknown__\""));
    }
}
