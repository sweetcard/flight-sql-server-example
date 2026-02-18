//! Tower middleware for automatic gRPC RED metrics (Rate, Errors, Duration).
//! Records per-method request counts, error counts, and latency histograms.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use futures::Future;
use tower::{Layer, Service};

use crate::metrics::ServerMetrics;

/// Tower Layer that wraps services with metrics recording.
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

/// Tower Service that records RED metrics for each request.
#[derive(Clone)]
pub struct MetricsMiddleware<S> {
    inner: S,
    metrics: ServerMetrics,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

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

        // Extract gRPC method from the URI path.
        // gRPC paths are formatted as "/package.Service/Method"
        let method = extract_grpc_method(req.uri().path());

        metrics.active_requests.inc();
        let start = Instant::now();

        Box::pin(async move {
            let response = inner.call(req).await;
            let duration = start.elapsed().as_secs_f64();
            metrics.active_requests.dec();

            match &response {
                Ok(resp) => {
                    // Extract gRPC status from response headers (trailer in gRPC-Web, header for errors)
                    let grpc_status = resp
                        .headers()
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("0"); // 0 = OK

                    let status_str = grpc_status_name(grpc_status);
                    metrics.record_request(&method, status_str, duration);

                    // Record as error if not OK
                    if grpc_status != "0" {
                        metrics.record_error(status_str);
                    }
                }
                Err(_) => {
                    // Transport-level error (not gRPC)
                    metrics.record_request(&method, "transport_error", duration);
                    metrics.record_error("transport_error");
                }
            }

            response
        })
    }
}

/// Extract the gRPC method name from a URI path.
/// Input: "/arrow.flight.protocol.FlightService/DoGet"
/// Output: "DoGet"
fn extract_grpc_method(path: &str) -> String {
    path.rsplit_once('/')
        .map(|(_, method)| method.to_string())
        .unwrap_or_else(|| path.to_string())
}

/// Map gRPC status code to a human-readable name.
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

    #[test]
    fn test_extract_grpc_method() {
        assert_eq!(
            extract_grpc_method("/arrow.flight.protocol.FlightService/DoGet"),
            "DoGet"
        );
        assert_eq!(
            extract_grpc_method("/arrow.flight.protocol.FlightService/Handshake"),
            "Handshake"
        );
        assert_eq!(extract_grpc_method("/package.Service/Method"), "Method");
        assert_eq!(extract_grpc_method("no-slash"), "no-slash");
    }

    #[test]
    fn test_grpc_status_name() {
        assert_eq!(grpc_status_name("0"), "OK");
        assert_eq!(grpc_status_name("4"), "DEADLINE_EXCEEDED");
        assert_eq!(grpc_status_name("13"), "INTERNAL");
        assert_eq!(grpc_status_name("16"), "UNAUTHENTICATED");
        assert_eq!(grpc_status_name("99"), "UNKNOWN");
    }
}
