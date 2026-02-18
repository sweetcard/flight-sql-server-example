use std::task::{Context, Poll};

use http::{Request, Response};
use tower::{Layer, Service};
use tracing::Instrument;

/// Header name for correlation/request ID.
const CORRELATION_HEADER: &str = "x-request-id";

/// Tower Layer that adds a correlation ID to each request's tracing span.
/// If the incoming request has an `x-request-id` header, it is reused;
/// otherwise a new UUID v4 is generated.
#[derive(Clone, Debug)]
pub struct CorrelationLayer;

impl<S> Layer<S> for CorrelationLayer {
    type Service = CorrelationMiddleware<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CorrelationMiddleware { inner }
    }
}

/// Middleware that injects correlation ID into tracing context.
#[derive(Clone, Debug)]
pub struct CorrelationMiddleware<S> {
    inner: S,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for CorrelationMiddleware<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        // Extract or generate correlation ID
        let request_id = req
            .headers()
            .get(CORRELATION_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        // Extract gRPC method path for logging
        let method = req.uri().path().to_string();

        let mut svc = self.inner.clone();
        let span = tracing::info_span!(
            "request",
            request_id = %request_id,
            method = %method,
        );
        Box::pin(async move { svc.call(req).await }.instrument(span))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_correlation_header_name() {
        assert_eq!(CORRELATION_HEADER, "x-request-id");
    }

    #[test]
    fn test_correlation_layer_creates_middleware() {
        // Verify the layer can be constructed (type system check)
        let _layer = CorrelationLayer;
    }
}
