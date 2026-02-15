use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::Engine as _;
use futures::Future;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use tower::{Layer, Service};

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub exp: usize,
}

#[derive(Debug, Clone)]
pub struct AuthConfig {
    pub username: String,
    pub password: String,
    pub secret: String,
}

impl AuthConfig {
    pub fn issue_token(&self, username: &str) -> Result<String, String> {
        let exp = now_secs() + 3600;
        let claims = Claims {
            sub: username.to_string(),
            exp: exp as usize,
        };
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(self.secret.as_bytes()),
        )
        .map_err(|e| format!("JWT encode error: {e}"))
    }

    pub fn validate_token(&self, token: &str) -> Result<String, String> {
        let data = decode::<Claims>(
            token,
            &DecodingKey::from_secret(self.secret.as_bytes()),
            &Validation::default(),
        )
        .map_err(|e| format!("Invalid token: {e}"))?;
        Ok(data.claims.sub)
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

// ---- Tower Layer ----

#[derive(Debug, Clone)]
pub struct AuthLayer {
    pub config: Arc<AuthConfig>,
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        AuthMiddleware {
            inner: service,
            config: self.config.clone(),
        }
    }
}

// ---- Tower Service Middleware ----

#[derive(Debug, Clone)]
pub struct AuthMiddleware<S> {
    inner: S,
    config: Arc<AuthConfig>,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

impl<S, ReqBody> Service<http::Request<ReqBody>> for AuthMiddleware<S>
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
        let config = self.config.clone();

        Box::pin(async move {
            let auth_header = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());

            let path = req.uri().path().to_string();
            let is_handshake = path.contains("Handshake");

            let mut bearer_token_for_response = None;

            match auth_header.as_deref() {
                Some(h) if h.starts_with("Basic ") => {
                    let encoded = &h[6..];
                    // Use padding-indifferent decoder: clients may omit '=' padding
                    const LENIENT: GeneralPurpose = GeneralPurpose::new(
                        &base64::alphabet::STANDARD,
                        GeneralPurposeConfig::new()
                            .with_decode_padding_mode(DecodePaddingMode::Indifferent),
                    );
                    let decoded = LENIENT
                        .decode(encoded)
                        .unwrap_or_default();
                    let creds = String::from_utf8(decoded).unwrap_or_default();

                    if let Some((user, pass)) = creds.split_once(':') {
                        if user == config.username && pass == config.password {
                            if let Ok(token) = config.issue_token(user) {
                                bearer_token_for_response = Some(token);
                            }
                        } else {
                            return Ok(grpc_unauthenticated("Invalid credentials"));
                        }
                    } else {
                        return Ok(grpc_unauthenticated("Malformed Basic auth"));
                    }
                }
                Some(h) if h.starts_with("Bearer ") => {
                    let token = &h[7..];
                    if let Err(e) = config.validate_token(token) {
                        return Ok(grpc_unauthenticated(&e));
                    }
                }
                _ => {
                    // No auth header — allow Handshake (which might carry auth in payload)
                    // Reject everything else
                    if !is_handshake {
                        return Ok(grpc_unauthenticated("Missing authorization header"));
                    }
                }
            }

            let mut response = inner.call(req).await?;

            if let Some(token) = bearer_token_for_response {
                response.headers_mut().insert(
                    "authorization",
                    format!("Bearer {}", token).parse().unwrap(),
                );
            }

            Ok(response)
        })
    }
}

/// Build a gRPC UNAUTHENTICATED error response
fn grpc_unauthenticated(msg: &str) -> http::Response<tonic::body::Body> {
    http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .header("grpc-status", "16") // UNAUTHENTICATED
        .header("grpc-message", msg)
        .body(tonic::body::Body::default())
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> AuthConfig {
        AuthConfig {
            username: "test_user".to_string(),
            password: "test_pass".to_string(),
            secret: "test_secret_key_12345".to_string(),
        }
    }

    #[test]
    fn test_issue_and_validate_token() {
        let config = test_config();
        let token = config.issue_token("test_user").unwrap();
        assert!(!token.is_empty());

        let subject = config.validate_token(&token).unwrap();
        assert_eq!(subject, "test_user");
    }

    #[test]
    fn test_issue_token_custom_subject() {
        let config = test_config();
        let token = config.issue_token("admin").unwrap();
        let subject = config.validate_token(&token).unwrap();
        assert_eq!(subject, "admin");
    }

    #[test]
    fn test_validate_token_wrong_secret() {
        let config = test_config();
        let token = config.issue_token("test_user").unwrap();

        let other_config = AuthConfig {
            username: "test_user".to_string(),
            password: "test_pass".to_string(),
            secret: "wrong_secret_key".to_string(),
        };

        let result = other_config.validate_token(&token);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_token_garbage() {
        let config = test_config();
        let result = config.validate_token("not-a-valid-jwt");
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_token_empty() {
        let config = test_config();
        let result = config.validate_token("");
        assert!(result.is_err());
    }

    #[test]
    fn test_grpc_unauthenticated_response() {
        let resp = grpc_unauthenticated("test error");
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers().get("grpc-status").unwrap(), "16");
        assert_eq!(resp.headers().get("grpc-message").unwrap(), "test error");
    }
}
