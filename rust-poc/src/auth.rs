use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::Engine as _;
use futures::Future;
use hkdf::Hkdf;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tower::{Layer, Service};

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub exp: usize,
}

/// Derived cryptographic keys from the master secret via HKDF-SHA256.
#[derive(Clone)]
pub struct DerivedKeys {
    pub jwt_signing_key: Vec<u8>,
    pub ticket_hmac_key: Vec<u8>,
}

#[derive(Clone)]
pub struct AuthConfig {
    pub username: String,
    pub password: String,
    pub secret: String,
    /// Derived keys computed once from the master secret.
    pub keys: DerivedKeys,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

impl AuthConfig {
    /// Create a new AuthConfig, deriving cryptographic keys from the secret via HKDF-SHA256.
    pub fn new(username: String, password: String, secret: String) -> Self {
        let keys = derive_keys(&secret);
        Self {
            username,
            password,
            secret,
            keys,
        }
    }

    pub fn issue_token(&self, username: &str) -> Result<String, String> {
        let exp = now_secs() + 3600;
        let claims = Claims {
            sub: username.to_string(),
            exp: exp as usize,
        };
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(&self.keys.jwt_signing_key),
        )
        .map_err(|e| format!("JWT encode error: {e}"))
    }

    pub fn validate_token(&self, token: &str) -> Result<String, String> {
        let data = decode::<Claims>(
            token,
            &DecodingKey::from_secret(&self.keys.jwt_signing_key),
            &Validation::default(),
        )
        .map_err(|e| format!("Invalid token: {e}"))?;
        Ok(data.claims.sub)
    }

    /// Validate username and password using constant-time comparison.
    pub fn validate_credentials(&self, user: &str, pass: &str) -> bool {
        constant_time_eq(user.as_bytes(), self.username.as_bytes())
            & constant_time_eq(pass.as_bytes(), self.password.as_bytes())
    }
}

/// Derive keys from a master secret using HKDF-SHA256.
fn derive_keys(secret: &str) -> DerivedKeys {
    let hk = Hkdf::<Sha256>::new(None, secret.as_bytes());

    let mut jwt_key = vec![0u8; 32];
    hk.expand(b"jwt-sign", &mut jwt_key)
        .expect("HKDF expand for jwt-sign");

    let mut ticket_key = vec![0u8; 32];
    hk.expand(b"ticket-hmac", &mut ticket_key)
        .expect("HKDF expand for ticket-hmac");

    DerivedKeys {
        jwt_signing_key: jwt_key,
        ticket_hmac_key: ticket_key,
    }
}

/// Constant-time byte comparison to prevent timing attacks.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.ct_eq(b).into()
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

// ---- Rate Limiter ----

const RATE_LIMIT_MAX_FAILURES: usize = 10;
const RATE_LIMIT_WINDOW_SECS: u64 = 60;
const RATE_LIMIT_LOCKOUT_SECS: u64 = 300;

/// Sliding window rate limiter with lockout for auth failures.
#[derive(Debug)]
pub struct RateLimiter {
    failures: VecDeque<Instant>,
    locked_until: Option<Instant>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self {
            failures: VecDeque::new(),
            locked_until: None,
        }
    }

    /// Check if rate limit allows a request. Returns Ok(()) if allowed, Err(msg) if blocked.
    pub fn check(&mut self) -> Result<(), String> {
        let now = Instant::now();

        // Check lockout
        if let Some(until) = self.locked_until {
            if now < until {
                let remaining = until.duration_since(now).as_secs();
                return Err(format!("Rate limited: locked out for {}s", remaining));
            }
            // Lockout expired — reset
            self.locked_until = None;
            self.failures.clear();
        }

        Ok(())
    }

    /// Record a failed authentication attempt.
    pub fn record_failure(&mut self) {
        let now = Instant::now();
        let window = Duration::from_secs(RATE_LIMIT_WINDOW_SECS);

        // Purge old entries outside the window
        while let Some(&front) = self.failures.front() {
            if now.duration_since(front) > window {
                self.failures.pop_front();
            } else {
                break;
            }
        }

        self.failures.push_back(now);

        // Check if threshold exceeded
        if self.failures.len() >= RATE_LIMIT_MAX_FAILURES {
            self.locked_until = Some(now + Duration::from_secs(RATE_LIMIT_LOCKOUT_SECS));
            tracing::warn!("Rate limiter: lockout triggered ({RATE_LIMIT_LOCKOUT_SECS}s)");
        }
    }
}

// ---- Tower Layer ----

#[derive(Debug, Clone)]
pub struct AuthLayer {
    pub config: Arc<AuthConfig>,
    pub rate_limiter: Arc<tokio::sync::Mutex<RateLimiter>>,
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        AuthMiddleware {
            inner: service,
            config: self.config.clone(),
            rate_limiter: self.rate_limiter.clone(),
        }
    }
}

// ---- Tower Service Middleware ----

#[derive(Debug, Clone)]
pub struct AuthMiddleware<S> {
    inner: S,
    config: Arc<AuthConfig>,
    rate_limiter: Arc<tokio::sync::Mutex<RateLimiter>>,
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
        let rate_limiter = self.rate_limiter.clone();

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
                    // Check rate limit before password validation
                    {
                        let mut rl = rate_limiter.lock().await;
                        if let Err(msg) = rl.check() {
                            return Ok(grpc_unauthenticated(&msg));
                        }
                    }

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
                        if config.validate_credentials(user, pass) {
                            if let Ok(token) = config.issue_token(user) {
                                bearer_token_for_response = Some(token);
                            }
                        } else {
                            // Record failure for rate limiting
                            rate_limiter.lock().await.record_failure();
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
        AuthConfig::new(
            "test_user".to_string(),
            "test_pass".to_string(),
            "test_secret_key_12345".to_string(),
        )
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

        let other_config = AuthConfig::new(
            "test_user".to_string(),
            "test_pass".to_string(),
            "wrong_secret_key".to_string(),
        );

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

    // ---- Constant-time compare tests ----

    #[test]
    fn test_constant_time_eq_equal() {
        assert!(constant_time_eq(b"hello", b"hello"));
    }

    #[test]
    fn test_constant_time_eq_not_equal() {
        assert!(!constant_time_eq(b"hello", b"world"));
    }

    #[test]
    fn test_constant_time_eq_different_lengths() {
        assert!(!constant_time_eq(b"short", b"longer_string"));
    }

    #[test]
    fn test_constant_time_eq_empty() {
        assert!(constant_time_eq(b"", b""));
    }

    // ---- Credential validation tests ----

    #[test]
    fn test_validate_credentials_correct() {
        let config = test_config();
        assert!(config.validate_credentials("test_user", "test_pass"));
    }

    #[test]
    fn test_validate_credentials_wrong_password() {
        let config = test_config();
        assert!(!config.validate_credentials("test_user", "wrong_pass"));
    }

    #[test]
    fn test_validate_credentials_wrong_username() {
        let config = test_config();
        assert!(!config.validate_credentials("wrong_user", "test_pass"));
    }

    #[test]
    fn test_validate_credentials_both_wrong() {
        let config = test_config();
        assert!(!config.validate_credentials("wrong_user", "wrong_pass"));
    }

    // ---- HKDF key derivation tests ----

    #[test]
    fn test_derived_keys_deterministic() {
        let keys1 = derive_keys("my-secret");
        let keys2 = derive_keys("my-secret");
        assert_eq!(keys1.jwt_signing_key, keys2.jwt_signing_key);
        assert_eq!(keys1.ticket_hmac_key, keys2.ticket_hmac_key);
    }

    #[test]
    fn test_derived_keys_different_secrets() {
        let keys1 = derive_keys("secret-a");
        let keys2 = derive_keys("secret-b");
        assert_ne!(keys1.jwt_signing_key, keys2.jwt_signing_key);
        assert_ne!(keys1.ticket_hmac_key, keys2.ticket_hmac_key);
    }

    #[test]
    fn test_derived_keys_jwt_and_ticket_differ() {
        let keys = derive_keys("my-secret");
        assert_ne!(keys.jwt_signing_key, keys.ticket_hmac_key);
    }

    #[test]
    fn test_derived_key_lengths() {
        let keys = derive_keys("my-secret");
        assert_eq!(keys.jwt_signing_key.len(), 32);
        assert_eq!(keys.ticket_hmac_key.len(), 32);
    }

    // ---- Rate limiter tests ----

    #[test]
    fn test_rate_limiter_allows_initially() {
        let mut rl = RateLimiter::new();
        assert!(rl.check().is_ok());
    }

    #[test]
    fn test_rate_limiter_allows_under_threshold() {
        let mut rl = RateLimiter::new();
        for _ in 0..(RATE_LIMIT_MAX_FAILURES - 1) {
            rl.record_failure();
        }
        assert!(rl.check().is_ok());
    }

    #[test]
    fn test_rate_limiter_locks_at_threshold() {
        let mut rl = RateLimiter::new();
        for _ in 0..RATE_LIMIT_MAX_FAILURES {
            rl.record_failure();
        }
        assert!(rl.check().is_err());
    }

    #[test]
    fn test_rate_limiter_lockout_message() {
        let mut rl = RateLimiter::new();
        for _ in 0..RATE_LIMIT_MAX_FAILURES {
            rl.record_failure();
        }
        let err = rl.check().unwrap_err();
        assert!(err.contains("Rate limited"));
    }
}
