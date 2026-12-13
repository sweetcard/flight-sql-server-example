use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::Engine as _;
use futures::Future;
use hkdf::Hkdf;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tower::{Layer, Service};

use crate::middleware::metrics::ServerMetrics;

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub exp: usize,
    #[serde(default = "default_role")]
    pub role: String,
}

fn default_role() -> String {
    "user".to_string()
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
    pub admin_username: Option<String>,
    pub admin_password: Option<String>,
    pub jwt_ttl_secs: u64,
    pub keys: DerivedKeys,
    pub keys_previous: Option<DerivedKeys>,
    pub previous_expires_at: Option<u64>,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("username", &"[REDACTED]")
            .field("password", &"[REDACTED]")
            .field("admin_password", &self.admin_password.as_ref().map(|_| "[REDACTED]"))
            .field("jwt_ttl_secs", &self.jwt_ttl_secs)
            .field("has_previous_keys", &self.keys_previous.is_some())
            .finish()
    }
}

/// Result of successful credential or JWT validation, propagated via HTTP request extensions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthResult {
    pub username: String,
    pub role: String,
}

impl AuthConfig {
    pub fn new(username: String, password: String, secret: String, jwt_ttl_secs: u64) -> Self {
        let keys = derive_keys(&secret);
        Self {
            username,
            password,
            admin_username: None,
            admin_password: None,
            jwt_ttl_secs: jwt_ttl_secs.max(60),
            keys,
            keys_previous: None,
            previous_expires_at: None,
        }
    }

    pub fn with_admin_username(mut self, name: Option<String>) -> Self {
        self.admin_username = name;
        self
    }

    pub fn with_admin_password(mut self, admin_password: &str) -> Self {
        if !admin_password.is_empty() {
            self.admin_password = Some(admin_password.to_string());
        }
        self
    }

    pub fn with_previous_secret(mut self, previous_secret: &str) -> Self {
        if !previous_secret.is_empty() {
            self.keys_previous = Some(derive_keys(previous_secret));
        }
        self
    }

    /// Optional Unix epoch deadline (seconds) after which `keys_previous` is automatically revoked (FA-P1-13).
    pub fn with_previous_secret_expiry(mut self, expires_at: u64) -> Self {
        if expires_at > 0 {
            self.previous_expires_at = Some(expires_at);
        }
        self
    }

    pub fn issue_token(&self, username: &str, role: &str) -> Result<String, String> {
        let exp = now_secs() + self.jwt_ttl_secs;
        let claims = Claims {
            sub: username.to_string(),
            exp: exp as usize,
            role: role.to_string(),
        };
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(&self.keys.jwt_signing_key),
        )
        .map_err(|e| format!("JWT encode error: {e}"))
    }

    pub fn validate_token(&self, token: &str) -> Result<AuthResult, String> {
        let current_result = decode::<Claims>(
            token,
            &DecodingKey::from_secret(&self.keys.jwt_signing_key),
            &Validation::default(),
        );
        if let Ok(data) = current_result {
            return Ok(AuthResult {
                username: data.claims.sub,
                role: data.claims.role,
            });
        }
        if let Some(ref prev_keys) = self.keys_previous {
            let prev_active = self
                .previous_expires_at
                .map(|exp| now_secs() < exp)
                .unwrap_or(true);
            if prev_active {
                if let Ok(data) = decode::<Claims>(
                    token,
                    &DecodingKey::from_secret(&prev_keys.jwt_signing_key),
                    &Validation::default(),
                ) {
                    return Ok(AuthResult {
                        username: data.claims.sub,
                        role: data.claims.role,
                    });
                }
            }
        }
        Err(current_result.unwrap_err().to_string())
    }

    pub fn validate_credentials(&self, user: &str, pass: &str) -> Option<String> {
        let user_ok = constant_time_eq(user.as_bytes(), self.username.as_bytes());
        if let Some(ref admin_pass) = self.admin_password {
            let admin_ok = constant_time_eq(pass.as_bytes(), admin_pass.as_bytes());
            let expected = self.admin_username.as_ref().unwrap_or(&self.username);
            if constant_time_eq(user.as_bytes(), expected.as_bytes()) & admin_ok {
                return Some("admin".to_string());
            }
        }
        let pass_ok = constant_time_eq(pass.as_bytes(), self.password.as_bytes());
        if user_ok & pass_ok {
            return Some("user".to_string());
        }
        None
    }
}

pub fn derive_keys(secret: &str) -> DerivedKeys {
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

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.ct_eq(b).into()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Non-blocking exponential backoff throttle for failed auth attempts.
/// Unlike a global 5-minute hard lockout, valid service credentials are NEVER locked out by a noisy caller.
#[derive(Debug, Default)]
pub struct AuthThrottle {
    consecutive_failures: AtomicU32,
}

impl AuthThrottle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_success(&self) {
        self.consecutive_failures.store(0, Ordering::Relaxed);
    }

    /// Record an auth failure and return the delay to sleep before replying UNAUTHENTICATED.
    pub fn record_failure_delay(&self) -> Duration {
        let n = self.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1;
        if n <= 3 {
            Duration::from_millis(0)
        } else {
            let shift = (n - 4).min(4);
            Duration::from_millis(100u64 << shift) // 100ms, 200ms, 400ms, 800ms, capped at 1600ms
        }
    }
}

#[derive(Clone)]
pub struct AuthLayer {
    pub config: Arc<AuthConfig>,
    pub throttle: Arc<AuthThrottle>,
    pub metrics: ServerMetrics,
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        AuthMiddleware {
            inner: service,
            config: self.config.clone(),
            throttle: self.throttle.clone(),
            metrics: self.metrics.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AuthMiddleware<S> {
    inner: S,
    config: Arc<AuthConfig>,
    throttle: Arc<AuthThrottle>,
    metrics: ServerMetrics,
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

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let config = self.config.clone();
        let throttle = self.throttle.clone();
        let metrics = self.metrics.clone();

        Box::pin(async move {
            let auth_header = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());

            let path = req.uri().path().to_string();
            let is_handshake = path.contains("Handshake");

            let mut bearer_token_for_response = None;
            let mut auth_result: Option<AuthResult> = None;

            match auth_header.as_deref() {
                Some(h) if h.starts_with("Basic ") => {
                    metrics.auth_attempts_total.inc();
                    let encoded = &h[6..];
                    const LENIENT: GeneralPurpose = GeneralPurpose::new(
                        &base64::alphabet::STANDARD,
                        GeneralPurposeConfig::new()
                            .with_decode_padding_mode(DecodePaddingMode::Indifferent),
                    );
                    let decoded = LENIENT.decode(encoded).unwrap_or_default();
                    let creds = String::from_utf8(decoded).unwrap_or_default();

                    if let Some((user, pass)) = creds.split_once(':') {
                        if let Some(role) = config.validate_credentials(user, pass) {
                            throttle.record_success();
                            if let Ok(token) = config.issue_token(user, &role) {
                                bearer_token_for_response = Some(token);
                            }
                            auth_result = Some(AuthResult {
                                username: user.to_string(),
                                role,
                            });
                        } else {
                            metrics.auth_failures_total.inc();
                            let delay = throttle.record_failure_delay();
                            if !delay.is_zero() {
                                tokio::time::sleep(delay).await;
                            }
                            return Ok(grpc_unauthenticated("Invalid credentials"));
                        }
                    } else {
                        metrics.auth_failures_total.inc();
                        return Ok(grpc_unauthenticated("Malformed Basic auth"));
                    }
                }
                Some(h) if h.starts_with("Bearer ") => {
                    let token = &h[7..];
                    match config.validate_token(token) {
                        Ok(result) => {
                            auth_result = Some(result);
                        }
                        Err(e) => {
                            metrics.auth_failures_total.inc();
                            return Ok(grpc_unauthenticated(&e));
                        }
                    }
                }
                _ => {
                    if !is_handshake {
                        return Ok(grpc_unauthenticated("Missing authorization header"));
                    }
                }
            }

            if let Some(result) = auth_result {
                req.extensions_mut().insert(result);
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

fn grpc_unauthenticated(msg: &str) -> http::Response<tonic::body::Body> {
    http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .header("grpc-status", "16")
        .header("grpc-message", msg)
        .body(tonic::body::Body::default())
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_jwt_and_key_rotation() {
        let old = AuthConfig::new("u".into(), "p".into(), "old-secret-32-bytes-xxxxxxxxxxxx".into(), 3600);
        let tok = old.issue_token("u", "admin").unwrap();

        let new_cfg = AuthConfig::new("u".into(), "p".into(), "new-secret-32-bytes-yyyyyyyyyyyy".into(), 3600)
            .with_previous_secret("old-secret-32-bytes-xxxxxxxxxxxx");
        let res = new_cfg.validate_token(&tok).unwrap();
        assert_eq!(res.username, "u");
        assert_eq!(res.role, "admin");

        // FA-P1-13: Expired previous key immediately revokes old tokens
        let expired_cfg = AuthConfig::new("u".into(), "p".into(), "new-secret-32-bytes-yyyyyyyyyyyy".into(), 3600)
            .with_previous_secret("old-secret-32-bytes-xxxxxxxxxxxx")
            .with_previous_secret_expiry(1);
        assert!(expired_cfg.validate_token(&tok).is_err());
    }

    #[test]
    fn test_throttle_backoff_capped_no_lockout() {
        let t = AuthThrottle::new();
        assert_eq!(t.record_failure_delay(), Duration::ZERO);
        assert_eq!(t.record_failure_delay(), Duration::ZERO);
        assert_eq!(t.record_failure_delay(), Duration::ZERO);
        assert_eq!(t.record_failure_delay(), Duration::from_millis(100));
        assert_eq!(t.record_failure_delay(), Duration::from_millis(200));
        t.record_success();
        assert_eq!(t.record_failure_delay(), Duration::ZERO);
    }
}


#[test]
fn wave1_admin_pair() {
    let legacy = AuthConfig::new("reader".into(), "one".into(), "k".repeat(32), 60)
        .with_admin_password("two");
    assert_eq!(legacy.validate_credentials("reader", "two").as_deref(), Some("admin"));
    let split = legacy.with_admin_username(Some("ops".into()));
    for (user, pass, role) in [("reader", "one", "user"), ("ops", "two", "admin")] {
        assert_eq!(split.validate_credentials(user, pass).as_deref(), Some(role));
        let claims = split.validate_token(&split.issue_token(user, role).unwrap()).unwrap();
        assert_eq!((claims.username.as_str(), claims.role.as_str()), (user, role));
    }
    assert!(split.validate_credentials("reader", "two").is_none());
    assert!(split.validate_credentials("ops", "one").is_none());
}
