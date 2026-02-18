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
    /// User role: "admin" or "user" (default)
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
    /// Optional separate admin password. If set, authenticating with this
    /// password grants the "admin" role (DDL-capable in multi-instance mode).
    pub admin_password: Option<String>,
    pub secret: String,
    /// Derived keys computed once from the master secret.
    pub keys: DerivedKeys,
    /// Previous keys for zero-downtime key rotation.
    /// When set, token/ticket verification tries current keys first, then previous.
    pub keys_previous: Option<DerivedKeys>,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("admin_password", &self.admin_password.as_ref().map(|_| "[REDACTED]"))
            .field("secret", &"[REDACTED]")
            .field("has_previous_keys", &self.keys_previous.is_some())
            .finish()
    }
}

/// Result of successful credential validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthResult {
    pub username: String,
    pub role: String,
}

impl AuthConfig {
    /// Create a new AuthConfig, deriving cryptographic keys from the secret via HKDF-SHA256.
    pub fn new(username: String, password: String, secret: String) -> Self {
        let keys = derive_keys(&secret);
        Self {
            username,
            password,
            admin_password: None,
            secret,
            keys,
            keys_previous: None,
        }
    }

    /// Create an AuthConfig with an admin password for dual-role auth.
    pub fn with_admin_password(
        username: String,
        password: String,
        admin_password: String,
        secret: String,
    ) -> Self {
        let keys = derive_keys(&secret);
        Self {
            username,
            password,
            admin_password: Some(admin_password),
            secret,
            keys,
            keys_previous: None,
        }
    }

    /// Set previous secret key for zero-downtime key rotation.
    pub fn with_previous_secret(mut self, previous_secret: &str) -> Self {
        if !previous_secret.is_empty() {
            self.keys_previous = Some(derive_keys(previous_secret));
        }
        self
    }

    /// Issue a JWT token encoding username and role (always uses current key).
    pub fn issue_token(&self, username: &str, role: &str) -> Result<String, String> {
        let exp = now_secs() + 3600;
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

    /// Validate a JWT token, returning the username and role.
    /// Tries current key first, then falls back to previous key if configured.
    pub fn validate_token(&self, token: &str) -> Result<AuthResult, String> {
        // Try current key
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

        // Try previous key if configured
        if let Some(ref prev_keys) = self.keys_previous {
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

        // Both failed — return the original error
        Err(current_result.unwrap_err().to_string())
    }

    /// Validate username and password using constant-time comparison.
    /// Returns the role ("admin" or "user") on success, None on failure.
    pub fn validate_credentials(&self, user: &str, pass: &str) -> Option<String> {
        let user_ok = constant_time_eq(user.as_bytes(), self.username.as_bytes());

        // Check admin password first (if configured)
        if let Some(ref admin_pass) = self.admin_password {
            let admin_ok = constant_time_eq(pass.as_bytes(), admin_pass.as_bytes());
            if user_ok & admin_ok {
                return Some("admin".to_string());
            }
        }

        // Check regular password
        let pass_ok = constant_time_eq(pass.as_bytes(), self.password.as_bytes());
        if user_ok & pass_ok {
            return Some("user".to_string());
        }

        None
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

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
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
            let mut auth_result: Option<AuthResult> = None;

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
                        if let Some(role) = config.validate_credentials(user, pass) {
                            if let Ok(token) = config.issue_token(user, &role) {
                                bearer_token_for_response = Some(token);
                            }
                            auth_result = Some(AuthResult {
                                username: user.to_string(),
                                role,
                            });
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
                    match config.validate_token(token) {
                        Ok(result) => {
                            auth_result = Some(result);
                        }
                        Err(e) => {
                            return Ok(grpc_unauthenticated(&e));
                        }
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

            // Inject auth result into request extensions so downstream services can read it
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
        let token = config.issue_token("test_user", "user").unwrap();
        assert!(!token.is_empty());

        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.username, "test_user");
        assert_eq!(result.role, "user");
    }

    #[test]
    fn test_issue_token_admin_role() {
        let config = test_config();
        let token = config.issue_token("test_user", "admin").unwrap();
        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.username, "test_user");
        assert_eq!(result.role, "admin");
    }

    #[test]
    fn test_issue_token_custom_subject() {
        let config = test_config();
        let token = config.issue_token("admin", "user").unwrap();
        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.username, "admin");
        assert_eq!(result.role, "user");
    }

    #[test]
    fn test_validate_token_wrong_secret() {
        let config = test_config();
        let token = config.issue_token("test_user", "user").unwrap();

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
    fn test_validate_token_legacy_no_role_defaults_to_user() {
        // Tokens from before the role field was added should default to "user"
        let config = test_config();
        // Manually encode a token without role field
        let exp = now_secs() + 3600;
        #[derive(Serialize)]
        struct LegacyClaims { sub: String, exp: u64 }
        let token = encode(
            &Header::default(),
            &LegacyClaims { sub: "test_user".to_string(), exp },
            &EncodingKey::from_secret(&config.keys.jwt_signing_key),
        ).unwrap();
        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.role, "user");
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
        let result = config.validate_credentials("test_user", "test_pass");
        assert_eq!(result, Some("user".to_string()));
    }

    #[test]
    fn test_validate_credentials_wrong_password() {
        let config = test_config();
        assert!(config.validate_credentials("test_user", "wrong_pass").is_none());
    }

    #[test]
    fn test_validate_credentials_wrong_username() {
        let config = test_config();
        assert!(config.validate_credentials("wrong_user", "test_pass").is_none());
    }

    #[test]
    fn test_validate_credentials_both_wrong() {
        let config = test_config();
        assert!(config.validate_credentials("wrong_user", "wrong_pass").is_none());
    }

    // ---- Admin credential tests ----

    fn admin_config() -> AuthConfig {
        AuthConfig::with_admin_password(
            "test_user".to_string(),
            "test_pass".to_string(),
            "admin_pass".to_string(),
            "test_secret_key_12345".to_string(),
        )
    }

    #[test]
    fn test_validate_credentials_admin_password() {
        let config = admin_config();
        let result = config.validate_credentials("test_user", "admin_pass");
        assert_eq!(result, Some("admin".to_string()));
    }

    #[test]
    fn test_validate_credentials_regular_with_admin_configured() {
        let config = admin_config();
        let result = config.validate_credentials("test_user", "test_pass");
        assert_eq!(result, Some("user".to_string()));
    }

    #[test]
    fn test_validate_credentials_admin_wrong_user() {
        let config = admin_config();
        assert!(config.validate_credentials("wrong_user", "admin_pass").is_none());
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

    // ---- Key rotation tests ----

    #[test]
    fn test_key_rotation_current_key_works() {
        let config = AuthConfig::new(
            "user".to_string(),
            "pass".to_string(),
            "new-secret".to_string(),
        ).with_previous_secret("old-secret");

        let token = config.issue_token("user", "user").unwrap();
        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.username, "user");
    }

    #[test]
    fn test_key_rotation_previous_key_accepted() {
        let old_config = AuthConfig::new(
            "user".to_string(),
            "pass".to_string(),
            "old-secret".to_string(),
        );
        // Issue token with old key
        let token = old_config.issue_token("user", "admin").unwrap();

        // New config with rotated key
        let new_config = AuthConfig::new(
            "user".to_string(),
            "pass".to_string(),
            "new-secret".to_string(),
        ).with_previous_secret("old-secret");

        // Token signed by old key should still validate
        let result = new_config.validate_token(&token).unwrap();
        assert_eq!(result.username, "user");
        assert_eq!(result.role, "admin");
    }

    #[test]
    fn test_key_rotation_unknown_key_rejected() {
        let unknown_config = AuthConfig::new(
            "user".to_string(),
            "pass".to_string(),
            "unknown-secret".to_string(),
        );
        let token = unknown_config.issue_token("user", "user").unwrap();

        let new_config = AuthConfig::new(
            "user".to_string(),
            "pass".to_string(),
            "new-secret".to_string(),
        ).with_previous_secret("old-secret");

        assert!(new_config.validate_token(&token).is_err());
    }

    #[test]
    fn test_key_rotation_no_previous_key() {
        let config = AuthConfig::new(
            "user".to_string(),
            "pass".to_string(),
            "my-secret".to_string(),
        ).with_previous_secret(""); // Empty = no rotation

        assert!(config.keys_previous.is_none());
    }

    // ---- Security: JWT tampering vectors ----

    #[test]
    fn test_jwt_tamper_payload() {
        let config = test_config();
        let token = config.issue_token("test_user", "user").unwrap();
        // Tamper with the payload (middle part of the JWT)
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
        let tampered = format!("{}.{}xx.{}", parts[0], parts[1], parts[2]);
        assert!(config.validate_token(&tampered).is_err());
    }

    #[test]
    fn test_jwt_tamper_signature() {
        let config = test_config();
        let token = config.issue_token("test_user", "user").unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        // Flip bytes in signature
        let mut sig_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[2]).unwrap_or_default();
        if !sig_bytes.is_empty() {
            sig_bytes[0] ^= 0xFF;
        }
        let tampered_sig = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&sig_bytes);
        let tampered = format!("{}.{}.{}", parts[0], parts[1], tampered_sig);
        assert!(config.validate_token(&tampered).is_err());
    }

    #[test]
    fn test_jwt_none_algorithm_rejected() {
        let config = test_config();
        // Attempt "none" algorithm attack: header with alg=none
        use base64::Engine;
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"none","typ":"JWT"}"#);
        let exp = now_secs() + 3600;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"sub":"admin","exp":{},"role":"admin"}}"#, exp));
        let forged = format!("{}.{}.", header, payload);
        assert!(config.validate_token(&forged).is_err());
    }

    #[test]
    fn test_jwt_expired_token_rejected() {
        let config = test_config();
        let claims = Claims {
            sub: "test_user".to_string(),
            exp: (now_secs() - 3600) as usize, // expired 1 hour ago
            role: "admin".to_string(),
        };
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(&config.keys.jwt_signing_key),
        ).unwrap();
        assert!(config.validate_token(&token).is_err());
    }

    #[test]
    fn test_jwt_far_future_exp_accepted() {
        let config = test_config();
        let claims = Claims {
            sub: "test_user".to_string(),
            exp: (now_secs() + 365 * 86400) as usize, // 1 year
            role: "user".to_string(),
        };
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(&config.keys.jwt_signing_key),
        ).unwrap();
        // Should still be valid (no max-age check)
        assert!(config.validate_token(&token).is_ok());
    }

    // ---- Security: Role escalation vectors ----

    #[test]
    fn test_role_escalation_via_credentials() {
        // Regular user password should never grant admin role
        let config = admin_config();
        let result = config.validate_credentials("test_user", "test_pass");
        assert_eq!(result, Some("user".to_string()));
        assert_ne!(result, Some("admin".to_string()));
    }

    #[test]
    fn test_role_escalation_wrong_admin_password() {
        let config = admin_config();
        // Try admin password with wrong username
        assert!(config.validate_credentials("wrong_user", "admin_pass").is_none());
    }

    #[test]
    fn test_role_in_token_matches_credential() {
        let config = admin_config();
        // Admin login
        let role = config.validate_credentials("test_user", "admin_pass").unwrap();
        assert_eq!(role, "admin");
        let token = config.issue_token("test_user", &role).unwrap();
        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.role, "admin");

        // Regular login
        let role = config.validate_credentials("test_user", "test_pass").unwrap();
        assert_eq!(role, "user");
        let token = config.issue_token("test_user", &role).unwrap();
        let result = config.validate_token(&token).unwrap();
        assert_eq!(result.role, "user");
    }

    #[test]
    fn test_cannot_forge_admin_role_without_key() {
        let config = test_config();
        // Forge a token with admin role using a different key
        let attacker_config = AuthConfig::new(
            "test_user".to_string(),
            "test_pass".to_string(),
            "attacker-secret".to_string(),
        );
        let forged_token = attacker_config.issue_token("test_user", "admin").unwrap();
        assert!(config.validate_token(&forged_token).is_err());
    }

    // ---- Security: Timing attack resistance ----

    #[test]
    fn test_constant_time_short_vs_long() {
        // Verify the function handles different lengths without panic
        assert!(!constant_time_eq(b"a", b"ab"));
        assert!(!constant_time_eq(b"", b"a"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn test_constant_time_similar_strings() {
        // Strings that differ in last byte
        assert!(!constant_time_eq(b"password1", b"password2"));
        // Strings that differ in first byte
        assert!(!constant_time_eq(b"Apassword", b"Bpassword"));
    }

    // ---- Security: Rate limiter edge cases ----

    #[test]
    fn test_rate_limiter_exactly_at_threshold() {
        let mut rl = RateLimiter::new();
        // Record exactly threshold - 1 failures
        for _ in 0..(RATE_LIMIT_MAX_FAILURES - 1) {
            rl.record_failure();
        }
        assert!(rl.check().is_ok());
        // One more triggers lockout
        rl.record_failure();
        assert!(rl.check().is_err());
    }

    #[test]
    fn test_rate_limiter_continues_after_lockout() {
        let mut rl = RateLimiter::new();
        for _ in 0..RATE_LIMIT_MAX_FAILURES {
            rl.record_failure();
        }
        assert!(rl.check().is_err());
        // Additional failures after lockout don't panic
        rl.record_failure();
        assert!(rl.check().is_err());
    }

    // ---- Security: HKDF key isolation ----

    #[test]
    fn test_hkdf_different_contexts_produce_different_keys() {
        let keys = derive_keys("same-secret");
        // JWT and ticket keys must differ (different HKDF info strings)
        assert_ne!(keys.jwt_signing_key, keys.ticket_hmac_key);
    }

    #[test]
    fn test_hkdf_empty_secret_still_produces_keys() {
        let keys = derive_keys("");
        assert_eq!(keys.jwt_signing_key.len(), 32);
        assert_eq!(keys.ticket_hmac_key.len(), 32);
        assert_ne!(keys.jwt_signing_key, keys.ticket_hmac_key);
    }

    // ---- Security: Base64 auth header edge cases ----

    #[test]
    fn test_grpc_unauthenticated_does_not_leak_internals() {
        let resp = grpc_unauthenticated("Invalid credentials");
        // Should not contain stack traces or internal info
        let msg = resp.headers().get("grpc-message").unwrap().to_str().unwrap();
        assert_eq!(msg, "Invalid credentials");
        assert!(!msg.contains("panic"));
        assert!(!msg.contains("secret"));
    }
}
