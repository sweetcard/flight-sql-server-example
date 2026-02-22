use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug, Clone)]
#[command(name = "flight_sql_server", version, about = "Arrow Flight SQL Server (Rust)")]
pub struct ServerConfig {
    #[arg(short = 'B', long, default_value = "duckdb")]
    pub backend: String,

    #[arg(short = 'H', long, env = "FLIGHT_HOSTNAME", default_value = "0.0.0.0")]
    pub hostname: String,

    #[arg(short = 'R', long, default_value = "31337")]
    pub port: u16,

    #[arg(short = 'D', long, env = "DATABASE_FILENAME", default_value = "")]
    pub database_filename: String,

    #[arg(short = 'U', long, env = "FLIGHT_USERNAME", default_value = "flight_username")]
    pub username: String,

    #[arg(short = 'P', long, env = "FLIGHT_PASSWORD", default_value = "")]
    pub password: String,

    #[arg(short = 'S', long, env = "SECRET_KEY", default_value = "")]
    pub secret_key: String,

    /// TLS cert and key file paths (2 values: cert.pem key.pem)
    #[arg(short = 'T', long, num_args = 2, value_names = ["CERT", "KEY"])]
    pub tls: Option<Vec<PathBuf>>,

    #[arg(short = 'M', long)]
    pub mtls_ca_cert_filename: Option<PathBuf>,

    #[arg(short = 'I', long, env = "INIT_SQL_COMMANDS", default_value = "")]
    pub init_sql_commands: String,

    #[arg(short = 'F', long, env = "INIT_SQL_COMMANDS_FILE", default_value = "")]
    pub init_sql_commands_file: String,

    #[arg(short = 'Q', long, env = "PRINT_QUERIES", default_value = "false")]
    pub print_queries: bool,

    #[arg(long, env = "READONLY", default_value = "false")]
    pub readonly: bool,

    #[arg(long, env = "QUERY_TIMEOUT", default_value = "0")]
    pub query_timeout: u64,

    #[arg(long, env = "LOG_LEVEL", default_value = "info")]
    pub log_level: String,

    #[arg(long, env = "CONNECTION_POOL_SIZE", default_value = "8")]
    pub connection_pool_size: u32,

    #[arg(long, env = "QUERY_CONCURRENCY_LIMIT", default_value = "8")]
    pub query_concurrency_limit: u32,

    #[arg(long, env = "HEALTH_PORT", default_value = "8080")]
    pub health_port: u16,

    #[arg(long, env = "GRACEFUL_SHUTDOWN_TIMEOUT", default_value = "25")]
    pub graceful_shutdown_timeout: u64,

    #[arg(long, env = "MAX_INSTANCE_LIFETIME_SECS", default_value = "0")]
    pub max_instance_lifetime: u64,

    #[arg(long, env = "DUCKDB_MEMORY_LIMIT", default_value = "")]
    pub duckdb_memory_limit: String,

    #[arg(long, env = "DUCKDB_THREADS", default_value = "")]
    pub duckdb_threads: String,

    /// Enable DuckDB extension auto-install (disabled by default for security)
    #[arg(long, env = "DUCKDB_AUTOINSTALL", default_value = "false")]
    pub duckdb_autoinstall: bool,

    /// Log format: "text" (human-readable) or "json" (structured)
    #[arg(long, env = "LOG_FORMAT", default_value = "text")]
    pub log_format: String,

    /// Separate admin password for elevated DDL privileges (optional).
    /// When set, authenticating with this password grants the "admin" role.
    #[arg(long, env = "ADMIN_PASSWORD", default_value = "")]
    pub admin_password: String,

    /// Previous secret key for zero-downtime key rotation.
    /// When set, JWT and ticket verification will try both current and previous keys.
    #[arg(long, env = "SECRET_KEY_PREVIOUS", default_value = "")]
    pub secret_key_previous: String,

    /// Run mode: "standalone" (default, single-node) or "multi-instance" (peer-equal CAS DDL).
    /// Legacy values "primary"/"replica" are accepted as aliases for "multi-instance" with a warning.
    /// Auto-detects "multi-instance" if CATALOG_S3_BUCKET is set and run_mode is default.
    #[arg(long, env = "RUN_MODE", default_value = "standalone")]
    pub run_mode: String,

    /// S3 bucket for catalog sync (required for multi-instance mode).
    #[arg(long, env = "CATALOG_S3_BUCKET", default_value = "")]
    pub catalog_s3_bucket: String,

    /// S3 object key for catalog JSON.
    #[arg(long, env = "CATALOG_S3_KEY", default_value = "catalog.json")]
    pub catalog_s3_key: String,

    /// Catalog sync poll interval in seconds.
    #[arg(long, env = "CATALOG_SYNC_INTERVAL", default_value = "5")]
    pub catalog_sync_interval: u64,
}

/// Allowed env vars for `${VAR}` substitution in INIT_SQL.
const ALLOWED_ENV_VARS: &[&str] = &[
    "DATABASE_FILENAME",
    "DUCKDB_MEMORY_LIMIT",
    "DUCKDB_THREADS",
    "FLIGHT_HOSTNAME",
    "FLIGHT_USERNAME",
    "INIT_SQL_COMMANDS",
    "INIT_SQL_COMMANDS_FILE",
    "QUERY_TIMEOUT",
    "CONNECTION_POOL_SIZE",
    "HEALTH_PORT",
];

/// Expand `${VAR}` patterns in a string, only for whitelisted env vars.
/// Unresolvable or non-whitelisted vars are left as-is.
pub fn expand_env_vars(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch == '$' && chars.peek() == Some(&'{') {
            chars.next(); // consume '{'
            let mut var_name = String::new();
            let mut found_close = false;
            for c in chars.by_ref() {
                if c == '}' {
                    found_close = true;
                    break;
                }
                var_name.push(c);
            }
            if found_close && ALLOWED_ENV_VARS.contains(&var_name.as_str()) {
                if let Ok(val) = std::env::var(&var_name) {
                    result.push_str(&val);
                } else {
                    // Var in whitelist but not set — leave placeholder
                    result.push_str(&format!("${{{}}}", var_name));
                }
            } else if found_close {
                // Not in whitelist — leave as-is
                result.push_str(&format!("${{{}}}", var_name));
            } else {
                // No closing brace — emit literally
                result.push('$');
                result.push('{');
                result.push_str(&var_name);
            }
        } else {
            result.push(ch);
        }
    }

    result
}

/// Redact sensitive values from SQL for logging.
/// Replaces tokens that look like secrets (after SET ... = or password-like patterns).
pub fn redact_sql(sql: &str) -> String {
    // Redact values after SECRET_KEY, PASSWORD, etc.
    let mut redacted = sql.to_string();
    for keyword in &["SECRET", "PASSWORD", "TOKEN", "KEY", "CREDENTIAL"] {
        // Pattern: keyword followed by = or space and a value
        if let Some(pos) = redacted.to_uppercase().find(keyword) {
            // Find the = sign after the keyword
            if let Some(eq_pos) = redacted[pos..].find('=') {
                let val_start = pos + eq_pos + 1;
                let rest = &redacted[val_start..];
                let trimmed = rest.trim_start();
                let skip_ws = rest.len() - trimmed.len();
                // Find end of value (next ; or end of string)
                let val_end = trimmed.find(';').unwrap_or(trimmed.len());
                let abs_start = val_start + skip_ws;
                let abs_end = abs_start + val_end;
                redacted.replace_range(abs_start..abs_end, "***REDACTED***");
            }
        }
    }
    redacted
}

/// Build the full init SQL string including DuckDB resource limits.
pub fn build_init_sql(config: &ServerConfig) -> String {
    let mut parts = Vec::new();

    // DuckDB resource limits
    if !config.duckdb_memory_limit.is_empty() {
        parts.push(format!(
            "SET memory_limit = '{}'",
            config.duckdb_memory_limit
        ));
    }
    if !config.duckdb_threads.is_empty() {
        parts.push(format!("SET threads = {}", config.duckdb_threads));
    }

    // User-provided init SQL (with env var expansion)
    let mut user_sql = config.init_sql_commands.clone();
    if user_sql.is_empty() && !config.init_sql_commands_file.is_empty() {
        user_sql = std::fs::read_to_string(&config.init_sql_commands_file).unwrap_or_default();
    }
    if !user_sql.is_empty() {
        let expanded = expand_env_vars(&user_sql);
        parts.push(expanded);
    }

    parts.join("; ")
}

impl ServerConfig {
    /// Compute the effective run mode string, applying auto-detection.
    /// If run_mode is "standalone" (the default) but CATALOG_S3_BUCKET is set,
    /// auto-selects "multi-instance".
    pub fn effective_run_mode(&self) -> String {
        let mode = self.run_mode.to_lowercase();
        // Backward compat: map old values to new names
        match mode.as_str() {
            "primary" | "replica" => "multi-instance".to_string(),
            "standalone" | "" => {
                // Auto-detect: if S3 bucket is set, use multi-instance
                if !self.catalog_s3_bucket.is_empty() {
                    "multi-instance".to_string()
                } else {
                    "standalone".to_string()
                }
            }
            other => other.to_string(),
        }
    }

    pub fn effective_secret(&self) -> String {
        if self.secret_key.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            self.secret_key.clone()
        }
    }

    pub fn listen_addr(&self) -> std::net::SocketAddr {
        format!("{}:{}", self.hostname, self.port)
            .parse()
            .expect("Invalid listen address")
    }

    pub fn tls_config(
        &self,
    ) -> Result<Option<tonic::transport::ServerTlsConfig>, Box<dyn std::error::Error>> {
        let tls_paths = match &self.tls {
            Some(paths) if paths.len() == 2 => paths,
            _ => return Ok(None),
        };

        let cert = std::fs::read_to_string(&tls_paths[0])?;
        let key = std::fs::read_to_string(&tls_paths[1])?;
        let identity = tonic::transport::Identity::from_pem(cert, key);

        let mut tls = tonic::transport::ServerTlsConfig::new().identity(identity);

        if let Some(ca_path) = &self.mtls_ca_cert_filename {
            let ca = std::fs::read_to_string(ca_path)?;
            tls = tls.client_ca_root(tonic::transport::Certificate::from_pem(ca));
        }

        Ok(Some(tls))
    }

    /// Validate config values. Returns a list of error messages (fatal) and warnings.
    pub fn validate(&self) -> Result<Vec<String>, Vec<String>> {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();

        if self.password.is_empty() {
            errors.push("FLIGHT_PASSWORD is required".to_string());
        }

        if self.port == self.health_port {
            errors.push(format!(
                "gRPC port ({}) and health port ({}) must not conflict",
                self.port, self.health_port
            ));
        }

        if self.connection_pool_size == 0 {
            errors.push("CONNECTION_POOL_SIZE must be > 0".to_string());
        }

        if self.query_concurrency_limit > 0
            && self.connection_pool_size > 0
            && self.connection_pool_size < self.query_concurrency_limit
        {
            warnings.push(format!(
                "pool_size ({}) < concurrency_limit ({}): queries may queue for connections",
                self.connection_pool_size, self.query_concurrency_limit
            ));
        }

        if !self.duckdb_memory_limit.is_empty() {
            let ml = &self.duckdb_memory_limit;
            let valid = ml.ends_with("GB")
                || ml.ends_with("MB")
                || ml.ends_with("KB")
                || ml.ends_with("B");
            if !valid {
                errors.push(format!(
                    "DUCKDB_MEMORY_LIMIT '{}' must end with GB, MB, KB, or B",
                    ml
                ));
            }
        }

        if !self.duckdb_threads.is_empty() && self.duckdb_threads.parse::<u32>().is_err() {
            errors.push(format!(
                "DUCKDB_THREADS '{}' must be a positive integer",
                self.duckdb_threads
            ));
        }

        // Resolve effective run mode for validation
        let effective_mode = self.effective_run_mode();
        if effective_mode == "multi-instance" {
            if self.catalog_s3_bucket.is_empty() {
                errors.push(
                    "CATALOG_S3_BUCKET is required when RUN_MODE is multi-instance".to_string(),
                );
            }
            if self.catalog_sync_interval == 0 {
                errors.push("CATALOG_SYNC_INTERVAL must be > 0".to_string());
            }
        }

        if !errors.is_empty() {
            return Err(errors);
        }

        Ok(warnings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> ServerConfig {
        ServerConfig {
            backend: "duckdb".to_string(),
            hostname: "0.0.0.0".to_string(),
            port: 31337,
            database_filename: "".to_string(),
            username: "flight_username".to_string(),
            password: "flight_password".to_string(),
            secret_key: "".to_string(),
            tls: None,
            mtls_ca_cert_filename: None,
            init_sql_commands: "".to_string(),
            init_sql_commands_file: "".to_string(),
            print_queries: false,
            readonly: false,
            query_timeout: 0,
            log_level: "info".to_string(),
            connection_pool_size: 8,
            query_concurrency_limit: 8,
            health_port: 8080,
            graceful_shutdown_timeout: 25,
            max_instance_lifetime: 0,
            duckdb_memory_limit: "".to_string(),
            duckdb_threads: "".to_string(),
            duckdb_autoinstall: false,
            log_format: "text".to_string(),
            admin_password: "".to_string(),
            secret_key_previous: "".to_string(),
            run_mode: "standalone".to_string(),
            catalog_s3_bucket: "".to_string(),
            catalog_s3_key: "catalog.json".to_string(),
            catalog_sync_interval: 5,
        }
    }

    #[test]
    fn test_effective_secret_generates_uuid_when_empty() {
        let config = default_config();
        let secret1 = config.effective_secret();
        let secret2 = config.effective_secret();
        assert!(!secret1.is_empty());
        // Each call generates a new UUID
        assert_ne!(secret1, secret2);
    }

    #[test]
    fn test_effective_secret_uses_provided_key() {
        let mut config = default_config();
        config.secret_key = "my-secret-key".to_string();
        assert_eq!(config.effective_secret(), "my-secret-key");
    }

    #[test]
    fn test_listen_addr_default() {
        let config = default_config();
        let addr = config.listen_addr();
        assert_eq!(addr.to_string(), "0.0.0.0:31337");
    }

    #[test]
    fn test_listen_addr_custom() {
        let mut config = default_config();
        config.hostname = "127.0.0.1".to_string();
        config.port = 8080;
        let addr = config.listen_addr();
        assert_eq!(addr.to_string(), "127.0.0.1:8080");
    }

    #[test]
    fn test_tls_config_none_when_not_set() {
        let config = default_config();
        let tls = config.tls_config().unwrap();
        assert!(tls.is_none());
    }

    #[test]
    fn test_tls_config_none_with_single_path() {
        let mut config = default_config();
        config.tls = Some(vec![PathBuf::from("cert.pem")]);
        let tls = config.tls_config().unwrap();
        assert!(tls.is_none());
    }

    // ---- Config validation tests ----

    #[test]
    fn test_validate_valid_config() {
        let config = default_config();
        let result = config.validate();
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_empty_password() {
        let mut config = default_config();
        config.password = "".to_string();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err()[0].contains("FLIGHT_PASSWORD"));
    }

    #[test]
    fn test_validate_port_conflict() {
        let mut config = default_config();
        config.port = 8080;
        config.health_port = 8080;
        let result = config.validate();
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_pool_size_zero() {
        let mut config = default_config();
        config.connection_pool_size = 0;
        let result = config.validate();
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_pool_less_than_concurrency_warns() {
        let mut config = default_config();
        config.connection_pool_size = 2;
        config.query_concurrency_limit = 8;
        let result = config.validate();
        assert!(result.is_ok());
        let warnings = result.unwrap();
        assert!(!warnings.is_empty());
        assert!(warnings[0].contains("pool_size"));
    }

    #[test]
    fn test_validate_memory_limit_valid() {
        let mut config = default_config();
        config.duckdb_memory_limit = "4GB".to_string();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_memory_limit_invalid() {
        let mut config = default_config();
        config.duckdb_memory_limit = "4gigs".to_string();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_threads_valid() {
        let mut config = default_config();
        config.duckdb_threads = "4".to_string();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_threads_invalid() {
        let mut config = default_config();
        config.duckdb_threads = "many".to_string();
        assert!(config.validate().is_err());
    }

    // ---- Env var expansion tests ----

    #[test]
    fn test_expand_env_vars_no_vars() {
        assert_eq!(expand_env_vars("SELECT 1"), "SELECT 1");
    }

    #[test]
    fn test_expand_env_vars_whitelisted() {
        std::env::set_var("DUCKDB_MEMORY_LIMIT", "4GB");
        let result = expand_env_vars("SET memory_limit = '${DUCKDB_MEMORY_LIMIT}'");
        assert_eq!(result, "SET memory_limit = '4GB'");
        std::env::remove_var("DUCKDB_MEMORY_LIMIT");
    }

    #[test]
    fn test_expand_env_vars_not_whitelisted() {
        let result = expand_env_vars("SELECT '${HOME}'");
        assert_eq!(result, "SELECT '${HOME}'");
    }

    #[test]
    fn test_expand_env_vars_unset_whitelisted() {
        std::env::remove_var("DUCKDB_THREADS");
        let result = expand_env_vars("SET threads = ${DUCKDB_THREADS}");
        assert_eq!(result, "SET threads = ${DUCKDB_THREADS}");
    }

    #[test]
    fn test_expand_env_vars_no_closing_brace() {
        let result = expand_env_vars("SELECT '${BROKEN");
        assert_eq!(result, "SELECT '${BROKEN");
    }

    // ---- Redaction tests ----

    #[test]
    fn test_redact_sql_no_sensitive() {
        assert_eq!(redact_sql("SELECT 1"), "SELECT 1");
    }

    #[test]
    fn test_redact_sql_password() {
        let redacted = redact_sql("SET PASSWORD = 'my_secret'");
        assert!(redacted.contains("***REDACTED***"));
        assert!(!redacted.contains("my_secret"));
    }

    #[test]
    fn test_redact_sql_secret_key() {
        let redacted = redact_sql("SET SECRET_KEY = abc123; SELECT 1");
        assert!(redacted.contains("***REDACTED***"));
        assert!(!redacted.contains("abc123"));
    }

    // ---- build_init_sql tests ----

    #[test]
    fn test_build_init_sql_empty() {
        let config = default_config();
        assert_eq!(build_init_sql(&config), "");
    }

    #[test]
    fn test_build_init_sql_with_memory_limit() {
        let mut config = default_config();
        config.duckdb_memory_limit = "4GB".to_string();
        let sql = build_init_sql(&config);
        assert!(sql.contains("SET memory_limit = '4GB'"));
    }

    #[test]
    fn test_build_init_sql_with_threads() {
        let mut config = default_config();
        config.duckdb_threads = "4".to_string();
        let sql = build_init_sql(&config);
        assert!(sql.contains("SET threads = 4"));
    }

    #[test]
    fn test_build_init_sql_with_user_sql() {
        let mut config = default_config();
        config.init_sql_commands = "CREATE TABLE t(x INT)".to_string();
        let sql = build_init_sql(&config);
        assert!(sql.contains("CREATE TABLE t(x INT)"));
    }

    #[test]
    fn test_build_init_sql_combined() {
        let mut config = default_config();
        config.duckdb_memory_limit = "2GB".to_string();
        config.duckdb_threads = "2".to_string();
        config.init_sql_commands = "CREATE TABLE t(x INT)".to_string();
        let sql = build_init_sql(&config);
        assert!(sql.contains("SET memory_limit = '2GB'"));
        assert!(sql.contains("SET threads = 2"));
        assert!(sql.contains("CREATE TABLE t(x INT)"));
    }
}
