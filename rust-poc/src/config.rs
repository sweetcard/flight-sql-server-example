use clap::Parser;
use std::path::PathBuf;

use crate::run_mode::RunMode;

#[derive(Parser, Clone)]
#[command(name = "flight_sql_server", version, about = "Arrow Flight SQL Server (Rust / DuckDB 2.0 LTS)")]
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

    #[arg(short = 'P', long, env = "FLIGHT_PASSWORD", default_value = "", hide_env_values = true)]
    pub password: String,

    #[arg(short = 'S', long, env = "SECRET_KEY", default_value = "", hide_env_values = true)]
    pub secret_key: String,

    /// TLS cert and key file paths (2 values: cert.pem key.pem)
    #[arg(short = 'T', long, num_args = 2, value_names = ["CERT", "KEY"])]
    pub tls: Option<Vec<PathBuf>>,

    #[arg(short = 'M', long)]
    pub mtls_ca_cert_filename: Option<PathBuf>,

    #[arg(short = 'I', long, env = "INIT_SQL_COMMANDS", default_value = "", hide_env_values = true)]
    pub init_sql_commands: String,

    #[arg(short = 'F', long, env = "INIT_SQL_COMMANDS_FILE", default_value = "")]
    pub init_sql_commands_file: String,

    #[arg(short = 'Q', long, env = "PRINT_QUERIES", default_value = "false")]
    pub print_queries: bool,

    #[arg(long, env = "READONLY", default_value = "false")]
    pub readonly: bool,

    /// Default interactive query timeout in seconds (0 = disabled).
    #[arg(long, env = "QUERY_TIMEOUT", default_value = "0")]
    pub query_timeout: u64,

    /// Timeout in seconds for COPY TO / DDL statements (default 660s > DataEase 600s).
    #[arg(long, env = "COPY_TIMEOUT", default_value = "660")]
    pub copy_timeout: u64,

    #[arg(long, env = "LOG_LEVEL", default_value = "info")]
    pub log_level: String,

    #[arg(long, env = "CONNECTION_POOL_SIZE", default_value = "16")]
    pub connection_pool_size: u32,

    #[arg(long, env = "QUERY_CONCURRENCY_LIMIT", default_value = "16")]
    pub query_concurrency_limit: u32,

    #[arg(long, env = "HEALTH_PORT", default_value = "8080")]
    pub health_port: u16,

    #[arg(long, env = "GRACEFUL_SHUTDOWN_TIMEOUT", default_value = "25")]
    pub graceful_shutdown_timeout: u64,

    /// Grace period (seconds) after marking /ready=false on SIGTERM before cancelling streams.
    #[arg(long, env = "PRESTOP_GRACE_SECS", default_value = "2")]
    pub prestop_grace_secs: u64,

    #[arg(long, env = "MAX_INSTANCE_LIFETIME_SECS", default_value = "0")]
    pub max_instance_lifetime: u64,

    #[arg(long, env = "DUCKDB_MEMORY_LIMIT", default_value = "")]
    pub duckdb_memory_limit: String,

    #[arg(long, env = "DUCKDB_THREADS", default_value = "")]
    pub duckdb_threads: String,

    #[arg(long, env = "DUCKDB_TIMEZONE", default_value = "Asia/Shanghai")]
    pub duckdb_timezone: String,

    #[arg(long, env = "DUCKDB_EXTENSION_DIR", default_value = "")]
    pub duckdb_extension_dir: String,

    #[arg(long, env = "DUCKDB_TEMP_DIRECTORY", default_value = "/tmp/duckdb_spill")]
    pub duckdb_temp_directory: String,

    #[arg(long, env = "DUCKDB_MAX_TEMP_SIZE", default_value = "20GB")]
    pub duckdb_max_temp_size: String,

    /// Default attached catalog name in :memory: mode (e.g. "doris").
    /// Defaults to "doris" in multi-instance :memory: mode; empty uses DuckDB's default catalog.
    #[arg(long, env = "DEFAULT_CATALOG", default_value = "")]
    pub default_catalog: String,

    /// Enable DuckDB kernel sandbox (allowed_directories=['s3://'], enable_external_access=false, lock_configuration=true).
    /// Auto-enabled in multi-instance mode unless DUCKDB_SANDBOX=false.
    #[arg(long, env = "DUCKDB_SANDBOX")]
    pub duckdb_sandbox: Option<bool>,

    /// Enable DuckDB extension auto-install (disabled by default for security).
    #[arg(long, env = "DUCKDB_AUTOINSTALL", default_value = "false")]
    pub duckdb_autoinstall: bool,

    /// Log format: "text" or "json".
    #[arg(long, env = "LOG_FORMAT", default_value = "text")]
    pub log_format: String,

    /// Separate admin password for elevated DDL/COPY/SECRET privileges (optional).
    #[arg(long, env = "ADMIN_PASSWORD", default_value = "", hide_env_values = true)]
    pub admin_password: String,

    /// Previous secret key for zero-downtime key rotation.
    #[arg(long, env = "SECRET_KEY_PREVIOUS", default_value = "", hide_env_values = true)]
    pub secret_key_previous: String,

    /// Optional Unix epoch timestamp (seconds) after which SECRET_KEY_PREVIOUS is automatically revoked (0 = no expiry).
    #[arg(long, env = "SECRET_KEY_PREVIOUS_EXPIRES_AT", default_value = "0")]
    pub secret_key_previous_expires_at: u64,

    /// Default timeout (seconds) for Prepare operations (guards slow external metadata binds even if QUERY_TIMEOUT=0).
    #[arg(long, env = "PREPARE_TIMEOUT_SECS", default_value = "30")]
    pub prepare_timeout_secs: u64,

    /// Default timeout (seconds) for Flight SQL metadata RPCs such as GetTables(include_schema=true).
    #[arg(long, env = "METADATA_TIMEOUT_SECS", default_value = "60")]
    pub metadata_timeout_secs: u64,

    /// Comma-separated list of critical view names that MUST succeed during initial_sync before /ready=true.
    #[arg(long, env = "CRITICAL_VIEWS", default_value = "")]
    pub critical_views: String,

    /// Global in-flight parameter + output memory budget in bytes (default 256 MiB).
    #[arg(long, env = "MAX_EXEC_MEMORY_BYTES", default_value = "268435456")]
    pub max_exec_memory_bytes: usize,

    /// JWT token TTL in seconds (default 86400s / 24h; must exceed JDBC/Druid phyTimeoutMillis, e.g. 4h).
    #[arg(long, env = "JWT_TTL_SECS", default_value = "86400")]
    pub jwt_ttl_secs: u64,

    /// HTTP/2 max connection age in seconds for L4 LB rebalancing (0 = disabled, default 300s).
    #[arg(long, env = "MAX_CONNECTION_AGE_SECS", default_value = "300")]
    pub max_connection_age_secs: u64,

    /// Run mode: "standalone" (default) or "multi-instance".
    #[arg(long, env = "RUN_MODE", default_value = "standalone")]
    pub run_mode: String,

    /// OceanBase / MySQL connection URL for multi-instance CatalogStore.
    /// Format: mysql://user:pass@host:port/database
    #[arg(long, env = "CATALOG_MYSQL_URL", default_value = "", hide_env_values = true)]
    pub catalog_mysql_url: String,

    /// Catalog sync poll interval in milliseconds (default 1000ms).
    #[arg(long, env = "CATALOG_SYNC_INTERVAL_MS", default_value = "1000")]
    pub catalog_sync_interval_ms: u64,

    /// Legacy seconds-based poll interval (optional override if > 0).
    #[arg(long, env = "CATALOG_SYNC_INTERVAL", default_value = "0")]
    pub catalog_sync_interval: u64,

    // ---- Structured S3 credentials (silently injected into DuckDB TEMPORARY SECRET) ----
    #[arg(long, env = "S3_ENDPOINT", default_value = "", hide_env_values = true)]
    pub s3_endpoint: String,

    #[arg(long, env = "S3_ACCESS_KEY", default_value = "", hide_env_values = true)]
    pub s3_access_key: String,

    #[arg(long, env = "S3_SECRET_KEY", default_value = "", hide_env_values = true)]
    pub s3_secret_key: String,

    #[arg(long, env = "S3_REGION", default_value = "us-east-1")]
    pub s3_region: String,

    #[arg(long, env = "S3_USE_SSL", default_value = "false")]
    pub s3_use_ssl: bool,

    #[arg(long, env = "S3_URL_STYLE", default_value = "path")]
    pub s3_url_style: String,

    /// Run offline self-test (extensions + sandbox + Arrow 1.0 check) and exit.
    #[arg(long, default_value = "false")]
    pub self_test: bool,
}

/// Structured S3 configuration injected silently as a DuckDB TEMPORARY SECRET.
#[derive(Clone, Default)]
pub struct S3SecretConfig {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    pub use_ssl: bool,
    pub url_style: String,
}

impl std::fmt::Debug for S3SecretConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3SecretConfig")
            .field("endpoint", &sanitize_error_message(&self.endpoint))
            .field("access_key", &"[REDACTED]")
            .field("secret_key", &"[REDACTED]")
            .field("region", &self.region)
            .field("use_ssl", &self.use_ssl)
            .field("url_style", &self.url_style)
            .finish()
    }
}

impl S3SecretConfig {
    pub fn is_configured(&self) -> bool {
        !self.endpoint.trim().is_empty()
            && !self.access_key.trim().is_empty()
            && !self.secret_key.trim().is_empty()
    }

    /// Build a DuckDB CREATE OR REPLACE TEMPORARY SECRET statement with SQL string escaping.
    /// NEVER log the returned SQL string!
    pub fn to_secret_sql(&self) -> String {
        let ep = escape_sql_literal(
            self.endpoint
                .trim()
                .trim_start_matches("http://")
                .trim_start_matches("https://"),
        );
        let key_id = escape_sql_literal(self.access_key.trim());
        let secret = escape_sql_literal(self.secret_key.trim());
        let region = escape_sql_literal(if self.region.trim().is_empty() {
            "us-east-1"
        } else {
            self.region.trim()
        });
        let url_style = escape_sql_literal(if self.url_style.trim().is_empty() {
            "path"
        } else {
            self.url_style.trim()
        });
        let use_ssl = if self.use_ssl { "true" } else { "false" };
        format!(
            "CREATE OR REPLACE TEMPORARY SECRET __engine_s3 (TYPE S3, KEY_ID '{key_id}', SECRET '{secret}', REGION '{region}', ENDPOINT '{ep}', URL_STYLE '{url_style}', USE_SSL {use_ssl})"
        )
    }
}

pub fn escape_sql_literal(s: &str) -> String {
    s.replace('\'', "''")
}

/// Allowed env vars for `${VAR}` substitution in INIT_SQL.
const ALLOWED_ENV_VARS: &[&str] = &[
    "DATABASE_FILENAME",
    "DUCKDB_MEMORY_LIMIT",
    "DUCKDB_THREADS",
    "DUCKDB_TIMEZONE",
    "FLIGHT_HOSTNAME",
    "FLIGHT_USERNAME",
    "INIT_SQL_COMMANDS",
    "INIT_SQL_COMMANDS_FILE",
    "QUERY_TIMEOUT",
    "CONNECTION_POOL_SIZE",
    "HEALTH_PORT",
];

/// Expand `${VAR}` patterns in a string, only for whitelisted env vars.
pub fn expand_env_vars(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch == '$' && chars.peek() == Some(&'{') {
            chars.next();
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
                    result.push_str(&format!("${{{}}}", var_name));
                }
            } else if found_close {
                result.push_str(&format!("${{{}}}", var_name));
            } else {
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

/// Sanitize error messages & diagnostics before logging or returning over gRPC (FA-P1-12).
/// Uses a dedicated evaluated-error-text URI scrubber (separate from SQL source lexing!) so:
/// 1. DuckDB echoed SQL context lines (`LINE <n>: ...` and caret `^^^` lines) are stripped first.
/// 2. Evaluated DuckDB error values containing embedded apostrophes + punctuation (e.g.
///    `Could not convert string 'https://example.invalid/p?label=O',x&custom=CANARY_A' to INT32`
///    and `'https://u:abc',CANARY_B@example.invalid/p' to INT32`) NEVER stop redaction early!
/// 3. Unclosed / truncated quote tails fail closed to end-of-text; `CREATE SECRET`, `KEY_ID` /
///    `SECRET` / `PASSWORD`, standalone query secrets, and `Bearer`/`Basic` tokens are scrubbed.
pub fn sanitize_error_message(msg: &str) -> String {
    let stripped = strip_duckdb_sql_context_lines(msg);
    let step0 = redact_create_secret_body(&stripped);
    let step1 = redact_kv_patterns(&step0);
    let step2 = redact_uris_in_error_text(&step1);
    let step3 = redact_standalone_query_params(&step2);
    redact_auth_headers(&step3)
}

/// Remove DuckDB echoed `LINE <n>: <raw SQL>` and caret marker lines from error messages (FA-P1-12).
fn strip_duckdb_sql_context_lines(input: &str) -> String {
    let mut out_lines: Vec<&str> = Vec::new();
    let mut skip_caret_line = false;
    for line in input.lines() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("LINE ") {
            let digits_end = rest
                .bytes()
                .take_while(|b| b.is_ascii_digit())
                .count();
            if digits_end > 0 && rest[digits_end..].starts_with(':') {
                skip_caret_line = true;
                continue;
            }
        }
        if skip_caret_line {
            skip_caret_line = false;
            if !trimmed.is_empty()
                && trimmed
                    .bytes()
                    .all(|b| matches!(b, b'^' | b'-' | b'~' | b' ' | b'\t'))
            {
                continue;
            }
        }
        out_lines.push(line);
    }
    let joined = out_lines.join("\n");
    joined.trim_end().to_string()
}

/// Determine the quote character (`'`, `"`, or `` ` ``) immediately preceding a URI's scheme
/// (e.g., `'https://...` -> `Some('\'')`), or `None` if the URI is unquoted.
fn detect_uri_opening_quote(text: &str, scheme_sep_abs: usize) -> Option<char> {
    let bytes = text.as_bytes();
    let mut s = scheme_sep_abs;
    while s > 0
        && (bytes[s - 1].is_ascii_alphanumeric() || matches!(bytes[s - 1], b'+' | b'-' | b'.'))
    {
        s -= 1;
    }
    if s > 0 {
        match bytes[s - 1] {
            b'\'' => Some('\''),
            b'"' => Some('"'),
            b'`' => Some('`'),
            _ => None,
        }
    } else {
        None
    }
}

/// Redact URI userinfo and query strings inside an already-delimited string segment (either the
/// body of a lexed SQL string literal OR an evaluated error-text URI span).
/// Never stops on `,`, `;`, `)`, `]`, or `'`; always scans full authority up to `/`, `?`, `#` and
/// scrubs up to the LAST `@` (or full authority if non-port `:`), and scrubs EVERYTHING after `?`.
fn redact_uri_segment_in_place(segment: &str) -> String {
    let mut out = segment.to_string();
    let mut search = 0usize;
    while search < out.len() {
        let Some(rel) = out[search..].find("://") else {
            break;
        };
        let after_scheme = search + rel + 3;
        let rest = &out[after_scheme..];
        let auth_end = rest
            .find(|c| matches!(c, '/' | '?' | '#'))
            .unwrap_or(rest.len());
        let authority = &rest[..auth_end];
        let mut cursor = after_scheme;
        if let Some(last_at) = authority.rfind('@') {
            let abs_end = after_scheme + last_at;
            if &out[after_scheme..abs_end] != "***REDACTED***" {
                out.replace_range(after_scheme..abs_end, "***REDACTED***");
                cursor = after_scheme + "***REDACTED***".len() + 1;
            } else {
                cursor = abs_end + 1;
            }
        } else if !authority.starts_with('[') && authority != "***REDACTED***" {
            if let Some(colon) = authority.find(':') {
                let after_colon_port = authority[colon + 1..]
                    .trim_end_matches(|c| matches!(c, ')' | ']' | ',' | ';'));
                let is_valid_port = !after_colon_port.is_empty()
                    && after_colon_port.bytes().all(|b| b.is_ascii_digit())
                    && after_colon_port.parse::<u16>().is_ok();
                if !is_valid_port {
                    let abs_end = after_scheme + auth_end;
                    out.replace_range(after_scheme..abs_end, "***REDACTED***");
                    cursor = after_scheme + "***REDACTED***".len();
                }
            }
        }
        // Scrub full query string (`?...`) to the end of this URI segment!
        if let Some(q_rel) = out[cursor..].find('?') {
            let val_start = cursor + q_rel + 1;
            let val_end = out.len();
            if val_end > val_start && &out[val_start..val_end] != "***REDACTED***" {
                out.replace_range(val_start..val_end, "***REDACTED***");
            }
            break;
        }
        search = cursor.max(after_scheme);
    }
    out
}

/// Redact unquoted URIs (authority up to `/`, `?`, `#`, whitespace, `<`, `>`; query up to
/// whitespace, `<`, `>`) outside SQL string literals.
fn redact_unquoted_uris(input: &str) -> String {
    let mut out = input.to_string();
    let mut search = 0usize;
    while search < out.len() {
        let Some(rel) = out[search..].find("://") else {
            break;
        };
        let after_scheme = search + rel + 3;
        let rest = &out[after_scheme..];
        let uri_end = rest
            .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>'))
            .unwrap_or(rest.len());
        let orig_seg = &out[after_scheme..after_scheme + uri_end];
        let scrubbed_seg = redact_uri_segment_in_place(&format!("x://{orig_seg}"));
        let replacement = &scrubbed_seg[4..];
        out.replace_range(after_scheme..after_scheme + uri_end, replacement);
        search = after_scheme + replacement.len();
    }
    out
}

/// SQL-aware URI scrubber for `redact_sql` (FA-P1-12):
/// Lexes standard SQL single-quoted strings (`'...'` where `\` is a literal character and ONLY `''`
/// escapes a quote!) separately from Postgres escape strings (`E'...'` / `e'...'` where `\'` and
/// `\\` escape), redacts EVERY URI inside each string literal to the true SQL closing quote (or
/// fail-closed to EOF if unclosed), and scrubs unquoted URIs outside string literals.
fn redact_uris_in_sql_source(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut plain_start = 0usize;
    let mut i = 0usize;

    while i < len {
        if bytes[i] == b'\'' {
            // Check if this is a Postgres/DuckDB escape string literal `E'...'` or `e'...'`
            let is_escape_str = i > 0
                && matches!(bytes[i - 1], b'E' | b'e')
                && (i == 1
                    || !(bytes[i - 2].is_ascii_alphanumeric() || bytes[i - 2] == b'_'));
            // Flush preceding unquoted SQL chunk
            if i > plain_start {
                out.push_str(&redact_unquoted_uris(&sql[plain_start..i]));
            }
            let content_start = i + 1;
            i += 1;
            let mut closed = false;
            while i < len {
                if is_escape_str && bytes[i] == b'\\' {
                    // In `E'...'`, backslash escapes the next char (advance past UTF-8 char)
                    i += 1;
                    if i < len {
                        let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                        i += ch_len;
                    }
                    continue;
                }
                if bytes[i] == b'\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        // Standard SQL doubled quote escape (`''`)
                        i += 2;
                        continue;
                    }
                    closed = true;
                    break;
                }
                let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                i += ch_len;
            }
            let content_end = i;
            let content = &sql[content_start..content_end];
            out.push('\'');
            if content.contains("://") {
                out.push_str(&redact_uri_segment_in_place(content));
            } else {
                out.push_str(content);
            }
            if closed {
                out.push('\'');
                i += 1;
            }
            plain_start = i;
        } else {
            let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
            i += ch_len;
        }
    }
    if plain_start < len {
        out.push_str(&redact_unquoted_uris(&sql[plain_start..]));
    }
    out
}

/// Evaluated-error-text URI scrubber for `sanitize_error_message` (FA-P1-12):
/// Handles DuckDB's evaluated error messages where string values containing embedded apostrophes
/// and punctuation (`'https://example.invalid/p?label=O',x&custom=CANARY_A' to INT32`,
/// `'https://u:abc',CANARY_B@example.invalid/p' to INT32`) are interpolated directly inside single
/// quotes without re-escaping. For any quoted URI (`opening_quote == Some(q)`), spans to the LAST
/// matching quote `q` in the remaining text (or fail-closed to end-of-text if unclosed!) so an
/// embedded apostrophe adjacent to `,`/`;`/`)` can NEVER terminate redaction early!
fn redact_uris_in_error_text(input: &str) -> String {
    let mut out = input.to_string();
    let mut search = 0usize;
    while search < out.len() {
        let Some(rel) = out[search..].find("://") else {
            break;
        };
        let sep_abs = search + rel;
        let opening_quote = detect_uri_opening_quote(&out, sep_abs);
        let after_scheme = sep_abs + 3;
        let rest = &out[after_scheme..];
        let scope_end = match opening_quote {
            Some(q) => match rest.rfind(q) {
                Some(last_q) => {
                    let after_q = &rest[last_q + q.len_utf8()..];
                    // Only treat `last_q` as a confirmed closing quote when followed by EOF,
                    // whitespace, or a terminal `)` (e.g. `read_parquet('...')` or `'...' to INT32`).
                    // If `last_q` is followed by text/punctuation (such as `O''Brien&custom=...` or
                    // `O',x&custom=...` in a truncated/unclosed error), fail closed to end-of-text!
                    let confirmed_close = after_q.is_empty()
                        || after_q.starts_with(char::is_whitespace)
                        || (after_q.starts_with(')')
                            && (after_q.len() == 1
                                || after_q[1..].starts_with(char::is_whitespace)));
                    if confirmed_close {
                        last_q
                    } else {
                        rest.len()
                    }
                }
                None => rest.len(),
            },
            None => rest
                .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>'))
                .unwrap_or(rest.len()),
        };
        let orig_seg = &out[after_scheme..after_scheme + scope_end];
        let scrubbed_seg = redact_uri_segment_in_place(&format!("x://{orig_seg}"));
        let replacement = &scrubbed_seg[4..];
        out.replace_range(after_scheme..after_scheme + scope_end, replacement);
        search = after_scheme + replacement.len();
    }
    out
}

/// Scrub standalone `?key=val` / `&key=val` sensitive query parameters even if the URI scheme was
/// stripped upstream.
fn redact_standalone_query_params(input: &str) -> String {
    let mut out = input.to_string();
    const SENSITIVE_PARAMS: &[&str] = &[
        "X-AMZ-SIGNATURE",
        "X-AMZ-SECURITY-TOKEN",
        "X-AMZ-CREDENTIAL",
        "AWSACCESSKEYID",
        "SIGNATURE",
        "SIG",
        "ACCESS_TOKEN",
        "SESSION_TOKEN",
        "API_KEY",
        "APIKEY",
        "AUTH",
        "TOKEN",
        "PASSWORD",
        "SECRET",
    ];
    for key in SENSITIVE_PARAMS {
        let mut search = 0usize;
        while search < out.len() {
            let upper = out[search..].to_ascii_uppercase();
            let Some(rel) = upper.find(key) else {
                break;
            };
            let abs = search + rel;
            let preceded_ok = abs > 0 && matches!(out.as_bytes()[abs - 1], b'?' | b'&');
            let eq_pos = abs + key.len();
            if preceded_ok && eq_pos < out.len() && out.as_bytes()[eq_pos] == b'=' {
                let val_start = eq_pos + 1;
                let mut val_end = val_start;
                for (i, ch) in out[val_start..].char_indices() {
                    if matches!(ch, '&' | '#' | '\'' | '"' | ')' | ' ' | '\t' | '\r' | '\n') {
                        break;
                    }
                    val_end = val_start + i + ch.len_utf8();
                }
                if val_end > val_start && &out[val_start..val_end] != "***REDACTED***" {
                    out.replace_range(val_start..val_end, "***REDACTED***");
                    search = val_start + "***REDACTED***".len();
                    continue;
                }
            }
            search = eq_pos.min(out.len());
        }
    }
    out
}

fn redact_auth_headers(input: &str) -> String {
    let mut out = input.to_string();
    // FA-P1-12: Match `Bearer` / `Basic` followed by ONE OR MORE spaces/tabs (not just single space!)
    for kw in &["BEARER", "BASIC"] {
        let mut search = 0usize;
        while search < out.len() {
            let upper = out[search..].to_ascii_uppercase();
            let Some(rel) = upper.find(kw) else {
                break;
            };
            let abs = search + rel;
            let prev_ok = abs == 0
                || !(out.as_bytes()[abs - 1].is_ascii_alphanumeric()
                    || out.as_bytes()[abs - 1] == b'_');
            let after_kw = abs + kw.len();
            if prev_ok && after_kw < out.len() {
                let ws_len = out[after_kw..]
                    .bytes()
                    .take_while(|b| matches!(b, b' ' | b'\t'))
                    .count();
                if ws_len > 0 {
                    let val_start = after_kw + ws_len;
                    let mut val_end = val_start;
                    for (i, ch) in out[val_start..].char_indices() {
                        if ch.is_whitespace() || matches!(ch, '\'' | '"' | ',' | ';' | ')' | '}') {
                            break;
                        }
                        val_end = val_start + i + ch.len_utf8();
                    }
                    if val_end > val_start && &out[val_start..val_end] != "***REDACTED***" {
                        out.replace_range(val_start..val_end, "***REDACTED***");
                        search = val_start + "***REDACTED***".len();
                        continue;
                    }
                }
            }
            search = after_kw.min(out.len());
        }
    }
    out
}

fn redact_create_secret_body(sql: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    if !(upper.contains("SECRET") && upper.contains("CREATE")) {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len());
    let mut depth = 0usize;
    let mut in_single = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            if in_single && chars.peek() == Some(&'\'') {
                chars.next();
                if depth == 0 {
                    out.push('\'');
                    out.push('\'');
                }
                continue;
            }
            in_single = !in_single;
            if depth == 0 {
                out.push(c);
            }
        } else if !in_single && c == '(' {
            if depth == 0 {
                out.push_str("(***REDACTED***)");
            }
            depth += 1;
        } else if !in_single && c == ')' && depth > 0 {
            depth -= 1;
        } else if depth == 0 {
            out.push(c);
        }
    }
    out
}

/// Redact sensitive credentials from raw SQL source for safe logging (`PRINT_QUERIES`).
/// Handles:
/// 1. DuckDB `CREATE [OR REPLACE] [TEMPORARY|PERSISTENT] SECRET ... (...)` statements (redacts entire body)
/// 2. `SET ... SECRET/PASSWORD/TOKEN/KEY/CREDENTIAL = ...` assignments
/// 3. Inline `KEY_ID '...'`, `SECRET '...'`, `PASSWORD '...'`, `SESSION_TOKEN '...'`
/// 4. SQL-lexed string literal URIs (distinguishing standard `'...'` where `\` is literal from
///    `E'...'` escape strings!) + unquoted URIs + standalone query params + `Bearer`/`Basic` tokens (FA-P1-12)
pub fn redact_sql(sql: &str) -> String {
    let step0 = redact_create_secret_body(sql);
    let step1 = redact_kv_patterns(&step0);
    let step2 = redact_uris_in_sql_source(&step1);
    let step3 = redact_standalone_query_params(&step2);
    redact_auth_headers(&step3)
}

fn redact_kv_patterns(sql: &str) -> String {
    let mut redacted = sql.to_string();
    // P1-20: Use ASCII-only uppercase (`to_ascii_uppercase`) so UTF-8 byte offsets are guaranteed 1:1 identical!
    for keyword in &["SECRET", "PASSWORD", "TOKEN", "KEY_ID", "ACCESS_KEY", "CREDENTIAL", "KEY"] {
        let mut search_from = 0;
        while search_from < redacted.len() {
            let upper = redacted[search_from..].to_ascii_uppercase();
            let Some(rel_pos) = upper.find(keyword) else {
                break;
            };
            let abs_pos = search_from + rel_pos;
            let after_kw = abs_pos + keyword.len();
            let rest = &redacted[after_kw..];
            // Check if followed by optional identifier chars (like _KEY, _ACCESS_KEY), whitespace, then '=' or single-quoted string
            let mut idx = 0;
            let bytes = rest.as_bytes();
            while idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
                idx += 1;
            }
            while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
                idx += 1;
            }
            if idx < bytes.len() && bytes[idx] == b'=' {
                idx += 1;
                while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
                    idx += 1;
                }
                let val_start = after_kw + idx;
                let val_end = find_sql_value_end(&redacted[val_start..]) + val_start;
                if val_end > val_start && &redacted[val_start..val_end] != "***REDACTED***" {
                    redacted.replace_range(val_start..val_end, "***REDACTED***");
                    search_from = val_start + "***REDACTED***".len();
                    continue;
                }
            } else if idx < bytes.len() && bytes[idx] == b'\'' {
                let val_start = after_kw + idx;
                let val_end = find_sql_value_end(&redacted[val_start..]) + val_start;
                if val_end > val_start {
                    redacted.replace_range(val_start..val_end, "'***REDACTED***'");
                    search_from = val_start + "'***REDACTED***'".len();
                    continue;
                }
            }
            search_from = after_kw;
        }
    }
    redacted
}

fn find_sql_value_end(s: &str) -> usize {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return 0;
    }
    if bytes[0] == b'\'' {
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i += 1;
        }
        return bytes.len();
    }
    let mut i = 0;
    while i < bytes.len() && bytes[i] != b';' && bytes[i] != b',' && bytes[i] != b')' {
        i += 1;
    }
    i
}

/// Build the user init SQL string (expanded with whitelisted env vars).
/// Returns an explicit error if `INIT_SQL_COMMANDS_FILE` is set but unreadable (P2-05).
pub fn load_user_init_sql(config: &ServerConfig) -> Result<String, String> {
    let mut user_sql = config.init_sql_commands.clone();
    if user_sql.is_empty() && !config.init_sql_commands_file.is_empty() {
        user_sql = std::fs::read_to_string(&config.init_sql_commands_file).map_err(|e| {
            format!(
                "Failed to read INIT_SQL_COMMANDS_FILE '{}': {e}",
                config.init_sql_commands_file
            )
        })?;
    }
    if user_sql.is_empty() {
        Ok(String::new())
    } else {
        Ok(expand_env_vars(&user_sql))
    }
}

impl ServerConfig {
    pub fn s3_config(&self) -> S3SecretConfig {
        S3SecretConfig {
            endpoint: self.s3_endpoint.clone(),
            access_key: self.s3_access_key.clone(),
            secret_key: self.s3_secret_key.clone(),
            region: self.s3_region.clone(),
            use_ssl: self.s3_use_ssl,
            url_style: self.s3_url_style.clone(),
        }
    }

    /// Single authoritative RunMode resolution (P1-13: all aliases like `multiinstance` behave identically).
    pub fn effective_run_mode_enum(&self) -> Result<RunMode, String> {
        let parsed = RunMode::from_str(&self.run_mode)?;
        if parsed == RunMode::SingleNode && !self.catalog_mysql_url.trim().is_empty() {
            let lower = self.run_mode.trim().to_ascii_lowercase();
            if lower.is_empty() || lower == "standalone" {
                return Ok(RunMode::MultiInstance);
            }
        }
        Ok(parsed)
    }

    pub fn effective_catalog_sync_interval_ms(&self) -> u64 {
        if self.catalog_sync_interval > 0 {
            self.catalog_sync_interval.saturating_mul(1000)
        } else {
            self.catalog_sync_interval_ms.max(100)
        }
    }

    pub fn effective_default_catalog(&self) -> Option<String> {
        if !self.default_catalog.trim().is_empty() {
            return Some(self.default_catalog.trim().to_string());
        }
        let is_memory = self.database_filename.trim().is_empty()
            || self.database_filename.trim() == ":memory:";
        if is_memory && self.effective_run_mode_enum() == Ok(RunMode::MultiInstance) {
            Some("doris".to_string())
        } else {
            None
        }
    }

    pub fn effective_sandbox(&self) -> bool {
        if let Some(explicit) = self.duckdb_sandbox {
            return explicit;
        }
        self.effective_run_mode_enum() == Ok(RunMode::MultiInstance)
    }

    pub fn effective_secret(&self) -> String {
        if self.secret_key.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            self.secret_key.clone()
        }
    }

    pub fn listen_addr(&self) -> Result<std::net::SocketAddr, String> {
        let raw = format!("{}:{}", self.hostname, self.port);
        raw.parse()
            .map_err(|e| format!("Invalid listen address '{raw}': {e}"))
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
}

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerConfig")
            .field("backend", &self.backend)
            .field("hostname", &self.hostname)
            .field("port", &self.port)
            .field("database_filename", &self.database_filename)
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("admin_password", &if self.admin_password.is_empty() { "" } else { "[REDACTED]" })
            .field("secret_key", &"[REDACTED]")
            .field("secret_key_previous", &if self.secret_key_previous.is_empty() { "" } else { "[REDACTED]" })
            .field("secret_key_previous_expires_at", &self.secret_key_previous_expires_at)
            .field("init_sql_commands", &if self.init_sql_commands.is_empty() { "" } else { "[REDACTED]" })
            .field("init_sql_commands_file", &self.init_sql_commands_file)
            .field("run_mode", &self.run_mode)
            .field("catalog_mysql_url", &if self.catalog_mysql_url.is_empty() { "" } else { "[REDACTED]" })
            .field("s3_endpoint", &if self.s3_endpoint.is_empty() { "" } else { "[REDACTED]" })
            .field("s3_access_key", &if self.s3_access_key.is_empty() { "" } else { "[REDACTED]" })
            .field("s3_secret_key", &if self.s3_secret_key.is_empty() { "" } else { "[REDACTED]" })
            .field("readonly", &self.readonly)
            .field("duckdb_sandbox", &self.duckdb_sandbox)
            .field("critical_views", &self.critical_views)
            .field("prepare_timeout_secs", &self.prepare_timeout_secs)
            .field("metadata_timeout_secs", &self.metadata_timeout_secs)
            .field("max_exec_memory_bytes", &self.max_exec_memory_bytes)
            .finish()
    }
}

impl ServerConfig {
    pub fn critical_view_list(&self) -> Vec<String> {
        self.critical_views
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect()
    }

    /// Validate configuration values. Returns warnings on Ok, fatal errors on Err.
    pub fn validate(&self) -> Result<Vec<String>, Vec<String>> {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();

        // FA-P1-13: Count ONLY non-whitespace, non-control Unicode characters' UTF-8 bytes so
        // ASCII spaces, full-width spaces (U+3000), NBSP (U+00A0), and control chars NEVER inflate
        // password or HMAC secret key strength!
        let non_ws_bytes = |s: &str| -> usize {
            s.chars()
                .filter(|c| !c.is_whitespace() && !c.is_control())
                .map(|c| c.len_utf8())
                .sum()
        };

        if !self.self_test && non_ws_bytes(&self.password) == 0 {
            errors.push("FLIGHT_PASSWORD is required and must not be blank".to_string());
        }

        // FA-P1-13: Enforce strict dual-role credential separation when ADMIN_PASSWORD is configured
        if !self.admin_password.is_empty() {
            if non_ws_bytes(&self.admin_password) == 0 {
                errors.push("ADMIN_PASSWORD must not be whitespace-only".to_string());
            } else if self.admin_password == self.password {
                errors.push(
                    "ADMIN_PASSWORD must be distinct from FLIGHT_PASSWORD to maintain dual-role separation"
                        .to_string(),
                );
            }
        }

        if !self.s3_endpoint.is_empty() && self.s3_endpoint.contains('@') {
            errors.push(
                "S3_ENDPOINT must not embed credentials ('user:pass@host'); use S3_ACCESS_KEY and S3_SECRET_KEY instead"
                    .to_string(),
            );
        }

        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        const MAX_KEY_ROTATION_WINDOW_SECS: u64 = 30 * 86_400;

        if !self.secret_key.is_empty() && non_ws_bytes(&self.secret_key) == 0 {
            errors.push("SECRET_KEY must not be whitespace-only".to_string());
        }

        if !self.secret_key_previous.is_empty() {
            if non_ws_bytes(&self.secret_key_previous) == 0 {
                errors.push("SECRET_KEY_PREVIOUS must not be whitespace-only".to_string());
            } else if !self.secret_key.is_empty() && self.secret_key_previous == self.secret_key {
                errors.push(
                    "SECRET_KEY_PREVIOUS must differ from SECRET_KEY during key rotation"
                        .to_string(),
                );
            }
            // FA-P1-13: Require a finite, bounded rotation expiry whenever SECRET_KEY_PREVIOUS is set!
            if self.secret_key_previous_expires_at == 0 {
                errors.push(
                    "SECRET_KEY_PREVIOUS_EXPIRES_AT (UNIX epoch seconds) is required when SECRET_KEY_PREVIOUS is configured (previous keys may not remain valid indefinitely)"
                        .to_string(),
                );
            } else if self.secret_key_previous_expires_at <= now_secs {
                errors.push(
                    "SECRET_KEY_PREVIOUS_EXPIRES_AT is already in the past; remove the retired SECRET_KEY_PREVIOUS"
                        .to_string(),
                );
            } else if self.secret_key_previous_expires_at
                > now_secs.saturating_add(MAX_KEY_ROTATION_WINDOW_SECS)
            {
                errors.push(
                    "SECRET_KEY_PREVIOUS_EXPIRES_AT exceeds maximum 30-day key rotation window"
                        .to_string(),
                );
            }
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
                || ml.ends_with("B")
                || ml.ends_with("GiB")
                || ml.ends_with("MiB");
            if !valid {
                errors.push(format!(
                    "DUCKDB_MEMORY_LIMIT '{}' must end with GB, MB, KB, B, GiB, or MiB",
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

        // P2-05: Validate listen address & init SQL file readability up front
        if let Err(e) = self.listen_addr() {
            errors.push(e);
        }
        if self.init_sql_commands.is_empty() && !self.init_sql_commands_file.is_empty() {
            if let Err(e) = std::fs::metadata(&self.init_sql_commands_file) {
                errors.push(format!(
                    "INIT_SQL_COMMANDS_FILE '{}' is not readable: {e}",
                    self.init_sql_commands_file
                ));
            }
        }

        // P1-19: Reject mTLS CA cert configured without TLS cert+key pair (never silently fall back to plaintext!)
        if self.mtls_ca_cert_filename.is_some() {
            let has_tls_pair = self.tls.as_ref().map(|v| v.len() == 2).unwrap_or(false);
            if !has_tls_pair {
                errors.push(
                    "mtls_ca_cert_filename (-M) requires --tls (-T <CERT> <KEY>) to be configured"
                        .to_string(),
                );
            }
        }

        match self.effective_run_mode_enum() {
            Ok(RunMode::MultiInstance) => {
                if self.catalog_mysql_url.trim().is_empty() {
                    errors.push(
                        "CATALOG_MYSQL_URL is required when RUN_MODE is multi-instance".to_string(),
                    );
                }
                if non_ws_bytes(&self.secret_key) < 32 {
                    errors.push(
                        "SECRET_KEY must be explicitly set and contain >= 32 non-whitespace bytes in multi-instance mode"
                            .to_string(),
                    );
                }
                // FA-P1-13: Equivalent non-whitespace strength check for SECRET_KEY_PREVIOUS during key rotation
                if !self.secret_key_previous.is_empty() && non_ws_bytes(&self.secret_key_previous) < 32 {
                    errors.push(
                        "SECRET_KEY_PREVIOUS must contain >= 32 non-whitespace bytes in multi-instance mode"
                            .to_string(),
                    );
                }
                // P1-23: Stateless multi-instance mode requires :memory: (file DB can hold stale local objects)
                let db = self.database_filename.trim();
                if !db.is_empty() && db != ":memory:" {
                    errors.push(format!(
                        "DATABASE_FILENAME ('{db}') must be empty or ':memory:' in stateless multi-instance mode"
                    ));
                }
            }
            Ok(RunMode::SingleNode) => {
                if self.secret_key.is_empty() && !self.self_test {
                    warnings.push(
                        "SECRET_KEY is empty in standalone mode; an ephemeral random key will be generated"
                            .to_string(),
                    );
                } else if !self.secret_key.is_empty() && non_ws_bytes(&self.secret_key) < 16 {
                    errors.push(
                        "SECRET_KEY must contain >= 16 non-whitespace bytes when explicitly configured in standalone mode"
                            .to_string(),
                    );
                }
                if !self.secret_key_previous.is_empty() && non_ws_bytes(&self.secret_key_previous) < 16 {
                    errors.push(
                        "SECRET_KEY_PREVIOUS must contain >= 16 non-whitespace bytes when configured"
                            .to_string(),
                    );
                }
            }
            Err(e) => errors.push(e),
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
            copy_timeout: 660,
            log_level: "info".to_string(),
            connection_pool_size: 8,
            query_concurrency_limit: 8,
            health_port: 8080,
            graceful_shutdown_timeout: 25,
            prestop_grace_secs: 2,
            max_instance_lifetime: 0,
            duckdb_memory_limit: "".to_string(),
            duckdb_threads: "".to_string(),
            duckdb_timezone: "Asia/Shanghai".to_string(),
            duckdb_extension_dir: "".to_string(),
            duckdb_temp_directory: "/tmp/duckdb_spill".to_string(),
            duckdb_max_temp_size: "20GB".to_string(),
            default_catalog: "".to_string(),
            duckdb_sandbox: None,
            duckdb_autoinstall: false,
            log_format: "text".to_string(),
            admin_password: "".to_string(),
            secret_key_previous: "".to_string(),
            secret_key_previous_expires_at: 0,
            prepare_timeout_secs: 30,
            metadata_timeout_secs: 60,
            critical_views: "".to_string(),
            max_exec_memory_bytes: 256 * 1024 * 1024,
            jwt_ttl_secs: 86400,
            max_connection_age_secs: 300,
            run_mode: "standalone".to_string(),
            catalog_mysql_url: "".to_string(),
            catalog_sync_interval_ms: 1000,
            catalog_sync_interval: 0,
            s3_endpoint: "".to_string(),
            s3_access_key: "".to_string(),
            s3_secret_key: "".to_string(),
            s3_region: "us-east-1".to_string(),
            s3_use_ssl: false,
            s3_url_style: "path".to_string(),
            self_test: false,
        }
    }

    #[test]
    fn test_redact_create_secret_parenthesized() {
        let sql = "CREATE OR REPLACE SECRET s3_sec (TYPE S3, KEY_ID 'minioadmin', SECRET 'supersecret123', ENDPOINT '10.0.0.1:9000')";
        let r = redact_sql(sql);
        assert!(!r.contains("minioadmin"));
        assert!(!r.contains("supersecret123"));
        assert!(r.contains("***REDACTED***"));
    }

    #[test]
    fn test_redact_set_password_and_key() {
        let sql = "SET s3_access_key_id = 'ak123'; SET s3_secret_access_key = 'sk456'; SELECT 1";
        let r = redact_sql(sql);
        assert!(!r.contains("ak123"));
        assert!(!r.contains("sk456"));
        assert!(r.contains("SELECT 1"));
    }

    #[test]
    fn test_validate_multi_instance_requires_secret_32() {
        let mut cfg = default_config();
        cfg.run_mode = "multi-instance".to_string();
        cfg.catalog_mysql_url = "mysql://root:pw@127.0.0.1:3306/cat".to_string();
        cfg.secret_key = "too-short".to_string();
        assert!(cfg.validate().is_err());

        cfg.secret_key = "a".repeat(32);
        assert!(cfg.validate().is_ok());

        // P1-13: alias `multiinstance` MUST derive identical sandbox, default_catalog, and secret checks
        cfg.run_mode = "multiinstance".to_string();
        assert_eq!(cfg.effective_run_mode_enum(), Ok(RunMode::MultiInstance));
        assert!(cfg.effective_sandbox());
        assert_eq!(cfg.effective_default_catalog().as_deref(), Some("doris"));
        cfg.secret_key = "short".to_string();
        assert!(cfg.validate().is_err());
        cfg.secret_key = "a".repeat(32);

        // P1-23: file DB rejected in multi-instance mode
        cfg.database_filename = "/data/legacy.db".to_string();
        assert!(cfg.validate().is_err());
        cfg.database_filename = String::new();

        // P1-19: mTLS CA without TLS cert+key rejected
        cfg.mtls_ca_cert_filename = Some(PathBuf::from("/tls/ca.pem"));
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn test_p1_20_redact_unicode_and_quoted_parens() {
        // Unicode `ß` / `İ` change byte length under Unicode to_uppercase(), must NOT panic or miss redaction
        let sql = "SELECT 'ßİ中文' AS u; SET s3_secret_access_key = 'TOP_SECRET_999';";
        let r = redact_sql(sql);
        assert!(!r.contains("TOP_SECRET_999"));
        assert!(r.contains("ßİ中文"));

        // Quoted closing paren inside CREATE SECRET must not leak remaining secret fields
        let secret_sql =
            "CREATE SECRET s (TYPE S3, KEY_ID 'ak)bad', SECRET 'MUST_NOT_LEAK_XYZ', ENDPOINT 'minio:9000')";
        let r2 = redact_sql(secret_sql);
        assert!(!r2.contains("ak)bad"));
        assert!(!r2.contains("MUST_NOT_LEAK_XYZ"));
        assert!(!r2.contains("minio:9000"));
    }

    #[test]
    fn test_s3_secret_sql_escapes_quotes() {
        let s3 = S3SecretConfig {
            endpoint: "http://minio:9000".into(),
            access_key: "ak'1".into(),
            secret_key: "sk'2".into(),
            region: "cn-west-1".into(),
            use_ssl: false,
            url_style: "path".into(),
        };
        let sql = s3.to_secret_sql();
        assert!(sql.contains("TEMPORARY SECRET"));
        assert!(sql.contains("KEY_ID 'ak''1'"));
        assert!(sql.contains("SECRET 'sk''2'"));
        assert!(sql.contains("ENDPOINT 'minio:9000'"));
    }

    #[test]
    fn test_fa_p1_12_redacted_debug_help_and_uri_sanitization() {
        use clap::CommandFactory;

        let mut cfg = default_config();
        cfg.password = "SENTINEL_PASS_999".into();
        cfg.admin_password = "SENTINEL_ADMIN_888".into();
        cfg.secret_key = "SENTINEL_SECRET_KEY_32_BYTES_XXXX".into();
        cfg.secret_key_previous = "SENTINEL_PREV_KEY_32_BYTES_YYYYYY".into();
        cfg.catalog_mysql_url = "mysql://root:SENTINEL_DB_PW@10.0.0.1:2881/cat".into();
        cfg.s3_access_key = "SENTINEL_S3_AK".into();
        cfg.s3_secret_key = "SENTINEL_S3_SK".into();
        cfg.init_sql_commands = "CREATE SECRET s (TYPE S3, SECRET 'SENTINEL_INIT_SK')".into();

        let dbg = format!("{cfg:?}");
        for sentinel in [
            "SENTINEL_PASS_999",
            "SENTINEL_ADMIN_888",
            "SENTINEL_SECRET_KEY",
            "SENTINEL_PREV_KEY",
            "SENTINEL_DB_PW",
            "SENTINEL_S3_AK",
            "SENTINEL_S3_SK",
            "SENTINEL_INIT_SK",
        ] {
            assert!(!dbg.contains(sentinel), "Debug leaked sentinel {sentinel}: {dbg}");
        }

        // Verify sensitive CLI args have hide_env_values enabled
        let cmd = ServerConfig::command();
        for arg_id in [
            "password",
            "admin_password",
            "secret_key",
            "secret_key_previous",
            "catalog_mysql_url",
            "s3_endpoint",
            "s3_access_key",
            "s3_secret_key",
            "init_sql_commands",
        ] {
            let arg = cmd.get_arguments().find(|a| a.get_id() == arg_id).unwrap();
            assert!(
                arg.is_hide_env_values_set(),
                "Sensitive arg '{arg_id}' must set hide_env_values"
            );
        }

        // Verify URI userinfo, DuckDB LINE 1 snippets (even left-truncated), ALL query params,
        // and multi-space Bearer/Basic tokens are scrubbed from errors AND PRINT_QUERIES redact_sql!
        let raw_err = "IO Error: GET https://user:URI_PW_777@minio.local:9000/b/f.parquet?sig=CUSTOM_SIG_555&tok=TOK_666 failed; Authorization: Bearer   JWT_SECRET_444; Basic\tBASIC_SECRET_333\nLINE 1: ...read_parquet('...LEFT_TRUNC_SECRET_888')\n        ^";
        let clean = sanitize_error_message(raw_err);
        for s in [
            "URI_PW_777",
            "CUSTOM_SIG_555",
            "TOK_666",
            "JWT_SECRET_444",
            "BASIC_SECRET_333",
            "LEFT_TRUNC_SECRET_888",
            "LINE 1:",
        ] {
            assert!(!clean.contains(s), "Sanitized error leaked {s}: {clean}");
        }
        assert!(clean.contains("minio.local:9000/b/f.parquet"));

        let sql_with_uri = "SELECT * FROM read_parquet('https://u:SQL_URI_PW@h:9000/a.parquet?parts=a,b;c=d&custom=CANARY_999&sig=SQL_SIG_999')";
        let clean_sql = redact_sql(sql_with_uri);
        assert!(!clean_sql.contains("SQL_URI_PW"));
        assert!(!clean_sql.contains("SQL_SIG_999"));
        assert!(!clean_sql.contains("CANARY_999"));

        // Unquoted error text with commas/semicolons in query string MUST also redact trailing CANARY!
        let unquoted_err = "IO Error: GET https://example.invalid/p?parts=a,b;c=d&custom=UNQUOTED_CANARY_888 failed";
        let clean_unq = sanitize_error_message(unquoted_err);
        assert!(!clean_unq.contains("UNQUOTED_CANARY_888"), "Leaked trailing query param: {clean_unq}");
        assert!(clean_unq.contains("example.invalid/p?***REDACTED***"));

        // FA-P1-12 R5/R6: SQL doubled-quote escapes (`O''Brien`, `O'',x`), backslash + doubled-quote
        // in standard SQL (`O\'',x`), evaluated DuckDB conversion errors where apostrophe is adjacent
        // to `,`/`;`/`)` (`O',x` and `u:abc',CANARY@host`), unclosed quotes, AND exact double-pass
        // idempotence (`f(f(x)) == f(x)`) + normal `host:port` preservation!
        let sql_escaped_q = "SELECT 'https://example.invalid/p?label=O''Brien&custom=CANARY_SQL_QUOTE'";
        let sql_comma_after_apo = "SELECT CAST('https://example.invalid/p?label=O'',x&custom=CANARY_A' AS INT)";
        let sql_ui_comma_after_apo = "SELECT CAST('https://u:abc'',CANARY_B@example.invalid/p' AS INT)";
        let sql_backslash_doubled = r#"SELECT 'https://example.invalid/p?label=O\'',x&custom=CANARY_C'"#;
        let err_escaped_q = "Binder Error: bad URI 'https://example.invalid/p?label=O''Brien&custom=CANARY_ERR_QUOTE'";
        let err_eval_apostrophe = "Conversion Error: Could not convert string 'https://example.invalid/p?label=O'Brien&custom=CANARY_EVAL_APO' to INT32";
        let err_eval_apo_comma = "Conversion Error: Could not convert string 'https://example.invalid/p?label=O',x&custom=CANARY_A' to INT32";
        let err_eval_ui_apo_comma = "Conversion Error: Could not convert string 'https://u:abc',CANARY_B@example.invalid/p' to INT32";
        let err_unquoted_apostrophe = "IO Error: GET https://u:O'Brien,CANARY_UI_APO@example.invalid/p?label=O'Brien&custom=CANARY_Q_APO failed";
        let unclosed_q = "Parser Error near 'https://example.invalid/p?label=O''Brien&custom=CANARY_UNCLOSED";
        let unclosed_apo_comma = "Parser Error near 'https://example.invalid/p?label=O',x&custom=CANARY_UNCLOSED_2";
        let userinfo_punct = "IO Error: GET https://u:abc,CANARY_UI_COMMA)x@example.invalid/p?k=CANARY_UI_TAIL failed";
        let userinfo_quoted_sql = "SELECT 'https://u:O''Brien,CANARY_UI_SQL@example.invalid/p?a=O''Brien&custom=CANARY_BOTH'";
        let normal_host_port = "IO Error: GET https://minio.local:9000/b/f.parquet failed (https://minio.local:9000)";

        for (label, raw_in, canaries) in [
            ("sql_escaped_q", sql_escaped_q, vec!["CANARY_SQL_QUOTE", "O''Brien"]),
            ("sql_comma_after_apo", sql_comma_after_apo, vec!["CANARY_A", "O'',x"]),
            ("sql_ui_comma_after_apo", sql_ui_comma_after_apo, vec!["CANARY_B", "u:abc"]),
            ("sql_backslash_doubled", sql_backslash_doubled, vec!["CANARY_C", "O\\''"]),
            ("userinfo_quoted_sql", userinfo_quoted_sql, vec!["CANARY_UI_SQL", "CANARY_BOTH", "O''Brien"]),
        ] {
            let r_sql = redact_sql(raw_in);
            let r_sql_2 = redact_sql(&r_sql);
            assert_eq!(r_sql, r_sql_2, "[{label}] redact_sql must be strictly idempotent");

            let r_err = sanitize_error_message(raw_in);
            let r_err_2 = sanitize_error_message(&r_err);
            assert_eq!(r_err, r_err_2, "[{label}] sanitize_error_message must be strictly idempotent");

            for c in canaries {
                assert!(!r_sql.contains(c), "[{label}] redact_sql leaked {c}: {r_sql}");
                assert!(!r_err.contains(c), "[{label}] sanitize_error_message leaked {c}: {r_err}");
            }
        }
        // Evaluated DuckDB error messages (values interpolated directly into single quotes, not SQL source)
        for (label, raw_in, canaries) in [
            ("err_escaped_q", err_escaped_q, vec!["CANARY_ERR_QUOTE", "O''Brien"]),
            ("err_eval_apostrophe", err_eval_apostrophe, vec!["CANARY_EVAL_APO", "O'Brien"]),
            ("err_eval_apo_comma", err_eval_apo_comma, vec!["CANARY_A", "O',x"]),
            ("err_eval_ui_apo_comma", err_eval_ui_apo_comma, vec!["CANARY_B", "u:abc"]),
            ("err_unquoted_apostrophe", err_unquoted_apostrophe, vec!["CANARY_UI_APO", "CANARY_Q_APO", "O'Brien"]),
            ("unclosed_q", unclosed_q, vec!["CANARY_UNCLOSED", "O''Brien"]),
            ("unclosed_apo_comma", unclosed_apo_comma, vec!["CANARY_UNCLOSED_2", "O',x"]),
            ("userinfo_punct", userinfo_punct, vec!["CANARY_UI_COMMA", "CANARY_UI_TAIL", "u:abc"]),
        ] {
            let r_err = sanitize_error_message(raw_in);
            let r_err_2 = sanitize_error_message(&r_err);
            assert_eq!(r_err, r_err_2, "[{label}] sanitize_error_message must be strictly idempotent");
            for c in canaries {
                assert!(!r_err.contains(c), "[{label}] sanitize_error_message leaked {c}: {r_err}");
            }
        }
        // Normal host:port (even followed by `)`) MUST remain readable and idempotent!
        let clean_hp = sanitize_error_message(normal_host_port);
        assert_eq!(clean_hp, sanitize_error_message(&clean_hp));
        assert!(clean_hp.contains("minio.local:9000/b/f.parquet"), "host:port damaged: {clean_hp}");
        assert!(clean_hp.contains("(https://minio.local:9000)"), "paren host:port damaged: {clean_hp}");

        // S3_ENDPOINT with embedded userinfo rejected by validate() AND even scheme-less endpoint hidden in Debug!
        let mut cfg_s3 = default_config();
        cfg_s3.s3_endpoint = "http://ak:S3_EP_SECRET@minio:9000".into();
        assert!(cfg_s3.validate().is_err());
        assert!(!format!("{cfg_s3:?}").contains("S3_EP_SECRET"));
        cfg_s3.s3_endpoint = "minio-internal-secret-host:9000".into();
        assert!(!format!("{cfg_s3:?}").contains("minio-internal-secret-host"));

        // EngineConfig Debug must hide init_sql
        let mut eng_cfg = crate::engine::EngineConfig::default();
        eng_cfg.init_sql = "CREATE SECRET s (TYPE S3, SECRET 'ENG_INIT_SECRET_777')".into();
        assert!(!format!("{eng_cfg:?}").contains("ENG_INIT_SECRET_777"));
    }

    #[test]
    fn test_fa_p1_13_dual_role_and_previous_secret_validation() {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let valid_exp = now_secs + 3600;

        let mut cfg = default_config();
        // Same admin & normal password rejected
        cfg.admin_password = cfg.password.clone();
        assert!(cfg.validate().is_err());

        cfg.admin_password = "   ".into();
        assert!(cfg.validate().is_err());

        cfg.admin_password = "distinct_admin_password".into();
        assert!(cfg.validate().is_ok());

        // Standalone explicit short/space-padded primary secret rejected equally with previous secret
        cfg.secret_key = "short_key".into();
        assert!(cfg.validate().is_err());
        cfg.secret_key = format!("a{}b", " ".repeat(20));
        assert!(cfg.validate().is_err());
        cfg.secret_key = "s".repeat(16);
        assert!(cfg.validate().is_ok());

        // Multi-instance previous key requires >= 32 non-whitespace bytes, distinct from primary,
        // AND a mandatory bounded future expiry (`SECRET_KEY_PREVIOUS_EXPIRES_AT`)!
        cfg.run_mode = "multi-instance".into();
        cfg.catalog_mysql_url = "mysql://root:pw@127.0.0.1:3306/cat".into();
        cfg.secret_key = "a".repeat(32);

        cfg.secret_key_previous = "b".repeat(32);
        // Zero (indefinite) expiry MUST be rejected!
        cfg.secret_key_previous_expires_at = 0;
        assert!(cfg.validate().is_err());

        // Already-expired previous key MUST be rejected at startup!
        cfg.secret_key_previous_expires_at = now_secs.saturating_sub(10);
        assert!(cfg.validate().is_err());

        // Overly long (>30 days) rotation window MUST be rejected!
        cfg.secret_key_previous_expires_at = now_secs + 31 * 86_400;
        assert!(cfg.validate().is_err());

        // Valid future expiry within 30 days passes, while weak/space-padded/duplicate keys fail
        cfg.secret_key_previous_expires_at = valid_exp;
        assert!(cfg.validate().is_ok());

        cfg.secret_key_previous = "short_prev".into();
        assert!(cfg.validate().is_err());

        cfg.secret_key_previous = format!("x{}y", " ".repeat(35));
        assert!(cfg.validate().is_err());

        cfg.secret_key_previous = cfg.secret_key.clone();
        assert!(cfg.validate().is_err());

        // FA-P1-13: Unicode whitespace (U+3000 full-width space = 3 UTF-8 bytes, U+00A0 NBSP)
        // MUST NEVER count toward primary or previous key strength or password non-emptiness!
        cfg.secret_key = "\u{3000}".repeat(12); // 36 UTF-8 bytes of Unicode whitespace -> REJECT!
        assert!(cfg.validate().is_err());
        cfg.secret_key = format!("a{}b", "\u{00A0}".repeat(20));
        assert!(cfg.validate().is_err());
        cfg.secret_key = "a".repeat(31); // exact lower boundary -> REJECT in multi-instance!
        assert!(cfg.validate().is_err());
        cfg.secret_key = "a".repeat(32);

        cfg.secret_key_previous = "\u{3000}".repeat(12);
        assert!(cfg.validate().is_err());
        cfg.secret_key_previous = format!("x{}y", "\u{00A0}".repeat(20));
        assert!(cfg.validate().is_err());
        cfg.secret_key_previous = "b".repeat(31);
        assert!(cfg.validate().is_err());

        cfg.secret_key_previous = "b".repeat(32);
        assert!(cfg.validate().is_ok());

        // Standalone 15 vs 16 non-whitespace boundary + Unicode whitespace password rejection
        let mut scfg = default_config();
        scfg.password = "\u{3000}\u{00A0}".into();
        assert!(scfg.validate().is_err());
        scfg.password = "valid_pw".into();
        scfg.secret_key = "\u{3000}".repeat(8);
        assert!(scfg.validate().is_err());
        scfg.secret_key = "k".repeat(15);
        assert!(scfg.validate().is_err());
        scfg.secret_key = "k".repeat(16);
        assert!(scfg.validate().is_ok());
    }
}
