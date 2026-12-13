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

    #[arg(short = 'R', long, env = "FLIGHT_PORT", default_value = "31337")]
    pub port: u16,

    #[arg(short = 'D', long, env = "DATABASE_FILENAME", default_value = "")]
    pub database_filename: String,

    #[arg(short = 'U', long, env = "FLIGHT_USERNAME", hide_env_values = true, default_value = "flight_username")]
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
    #[arg(long, env = "ADMIN_PORT", default_value_t = 0)]
    pub admin_port: u16,
    #[arg(long, env = "ADMIN_HOSTNAME", default_value = "")]
    pub admin_hostname: String,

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

    /// In-flight parameter and output budget in bytes. MB and MiB suffixes denote 1024² bytes.
    #[arg(long, env = "MAX_EXEC_MEMORY_BYTES", default_value = "268435456", value_parser = parse_execution_bytes)]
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

    #[arg(long, env = "S3_USE_SSL", action = clap::ArgAction::Set, num_args=0..=1, default_missing_value="true", default_value = "true")]
    pub s3_use_ssl: bool,

    #[arg(long, env = "S3_URL_STYLE", default_value = "path")]
    pub s3_url_style: String,

    #[arg(long, env = "SANDBOX_ALLOWED_DIRECTORIES", default_value = "s3://", hide_env_values = true)]
    pub sandbox_allowed_directories: String,

    #[arg(long, env = "S3_CA_CERT_PATH", default_value = "")]
    pub s3_ca_cert_path: String,

    #[arg(long, env = "ADMIN_USERNAME", hide_env_values = true)]
    pub admin_username: Option<String>,

    /// Limit authenticated administrators to the controlled HTTP actions.
    #[arg(long, env = "ADMIN_RESTRICT_TO_MANAGED_ACTIONS", default_value_t = false, action = clap::ArgAction::Set)]
    pub admin_restrict_to_managed_actions: bool,

    #[arg(long, env = "CATALOG_POOL_MIN_CONNECTIONS", default_value_t = 1)]
    pub catalog_pool_min_connections: usize,

    #[arg(long, env = "CATALOG_POOL_MAX_CONNECTIONS", default_value_t = 6)]
    pub catalog_pool_max_connections: usize,

    #[arg(long, env = "CATALOG_SCHEMA_MODE", value_parser = ["auto", "verify-only"], default_value = "auto")]
    pub catalog_schema_mode: String,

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
            .field("endpoint", &"[REDACTED]")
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
    let step0 = redact_create_secret_body_sql(&stripped, true);
    let step1 = redact_uris_in_error_text(&step0);
    let step2 = redact_sql_tokens(&step1, false, true);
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

/// Check whether a byte is valid inside a DuckDB/Postgres dollar-quote tag
/// (matches DuckDB `Tokenizer::IsValidDollarTagCharacter` in `base_tokenizer.cpp:238-254`).
#[inline]
fn is_valid_dollar_tag_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// If `sql[start..]` starts a DuckDB dollar-quoted string delimiter (`$$` or `$tag$`),
/// return the full opening delimiter slice (including both `$` signs). Positional parameters
/// like `$1` return `None`.
fn parse_dollar_quote_tag(sql: &str, start: usize) -> Option<&str> {
    let bytes = sql.as_bytes();
    if start + 1 >= bytes.len() || bytes[start] != b'$' {
        return None;
    }
    if bytes[start + 1].is_ascii_digit() {
        return None;
    }
    let mut idx = start + 1;
    while idx < bytes.len() {
        if bytes[idx] == b'$' {
            return Some(&sql[start..=idx]);
        }
        if !is_valid_dollar_tag_byte(bytes[idx]) {
            return None;
        }
        idx += 1;
    }
    None
}

/// Find every valid `scheme://` start byte offset within `segment`.
/// A valid RFC 3986 scheme starts with an ASCII letter followed by `[A-Za-z0-9+.-]*`, and is not
/// immediately preceded by another scheme/identifier character.
fn find_uri_scheme_starts(segment: &str) -> Vec<usize> {
    let bytes = segment.as_bytes();
    let mut starts = Vec::new();
    let mut search = 0usize;
    while search < bytes.len() {
        let Some(rel) = segment[search..].find("://") else {
            break;
        };
        let sep = search + rel;
        let mut s = sep;
        while s > 0
            && (bytes[s - 1].is_ascii_alphanumeric() || matches!(bytes[s - 1], b'+' | b'-' | b'.'))
        {
            s -= 1;
        }
        if s < sep && bytes[s].is_ascii_alphabetic() {
            let prev_is_ident = s > 0 && (bytes[s - 1].is_ascii_alphanumeric() || bytes[s - 1] == b'_');
            if !prev_is_ident {
                starts.push(s);
            }
        }
        search = sep + 3;
    }
    starts
}

/// Redact EVERY URI's userinfo and query string inside an already-delimited string segment
/// (either the body of a lexed SQL string literal — `'...'`, `E'...'`, `$$...$$`, `$tag$...$tag$`,
/// `"..."` — OR an evaluated error-text value span).
///
/// Handles MULTIPLE URIs inside a single string literal (e.g.,
/// `'https://a.invalid/p https://u:CANARY_F@b.invalid/q?x=1'`) by partitioning the segment across
/// all `scheme://` boundaries first so URI 1's query scan can NEVER swallow URI 2's userinfo!
fn redact_uri_segment_in_place(segment: &str) -> String {
    let uri_starts = find_uri_scheme_starts(segment);
    if uri_starts.is_empty() {
        return segment.to_string();
    }
    let mut out = String::with_capacity(segment.len());
    out.push_str(&segment[..uri_starts[0]]);

    for (idx, &start) in uri_starts.iter().enumerate() {
        let is_last = idx + 1 == uri_starts.len();
        let hard_end = if is_last {
            segment.len()
        } else {
            uri_starts[idx + 1]
        };
        let chunk = &segment[start..hard_end];
        let sep_rel = match chunk.find("://") {
            Some(p) => p,
            None => {
                out.push_str(chunk);
                continue;
            }
        };
        let after_scheme_rel = sep_rel + 3;
        out.push_str(&chunk[..after_scheme_rel]);

        let after_scheme = &chunk[after_scheme_rel..];
        let (uri_body, trailing_ws) = if is_last {
            (after_scheme, "")
        } else {
            let trimmed_len = after_scheme
                .trim_end_matches(|c: char| c.is_ascii_whitespace())
                .len();
            (&after_scheme[..trimmed_len], &after_scheme[trimmed_len..])
        };

        let slash_q_hash = uri_body
            .find(|c| matches!(c, '/' | '?' | '#'))
            .unwrap_or(uri_body.len());
        let auth_candidate = &uri_body[..slash_q_hash];

        let rest_start = if let Some(last_at) = auth_candidate.rfind('@') {
            out.push_str("***REDACTED***@");
            out.push_str(&auth_candidate[last_at + 1..]);
            slash_q_hash
        } else {
            let host_end = auth_candidate
                .find(|c: char| c.is_whitespace())
                .unwrap_or(slash_q_hash);
            let authority = &uri_body[..host_end];
            if !authority.starts_with('[') && authority != "***REDACTED***" {
                if let Some(colon) = authority.find(':') {
                    let after_colon_port = authority[colon + 1..]
                        .trim_end_matches(|c| matches!(c, ')' | ']' | ',' | ';'));
                    let is_valid_port = !after_colon_port.is_empty()
                        && after_colon_port.bytes().all(|b| b.is_ascii_digit())
                        && after_colon_port.parse::<u16>().is_ok();
                    if !is_valid_port {
                        out.push_str("***REDACTED***");
                    } else {
                        out.push_str(authority);
                    }
                } else {
                    out.push_str(authority);
                }
            } else {
                out.push_str(authority);
            }
            host_end
        };

        let rest = &uri_body[rest_start..];
        if let Some(q_rel) = rest.find('?') {
            // Once inside a URI query string (`?...`), redact EVERYTHING to the end of the literal
            // segment and stop so nested URLs inside query parameters (e.g.
            // `'https://a.invalid/p?next=https://b.invalid/q&custom=CANARY_N'`) NEVER split the
            // query or leave trailing parameters unredacted!
            out.push_str(&rest[..=q_rel]);
            out.push_str("***REDACTED***");
            break;
        } else {
            out.push_str(rest);
        }
        out.push_str(trailing_ws);
    }

    out
}

/// Redact unquoted URIs (authority up to `/`, `?`, `#`, whitespace, `<`, `>`; query up to
/// whitespace, `<`, `>`) outside SQL string literals and quoted error values.
fn redact_unquoted_uris(input: &str) -> String {
    let mut out = input.to_string();
    let mut search = 0usize;
    while search < out.len() {
        let Some(rel) = out[search..].find("://") else {
            break;
        };
        let sep = search + rel;
        let bytes = out.as_bytes();
        let mut s = sep;
        while s > search
            && (bytes[s - 1].is_ascii_alphanumeric() || matches!(bytes[s - 1], b'+' | b'-' | b'.'))
        {
            s -= 1;
        }
        let after_scheme = sep + 3;
        if s == sep || !bytes[s].is_ascii_alphabetic() {
            search = after_scheme;
            continue;
        }
        let rest = &out[after_scheme..];
        let uri_end = rest
            .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>'))
            .unwrap_or(rest.len());
        let full_uri = &out[s..after_scheme + uri_end];
        let scrubbed = redact_uri_segment_in_place(full_uri);
        out.replace_range(s..after_scheme + uri_end, &scrubbed);
        search = s + scrubbed.len();
    }
    out
}

/// Lossless DuckDB 2.0.1 SQL token kinds mirroring `duckdb/src/parser/peg/tokenizer/base_tokenizer.cpp`
/// so URI scrubbing, KV scrubbing, and `CREATE SECRET` body scrubbing all share exact lexical
/// boundaries (line comments ending on `\r`/`\n`, nested `/* ... */` comments, `"..."` and `` `...` ``
/// quoted identifiers, `$tag$...$tag$` dollar strings only in STANDARD state, `'...'`/`E'...'`/`N'...'`/
/// `B'...'`/`X'...'`/`U&'...'` string literals, and `$`-containing identifiers such as `col$$a$b`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqlTokenKind {
    Whitespace,
    LineComment,
    BlockComment { closed: bool },
    QuotedIdent { quote: u8, closed: bool },
    DollarString { tag_len: usize, closed: bool },
    StringLiteral { prefix_len: usize, closed: bool },
    Ident,
    Punct,
}

#[derive(Debug, Clone, Copy)]
struct SqlToken<'a> {
    kind: SqlTokenKind,
    text: &'a str,
    start: usize,
    end: usize,
}

const MAX_COMMENT_REDACT_DEPTH: usize = 64;

fn tokenize_duckdb_sql(sql: &str, is_error_mode: bool) -> Vec<SqlToken<'_>> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut tokens = Vec::new();
    let mut i = 0usize;

    while i < len {
        let b = bytes[i];
        // 1. ASCII whitespace
        if b.is_ascii_whitespace() {
            let start = i;
            i += 1;
            while i < len && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            tokens.push(SqlToken {
                kind: SqlTokenKind::Whitespace,
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        // 2. Line comment `-- ... (\r | \n | \r\n)` (`base_tokenizer.cpp:591-599`)
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < len && bytes[i] != b'\n' && bytes[i] != b'\r' {
                i += 1;
            }
            if i < len {
                if bytes[i] == b'\r' && i + 1 < len && bytes[i + 1] == b'\n' {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            tokens.push(SqlToken {
                kind: SqlTokenKind::LineComment,
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        // 3. Nested block comment `/* ... */` (`base_tokenizer.cpp:577-589`)
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                    i += ch_len;
                }
            }
            tokens.push(SqlToken {
                kind: SqlTokenKind::BlockComment { closed: depth == 0 },
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        // 4. Quoted identifier `"..."` or `` `...` `` with doubled-quote escape (`base_tokenizer.cpp:42-45,358-362,414-418,577-590`)
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            let mut closed = false;
            while i < len {
                if bytes[i] == quote {
                    if i + 1 < len && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    closed = true;
                    i += 1;
                    break;
                }
                let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                i += ch_len;
            }
            tokens.push(SqlToken {
                kind: SqlTokenKind::QuotedIdent { quote, closed },
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        // 5. Dollar-quoted string `$$...$$` or `$tag$...$tag$` (ONLY in STANDARD state —
        //    identifiers containing `$` or `$$` like `col$a$b` / `col$$a$b` are consumed as a
        //    single `Ident` token in step 7, matching `base_tokenizer.cpp:238-255,545-555`!)
        if b == b'$' {
            if let Some(tag) = parse_dollar_quote_tag(sql, i) {
                let start = i;
                let tag_len = tag.len();
                let content_start = i + tag_len;
                let (closed, end_idx) =
                    if let Some(close_rel) = sql[content_start..].find(tag) {
                        (true, content_start + close_rel + tag_len)
                    } else {
                        (false, len)
                    };
                i = end_idx;
                tokens.push(SqlToken {
                    kind: SqlTokenKind::DollarString { tag_len, closed },
                    text: &sql[start..i],
                    start,
                    end: i,
                });
                continue;
            }
        }
        // 6. Single-quoted string literal (standard `'...'`, escape `E'...'`/`e'...'`, national/bit/hex
        //    `N'...'`/`B'...'`/`X'...'`, or Unicode `U&'...'`, matching `base_tokenizer.cpp:91-105,457-467`).
        let str_prefix: Option<(usize, bool)> = if matches!(b, b'U' | b'u')
            && i + 2 < len
            && bytes[i + 1] == b'&'
            && bytes[i + 2] == b'\''
        {
            Some((2, false))
        } else if matches!(b, b'E' | b'e') && i + 1 < len && bytes[i + 1] == b'\'' {
            Some((1, true))
        } else if matches!(b, b'N' | b'n' | b'B' | b'b' | b'X' | b'x')
            && i + 1 < len
            && bytes[i + 1] == b'\''
        {
            Some((1, false))
        } else if b == b'\'' {
            // In error-prose mode, do not treat English contractions (`User's`, `can't`) as unclosed strings
            let is_contraction = is_error_mode
                && i > 0
                && bytes[i - 1].is_ascii_alphabetic()
                && i + 1 < len
                && bytes[i + 1].is_ascii_alphabetic();
            if is_contraction {
                None
            } else {
                Some((0, false))
            }
        } else {
            None
        };
        if let Some((prefix_len, escape_backslash)) = str_prefix {
            let start = i;
            i += prefix_len + 1;
            let mut closed = false;
            while i < len {
                if escape_backslash && bytes[i] == b'\\' {
                    i += 1;
                    if i < len {
                        let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                        i += ch_len;
                    }
                    continue;
                }
                if bytes[i] == b'\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    closed = true;
                    i += 1;
                    break;
                }
                let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                i += ch_len;
            }
            tokens.push(SqlToken {
                kind: SqlTokenKind::StringLiteral { prefix_len, closed },
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        // 7. Unquoted identifier (`[A-Za-z_\x80-\xff][A-Za-z0-9_$\x80-\xff]*`)
        if b.is_ascii_alphabetic() || b == b'_' || b >= 0x80 {
            let start = i;
            let first_len = sql[i..].chars().next().map_or(1, char::len_utf8);
            i += first_len;
            while i < len {
                let nb = bytes[i];
                if nb.is_ascii_alphanumeric() || nb == b'_' || nb == b'$' {
                    i += 1;
                } else if nb >= 0x80 {
                    let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
                    i += ch_len;
                } else {
                    break;
                }
            }
            tokens.push(SqlToken {
                kind: SqlTokenKind::Ident,
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        // 8. Punctuation / digits / other single UTF-8 character
        let start = i;
        let ch_len = sql[i..].chars().next().map_or(1, char::len_utf8);
        i += ch_len;
        tokens.push(SqlToken {
            kind: SqlTokenKind::Punct,
            text: &sql[start..i],
            start,
            end: i,
        });
    }
    tokens
}

const SENSITIVE_KV_KEYWORDS: &[&str] = &[
    "SECRET",
    "PASSWORD",
    "TOKEN",
    "KEY_ID",
    "ACCESS_KEY",
    "CREDENTIAL",
    "KEY",
];

fn is_sensitive_kv_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    SENSITIVE_KV_KEYWORDS.iter().any(|kw| upper.contains(kw))
}

fn is_sensitive_ident_token(tok: &SqlToken<'_>) -> bool {
    match tok.kind {
        SqlTokenKind::Ident => is_sensitive_kv_name(tok.text),
        SqlTokenKind::QuotedIdent { quote, closed } => {
            let inner = if closed && tok.text.len() >= 2 {
                &tok.text[1..tok.text.len() - 1]
            } else if !tok.text.is_empty() {
                &tok.text[1..]
            } else {
                ""
            };
            let q = quote as char;
            let doubled = [q, q].iter().collect::<String>();
            let single = q.to_string();
            let unquoted = inner.replace(&doubled, &single);
            is_sensitive_kv_name(&unquoted)
        }
        _ => false,
    }
}

fn is_sensitive_string_key_token(tok: &SqlToken<'_>) -> bool {
    match tok.kind {
        SqlTokenKind::StringLiteral { prefix_len, closed } => {
            let open_end = prefix_len + 1;
            let body_end = if closed && tok.text.len() > open_end {
                tok.text.len() - 1
            } else {
                tok.text.len()
            };
            let inner = &tok.text[open_end.min(body_end)..body_end];
            is_sensitive_kv_name(&inner.replace("''", "'"))
        }
        _ => false,
    }
}

fn next_significant_token(tokens: &[SqlToken<'_>], mut idx: usize) -> Option<usize> {
    while idx < tokens.len() {
        if !matches!(
            tokens[idx].kind,
            SqlTokenKind::Whitespace | SqlTokenKind::LineComment | SqlTokenKind::BlockComment { .. }
        ) {
            return Some(idx);
        }
        idx += 1;
    }
    None
}

fn prev_significant_token(tokens: &[SqlToken<'_>], mut idx: usize) -> Option<usize> {
    while idx > 0 {
        idx -= 1;
        if !matches!(
            tokens[idx].kind,
            SqlTokenKind::Whitespace | SqlTokenKind::LineComment | SqlTokenKind::BlockComment { .. }
        ) {
            return Some(idx);
        }
    }
    None
}

fn redact_quoted_value_token(tok: &SqlToken<'_>) -> Option<String> {
    match tok.kind {
        SqlTokenKind::StringLiteral { prefix_len, .. } => {
            Some(format!("{}'***REDACTED***'", &tok.text[..prefix_len]))
        }
        SqlTokenKind::DollarString { tag_len, .. } => {
            let tag = &tok.text[..tag_len];
            Some(format!("{tag}***REDACTED***{tag}"))
        }
        SqlTokenKind::QuotedIdent { quote, .. } => {
            let q = quote as char;
            Some(format!("{q}***REDACTED***{q}"))
        }
        _ => None,
    }
}

#[inline]
fn is_unquoted_kv_delimiter(tok: &SqlToken<'_>) -> bool {
    match tok.kind {
        SqlTokenKind::Whitespace
        | SqlTokenKind::LineComment
        | SqlTokenKind::BlockComment { .. }
        | SqlTokenKind::StringLiteral { .. }
        | SqlTokenKind::DollarString { .. }
        | SqlTokenKind::QuotedIdent { .. } => true,
        SqlTokenKind::Punct => matches!(
            tok.text,
            ";" | "," | ")" | "(" | "'" | "\"" | "`" | "&" | "#" | "="
        ),
        SqlTokenKind::Ident => false,
    }
}

#[inline]
fn is_subquery_or_stmt_boundary(tok: &SqlToken<'_>) -> bool {
    (tok.kind == SqlTokenKind::Punct && tok.text == ";")
        || (tok.kind == SqlTokenKind::Ident
            && matches!(
                tok.text.to_ascii_uppercase().as_str(),
                "SELECT" | "VALUES" | "FROM" | "WHERE"
            ))
}

#[inline]
fn is_concat_op_at(tokens: &[SqlToken<'_>], idx: usize) -> bool {
    idx + 1 < tokens.len()
        && tokens[idx].kind == SqlTokenKind::Punct
        && tokens[idx].text == "|"
        && tokens[idx + 1].kind == SqlTokenKind::Punct
        && tokens[idx + 1].text == "|"
}

/// Match a RHS comparison/assignment operator starting at `op_idx`.
/// Returns `Some((op_end_idx, allow_unquoted))`.
fn match_rhs_kv_op(tokens: &[SqlToken<'_>], op_idx: usize) -> Option<(usize, bool)> {
    let tok = &tokens[op_idx];
    if tok.kind == SqlTokenKind::Punct {
        match tok.text {
            "=" => {
                if op_idx + 1 < tokens.len()
                    && tokens[op_idx + 1].kind == SqlTokenKind::Punct
                    && tokens[op_idx + 1].text == ">"
                {
                    return Some((op_idx + 1, true));
                }
                return Some((op_idx, true));
            }
            "!" => {
                if op_idx + 1 < tokens.len()
                    && tokens[op_idx + 1].kind == SqlTokenKind::Punct
                    && tokens[op_idx + 1].text == "="
                {
                    return Some((op_idx + 1, true));
                }
            }
            "<" => {
                if op_idx + 1 < tokens.len()
                    && tokens[op_idx + 1].kind == SqlTokenKind::Punct
                    && tokens[op_idx + 1].text == ">"
                {
                    return Some((op_idx + 1, true));
                }
            }
            ":" => {
                if op_idx + 1 < tokens.len()
                    && tokens[op_idx + 1].kind == SqlTokenKind::Punct
                    && tokens[op_idx + 1].text == "="
                {
                    return Some((op_idx + 1, true));
                }
                // Do NOT treat DuckDB `::` type cast as a KV separator!
                if op_idx + 1 < tokens.len()
                    && tokens[op_idx + 1].kind == SqlTokenKind::Punct
                    && tokens[op_idx + 1].text == ":"
                {
                    return None;
                }
                return Some((op_idx, false));
            }
            _ => {}
        }
    } else if tok.kind == SqlTokenKind::Ident {
        if tok.text.eq_ignore_ascii_case("TO") {
            return Some((op_idx, true));
        }
        if tok.text.eq_ignore_ascii_case("LIKE") || tok.text.eq_ignore_ascii_case("ILIKE") {
            return Some((op_idx, false));
        }
        if tok.text.eq_ignore_ascii_case("NOT") {
            if let Some(p) = next_significant_token(tokens, op_idx + 1) {
                if tokens[p].kind == SqlTokenKind::Ident
                    && (tokens[p].text.eq_ignore_ascii_case("LIKE")
                        || tokens[p].text.eq_ignore_ascii_case("ILIKE"))
                {
                    return Some((p, false));
                }
            }
        }
        if tok.text.eq_ignore_ascii_case("IS") {
            if let Some(p1) = next_significant_token(tokens, op_idx + 1) {
                let mut cur = p1;
                if tokens[cur].kind == SqlTokenKind::Ident
                    && tokens[cur].text.eq_ignore_ascii_case("NOT")
                {
                    if let Some(p2) = next_significant_token(tokens, cur + 1) {
                        cur = p2;
                    } else {
                        return None;
                    }
                }
                if tokens[cur].kind == SqlTokenKind::Ident
                    && tokens[cur].text.eq_ignore_ascii_case("DISTINCT")
                {
                    if let Some(pf) = next_significant_token(tokens, cur + 1) {
                        if tokens[pf].kind == SqlTokenKind::Ident
                            && tokens[pf].text.eq_ignore_ascii_case("FROM")
                        {
                            return Some((pf, false));
                        }
                    }
                } else {
                    // `password IS [NOT] 'CANARY'` (literal-only, never touches `IS NULL`)
                    let is_not_end = if tokens[p1].kind == SqlTokenKind::Ident
                        && tokens[p1].text.eq_ignore_ascii_case("NOT")
                    {
                        p1
                    } else {
                        op_idx
                    };
                    return Some((is_not_end, false));
                }
            }
        }
    }
    None
}

/// Match a LHS comparison operator immediately preceding a sensitive key at `key_idx`.
/// Returns `Some(op_start_idx)`.
fn match_lhs_kv_op(tokens: &[SqlToken<'_>], key_idx: usize) -> Option<usize> {
    let prev = prev_significant_token(tokens, key_idx)?;
    if tokens[prev].kind == SqlTokenKind::Punct {
        if tokens[prev].text == "=" {
            if prev > 0
                && tokens[prev - 1].kind == SqlTokenKind::Punct
                && tokens[prev - 1].text == "!"
            {
                return Some(prev - 1);
            }
            return Some(prev);
        }
        if tokens[prev].text == ">"
            && prev > 0
            && tokens[prev - 1].kind == SqlTokenKind::Punct
            && tokens[prev - 1].text == "<"
        {
            return Some(prev - 1);
        }
    } else if tokens[prev].kind == SqlTokenKind::Ident {
        if tokens[prev].text.eq_ignore_ascii_case("LIKE")
            || tokens[prev].text.eq_ignore_ascii_case("ILIKE")
        {
            if let Some(pn) = prev_significant_token(tokens, prev) {
                if tokens[pn].kind == SqlTokenKind::Ident
                    && tokens[pn].text.eq_ignore_ascii_case("NOT")
                {
                    return Some(pn);
                }
            }
            return Some(prev);
        }
        if tokens[prev].text.eq_ignore_ascii_case("FROM") {
            if let Some(pd) = prev_significant_token(tokens, prev) {
                if tokens[pd].kind == SqlTokenKind::Ident
                    && tokens[pd].text.eq_ignore_ascii_case("DISTINCT")
                {
                    if let Some(pi) = prev_significant_token(tokens, pd) {
                        if tokens[pi].kind == SqlTokenKind::Ident
                            && tokens[pi].text.eq_ignore_ascii_case("IS")
                        {
                            return Some(pi);
                        }
                        if tokens[pi].kind == SqlTokenKind::Ident
                            && tokens[pi].text.eq_ignore_ascii_case("NOT")
                        {
                            if let Some(pis) = prev_significant_token(tokens, pi) {
                                if tokens[pis].kind == SqlTokenKind::Ident
                                    && tokens[pis].text.eq_ignore_ascii_case("IS")
                                {
                                    return Some(pis);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    None
}

/// Redact a forward literal / arbitrarily parenthesized / adjacent-continued / `||`-concatenated
/// expression starting at `val_idx`. Returns `true` if any literal/paren form was matched.
fn redact_rhs_literal_expr(
    tokens: &[SqlToken<'_>],
    val_idx: usize,
    allow_quoted_ident: bool,
    overrides: &mut [Option<String>],
) -> bool {
    let mut cur = val_idx;
    let mut matched_any = false;
    loop {
        let is_lit = matches!(
            tokens[cur].kind,
            SqlTokenKind::StringLiteral { .. } | SqlTokenKind::DollarString { .. }
        ) || (allow_quoted_ident && matches!(tokens[cur].kind, SqlTokenKind::QuotedIdent { .. }));

        let atom_end = if is_lit {
            if let Some(repl) = redact_quoted_value_token(&tokens[cur]) {
                overrides[cur] = Some(repl);
                matched_any = true;
            }
            let mut tail = cur;
            if matches!(tokens[cur].kind, SqlTokenKind::StringLiteral { .. }) {
                while let Some(cont) = next_significant_token(tokens, tail + 1) {
                    if matches!(tokens[cont].kind, SqlTokenKind::StringLiteral { .. }) {
                        overrides[cont] = redact_quoted_value_token(&tokens[cont]);
                        tail = cont;
                    } else {
                        break;
                    }
                }
            }
            tail
        } else if tokens[cur].kind == SqlTokenKind::Punct && tokens[cur].text == "(" {
            // Arbitrarily nested parenthesized literal expression: `((E'CANARY_P'))`,
            // `(('a'\n'b'))`, `('a' || 'b')`, `(CAST(E'CANARY' AS VARCHAR))` — guarded against subqueries!
            let mut depth = 1usize;
            let mut scan = cur + 1;
            let mut has_subquery = false;
            while scan < tokens.len() && depth > 0 {
                if is_subquery_or_stmt_boundary(&tokens[scan]) {
                    has_subquery = true;
                }
                if tokens[scan].kind == SqlTokenKind::Punct {
                    if tokens[scan].text == "(" {
                        depth += 1;
                    } else if tokens[scan].text == ")" {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                }
                scan += 1;
            }
            let end_paren = scan.min(tokens.len().saturating_sub(1));
            if !has_subquery {
                for i in (cur + 1)..=end_paren {
                    if matches!(
                        tokens[i].kind,
                        SqlTokenKind::StringLiteral { .. } | SqlTokenKind::DollarString { .. }
                    ) {
                        overrides[i] = redact_quoted_value_token(&tokens[i]);
                        matched_any = true;
                    }
                }
            }
            end_paren
        } else {
            break;
        };

        // Follow `||` concatenation into subsequent literal / parenthesized atoms
        if let Some(next_tok) = next_significant_token(tokens, atom_end + 1) {
            if is_concat_op_at(tokens, next_tok) {
                if let Some(rhs_next) = next_significant_token(tokens, next_tok + 2) {
                    cur = rhs_next;
                    continue;
                }
            }
        }
        break;
    }
    matched_any
}

/// Redact a reversed LHS literal / arbitrarily parenthesized / backward adjacent-continued /
/// `||`-concatenated expression immediately preceding `op_start_idx`.
fn redact_lhs_literal_expr(
    tokens: &[SqlToken<'_>],
    op_start_idx: usize,
    overrides: &mut [Option<String>],
) {
    let mut cur_before = op_start_idx;
    loop {
        let Some(lhs_idx) = prev_significant_token(tokens, cur_before) else {
            break;
        };
        let atom_start = if matches!(
            tokens[lhs_idx].kind,
            SqlTokenKind::StringLiteral { .. } | SqlTokenKind::DollarString { .. }
        ) {
            overrides[lhs_idx] = redact_quoted_value_token(&tokens[lhs_idx]);
            let mut head = lhs_idx;
            if matches!(tokens[lhs_idx].kind, SqlTokenKind::StringLiteral { .. }) {
                while let Some(prev_lit) = prev_significant_token(tokens, head) {
                    if matches!(tokens[prev_lit].kind, SqlTokenKind::StringLiteral { .. }) {
                        overrides[prev_lit] = redact_quoted_value_token(&tokens[prev_lit]);
                        head = prev_lit;
                    } else {
                        break;
                    }
                }
            }
            head
        } else if tokens[lhs_idx].kind == SqlTokenKind::Punct && tokens[lhs_idx].text == ")" {
            // Walk backward across arbitrarily nested parens `(E'CANARY_R')`, `((E'CANARY_R'))`,
            // `(('CANARY_HEAD'\n'end'))`, `(TRIM(E'CANARY'))`, guarded against subqueries!
            let mut depth = 1usize;
            let mut scan = lhs_idx;
            let mut has_subquery = false;
            while scan > 0 && depth > 0 {
                scan -= 1;
                if is_subquery_or_stmt_boundary(&tokens[scan]) {
                    has_subquery = true;
                }
                if tokens[scan].kind == SqlTokenKind::Punct {
                    if tokens[scan].text == ")" {
                        depth += 1;
                    } else if tokens[scan].text == "(" {
                        depth -= 1;
                    }
                }
            }
            if depth == 0 && !has_subquery {
                for i in (scan + 1)..lhs_idx {
                    if matches!(
                        tokens[i].kind,
                        SqlTokenKind::StringLiteral { .. } | SqlTokenKind::DollarString { .. }
                    ) {
                        overrides[i] = redact_quoted_value_token(&tokens[i]);
                    }
                }
                scan
            } else {
                break;
            }
        } else {
            break;
        };

        // Follow preceding `||` concatenation backward into earlier atoms
        if let Some(p2) = prev_significant_token(tokens, atom_start) {
            if p2 > 0 && is_concat_op_at(tokens, p2 - 1) {
                cur_before = p2 - 1;
                continue;
            }
        }
        break;
    }
}

/// Bounded recursive comment scrubber (explicit depth limit `MAX_COMMENT_REDACT_DEPTH`,
/// fail-closed when exceeded, supports arbitrarily nested `/* outer /* ... */ tail */`,
/// unclosed block comments, and line comments ending in `\r`/`\n`/`\r\n`).
fn redact_comment_body(
    raw: &str,
    kind: SqlTokenKind,
    redact_uris: bool,
    comment_depth: usize,
) -> String {
    match kind {
        SqlTokenKind::LineComment => {
            let (body_no_nl, nl_suffix) = if let Some(s) = raw.strip_suffix("\r\n") {
                (s, "\r\n")
            } else if let Some(s) = raw.strip_suffix('\n') {
                (s, "\n")
            } else if let Some(s) = raw.strip_suffix('\r') {
                (s, "\r")
            } else {
                (raw, "")
            };
            if comment_depth >= MAX_COMMENT_REDACT_DEPTH {
                return format!("-- ***REDACTED***{nl_suffix}");
            }
            if let Some(rest) = body_no_nl.strip_prefix("--") {
                let mut out = String::with_capacity(raw.len());
                out.push_str("--");
                out.push_str(&redact_sql_tokens_inner(
                    rest,
                    redact_uris,
                    true,
                    comment_depth + 1,
                    true,
                ));
                out.push_str(nl_suffix);
                out
            } else {
                raw.to_string()
            }
        }
        SqlTokenKind::BlockComment { closed } => {
            if comment_depth >= MAX_COMMENT_REDACT_DEPTH {
                return if closed {
                    "/* ***REDACTED*** */".to_string()
                } else {
                    "/* ***REDACTED***".to_string()
                };
            }
            if let Some(after_open) = raw.strip_prefix("/*") {
                let (inner, has_close) = if closed {
                    match after_open.strip_suffix("*/") {
                        Some(s) => (s, true),
                        None => (after_open, false),
                    }
                } else {
                    (after_open, false)
                };
                let mut out = String::with_capacity(raw.len());
                out.push_str("/*");
                out.push_str(&redact_sql_tokens_inner(
                    inner,
                    redact_uris,
                    true,
                    comment_depth + 1,
                    true,
                ));
                if has_close {
                    out.push_str("*/");
                }
                return out;
            }
            raw.to_string()
        }
        _ => raw.to_string(),
    }
}

/// Unwrap matching parentheses around a sensitive identifier: `(password)=...`,
/// `((password)) = ((E'CANARY'))`, `(E'CANARY') = ((password))`, `(password) IN (...)`.
fn unwrap_ident_parens(tokens: &[SqlToken<'_>], idx: usize) -> (usize, usize) {
    let mut left = idx;
    let mut right = idx;
    while let (Some(lp), Some(rp)) = (
        prev_significant_token(tokens, left),
        next_significant_token(tokens, right + 1),
    ) {
        if tokens[lp].kind == SqlTokenKind::Punct
            && tokens[lp].text == "("
            && tokens[rp].kind == SqlTokenKind::Punct
            && tokens[rp].text == ")"
        {
            left = lp;
            right = rp;
        } else {
            break;
        }
    }
    (left, right)
}

/// Detect whether an evaluated or embedded string body contains a sensitive KV assignment,
/// `CREATE SECRET`, or nested-comment KV (while returning `false` for plain column names
/// like `'password'` or `'my_password_col'`).
fn has_embedded_sensitive_kv(segment: &str) -> bool {
    if !is_sensitive_kv_name(segment) {
        return false;
    }
    let tokens = tokenize_duckdb_sql(segment, true);
    for idx in 0..tokens.len() {
        if matches!(
            tokens[idx].kind,
            SqlTokenKind::LineComment | SqlTokenKind::BlockComment { .. }
        ) && is_sensitive_kv_name(tokens[idx].text)
        {
            return true;
        }
        if tokens[idx].kind == SqlTokenKind::Ident
            && tokens[idx].text.eq_ignore_ascii_case("CREATE")
        {
            let upper = segment[tokens[idx].start..].to_ascii_uppercase();
            if upper.contains("SECRET") && upper.contains('(') {
                return true;
            }
        }
        let is_ident_key = is_sensitive_ident_token(&tokens[idx]);
        let is_str_key = is_sensitive_string_key_token(&tokens[idx]);
        if !is_ident_key && !is_str_key {
            continue;
        }
        let (key_left, key_right) = if is_ident_key {
            unwrap_ident_parens(&tokens, idx)
        } else {
            (idx, idx)
        };
        if let Some(next_idx) = next_significant_token(&tokens, key_right + 1) {
            if let Some((op_end, _)) = match_rhs_kv_op(&tokens, next_idx) {
                if !is_ident_key {
                    // For `'password'` string keys, require `:` (struct/JSON KV)
                    if !(tokens[next_idx].kind == SqlTokenKind::Punct && tokens[next_idx].text == ":") {
                        continue;
                    }
                }
                if next_significant_token(&tokens, op_end + 1).is_some() {
                    return true;
                }
            } else if is_ident_key
                && (matches!(
                    tokens[next_idx].kind,
                    SqlTokenKind::StringLiteral { .. } | SqlTokenKind::DollarString { .. }
                ) || (tokens[next_idx].kind == SqlTokenKind::Ident
                    && (tokens[next_idx].text.eq_ignore_ascii_case("IN")
                        || tokens[next_idx].text.eq_ignore_ascii_case("NOT"))))
            {
                return true;
            }
        }
        if is_ident_key {
            if let Some(op_start) = match_lhs_kv_op(&tokens, key_left) {
                if prev_significant_token(&tokens, op_start).is_some() {
                    return true;
                }
            }
        }
    }
    false
}

/// Bounded fail-closed KV scrubber for evaluated error quoted spans (e.g. DuckDB
/// `Conversion Error: Could not convert string 'password=CANARY_KVE' to INT32`) AND embedded KV
/// inside SQL string literals:
/// - Cleanly redacts structured closed `"..."` / `` `...` `` / `$tag$...$tag$` JSON/struct values,
/// - Fails closed (`***REDACTED***` to end-of-span) for ANY unquoted, multi-line, apostrophe-
///   containing, or boundary-ambiguous sensitive value (`'password=CANARY_KVE'`,
///   `'password=O'\nCANARY_KVE2'`, `'password=YWJj==CANARY'`, `'password=***REDACTED***SMUGGLED'`),
/// - Handles reversed evaluated KV (`'CANARY_REV=password'`) and nested comments/CREATE SECRET,
/// - Strictly idempotent on repeated application!
fn redact_evaluated_kv_span(span: &str) -> String {
    if !is_sensitive_kv_name(span) {
        return span.to_string();
    }
    let step0 = redact_create_secret_body_sql(span, true);
    let tokens = tokenize_duckdb_sql(&step0, true);
    if tokens.is_empty() {
        return step0;
    }

    let mut out = String::with_capacity(step0.len());
    let mut cursor = 0usize;
    let mut idx = 0usize;
    let mut saw_kv = false;

    while idx < tokens.len() {
        let is_ident_key = is_sensitive_ident_token(&tokens[idx]);
        let is_str_key = is_sensitive_string_key_token(&tokens[idx]);

        if is_ident_key || is_str_key {
            let (key_left, key_right) = if is_ident_key {
                unwrap_ident_parens(&tokens, idx)
            } else {
                (idx, idx)
            };
            // Check RHS KV (`password=...`, `(password)=...`, `"password": "..."`, `password: ...`, `password TO ...`)
            if let Some(next_idx) = next_significant_token(&tokens, key_right + 1) {
                let op_match = match_rhs_kv_op(&tokens, next_idx).filter(|_| {
                    is_ident_key
                        || (tokens[next_idx].kind == SqlTokenKind::Punct
                            && tokens[next_idx].text == ":")
                });
                if let Some((op_end, _)) = op_match {
                    if let Some(val_idx) = next_significant_token(&tokens, op_end + 1) {
                        saw_kv = true;
                        let val_tok = &tokens[val_idx];
                        // Strictly closed `"..."` / `` `...` `` / `$tag$...$tag$` (e.g. JSON values)
                        // followed ONLY by a clean structural separator (or end-of-span): redact
                        // token in-place and continue scanning. Any unexpected continuation fails closed!
                        let trailing_clean = match next_significant_token(&tokens, val_idx + 1) {
                            None => true,
                            Some(n) => {
                                tokens[n].kind == SqlTokenKind::Punct
                                    && matches!(tokens[n].text, "," | "}" | "]" | ";" | ")")
                            }
                        };
                        let clean_closed_structured = trailing_clean
                            && matches!(
                                val_tok.kind,
                                SqlTokenKind::QuotedIdent { closed: true, .. }
                                    | SqlTokenKind::DollarString { closed: true, .. }
                            );
                        if clean_closed_structured {
                            if let Some(repl) = redact_quoted_value_token(val_tok) {
                                out.push_str(&step0[cursor..val_tok.start]);
                                out.push_str(&repl);
                                cursor = val_tok.end;
                                idx = val_idx + 1;
                                continue;
                            }
                        }
                        // Unquoted, single-quoted (unescaped apostrophes inside DuckDB error strings!),
                        // unclosed, multi-line, or boundary-ambiguous value: FAIL CLOSED to end of span!
                        out.push_str(&step0[cursor..val_tok.start]);
                        out.push_str("***REDACTED***");
                        return out;
                    }
                }
            }
            // Check reversed LHS KV (`CANARY_REV=password`, `CANARY_REV=(password)`)
            if is_ident_key {
                if let Some(op_start) = match_lhs_kv_op(&tokens, key_left) {
                    if prev_significant_token(&tokens, op_start).is_some() {
                        saw_kv = true;
                        // Fail closed over the entire preceding LHS slice since evaluated values
                        // have no guaranteed delimiter boundary before `=`!
                        out.clear();
                        out.push_str("***REDACTED***");
                        cursor = tokens[op_start].start;
                    }
                }
            }
        }
        idx += 1;
    }

    if saw_kv {
        if cursor < step0.len() {
            out.push_str(&step0[cursor..]);
        }
        return out;
    }

    // Fallback for comments / IN-lists / space-separated KV inside the span
    redact_sql_tokens_inner(&step0, false, true, 0, false)
}

/// Unified lossless DuckDB SQL token redactor (closes FA-P1-12):
/// Scrubs BOTH URIs (when `redact_uris == true`) and sensitive KV assignments across:
/// - Arbitrary comments/whitespace around `=`/`!=`/`<>`/`:=`/`=>`/`TO`/`LIKE`/`IS [NOT] DISTINCT FROM`,
/// - Double-quoted (`"password"`) AND backtick-quoted (`` `password` ``) sensitive identifiers,
/// - ALL DuckDB string literal prefixes (`'...'`, `E'...'`, `e'...'`, `N'...'`, `B'...'`, `X'...'`, `U&'...'`)
///   and dollar-quoted strings (`$$...$$`, `$tag$...$tag$`),
/// - Arbitrary nested parens (`((E'CANARY'))`), forward/backward adjacent string continuations,
///   `||` concatenations, `IN ((...))` lists, reversed comparisons, struct/JSON `:` values,
/// - Bounded recursive nested block comments (`/* outer /* ... */ tail */`),
/// - Embedded KV inside SQL string literals (`CAST('password=CANARY_KVE' AS INT)`).
fn redact_sql_tokens(sql: &str, redact_uris: bool, is_error_mode: bool) -> String {
    redact_sql_tokens_inner(sql, redact_uris, is_error_mode, 0, redact_uris)
}

fn redact_sql_tokens_inner(
    sql: &str,
    redact_uris: bool,
    is_error_mode: bool,
    comment_depth: usize,
    scrub_embedded_kv: bool,
) -> String {
    let tokens = tokenize_duckdb_sql(sql, is_error_mode);
    if tokens.is_empty() {
        return String::new();
    }
    let mut overrides: Vec<Option<String>> = vec![None; tokens.len()];
    let mut skip: Vec<bool> = vec![false; tokens.len()];

    for idx in 0..tokens.len() {
        let is_ident_key = is_sensitive_ident_token(&tokens[idx]);
        let is_str_key = is_sensitive_string_key_token(&tokens[idx]);
        if !is_ident_key && !is_str_key {
            continue;
        }
        let (key_left, key_right) = if is_ident_key {
            unwrap_ident_parens(&tokens, idx)
        } else {
            (idx, idx)
        };
        if let Some(next_idx) = next_significant_token(&tokens, key_right + 1) {
            let rhs_op = match_rhs_kv_op(&tokens, next_idx).filter(|_| {
                is_ident_key
                    || (tokens[next_idx].kind == SqlTokenKind::Punct && tokens[next_idx].text == ":")
            });
            let is_in_list = if is_ident_key
                && tokens[next_idx].kind == SqlTokenKind::Ident
                && tokens[next_idx].text.eq_ignore_ascii_case("IN")
            {
                Some(next_idx)
            } else if is_ident_key
                && tokens[next_idx].kind == SqlTokenKind::Ident
                && tokens[next_idx].text.eq_ignore_ascii_case("NOT")
            {
                next_significant_token(&tokens, next_idx + 1).filter(|&p| {
                    tokens[p].kind == SqlTokenKind::Ident
                        && tokens[p].text.eq_ignore_ascii_case("IN")
                })
            } else {
                None
            };

            if let Some((op_end, allow_unquoted)) = rhs_op {
                if let Some(val_idx) = next_significant_token(&tokens, op_end + 1) {
                    let allow_qid = allow_unquoted
                        || (tokens[next_idx].kind == SqlTokenKind::Punct
                            && tokens[next_idx].text == ":");
                    if !redact_rhs_literal_expr(&tokens, val_idx, allow_qid, &mut overrides)
                        && allow_unquoted
                        && !is_unquoted_kv_delimiter(&tokens[val_idx])
                    {
                        let mut end = val_idx + 1;
                        while end < tokens.len() {
                            if !is_unquoted_kv_delimiter(&tokens[end]) {
                                end += 1;
                            } else if is_error_mode
                                && matches!(
                                    tokens[end].kind,
                                    SqlTokenKind::StringLiteral { closed: true, .. }
                                )
                            {
                                // Evaluated unescaped apostrophe inside unquoted KV value (e.g. `password=O'\nCANARY'`)
                                end += 1;
                            } else {
                                break;
                            }
                        }
                        overrides[val_idx] = Some("***REDACTED***".to_string());
                        for s in &mut skip[(val_idx + 1)..end] {
                            *s = true;
                        }
                    }
                }
            } else if let Some(in_idx) = is_in_list {
                // `password [NOT] IN ('CANARY_1', ((E'CANARY_I')), $$CANARY_3$$)` at ANY paren depth
                // (as long as the list is not a subquery containing `SELECT` / `VALUES` / `;`)!
                if let Some(lp) = next_significant_token(&tokens, in_idx + 1) {
                    if tokens[lp].kind == SqlTokenKind::Punct && tokens[lp].text == "(" {
                        let mut depth = 1usize;
                        let mut scan = lp + 1;
                        let mut has_subquery = false;
                        while scan < tokens.len() && depth > 0 {
                            if is_subquery_or_stmt_boundary(&tokens[scan]) {
                                has_subquery = true;
                            }
                            if tokens[scan].kind == SqlTokenKind::Punct {
                                if tokens[scan].text == "(" {
                                    depth += 1;
                                } else if tokens[scan].text == ")" {
                                    depth -= 1;
                                    if depth == 0 {
                                        break;
                                    }
                                }
                            }
                            scan += 1;
                        }
                        let end_idx = scan.min(tokens.len().saturating_sub(1));
                        if !has_subquery {
                            for i in (lp + 1)..=end_idx {
                                if matches!(
                                    tokens[i].kind,
                                    SqlTokenKind::StringLiteral { .. }
                                        | SqlTokenKind::DollarString { .. }
                                ) {
                                    overrides[i] = redact_quoted_value_token(&tokens[i]);
                                }
                            }
                        }
                    }
                }
            } else if is_ident_key
                && matches!(
                    tokens[next_idx].kind,
                    SqlTokenKind::StringLiteral { .. } | SqlTokenKind::DollarString { .. }
                )
            {
                redact_rhs_literal_expr(&tokens, next_idx, false, &mut overrides);
            }
        }
        // Symmetric reversed comparison (`(E'CANARY_R') = password`, `'CANARY_HEAD'\n'end' = password`,
        // `(E'CANARY_R') = ((password))`, `E'CANARY' <> "password"`, `E'CANARY' IN (password)`)
        if is_ident_key {
            if let Some(op_start) = match_lhs_kv_op(&tokens, key_left) {
                redact_lhs_literal_expr(&tokens, op_start, &mut overrides);
            } else if let Some(in_kw) = prev_significant_token(&tokens, key_left).filter(|_| key_left < idx) {
                if tokens[in_kw].kind == SqlTokenKind::Ident
                    && tokens[in_kw].text.eq_ignore_ascii_case("IN")
                {
                    let op_start = prev_significant_token(&tokens, in_kw)
                        .filter(|&pn| {
                            tokens[pn].kind == SqlTokenKind::Ident
                                && tokens[pn].text.eq_ignore_ascii_case("NOT")
                        })
                        .unwrap_or(in_kw);
                    redact_lhs_literal_expr(&tokens, op_start, &mut overrides);
                }
            } else if let Some(lp) = prev_significant_token(&tokens, idx) {
                if tokens[lp].kind == SqlTokenKind::Punct && tokens[lp].text == "(" {
                    if let Some(in_kw) = prev_significant_token(&tokens, lp) {
                        if tokens[in_kw].kind == SqlTokenKind::Ident
                            && tokens[in_kw].text.eq_ignore_ascii_case("IN")
                        {
                            let op_start = prev_significant_token(&tokens, in_kw)
                                .filter(|&pn| {
                                    tokens[pn].kind == SqlTokenKind::Ident
                                        && tokens[pn].text.eq_ignore_ascii_case("NOT")
                                })
                                .unwrap_or(in_kw);
                            redact_lhs_literal_expr(&tokens, op_start, &mut overrides);
                        }
                    }
                }
            }
        }
    }

    let mut out = String::with_capacity(sql.len());
    let mut plain_buf = String::new();
    let flush_plain = |out: &mut String, plain_buf: &mut String| {
        if !plain_buf.is_empty() {
            if redact_uris && plain_buf.contains("://") {
                out.push_str(&redact_unquoted_uris(plain_buf));
            } else {
                out.push_str(plain_buf);
            }
            plain_buf.clear();
        }
    };

    for (idx, tok) in tokens.iter().enumerate() {
        if skip[idx] {
            continue;
        }
        if let Some(ref ov) = overrides[idx] {
            flush_plain(&mut out, &mut plain_buf);
            out.push_str(ov);
            continue;
        }
        match tok.kind {
            SqlTokenKind::LineComment | SqlTokenKind::BlockComment { .. } => {
                flush_plain(&mut out, &mut plain_buf);
                out.push_str(&redact_comment_body(
                    tok.text,
                    tok.kind,
                    redact_uris,
                    comment_depth,
                ));
            }
            SqlTokenKind::StringLiteral { prefix_len, closed } => {
                flush_plain(&mut out, &mut plain_buf);
                if redact_uris || scrub_embedded_kv {
                    let open_end = prefix_len + 1;
                    let body_end = if closed { tok.text.len() - 1 } else { tok.text.len() };
                    let content = &tok.text[open_end..body_end];
                    let after_uri = if redact_uris && content.contains("://") {
                        redact_uri_segment_in_place(content)
                    } else {
                        content.to_string()
                    };
                    let final_body = if scrub_embedded_kv && has_embedded_sensitive_kv(&after_uri) {
                        redact_evaluated_kv_span(&after_uri)
                    } else {
                        after_uri
                    };
                    out.push_str(&tok.text[..open_end]);
                    out.push_str(&final_body);
                    if closed {
                        out.push('\'');
                    }
                } else {
                    out.push_str(tok.text);
                }
            }
            SqlTokenKind::DollarString { tag_len, closed } => {
                flush_plain(&mut out, &mut plain_buf);
                if redact_uris || scrub_embedded_kv {
                    let tag = &tok.text[..tag_len];
                    let body_end = if closed {
                        tok.text.len() - tag_len
                    } else {
                        tok.text.len()
                    };
                    let content = &tok.text[tag_len..body_end];
                    let after_uri = if redact_uris && content.contains("://") {
                        redact_uri_segment_in_place(content)
                    } else {
                        content.to_string()
                    };
                    let final_body = if scrub_embedded_kv && has_embedded_sensitive_kv(&after_uri) {
                        redact_evaluated_kv_span(&after_uri)
                    } else {
                        after_uri
                    };
                    out.push_str(tag);
                    out.push_str(&final_body);
                    if closed {
                        out.push_str(tag);
                    }
                } else {
                    out.push_str(tok.text);
                }
            }
            SqlTokenKind::QuotedIdent { quote, closed } => {
                flush_plain(&mut out, &mut plain_buf);
                if redact_uris || scrub_embedded_kv {
                    let q = quote as char;
                    let body_end = if closed { tok.text.len() - 1 } else { tok.text.len() };
                    let content = &tok.text[1..body_end];
                    let after_uri = if redact_uris && content.contains("://") {
                        redact_uri_segment_in_place(content)
                    } else {
                        content.to_string()
                    };
                    let final_body = if scrub_embedded_kv && has_embedded_sensitive_kv(&after_uri) {
                        redact_evaluated_kv_span(&after_uri)
                    } else {
                        after_uri
                    };
                    out.push(q);
                    out.push_str(&final_body);
                    if closed {
                        out.push(q);
                    }
                } else {
                    out.push_str(tok.text);
                }
            }
            SqlTokenKind::Whitespace | SqlTokenKind::Ident | SqlTokenKind::Punct => {
                plain_buf.push_str(tok.text);
            }
        }
    }
    flush_plain(&mut out, &mut plain_buf);
    out
}

/// Check whether a subsequent diagnostic line (after the first line of an error tail) is a
/// structured ASCII error label such as `Detail: invalid integer`, `Hint: ...`, or `Context: ...`.
fn is_structured_error_continuation_line(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return true;
    }
    let Some(colon) = trimmed.find(':') else {
        return false;
    };
    if colon == 0 || colon > 28 {
        return false;
    }
    let label = &trimmed.as_bytes()[..colon];
    if !label[0].is_ascii_alphabetic() {
        return false;
    }
    if !label
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b' ' | b'_' | b'-'))
    {
        return false;
    }
    trimmed.as_bytes().get(colon + 1) == Some(&b' ')
}

/// Determine whether the text immediately following a candidate closing quote in an evaluated
/// error message is genuine non-secret error prose (e.g. `""`, `" to INT32"`, `": 404"`, `")"`
/// or `" to INT32\nDetail: invalid integer"`) rather than a truncated or multi-line URI/KV tail
/// containing `,`/`&`/`=`/`@`/`?`/`;`/quotes, a bare newline, OR unlabelled subsequent lines
/// (e.g. `"\n&custom=CANARY_L"`, `"\nCANARY_L2"`, or `" note\nCANARY_TAIL"` — closes FA-P1-12!).
fn is_clean_error_tail(after: &str) -> bool {
    if after.trim().is_empty() {
        return true;
    }
    let has_secret_or_quote_punct = |s: &str| {
        s.bytes().any(|b| {
            matches!(
                b,
                b',' | b'&' | b'=' | b'@' | b'?' | b';' | b'\'' | b'"' | b'`'
            )
        })
    };
    // Reject if ANY line anywhere in `after` contains query/delimiter/quote punctuation!
    if has_secret_or_quote_punct(after) {
        return false;
    }
    let mut lines = after.split('\n');
    let first_line = lines.next().unwrap_or("").trim_end_matches('\r');
    if first_line.is_empty() {
        return false;
    }
    let first_ok = {
        let first_b = first_line.as_bytes()[0];
        if matches!(first_b, b')' | b':' | b'.') {
            true
        } else if matches!(first_b, b' ' | b'\t') {
            let trimmed = first_line.trim_start_matches([' ', '\t']);
            !trimmed.is_empty() && trimmed.as_bytes()[0].is_ascii_alphabetic()
        } else {
            false
        }
    };
    if !first_ok {
        return false;
    }
    // Every subsequent non-empty line MUST carry a structured diagnostic label (`Detail: ...`,
    // `Hint: ...`, `Context: ...`), rejecting unlabelled multi-line tails like `" note\nCANARY_TAIL"`!
    for line in lines {
        if !is_structured_error_continuation_line(line.trim_end_matches('\r')) {
            return false;
        }
    }
    true
}

/// Evaluated-error-text URI & embedded-KV scrubber for `sanitize_error_message` (FA-P1-12):
/// 1. Preserves non-URI/non-KV quoted tokens preceding a secret (e.g. `table 'foo' failed loading 'https://...'`).
/// 2. For any quoted or dollar-quoted span containing a valid `scheme://` OR an embedded sensitive KV
///    (e.g. `Conversion Error: Could not convert string 'password=CANARY_KVE' to INT32`):
///    - Handles DuckDB's unescaped apostrophe interpolation (`'https://.../p?label=O',x&custom=CANARY_A' to INT32`,
///      `'password=O'\nCANARY_KVE2' to INT32`),
///    - Handles multiple URIs in one quoted value (`'https://a/p https://u:CANARY_F@b/q?x=1'`),
///    - Searches the full remainder via `rest.rfind(q)` gated by `is_clean_error_tail` (requiring
///      structured labels on subsequent lines), and **fails closed** to end-of-text whenever the tail
///      is truncated/ambiguous (`bad 'https://h/p?a=O' ,x&custom=CANARY_T`, `bad 'https://h/p?q=O' note\nCANARY_TAIL`)!
/// 3. Redacts unquoted URIs outside quoted spans.
fn redact_uris_in_error_text(input: &str) -> String {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut plain_start = 0usize;
    let mut i = 0usize;

    while i < len {
        let b = bytes[i];
        // Handle dollar-quoted spans if raw SQL is echoed inside an error message
        if b == b'$' {
            if let Some(tag) = parse_dollar_quote_tag(input, i) {
                let content_start = i + tag.len();
                let (content, closed, next_i) =
                    if let Some(close_rel) = input[content_start..].find(tag) {
                        let content_end = content_start + close_rel;
                        (
                            &input[content_start..content_end],
                            true,
                            content_end + tag.len(),
                        )
                    } else {
                        (&input[content_start..], false, len)
                    };
                let has_uri = !find_uri_scheme_starts(content).is_empty();
                let has_kv = has_embedded_sensitive_kv(content);
                if has_uri || has_kv {
                    if i > plain_start {
                        out.push_str(&redact_unquoted_uris(&input[plain_start..i]));
                    }
                    let after_uri = if has_uri {
                        redact_uri_segment_in_place(content)
                    } else {
                        content.to_string()
                    };
                    let final_body = if has_kv || has_embedded_sensitive_kv(&after_uri) {
                        redact_evaluated_kv_span(&after_uri)
                    } else {
                        after_uri
                    };
                    out.push_str(tag);
                    out.push_str(&final_body);
                    if closed {
                        out.push_str(tag);
                    }
                    i = next_i;
                    plain_start = i;
                    continue;
                }
            }
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            // Skip English contractions (`User's`, `can't`, `O'Brien`) while NEVER skipping
            // standalone DuckDB string literal prefixes (`E'...'`, `N'...'`, `B'...'`, `X'...'`).
            let is_sql_str_prefix = b == b'\''
                && i > 0
                && matches!(
                    bytes[i - 1],
                    b'E' | b'e' | b'N' | b'n' | b'B' | b'b' | b'X' | b'x'
                )
                && (i == 1 || !(bytes[i - 2].is_ascii_alphanumeric() || bytes[i - 2] == b'_'));
            let is_contraction = b == b'\''
                && i > 0
                && bytes[i - 1].is_ascii_alphabetic()
                && i + 1 < len
                && bytes[i + 1].is_ascii_alphabetic()
                && !is_sql_str_prefix;
            if is_contraction {
                i += 1;
                continue;
            }
            let q = b as char;
            let rest = &input[i + 1..];
            // Find the first quote at a clean token boundary (not an embedded apostrophe like
            // `O'Brien`) so `'O'Brien https://u:SECRET@h/p?k=O' ,x'` stays inside one quoted value,
            // while `"password"=E'...'` and `` `password`=E'...' `` terminate cleanly at `=`.
            let mut probe = 0usize;
            let mut token_close: Option<usize> = None;
            while let Some(rel) = rest[probe..].find(q) {
                let pos = probe + rel;
                let next_idx = pos + q.len_utf8();
                let next_is_boundary = next_idx >= rest.len()
                    || matches!(
                        rest.as_bytes()[next_idx],
                        b' ' | b'\t' | b'\r' | b'\n' | b':' | b',' | b';' | b')' | b'.'
                            | b'=' | b'!' | b'<' | b'>'
                    );
                if next_is_boundary {
                    token_close = Some(pos);
                    break;
                }
                probe = next_idx;
            }
            let head = match token_close {
                Some(p) => &rest[..p],
                None => rest,
            };
            let has_uri = !find_uri_scheme_starts(head).is_empty();
            let has_kv = has_embedded_sensitive_kv(head);
            if has_uri || has_kv {
                if i > plain_start {
                    out.push_str(&redact_unquoted_uris(&input[plain_start..i]));
                }
                // Search the ENTIRE remaining error text (`rest.rfind(q)`) gated by
                // `is_clean_error_tail` so multi-line evaluated values containing an apostrophe
                // immediately before `\n` (e.g. `'https://h/p?q=O'\n&custom=CANARY_L' to INT32`
                // or `'password=O'\nCANARY_KVE2' to INT32`) NEVER stop early on line 1, and fail
                // closed to `rest.len()` whenever unconfirmed!
                let full_confirmed = rest
                    .rfind(q)
                    .filter(|&pos| is_clean_error_tail(&rest[pos + q.len_utf8()..]));

                let (content_end, closed) = match full_confirmed {
                    Some(pos) => (pos, true),
                    None => (rest.len(), false),
                };
                let span = &rest[..content_end];
                let after_uri = if !find_uri_scheme_starts(span).is_empty() {
                    redact_uri_segment_in_place(span)
                } else {
                    span.to_string()
                };
                let final_body = if has_kv || has_embedded_sensitive_kv(&after_uri) {
                    redact_evaluated_kv_span(&after_uri)
                } else {
                    after_uri
                };
                out.push(q);
                out.push_str(&final_body);
                if closed {
                    out.push(q);
                    i = i + 1 + content_end + q.len_utf8();
                } else {
                    i = len;
                }
                plain_start = i;
                continue;
            } else if let Some(p) = token_close {
                // Non-URI/non-KV quoted token (e.g. `table 'my_table'` or `"password"`): flush
                // preceding unquoted text and copy this token verbatim so its closing quote never
                // pairs with a subsequent secret's opening quote!
                if i > plain_start {
                    out.push_str(&redact_unquoted_uris(&input[plain_start..i]));
                }
                let end_abs = i + 1 + p + q.len_utf8();
                out.push_str(&input[i..end_abs]);
                i = end_abs;
                plain_start = i;
                continue;
            }
        }
        let ch_len = input[i..].chars().next().map_or(1, char::len_utf8);
        i += ch_len;
    }
    if plain_start < len {
        out.push_str(&redact_unquoted_uris(&input[plain_start..]));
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

/// Token-aware redactor for DuckDB `CREATE [OR REPLACE] [TEMPORARY|TEMP|PERSISTENT] SECRET ... (...)`
/// bodies: uses `tokenize_duckdb_sql` so `)` inside `'...'`, `E'...'`, `$$...$$`, `"..."`, or
/// comments can NEVER prematurely close the secret body (closes FA-P1-12).
fn redact_create_secret_body_sql(sql: &str, is_error_mode: bool) -> String {
    let upper = sql.to_ascii_uppercase();
    if !(upper.contains("SECRET") && upper.contains("CREATE")) {
        return sql.to_string();
    }
    let tokens = tokenize_duckdb_sql(sql, is_error_mode);
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    while i < tokens.len() {
        if tokens[i].kind == SqlTokenKind::Ident && tokens[i].text.eq_ignore_ascii_case("CREATE") {
            let mut probe = next_significant_token(&tokens, i + 1);
            let mut is_create_secret = false;
            while let Some(p) = probe {
                if tokens[p].kind == SqlTokenKind::Ident {
                    if tokens[p].text.eq_ignore_ascii_case("SECRET") {
                        is_create_secret = true;
                        probe = next_significant_token(&tokens, p + 1);
                        break;
                    }
                    if matches!(
                        tokens[p].text.to_ascii_uppercase().as_str(),
                        "OR" | "REPLACE" | "TEMP" | "TEMPORARY" | "PERSISTENT"
                    ) {
                        probe = next_significant_token(&tokens, p + 1);
                        continue;
                    }
                }
                break;
            }
            if is_create_secret {
                // Advance to the opening `(` of this CREATE SECRET statement (stop at `;`)
                let mut open_idx = None;
                let mut scan = probe.unwrap_or(tokens.len());
                while scan < tokens.len() {
                    if tokens[scan].kind == SqlTokenKind::Punct && tokens[scan].text == ";" {
                        break;
                    }
                    if tokens[scan].kind == SqlTokenKind::Punct && tokens[scan].text == "(" {
                        open_idx = Some(scan);
                        break;
                    }
                    scan += 1;
                }
                if let Some(lparen) = open_idx {
                    for tok in &tokens[i..lparen] {
                        out.push_str(tok.text);
                    }
                    let mut depth = 1usize;
                    let mut j = lparen + 1;
                    while j < tokens.len() && depth > 0 {
                        if tokens[j].kind == SqlTokenKind::Punct {
                            if tokens[j].text == "(" {
                                depth += 1;
                            } else if tokens[j].text == ")" {
                                depth -= 1;
                            }
                        }
                        j += 1;
                    }
                    if depth == 0 {
                        out.push_str("(***REDACTED***)");
                    } else {
                        out.push_str("(***REDACTED***");
                    }
                    i = j;
                    continue;
                }
            }
        }
        out.push_str(tokens[i].text);
        i += 1;
    }
    out
}

/// Redact sensitive credentials from raw SQL source for safe logging (`PRINT_QUERIES`).
/// Handles:
/// 1. DuckDB `CREATE [OR REPLACE] [TEMPORARY|PERSISTENT] SECRET ... (...)` statements (token-aware)
/// 2. Unified DuckDB SQL tokenizer pass covering ALL URI literals/comments/unquoted URIs AND ALL
///    sensitive KV forms (`=`/`TO`/space-separated, comments between key/`=`/value, double-quoted
///    identifiers `"password"`, all prefixes `E'`/`e'`/`N'`/`B'`/`X'`/`U&'` and dollar strings,
///    reversed equality, and `$`-containing identifiers such as `col$$a$b`)
/// 3. Standalone query params + `Bearer`/`Basic` tokens (FA-P1-12)
pub fn redact_sql(sql: &str) -> String {
    let step0 = redact_create_secret_body_sql(sql, false);
    let step1 = redact_sql_tokens(&step0, true, false);
    let step2 = redact_standalone_query_params(&step1);
    redact_auth_headers(&step2)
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

/// Use identical lexical boundaries for configured prefixes and catalog URI literals.
/// Reject encoded separators/dot segments and alternate path separators before matching.
pub fn valid_resource_path(value: &str, prefix: bool) -> bool {
    if value.is_empty() || value.chars().any(|c| c.is_control() || c == '\u{3000}')
        || value.contains(['\\', '%', '?', '#', '@']) || (prefix && value.contains(['*', '[', ']'])) {
        return false;
    }
    let rest = if let Some((scheme, tail)) = value.split_once("://") {
        if !matches!(scheme, "s3" | "http" | "https") { return false; }
        if tail.is_empty() { return prefix && scheme == "s3"; }
        let host = tail.split('/').next().unwrap_or_default();
        if host.is_empty() || host.contains(char::is_whitespace) || host.contains(['*', '[', ']']) {
            return false;
        }
        tail
    } else if let Some(tail) = value.strip_prefix('/') {
        tail
    } else { return false; };
    !rest.is_empty() && !rest.starts_with('/') && !rest.contains("//")
        && !rest.split('/').any(|s| matches!(s, "." | ".."))
}

impl ServerConfig {
    pub fn allowed_directories(&self) -> Result<Vec<String>, String> {
        let mut dirs = Vec::new();
        for part in self.sandbox_allowed_directories.split(',') {
            let dir = part.trim();
            if part.contains('\u{3000}') || !valid_resource_path(dir, true) {
                return Err("SANDBOX_ALLOWED_DIRECTORIES requires safe, nonempty directory prefixes".into());
            }
            dirs.push(if dir.ends_with('/') { dir.to_owned() } else { format!("{dir}/") });
        }
        dirs.sort();
        dirs.dedup();
        Ok(dirs)
    }

    pub fn s3_config(&self) -> S3SecretConfig {
        S3SecretConfig {
            endpoint: self.s3_endpoint.trim().split_once("://").map_or(self.s3_endpoint.trim(), |(_, host)| host).to_owned(),
            access_key: self.s3_access_key.clone(),
            secret_key: self.s3_secret_key.clone(),
            region: self.s3_region.clone(),
            use_ssl: self.s3_use_ssl,
            url_style: self.s3_url_style.trim().to_ascii_lowercase(),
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
            .field("username", &"[REDACTED]")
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

        if let Err(e) = self.allowed_directories() { errors.push(e); }
        if !(1..=128).contains(&self.catalog_pool_max_connections)
            || !(1..=self.catalog_pool_max_connections).contains(&self.catalog_pool_min_connections) {
            errors.push("CATALOG_POOL_MIN_CONNECTIONS and CATALOG_POOL_MAX_CONNECTIONS require 1 <= min <= max <= 128".into());
        }
        if !matches!(self.catalog_schema_mode.as_str(), "auto" | "verify-only") {
            errors.push("CATALOG_SCHEMA_MODE must be auto or verify-only".into());
        }
        if !matches!(self.s3_url_style.trim().to_ascii_lowercase().as_str(), "path" | "vhost") {
            errors.push("S3_URL_STYLE must be path or vhost".into());
        }
        let endpoint = self.s3_endpoint.trim();
        let host = if let Some((scheme, host)) = endpoint.split_once("://") {
            if !scheme.eq_ignore_ascii_case(if self.s3_use_ssl { "https" } else { "http" }) {
                errors.push("S3_ENDPOINT protocol conflicts with S3_USE_SSL".into());
            }
            host
        } else { endpoint };
        if !self.s3_endpoint.is_empty() && (host.is_empty() || host.contains(['/', '?', '#']) || host.contains(char::is_whitespace)) {
            errors.push("S3_ENDPOINT requires a host with optional port".into());
        }
        if !self.s3_ca_cert_path.is_empty() {
            let path = std::path::Path::new(&self.s3_ca_cert_path);
            if !path.is_file() || std::fs::File::open(path).is_err() {
                errors.push("S3_CA_CERT_PATH must be a readable file".into());
            }
            if !self.s3_use_ssl { errors.push("S3_CA_CERT_PATH requires S3_USE_SSL=true".into()); }
        }
        if non_ws_bytes(&self.username) == 0 || self.username.contains(':') {
            errors.push("FLIGHT_USERNAME must be nonblank and contain no colon".into());
        }
        if let Some(admin) = &self.admin_username {
            if non_ws_bytes(admin) == 0 || admin.contains(':') || admin.trim().to_lowercase() == self.username.trim().to_lowercase() {
                errors.push("ADMIN_USERNAME must be nonblank, contain no colon and differ from FLIGHT_USERNAME".into());
            }
            if self.admin_password.is_empty() { errors.push("ADMIN_USERNAME requires ADMIN_PASSWORD".into()); }
        }
        if (!self.self_test || self.admin_username.is_some()) && non_ws_bytes(&self.password) == 0 {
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

        if self.admin_port != 0 && [self.port, self.health_port].contains(&self.admin_port) {
            errors.push("ADMIN_PORT conflicts with FLIGHT_PORT or HEALTH_PORT".into());
        }
        if !self.admin_hostname.is_empty()
            && self.admin_hostname.parse::<std::net::IpAddr>().is_err()
        {
            errors.push("ADMIN_HOSTNAME must be a bind IP address".into());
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
                if self.duckdb_memory_limit.trim().is_empty() {
                    tracing::warn!("DUCKDB_MEMORY_LIMIT is unset in multi-instance mode. Set it explicitly to leave headroom for Arrow, RPC and spill buffers.");
                }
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
            admin_port: 0,
            admin_hostname: String::new(),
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
            sandbox_allowed_directories: "s3://".into(),
            s3_ca_cert_path: String::new(),
            admin_username: None,
            admin_restrict_to_managed_actions: false,
            catalog_pool_min_connections: 1,
            catalog_pool_max_connections: 6,
            catalog_schema_mode: "auto".into(),
            self_test: false,
        }
    }

    #[test]
    fn wave1_config() {
        let mut c = default_config();
        for input in ["", "/", "//", "a", "/a/../b", "s3:///x", "s3://, ", "　", "/x/%2e%2e"] {
            c.sandbox_allowed_directories = input.into();
            assert!(c.validate().is_err(), "{input}");
        }
        c.sandbox_allowed_directories = " /lake , s3:// ".into();
        assert_eq!(c.allowed_directories().unwrap(), ["/lake/", "s3://"]);
        c.s3_url_style = "VHOST".into();
        assert_eq!(c.s3_config().url_style, "vhost");
        c.admin_password = "other".into();
        for name in ["　", "", " Flight_Username "] {
            c.admin_username = Some(name.into());
            assert!(c.validate().is_err());
        }
        c.admin_username = Some("ops".into());
        assert!(c.validate().is_ok());
        for (min, max) in [(0,1),(2,1),(1,129)] {
            c.catalog_pool_min_connections = min;
            c.catalog_pool_max_connections = max;
            assert!(c.validate().is_err());
        }
        assert!(ServerConfig::try_parse_from(["app", "--admin-restrict-to-managed-actions=bad"]).is_err());
        assert!(ServerConfig::try_parse_from(["app", "--admin-restrict-to-managed-actions=true"]).unwrap().admin_restrict_to_managed_actions);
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

        // FA-P1-12 R6/R7: Dollar-quoted strings (D, E), multiple URIs in one literal (F),
        // truncated space+punct error tail (T), SQL comments & quoted identifiers, double-pass
        // KV idempotence (`SELECT password='x' AS ok FROM t`), and normal context preservation!
        let sql_dollar_d = "SELECT $$https://example.invalid/p?label=O',x&custom=CANARY_D$$ AS val;";
        let r_d = redact_sql(sql_dollar_d);
        assert_eq!(r_d, "SELECT $$https://example.invalid/p?***REDACTED***$$ AS val;");
        assert_eq!(r_d, redact_sql(&r_d));
        let err_d = sanitize_error_message(sql_dollar_d);
        assert!(!err_d.contains("CANARY_D"), "err_d leaked: {err_d}");
        assert_eq!(err_d, sanitize_error_message(&err_d));

        let sql_dollar_e = "SELECT $tag$https://u:abc',CANARY_E@example.invalid/p$tag$ AS val;";
        let r_e = redact_sql(sql_dollar_e);
        assert_eq!(r_e, "SELECT $tag$https://***REDACTED***@example.invalid/p$tag$ AS val;");
        assert_eq!(r_e, redact_sql(&r_e));
        let err_e = sanitize_error_message(sql_dollar_e);
        assert!(!err_e.contains("CANARY_E") && !err_e.contains("u:abc"), "err_e leaked: {err_e}");
        assert_eq!(err_e, sanitize_error_message(&err_e));

        let sql_multi_f = "SELECT CAST('https://a.invalid/p https://u:CANARY_F@b.invalid/q?x=1' AS INT);";
        let r_f = redact_sql(sql_multi_f);
        assert_eq!(
            r_f,
            "SELECT CAST('https://a.invalid/p https://***REDACTED***@b.invalid/q?***REDACTED***' AS INT);"
        );
        assert_eq!(r_f, redact_sql(&r_f));
        let eval_multi_f =
            "Conversion Error: Could not convert string 'https://a.invalid/p https://u:CANARY_F@b.invalid/q?x=1' to INT32";
        let err_f = sanitize_error_message(eval_multi_f);
        assert_eq!(
            err_f,
            "Conversion Error: Could not convert string 'https://a.invalid/p https://***REDACTED***@b.invalid/q?***REDACTED***' to INT32"
        );
        assert_eq!(err_f, sanitize_error_message(&err_f));

        let err_trunc_t = "bad 'https://h/p?a=O' ,x&custom=CANARY_T";
        let clean_t = sanitize_error_message(err_trunc_t);
        assert_eq!(clean_t, "bad 'https://h/p?***REDACTED***");
        assert!(!clean_t.contains("CANARY_T"));
        assert_eq!(clean_t, sanitize_error_message(&clean_t));

        // Double-pass KV redaction preserves trailing SQL projection & FROM clause!
        let sql_kv = "SELECT password='x' AS ok FROM t";
        let r_kv1 = redact_sql(sql_kv);
        let r_kv2 = redact_sql(&r_kv1);
        assert_eq!(r_kv1, "SELECT password='***REDACTED***' AS ok FROM t");
        assert_eq!(r_kv1, r_kv2);

        // Normal context preservation (SQL quoted sibling, non-URI quoted prefix, unquoted suffix, comments)
        let sql_sibling = "SELECT 'https://h/p?a=1' AS u, 'column' AS c FROM t";
        assert_eq!(
            redact_sql(sql_sibling),
            "SELECT 'https://h/p?***REDACTED***' AS u, 'column' AS c FROM t"
        );
        let sql_comments = "SELECT /* https://u:CMT_SEC@h/p?k=1 */ \"col_id\" FROM t -- https://u:LINE_SEC@h/p?k=2";
        let r_cmt = redact_sql(sql_comments);
        assert!(!r_cmt.contains("CMT_SEC") && !r_cmt.contains("LINE_SEC"));
        assert!(r_cmt.contains("\"col_id\" FROM t"));
        assert_eq!(r_cmt, redact_sql(&r_cmt));

        let err_prefix_quoted = "table 'my_table' failed loading 'https://u:PW_P@minio.local:9000/a.parquet?k=1': 404 Not Found";
        let clean_pq = sanitize_error_message(err_prefix_quoted);
        assert_eq!(
            clean_pq,
            "table 'my_table' failed loading 'https://***REDACTED***@minio.local:9000/a.parquet?***REDACTED***': 404 Not Found"
        );
        assert_eq!(clean_pq, sanitize_error_message(&clean_pq));

        let err_unquoted_ctx = "bad 'https://h/p?a=1' near column_x";
        assert_eq!(
            sanitize_error_message(err_unquoted_ctx),
            "bad 'https://h/p?***REDACTED***' near column_x"
        );

        let err_obrien_uri =
            "Conversion Error: Could not convert string 'O'Brien https://u:CANARY_G@h/p?k=O' ,x&custom=CANARY_H' to INT32";
        let clean_ob = sanitize_error_message(err_obrien_uri);
        assert!(!clean_ob.contains("CANARY_G") && !clean_ob.contains("CANARY_H"));
        assert!(clean_ob.ends_with("' to INT32"), "expected suffix preserved: {clean_ob}");
        assert_eq!(clean_ob, sanitize_error_message(&clean_ob));

        // Ambiguous trailing quote in evaluated error fails closed (zero leak of potential value tail)
        let err_ambig = "bad 'https://h/p?a=1' near 'CANARY_AMBIG'";
        let clean_ambig = sanitize_error_message(err_ambig);
        assert!(!clean_ambig.contains("CANARY_AMBIG"), "ambiguous quote tail leaked: {clean_ambig}");
        assert_eq!(clean_ambig, sanitize_error_message(&clean_ambig));

        // FA-P1-12 R7/R8: Nested URL inside query parameter (`N`), KV escape string (`K`),
        // single-CR line comment (`CR`), and identifier-embedded `$`!
        let sql_nested_n = "SELECT CAST('https://a.invalid/p?next=https://b.invalid/q&custom=CANARY_N' AS INT);";
        let r_n = redact_sql(sql_nested_n);
        assert_eq!(r_n, "SELECT CAST('https://a.invalid/p?***REDACTED***' AS INT);");
        assert_eq!(r_n, redact_sql(&r_n));
        let eval_nested_n = "Conversion Error: Could not convert string 'https://a.invalid/p?next=https://b.invalid/q&custom=CANARY_N' to INT32";
        let err_n = sanitize_error_message(eval_nested_n);
        assert_eq!(
            err_n,
            "Conversion Error: Could not convert string 'https://a.invalid/p?***REDACTED***' to INT32"
        );
        assert_eq!(err_n, sanitize_error_message(&err_n));

        let sql_kv_e = "SELECT (password=E'CANARY_K') AS ok FROM (SELECT 'x' AS password) t;";
        let r_k = redact_sql(sql_kv_e);
        assert_eq!(r_k, "SELECT (password=E'***REDACTED***') AS ok FROM (SELECT 'x' AS password) t;");
        assert_eq!(r_k, redact_sql(&r_k));
        let err_k = sanitize_error_message(sql_kv_e);
        assert_eq!(err_k, "SELECT (password=E'***REDACTED***') AS ok FROM (SELECT 'x' AS password) t;");
        assert_eq!(err_k, sanitize_error_message(&err_k));

        let sql_kv_e_esc = r#"SELECT (password=e'O\'Brien\\CANARY_K2') AS ok, SECRET E'CANARY_K3' FROM t"#;
        let r_k2 = redact_sql(sql_kv_e_esc);
        assert!(!r_k2.contains("CANARY_K2") && !r_k2.contains("CANARY_K3"));
        assert_eq!(r_k2, "SELECT (password=e'***REDACTED***') AS ok, SECRET E'***REDACTED***' FROM t");
        assert_eq!(r_k2, redact_sql(&r_k2));

        let sql_cr_cmt = "SELECT --c\r'https://h/p?q=x &custom=CANARY_CR' AS a";
        let r_cr = redact_sql(sql_cr_cmt);
        assert_eq!(r_cr, "SELECT --c\r'https://h/p?***REDACTED***' AS a");
        assert!(!r_cr.contains("CANARY_CR"));
        assert_eq!(r_cr, redact_sql(&r_cr));

        let sql_ident_dollar = "SELECT col$a$b, 'https://h/p?k=CANARY_IDOL' AS u FROM t";
        let r_idol = redact_sql(sql_ident_dollar);
        assert_eq!(r_idol, "SELECT col$a$b, 'https://h/p?***REDACTED***' AS u FROM t");
        assert!(!r_idol.contains("CANARY_IDOL"));
        assert_eq!(r_idol, redact_sql(&r_idol));

        // FA-P1-12 R8/R9: Comment between `=` and value, double-quoted sensitive identifier,
        // `N'`/`B'`/`X'`/`U&'` prefixes, dollar-quoted KV across comments, `SET ... TO ...`,
        // reversed equality, `col$$a$b` double-dollar identifier, `CREATE SECRET` with `)` inside
        // dollar string, English contraction before KV in errors, and multi-line LF evaluated errors!
        for (label, sql_in, expected, canaries) in [
            (
                "kv_cmt_e",
                "SELECT (password=/*label*/E'CANARY_U1') AS ok FROM (SELECT 'x' AS password) t;",
                "SELECT (password=/*label*/E'***REDACTED***') AS ok FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_U1"],
            ),
            (
                "kv_quoted_ident",
                "SELECT (\"password\"=E'CANARY_U2') AS ok FROM (SELECT 'x' AS password) t;",
                "SELECT (\"password\"=E'***REDACTED***') AS ok FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_U2"],
            ),
            (
                "kv_n_prefix",
                "SELECT (password=N'CANARY_U3') AS ok FROM (SELECT 'x' AS password) t;",
                "SELECT (password=N'***REDACTED***') AS ok FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_U3"],
            ),
            (
                "kv_quoted_cmt_dollar",
                "SELECT (\"password\" /* c1 */ = /* c2 */ $tag$CANARY_U4$tag$) AS ok FROM t;",
                "SELECT (\"password\" /* c1 */ = /* c2 */ $tag$***REDACTED***$tag$) AS ok FROM t;",
                vec!["CANARY_U4"],
            ),
            (
                "kv_set_to_and_rev",
                "SET s3_secret_access_key TO /* c */ E'CANARY_U5'; SELECT (E'CANARY_U6' = \"password\") AS ok;",
                "SET s3_secret_access_key TO /* c */ E'***REDACTED***'; SELECT (E'***REDACTED***' = \"password\") AS ok;",
                vec!["CANARY_U5", "CANARY_U6"],
            ),
            (
                "kv_space_cmt_dollar",
                "SELECT SECRET /* c */ $$CANARY_U7$$, PASSWORD /* c */ N'CANARY_U8' FROM t;",
                "SELECT SECRET /* c */ $$***REDACTED***$$, PASSWORD /* c */ N'***REDACTED***' FROM t;",
                vec!["CANARY_U7", "CANARY_U8"],
            ),
            (
                "ident_double_dollar",
                "SELECT col$$a$b, 'https://h/p?k=CANARY_DD' AS u FROM t;",
                "SELECT col$$a$b, 'https://h/p?***REDACTED***' AS u FROM t;",
                vec!["CANARY_DD"],
            ),
            (
                "create_secret_dollar_paren",
                "CREATE OR REPLACE TEMPORARY SECRET s (TYPE S3, SECRET $$foo)bar$$, KEY_ID 'CANARY_CS_P');",
                "CREATE OR REPLACE TEMPORARY SECRET s (***REDACTED***);",
                vec!["foo)bar", "CANARY_CS_P"],
            ),
            (
                "kv_in_comment",
                "SELECT 1 /* password=E'CANARY_CMT_KV' */ FROM t -- token='CANARY_LINE_KV'",
                "SELECT 1 /* password=E'***REDACTED***' */ FROM t -- token='***REDACTED***'",
                vec!["CANARY_CMT_KV", "CANARY_LINE_KV"],
            ),
            (
                "kv_continuation_paren_in",
                "SELECT (password='CANARY_C1'\n'CANARY_C2'), (\"password\"=(E'CANARY_P1')), (password IN ('CANARY_I1', E'CANARY_I2')) FROM t;",
                "SELECT (password='***REDACTED***'\n'***REDACTED***'), (\"password\"=(E'***REDACTED***')), (password IN ('***REDACTED***', E'***REDACTED***')) FROM t;",
                vec!["CANARY_C1", "CANARY_C2", "CANARY_P1", "CANARY_I1", "CANARY_I2"],
            ),
        ] {
            let r_sql = redact_sql(sql_in);
            assert_eq!(r_sql, expected, "[{label}] redact_sql mismatch");
            assert_eq!(r_sql, redact_sql(&r_sql), "[{label}] redact_sql must be idempotent");
            let r_err = sanitize_error_message(sql_in);
            assert_eq!(r_err, sanitize_error_message(&r_err), "[{label}] sanitize_error_message must be idempotent");
            for c in canaries {
                assert!(!r_sql.contains(c), "[{label}] redact_sql leaked {c}: {r_sql}");
                assert!(!r_err.contains(c), "[{label}] sanitize_error_message leaked {c}: {r_err}");
            }
        }

        // English contraction before KV in error text must NOT swallow subsequent KV
        let err_contraction = "User's password=/*label*/E'CANARY_CONTR' rejected";
        let clean_contr = sanitize_error_message(err_contraction);
        assert_eq!(clean_contr, "User's password=/*label*/E'***REDACTED***' rejected");
        assert_eq!(clean_contr, sanitize_error_message(&clean_contr));

        // Codex R8 Section 3.2: Multi-line evaluated DuckDB error with `O'\n&custom=CANARY_L`
        // (both closed and truncated, with and without query punctuation on line 2), plus normal
        // multi-line error preservation!
        let eval_ml_closed =
            "Conversion Error: Could not convert string 'https://h/p?q=O'\n&custom=CANARY_L' to INT32";
        let clean_ml_closed = sanitize_error_message(eval_ml_closed);
        assert_eq!(
            clean_ml_closed,
            "Conversion Error: Could not convert string 'https://h/p?***REDACTED***' to INT32"
        );
        assert!(!clean_ml_closed.contains("CANARY_L"));
        assert_eq!(clean_ml_closed, sanitize_error_message(&clean_ml_closed));

        let eval_ml_trunc_punct =
            "Conversion Error: Could not convert string 'https://h/p?q=O'\n&custom=CANARY_L_T1";
        let clean_ml_t1 = sanitize_error_message(eval_ml_trunc_punct);
        assert_eq!(
            clean_ml_t1,
            "Conversion Error: Could not convert string 'https://h/p?***REDACTED***"
        );
        assert!(!clean_ml_t1.contains("CANARY_L_T1"));
        assert_eq!(clean_ml_t1, sanitize_error_message(&clean_ml_t1));

        let eval_ml_trunc_plain =
            "Conversion Error: Could not convert string 'https://h/p?q=O'\nCANARY_L_T2";
        let clean_ml_t2 = sanitize_error_message(eval_ml_trunc_plain);
        assert_eq!(
            clean_ml_t2,
            "Conversion Error: Could not convert string 'https://h/p?***REDACTED***"
        );
        assert!(!clean_ml_t2.contains("CANARY_L_T2"));
        assert_eq!(clean_ml_t2, sanitize_error_message(&clean_ml_t2));

        let eval_ml_normal =
            "Conversion Error: Could not convert string 'https://h/p?q=1' to INT32\nDetail: invalid integer";
        let clean_ml_norm = sanitize_error_message(eval_ml_normal);
        assert_eq!(
            clean_ml_norm,
            "Conversion Error: Could not convert string 'https://h/p?***REDACTED***' to INT32\nDetail: invalid integer"
        );
        assert_eq!(clean_ml_norm, sanitize_error_message(&clean_ml_norm));

        let eval_ml_userinfo =
            "Conversion Error: Could not convert string 'https://u:abc'\nCANARY_L_UI@example.invalid/p' to INT32";
        let clean_ml_ui = sanitize_error_message(eval_ml_userinfo);
        assert_eq!(
            clean_ml_ui,
            "Conversion Error: Could not convert string 'https://***REDACTED***@example.invalid/p' to INT32"
        );
        assert!(!clean_ml_ui.contains("CANARY_L_UI") && !clean_ml_ui.contains("u:abc"));
        assert_eq!(clean_ml_ui, sanitize_error_message(&clean_ml_ui));

        // Codex R9 Section 3.2 & 3.3: Nested block comments, arbitrary nested parens, reversed
        // parenthesized equality, nested IN lists, backward multi-line adjacent string continuation,
        // backtick-quoted identifiers, evaluated CAST('password=CANARY_KVE' AS INT) error echo
        // (both PRINT_QUERIES=true and false), multi-line evaluated KV, JSON KV, and unlabelled
        // multi-line truncated URI tail (`bad 'https://h/p?q=O' note\nCANARY_TAIL`)!
        for (label, sql_in, expected, canaries) in [
            (
                "r9_nested_block_comment",
                "SELECT /* outer /* password=E'CANARY_INSIDE' */ tail */ 1;",
                "SELECT /* outer /* password=E'***REDACTED***' */ tail */ 1;",
                vec!["CANARY_INSIDE"],
            ),
            (
                "r9_deep_nested_block_comment",
                "SELECT /* a /* b /* c /* token=$$CANARY_D4$$ */ */ */ */ 1;",
                "SELECT /* a /* b /* c /* token=$$***REDACTED***$$ */ */ */ */ 1;",
                vec!["CANARY_D4"],
            ),
            (
                "r9_unclosed_nested_block_comment",
                "SELECT /* outer /* password=E'CANARY_UNCL_CMT' */",
                "SELECT /* outer /* password=E'***REDACTED***' */",
                vec!["CANARY_UNCL_CMT"],
            ),
            (
                "r9_double_paren_rhs",
                "SELECT password=((E'CANARY_P')) FROM (SELECT 'x' AS password) t;",
                "SELECT password=((E'***REDACTED***')) FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_P"],
            ),
            (
                "r9_reversed_paren_lhs",
                "SELECT (E'CANARY_R')=password FROM (SELECT 'x' AS password) t;",
                "SELECT (E'***REDACTED***')=password FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_R"],
            ),
            (
                "r9_reversed_double_paren_lhs",
                "SELECT ((E'CANARY_R2'))=password FROM (SELECT 'x' AS password) t;",
                "SELECT ((E'***REDACTED***'))=password FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_R2"],
            ),
            (
                "r9_nested_in_list",
                "SELECT password IN ((E'CANARY_I')) FROM (SELECT 'x' AS password) t;",
                "SELECT password IN ((E'***REDACTED***')) FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_I"],
            ),
            (
                "r9_reversed_multiline_continuation",
                "SELECT 'CANARY_HEAD'\n'end'=password FROM (SELECT 'x' AS password) t;",
                "SELECT '***REDACTED***'\n'***REDACTED***'=password FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_HEAD", "'end'"],
            ),
            (
                "r9_backtick_quoted_ident",
                "SELECT `password`=E'CANARY_BT' FROM (SELECT 'x' AS password) t;",
                "SELECT `password`=E'***REDACTED***' FROM (SELECT 'x' AS password) t;",
                vec!["CANARY_BT"],
            ),
            (
                "r9_backtick_escaped_and_rev",
                "SELECT (E'CANARY_BT_R')=`my``password` FROM t;",
                "SELECT (E'***REDACTED***')=`my``password` FROM t;",
                vec!["CANARY_BT_R"],
            ),
            (
                "r9_cast_embedded_kv_sql",
                "SELECT CAST('password=CANARY_KVE' AS INT);",
                "SELECT CAST('password=***REDACTED***' AS INT);",
                vec!["CANARY_KVE"],
            ),
            (
                "r9_neq_named_struct_kv",
                "SELECT (password != E'CANARY_NEQ'), (E'CANARY_NEQ2' <> password), f(token := E'CANARY_NAMED'), {'password': E'CANARY_STRUCT'} FROM t;",
                "SELECT (password != E'***REDACTED***'), (E'***REDACTED***' <> password), f(token := E'***REDACTED***'), {'password': E'***REDACTED***'} FROM t;",
                vec!["CANARY_NEQ", "CANARY_NEQ2", "CANARY_NAMED", "CANARY_STRUCT"],
            ),
            (
                "r9_parenthesized_key_both_sides",
                "SELECT ((password))=((E'CANARY_PK1')), (E'CANARY_PK2')=((password)), (password) IN ((E'CANARY_PK3')), (E'CANARY_PK4') IN (password) FROM t;",
                "SELECT ((password))=((E'***REDACTED***')), (E'***REDACTED***')=((password)), (password) IN ((E'***REDACTED***')), (E'***REDACTED***') IN (password) FROM t;",
                vec!["CANARY_PK1", "CANARY_PK2", "CANARY_PK3", "CANARY_PK4"],
            ),
        ] {
            let r_sql_1 = redact_sql(sql_in);
            let r_sql_2 = redact_sql(&r_sql_1);
            assert_eq!(r_sql_1, expected, "[{label}] redact_sql mismatch");
            assert_eq!(r_sql_1, r_sql_2, "[{label}] redact_sql must be strictly idempotent");

            let r_err_1 = sanitize_error_message(sql_in);
            let r_err_2 = sanitize_error_message(&r_err_1);
            assert_eq!(r_err_1, r_err_2, "[{label}] sanitize_error_message must be strictly idempotent");

            for c in canaries {
                assert!(!r_sql_1.contains(c), "[{label}] redact_sql pass1 leaked {c}: {r_sql_1}");
                assert!(!r_sql_2.contains(c), "[{label}] redact_sql pass2 leaked {c}: {r_sql_2}");
                assert!(!r_err_1.contains(c), "[{label}] sanitize_error_message pass1 leaked {c}: {r_err_1}");
                assert!(!r_err_2.contains(c), "[{label}] sanitize_error_message pass2 leaked {c}: {r_err_2}");
            }
        }

        // Depth-overflow comment bomb (>64 nested `/*`) must fail closed without stack overflow & stay idempotent
        let deep_open = "/* ".repeat(70);
        let deep_close = " */".repeat(70);
        let deep_sql = format!("SELECT {deep_open}password=E'CANARY_DEPTH_BOMB'{deep_close} 1;");
        let r_deep1 = redact_sql(&deep_sql);
        let r_deep2 = redact_sql(&r_deep1);
        assert!(!r_deep1.contains("CANARY_DEPTH_BOMB") && !r_deep2.contains("CANARY_DEPTH_BOMB"));
        assert_eq!(r_deep1, r_deep2);

        // Evaluated DuckDB CAST / conversion error KV & multi-line fail-closed cases (PRINT_QUERIES=false!)
        for (label, raw_err, expected, canaries) in [
            (
                "r9_eval_kv_simple",
                "Conversion Error: Could not convert string 'password=CANARY_KVE' to INT32",
                "Conversion Error: Could not convert string 'password=***REDACTED***' to INT32",
                vec!["CANARY_KVE"],
            ),
            (
                "r9_eval_kv_multiline_apo",
                "Conversion Error: Could not convert string 'password=O'\nCANARY_KVE2' to INT32",
                "Conversion Error: Could not convert string 'password=***REDACTED***' to INT32",
                vec!["CANARY_KVE2"],
            ),
            (
                "r9_eval_kv_multiline_trunc",
                "Conversion Error: Could not convert string 'password=O'\nCANARY_KVE_TRUNC",
                "Conversion Error: Could not convert string 'password=***REDACTED***",
                vec!["CANARY_KVE_TRUNC"],
            ),
            (
                "r9_eval_kv_b64_and_smuggled",
                "Conversion Error: Could not convert string 'password=***REDACTED***CANARY_SMUGGLED==1' to INT32",
                "Conversion Error: Could not convert string 'password=***REDACTED***' to INT32",
                vec!["CANARY_SMUGGLED"],
            ),
            (
                "r9_eval_kv_json",
                "Conversion Error: Could not convert string '{\"password\": \"CANARY_JSON\", \"user\": \"alice\"}' to INT32",
                "Conversion Error: Could not convert string '{\"password\": \"***REDACTED***\", \"user\": \"alice\"}' to INT32",
                vec!["CANARY_JSON"],
            ),
            (
                "r9_eval_kv_reversed",
                "Conversion Error: Could not convert string 'CANARY_REV=password' to INT32",
                "Conversion Error: Could not convert string '***REDACTED***=password' to INT32",
                vec!["CANARY_REV"],
            ),
            (
                "r9_eval_plain_password_col_preserved",
                "Binder Error: Referenced column 'password' not found in FROM clause!",
                "Binder Error: Referenced column 'password' not found in FROM clause!",
                vec![],
            ),
            (
                "r9_trunc_unlabelled_multiline_tail",
                "bad 'https://h/p?q=O' note\nCANARY_TAIL",
                "bad 'https://h/p?***REDACTED***",
                vec!["CANARY_TAIL"],
            ),
        ] {
            let clean1 = sanitize_error_message(raw_err);
            let clean2 = sanitize_error_message(&clean1);
            assert_eq!(clean1, expected, "[{label}] sanitize_error_message mismatch");
            assert_eq!(clean1, clean2, "[{label}] sanitize_error_message must be strictly idempotent");
            for c in canaries {
                assert!(!clean1.contains(c), "[{label}] pass1 leaked {c}: {clean1}");
                assert!(!clean2.contains(c), "[{label}] pass2 leaked {c}: {clean2}");
            }
        }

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

fn parse_execution_bytes(input: &str) -> Result<usize, String> {
    let input = input.trim();
    let (digits, scale) = [("MiB", 1 << 20), ("MB", 1 << 20), ("GiB", 1 << 30), ("GB", 1 << 30)]
        .into_iter().find_map(|(unit, scale)| input.strip_suffix(unit).map(|n| (n, scale)))
        .unwrap_or((input, 1));
    digits
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(|| "Expected execution budget in bytes, MB, MiB, GB or GiB".to_string())
}

#[test]
fn execution_budget_units() {
    assert_eq!(parse_execution_bytes(" 1GiB ").unwrap(), 1 << 30);
    assert_eq!(parse_execution_bytes("2GB").unwrap(), 2 << 30);
    assert!(parse_execution_bytes(&format!("{}GB", usize::MAX)).is_err());
    assert_eq!(parse_execution_bytes("256MB").unwrap(), 268435456);
    assert_eq!(parse_execution_bytes("268435456").unwrap(), 268435456);
    assert!(parse_execution_bytes(&format!("{}MB", usize::MAX)).is_err());
}

#[test]
fn wave2_ports_and_https() {
    let mut cfg = ServerConfig::try_parse_from(["app"]).unwrap();
    assert!(cfg.s3_use_ssl);
    for port in [cfg.health_port, cfg.port] {
        cfg.admin_port = port;
        assert!(cfg
            .validate()
            .unwrap_err()
            .iter()
            .any(|e| e.contains("ADMIN_PORT")));
    }
}
