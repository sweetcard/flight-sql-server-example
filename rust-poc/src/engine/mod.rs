pub mod classify;
pub mod executor;
pub mod params;
pub mod pool;
pub mod readonly_exec;
pub mod schema;
pub mod spool;

use std::ffi::CString;
use std::ptr;
use std::sync::Arc;

use duckdb::Connection;

use crate::config::{escape_sql_literal, sanitize_error_message, S3SecretConfig};
use crate::run_mode::RunMode;
use pool::{create_pool, DuckDbPool};
use spool::{MemoryBudget, ResultSpool};

/// Core DuckDB extensions required for production operation (Fail-Fast if missing when offline dir is set).
const CORE_EXTENSIONS: &[&str] = &["httpfs", "aws", "icu", "json"];
/// Additional extensions matching legacy C++ parity (avro must load before iceberg).
const OPTIONAL_EXTENSIONS: &[&str] = &["avro", "iceberg", "fts", "inet", "excel"];

/// RAII wrapper over `libduckdb_sys::duckdb_database`.
/// All pooled, transaction, and schema-introspection connections share the same in-process database.
pub struct SharedDb(libduckdb_sys::duckdb_database);

unsafe impl Send for SharedDb {}
unsafe impl Sync for SharedDb {}

impl SharedDb {
    pub fn open(path: &str) -> Result<Self, String> {
        let c_path = CString::new(path).map_err(|e| e.to_string())?;
        let mut db: libduckdb_sys::duckdb_database = ptr::null_mut();
        let r = unsafe { libduckdb_sys::duckdb_open(c_path.as_ptr(), &mut db) };
        if r != libduckdb_sys::DuckDBSuccess || db.is_null() {
            return Err(format!("Failed to open DuckDB database '{path}'"));
        }
        Ok(Self(db))
    }

    pub fn open_in_memory() -> Result<Self, String> {
        Self::open(":memory:")
    }

    /// Create a new `duckdb::Connection` sharing this database instance.
    pub fn connect(&self) -> Result<Connection, String> {
        unsafe { Connection::open_from_raw(self.0).map_err(|e| e.to_string()) }
    }

    /// Open a raw C API connection wrapped in RAII `RawConn`.
    pub fn raw_connect(&self) -> Result<RawConn, String> {
        let mut conn: libduckdb_sys::duckdb_connection = ptr::null_mut();
        let r = unsafe { libduckdb_sys::duckdb_connect(self.0, &mut conn) };
        if r != libduckdb_sys::DuckDBSuccess || conn.is_null() {
            return Err("Failed to open raw DuckDB C API connection".to_string());
        }
        Ok(RawConn::from_ptr(conn))
    }
}

impl Drop for SharedDb {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                libduckdb_sys::duckdb_close(&mut self.0);
            }
        }
    }
}

/// Thread-safe, disconnect-safe interrupt handle for a `RawConn`.
/// Clears the underlying pointer under mutex in `RawConn::drop` before `duckdb_disconnect`,
/// guaranteeing `duckdb_interrupt` is never called on a freed connection.
#[derive(Clone)]
pub struct RawInterruptHandle {
    cell: Arc<std::sync::Mutex<Option<usize>>>,
}

impl RawInterruptHandle {
    pub fn interrupt(&self) {
        if let Ok(guard) = self.cell.lock() {
            if let Some(addr) = *guard {
                let ptr = addr as libduckdb_sys::duckdb_connection;
                if !ptr.is_null() {
                    unsafe { libduckdb_sys::duckdb_interrupt(ptr) };
                }
            }
        }
    }
}

// Shared by pooled DDL, startup, and the raw Flight transaction connection.
const LOCAL_VIEWS: &str = "SELECT database_name, view_name, sql FROM duckdb_views()
    WHERE database_name=current_database() AND schema_name='main'
      AND NOT internal AND NOT temporary";

fn refresh_local_views(conn: &Connection, views: &crate::catalog::ManagedViews) -> Result<(), String> {
    let snapshot = || {
        let mut stmt = conn.prepare(LOCAL_VIEWS)?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        rows.collect::<Result<Vec<_>, duckdb::Error>>()
    };
    views.replace_local(snapshot().map_err(|_| "Cannot read local main views")?)
}

/// RAII wrapper for a raw `libduckdb_sys::duckdb_connection` with safe interrupt coordination.
pub struct RawConn {
    exec_slot: Arc<std::sync::Mutex<pool::ExecSlot>>,
    allowed_directories: Arc<[String]>,
    managed_views: crate::catalog::ManagedViews,
    ptr: libduckdb_sys::duckdb_connection,
    interrupt_cell: Arc<std::sync::Mutex<Option<usize>>>,
}

unsafe impl Send for RawConn {}

impl RawConn {
    fn from_ptr(ptr: libduckdb_sys::duckdb_connection) -> Self {
        Self {
            ptr,
            exec_slot: Default::default(),
            allowed_directories: Default::default(),
            managed_views: Default::default(),
            interrupt_cell: Arc::new(std::sync::Mutex::new(Some(ptr as usize))),
        }
    }

    fn refresh_local_views(&self) -> Result<(), String> {
        let rows = readonly_exec::query_string_rows_raw(self, LOCAL_VIEWS, &[])?;
        let snapshot = rows.into_iter().map(|mut row| match row.as_mut_slice() {
            [Some(db), Some(name), Some(sql)] => Ok((
                std::mem::take(db), std::mem::take(name), std::mem::take(sql),
            )),
            _ => Err("Invalid local main view definition"),
        }).collect::<Result<Vec<_>, _>>()?;
        self.managed_views.replace_local(snapshot)
    }

    pub fn as_ptr(&self) -> libduckdb_sys::duckdb_connection {
        self.ptr
    }

    pub fn interrupt_handle(&self) -> RawInterruptHandle {
        RawInterruptHandle {
            cell: Arc::clone(&self.interrupt_cell),
        }
    }

    /// Execute a simple SQL statement with no result needed (used for `USE`, `BEGIN TRANSACTION READ ONLY`, `ROLLBACK`).
    pub fn exec_ignore(&self, sql: &str) -> Result<(), String> {
        let c_sql = CString::new(sql).map_err(|e| e.to_string())?;
        let mut res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
        let state = unsafe { libduckdb_sys::duckdb_query(self.ptr, c_sql.as_ptr(), &mut res) };
        let err = if state != libduckdb_sys::DuckDBSuccess {
            unsafe {
                let p = libduckdb_sys::duckdb_result_error(&mut res);
                if p.is_null() {
                    Some("duckdb_query failed".to_string())
                } else {
                    Some(std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned())
                }
            }
        } else {
            None
        };
        unsafe {
            libduckdb_sys::duckdb_destroy_result(&mut res);
        }
        if let Some(msg) = err {
            Err(msg)
        } else {
            Ok(())
        }
    }

    /// Execute a SQL statement/batch via `duckdb_query` and return `duckdb_rows_changed`.
    pub fn exec_update_sql(&self, sql: &str) -> Result<i64, String> {
        let c_sql = CString::new(sql).map_err(|e| e.to_string())?;
        let mut res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
        let state = unsafe { libduckdb_sys::duckdb_query(self.ptr, c_sql.as_ptr(), &mut res) };
        let out = if state != libduckdb_sys::DuckDBSuccess {
            let msg = unsafe {
                let p = libduckdb_sys::duckdb_result_error(&mut res);
                if p.is_null() {
                    "duckdb_query failed".to_string()
                } else {
                    std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned()
                }
            };
            Err(msg)
        } else {
            let changed = unsafe { libduckdb_sys::duckdb_rows_changed(&mut res) };
            Ok(changed as i64)
        };
        unsafe {
            libduckdb_sys::duckdb_destroy_result(&mut res);
        }
        out
    }

    /// Execute a scalar query returning a single string value (used for `txid_current()` verification).
    pub fn query_scalar_string(&self, sql: &str) -> Result<String, String> {
        crate::engine::readonly_exec::query_scalar_string_raw(self, sql)
    }
}

impl Drop for RawConn {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.interrupt_cell.lock() {
            *guard = None;
        }
        if !self.ptr.is_null() {
            unsafe {
                libduckdb_sys::duckdb_disconnect(&mut self.ptr);
            }
        }
    }
}

/// Runtime configuration for the DuckDB `Engine` (manual redacted `Debug`, FA-P1-12).
#[derive(Clone)]
pub struct EngineConfig {
    pub database_filename: String,
    pub default_catalog: Option<String>,
    pub timezone: String,
    pub extension_dir: String,
    pub autoinstall: bool,
    pub memory_limit: String,
    pub threads: String,
    pub temp_directory: String,
    pub max_temp_size: String,
    pub s3_secret: S3SecretConfig,
    pub s3_ca_cert_path: String,
    pub allowed_directories: Arc<[String]>,
    pub init_sql: String,
    pub sandbox_enabled: bool,
    pub readonly: bool,
    pub pool_size: usize,
    pub query_timeout: u64,
    pub copy_timeout: u64,
    pub prepare_timeout_secs: u64,
    pub metadata_timeout_secs: u64,
    pub max_exec_memory_bytes: usize,
    pub print_queries: bool,
    pub run_mode: RunMode,
    pub admin_restrict_to_managed_actions: bool,
    pub has_admin_password: bool,
}

impl std::fmt::Debug for EngineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineConfig")
            .field("database_filename", &self.database_filename)
            .field("default_catalog", &self.default_catalog)
            .field("timezone", &self.timezone)
            .field("extension_dir", &self.extension_dir)
            .field("autoinstall", &self.autoinstall)
            .field("memory_limit", &self.memory_limit)
            .field("threads", &self.threads)
            .field("temp_directory", &self.temp_directory)
            .field("max_temp_size", &self.max_temp_size)
            .field("s3_secret", &self.s3_secret)
            .field("init_sql", &if self.init_sql.is_empty() { "" } else { "[REDACTED]" })
            .field("sandbox_enabled", &self.sandbox_enabled)
            .field("readonly", &self.readonly)
            .field("pool_size", &self.pool_size)
            .field("query_timeout", &self.query_timeout)
            .field("copy_timeout", &self.copy_timeout)
            .field("prepare_timeout_secs", &self.prepare_timeout_secs)
            .field("metadata_timeout_secs", &self.metadata_timeout_secs)
            .field("max_exec_memory_bytes", &self.max_exec_memory_bytes)
            .field("print_queries", &self.print_queries)
            .field("run_mode", &self.run_mode)
            .field("has_admin_password", &self.has_admin_password)
            .finish()
    }
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            database_filename: String::new(),
            default_catalog: None,
            timezone: "Asia/Shanghai".to_string(),
            extension_dir: String::new(),
            autoinstall: false,
            memory_limit: String::new(),
            threads: String::new(),
            temp_directory: String::new(),
            max_temp_size: String::new(),
            s3_secret: S3SecretConfig::default(),
            s3_ca_cert_path: String::new(),
            allowed_directories: Arc::from(["s3://".into()]),
            init_sql: String::new(),
            sandbox_enabled: false,
            readonly: false,
            pool_size: 8,
            query_timeout: 0,
            copy_timeout: 660,
            prepare_timeout_secs: 30,
            metadata_timeout_secs: 60,
            max_exec_memory_bytes: 256 * 1024 * 1024,
            print_queries: false,
            run_mode: RunMode::SingleNode,
            has_admin_password: false,
            admin_restrict_to_managed_actions: false,
        }
    }
}

/// Core DuckDB execution engine encapsulating SharedDb, zero-unsafe pool, global memory budget,
/// spool, and configuration.
pub struct Engine {
    pub shared_db: Arc<SharedDb>,
    pub managed_views: crate::catalog::ManagedViews,
    pub pool: DuckDbPool,
    /// Shared concurrency cap matching `pool_size` for `PooledRaw` C API connections (closes R5 4.2).
    pub raw_conn_sem: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    pub(crate) raw_open_hook: std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    pub memory_budget: Arc<MemoryBudget>,
    pub spool: Arc<ResultSpool>,
    pub config: EngineConfig,
    pub ddl_mutex: Arc<tokio::sync::Mutex<()>>,
}

impl Engine {
    pub fn open(config: EngineConfig) -> Result<Self, String> {
        let is_memory = config.database_filename.trim().is_empty()
            || config.database_filename.trim() == ":memory:";

        let shared_db = if is_memory {
            SharedDb::open_in_memory()?
        } else {
            SharedDb::open(&config.database_filename)?
        };

        let conn = shared_db.connect()?;

        // 1. Lock Arrow IPC v1.0 output format for JDBC 16 & ADBC 1.8 wire compatibility
        conn.execute_batch("SET GLOBAL arrow_output_version = '1.0'")
            .map_err(|e| format!("Failed to set arrow_output_version: {e}"))?;
        let _ = conn.execute_batch("SET GLOBAL arrow_lossless_conversion = false");

        // 2. Configure offline extension directory BEFORE loading any extension
        let ext_dir = config.extension_dir.trim();
        if !ext_dir.is_empty() {
            let escaped = escape_sql_literal(ext_dir);
            // DuckDB 2.0.1 uses extension_directories (list); fallback to legacy extension_directory
            if conn
                .execute_batch(&format!(
                    "SET GLOBAL extension_directories = ['{escaped}']"
                ))
                .is_err()
            {
                conn.execute_batch(&format!("SET GLOBAL extension_directory = '{escaped}'"))
                    .map_err(|e| format!("Failed to set extension directory: {e}"))?;
            }
        }
        conn.execute_batch(&format!(
            "SET autoinstall_known_extensions = {}",
            if config.autoinstall { "true" } else { "false" }
        ))
        .map_err(|e| format!("Failed to set autoinstall_known_extensions: {e}"))?;
        let _ = conn.execute_batch("SET autoload_known_extensions = true");

        // 3. Load extensions (core extensions fail-fast when offline extension_dir or sandbox is set)
        let strict_ext = !ext_dir.is_empty() || config.sandbox_enabled;
        for ext in CORE_EXTENSIONS {
            if let Err(e) = conn.execute_batch(&format!("LOAD {ext}")) {
                if strict_ext {
                    return Err(format!("Core extension '{ext}' failed to load: {e}"));
                }
                tracing::warn!(extension = ext, error = %e, "Core extension not loaded (dev/unit mode)");
            }
        }
        for ext in OPTIONAL_EXTENSIONS {
            if let Err(e) = conn.execute_batch(&format!("LOAD {ext}")) {
                tracing::warn!(extension = ext, error = %e, "Optional extension not loaded");
            }
        }

        // 4. Timezone (default Asia/Shanghai matching C++ production container)
        let tz = if config.timezone.trim().is_empty() {
            "Asia/Shanghai"
        } else {
            config.timezone.trim()
        };
        let tz_esc = escape_sql_literal(tz);
        let _ = conn.execute_batch(&format!("SET GLOBAL TimeZone = '{tz_esc}'"));
        let _ = conn.execute_batch(&format!("SET TimeZone = '{tz_esc}'"));

        // 5. Resource limits, allocator background flush & spill directory
        let _ = conn.execute_batch("SET GLOBAL allocator_background_threads = true");
        if !config.memory_limit.trim().is_empty() {
            let ml = escape_sql_literal(config.memory_limit.trim());
            conn.execute_batch(&format!("SET GLOBAL memory_limit = '{ml}'"))
                .map_err(|e| format!("Failed to set memory_limit: {e}"))?;
        }
        if !config.threads.trim().is_empty() {
            let th = config
                .threads
                .trim()
                .parse::<u32>()
                .map_err(|_| format!("Invalid DUCKDB_THREADS '{}'", config.threads))?;
            conn.execute_batch(&format!("SET GLOBAL threads = {th}"))
                .map_err(|e| format!("Failed to set threads: {e}"))?;
        }
        if !config.temp_directory.trim().is_empty() {
            let tmp = config.temp_directory.trim();
            std::fs::create_dir_all(tmp)
                .map_err(|e| format!("Cannot create DuckDB temp_directory: {e}"))?;
            // Existing directories can be read-only even when create_dir_all succeeds.
            let probe = std::path::Path::new(tmp).join(format!(".flight-{}", uuid::Uuid::new_v4()));
            std::fs::File::create_new(&probe)
                .map_err(|e| format!("DuckDB temp_directory is not writable: {e}"))?;
            std::fs::remove_file(&probe)
                .map_err(|e| format!("Cannot clean DuckDB temp_directory probe: {e}"))?;
            let tmp_esc = escape_sql_literal(tmp);
            conn.execute_batch(&format!("SET GLOBAL temp_directory = '{tmp_esc}'"))
                .map_err(|e| format!("Failed to set temp_directory: {e}"))?;
        }
        if !config.max_temp_size.trim().is_empty() {
            let mts = escape_sql_literal(config.max_temp_size.trim());
            conn.execute_batch(&format!(
                "SET GLOBAL max_temp_directory_size = '{mts}'"
            )).map_err(|e| format!("Failed to set max_temp_directory_size: {e}"))?;
        }

        // 6. Attach default in-memory catalog alias (e.g. "doris") for :memory: stateless mode
        if is_memory {
            if let Some(ref cat) = config.default_catalog {
                let cat_ident = quote_ident(cat);
                conn.execute_batch(&format!("ATTACH ':memory:' AS {cat_ident}; USE {cat_ident};"))
                    .map_err(|e| format!("Failed to attach default catalog '{cat}': {e}"))?;
            }
        }

        // Public httpfs settings are available after LOAD. Apply before any INIT_SQL I/O.
        if config.s3_secret.use_ssl {
            conn.execute_batch("SET GLOBAL enable_server_cert_verification = true")
                .map_err(|_| "Failed to enable S3 certificate verification")?;
            if !config.s3_ca_cert_path.is_empty() {
                let ca = escape_sql_literal(&config.s3_ca_cert_path);
                conn.execute_batch(&format!("SET GLOBAL ca_cert_file = '{ca}'"))
                    .map_err(|_| "Failed to set S3_CA_CERT_PATH")?;
            }
        }
        if config.s3_secret.is_configured() {
            conn.execute_batch(&config.s3_secret.to_secret_sql())
                .map_err(|_| "Failed to configure S3 secret (credentials redacted)")?;
            tracing::info!(use_ssl = config.s3_secret.use_ssl, "Configured temporary S3 secret");
        }

        // DuckDB normalizes byte units. Compare its own canonical settings before
        // and after INIT_SQL, only for options explicitly owned by this server.
        let setting = |key: &str| -> Result<String, String> {
            conn.query_row(
                &format!("SELECT current_setting('{key}')::VARCHAR"),
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("Failed to verify DuckDB {key}: {e}"))
        };
        let mut expected = Vec::new();
        for (key, configured) in [
            ("temp_directory", &config.temp_directory),
            ("max_temp_directory_size", &config.max_temp_size),
            ("memory_limit", &config.memory_limit),
            ("threads", &config.threads),
        ] {
            if !configured.trim().is_empty() {
                let value = setting(key)?;
                if value.is_empty() || (key == "temp_directory" && value != configured.trim()) {
                    return Err(format!("DuckDB {key} did not take effect"));
                }
                expected.push((key, value));
            }
        }

        // 8. Run user INIT_SQL via execute_batch (sanitize any credentials/URIs in error diagnostics, FA-P1-12)
        if !config.init_sql.trim().is_empty() {
            conn.execute_batch(&config.init_sql).map_err(|e| {
                format!(
                    "INIT_SQL execution failed: {}",
                    sanitize_error_message(&e.to_string())
                )
            })?;
        }

        for (key, value) in expected {
            if setting(key)? != value {
                return Err(format!("INIT_SQL changed configured DuckDB {key}"));
            }
        }

        if config.s3_secret.use_ssl && (setting("enable_server_cert_verification")? != "true"
            || (!config.s3_ca_cert_path.is_empty() && setting("ca_cert_file")? != config.s3_ca_cert_path))
        {
            return Err("DuckDB S3 TLS configuration did not take effect".into());
        }

        // 2.0.1 has no enable_replacement_scans setting. Enforce the table policy pre-bind.
        if config.sandbox_enabled {
            let dirs = &config.allowed_directories;
            if dirs.is_empty() || dirs.iter().any(|s| !crate::config::valid_resource_path(s, true)) {
                return Err("Invalid SANDBOX_ALLOWED_DIRECTORIES".into());
            }
            let list = dirs.iter().map(|d| format!("'{}'", escape_sql_literal(d)))
                .collect::<Vec<_>>().join(",");
            conn.execute_batch(&format!("SET allowed_directories = [{list}]; SET enable_external_access = false"))
                .map_err(|_| "Failed to set DuckDB sandbox directories")?;
            // DuckDB 2.0.1 itself adds the absolute spill directory when external
            // access is disabled. Never grant that implicit path to the AST policy.
            let mut expected_dirs = dirs.to_vec();
            let spill = setting("temp_directory")?;
            if !spill.is_empty() {
                let path = std::path::absolute(&spill).map_err(|_| "Invalid temp_directory")?;
                let spill = format!("{}/", path.to_string_lossy().trim_end_matches('/'));
                if !crate::config::valid_resource_path(&spill, true) {
                    return Err("Unsafe sandbox temp_directory".into());
                }
                expected_dirs.push(spill);
            }
            expected_dirs.sort();
            expected_dirs.dedup();
            let verify = || -> Result<(), String> {
                let json: String = conn.query_row(
                    "SELECT to_json(current_setting('allowed_directories'))::VARCHAR", [], |r| r.get(0)
                ).map_err(|_| "Failed to read allowed_directories")?;
                let mut actual: Vec<String> = serde_json::from_str(&json).map_err(|_| "Invalid allowed_directories result")?;
                actual.sort();
                if actual != expected_dirs || setting("enable_external_access")? != "false" {
                    return Err("DuckDB sandbox settings mismatch".into());
                }
                Ok(())
            };
            verify()?;
            conn.execute_batch("SET lock_configuration = true")
                .map_err(|_| "Failed to lock DuckDB sandbox")?;
            verify()?;
            if setting("lock_configuration")? != "true" {
                return Err("DuckDB configuration lock failed".into());
            }
            tracing::info!(prefix_count = dirs.len(), "DuckDB kernel sandbox enabled");
        }

        let managed_views = crate::catalog::ManagedViews::default();
        if config.run_mode == RunMode::SingleNode {
            refresh_local_views(&conn, &managed_views)?;
        }
        drop(conn);

        let shared_db = Arc::new(shared_db);
        let pool = create_pool(
            shared_db.clone(),
            config.pool_size,
            config.default_catalog.clone().filter(|_| is_memory),
            if config.sandbox_enabled {
                None
            } else {
                Some(tz.to_string())
            },
        )?;

        // Unified process-wide execution/parameter/spool memory budget (FA-P1-04)
        let budget_bytes = config.max_exec_memory_bytes.max(1024 * 1024);
        let memory_budget = Arc::new(MemoryBudget::new(budget_bytes));
        let spool = Arc::new(ResultSpool::with_budget(
            128,
            budget_bytes,
            120,
            memory_budget.clone(),
        ));

        let raw_conn_cap = config.pool_size.max(1);
        Ok(Self {
            shared_db,
            managed_views,
            pool,
            raw_conn_sem: Arc::new(tokio::sync::Semaphore::new(raw_conn_cap)),
            #[cfg(test)]
            raw_open_hook: std::sync::Mutex::new(None),
            memory_budget,
            spool,
            config,
            ddl_mutex: Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    /// Open a dedicated connection (for explicit transactions or catalog sync) with session defaults applied.
    pub fn open_dedicated_connection(&self) -> Result<Connection, String> {
        let conn = self.shared_db.connect()?;
        self.apply_connection_defaults(&conn);
        Ok(conn)
    }

    /// Open a raw C API connection with default catalog & timezone selected
    /// (used for zero-side-effect schema introspection and single-handle read-only execution).
    pub fn open_raw_connection(&self) -> Result<RawConn, String> {
        let raw = self.borrow_raw()?;
        self.initialize_raw(&raw)?;
        Ok(raw)
    }

    // No SQL may run here. Request paths attach their cancellation guard first.
    fn borrow_raw(&self) -> Result<RawConn, String> {
        let mut raw = self.shared_db.raw_connect()?;
        raw.allowed_directories = self.config.allowed_directories.clone();
        raw.managed_views = self.managed_views.clone();
        Ok(raw)
    }

    fn initialize_raw(&self, raw: &RawConn) -> Result<(), String> {
        let is_memory = self.config.database_filename.trim().is_empty()
            || self.config.database_filename.trim() == ":memory:";
        if is_memory {
            if let Some(ref cat) = self.config.default_catalog {
                raw.exec_ignore(&format!("USE {}", quote_ident(cat)))?;
            }
        }
        if !self.config.sandbox_enabled && !self.config.timezone.trim().is_empty() {
            let tz_esc = escape_sql_literal(self.config.timezone.trim());
            raw.exec_ignore(&format!("SET TimeZone = '{tz_esc}'"))?;
        }
        Ok(())
    }

    fn apply_connection_defaults(&self, conn: &Connection) {
        let is_memory = self.config.database_filename.trim().is_empty()
            || self.config.database_filename.trim() == ":memory:";
        if is_memory {
            if let Some(ref cat) = self.config.default_catalog {
                let _ = conn.execute_batch(&format!("USE {}", quote_ident(cat)));
            }
        }
        if !self.config.sandbox_enabled && !self.config.timezone.trim().is_empty() {
            let tz_esc = escape_sql_literal(self.config.timezone.trim());
            let _ = conn.execute_batch(&format!("SET TimeZone = '{tz_esc}'"));
        }
    }

    /// Run offline startup self-test verifying extensions, Arrow v1.0 lock, JSON/ICU, and sandbox.
    pub fn run_self_test(&self) -> Result<(), String> {
        let conn = self.open_dedicated_connection()?;

        let ver: String = conn
            .query_row("SELECT version()", [], |r| r.get(0))
            .map_err(|e| format!("self-test version query failed: {e}"))?;
        let arrow_ver: String = conn
            .query_row(
                "SELECT current_setting('arrow_output_version')",
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("self-test arrow_output_version failed: {e}"))?;
        if arrow_ver != "1.0" {
            return Err(format!("Expected arrow_output_version='1.0', got '{arrow_ver}'"));
        }

        let json_val: String = conn
            .query_row(
                "SELECT json_extract_string('{\"province\":\"四川\"}', '$.province')",
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("self-test json_extract_string failed: {e}"))?;
        if json_val != "四川" {
            return Err(format!("Unexpected JSON extraction result: '{json_val}'"));
        }

        if self.config.sandbox_enabled {
            if conn
                .execute_batch("SELECT * FROM read_text('/proc/self/environ')")
                .is_ok()
            {
                return Err("Sandbox self-test FAILED: local file read was not blocked".to_string());
            }
            if conn
                .execute_batch("SET arrow_output_version = '1.4'")
                .is_ok()
            {
                return Err("Sandbox self-test FAILED: lock_configuration did not block SET".to_string());
            }
        }

        tracing::info!(
            duckdb_version = %ver,
            arrow_output_version = %arrow_ver,
            sandbox = self.config.sandbox_enabled,
            "Engine self-test PASSED"
        );
        Ok(())
    }
}

/// Safely double-quote a DuckDB identifier (`"` -> `""`).
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[test]
fn configured_spill_must_be_writable_and_survive_init() {
    for config in [
        EngineConfig {
            temp_directory: "/proc/flight-spill-unwritable".into(),
            ..Default::default()
        },
        EngineConfig {
            max_temp_size: "not-a-size".into(),
            ..Default::default()
        },
        EngineConfig {
            max_temp_size: "4GB".into(),
            init_sql: "SET GLOBAL max_temp_directory_size='2GB'".into(),
            ..Default::default()
        },
    ] {
        let err = Engine::open(config)
            .err()
            .expect("bad spill configuration must fail");
        assert!(err.contains("temp_directory"), "{err}");
    }
}
