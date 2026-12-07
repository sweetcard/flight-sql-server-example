use std::sync::{Arc, Mutex};

use deadpool::managed::{self, Metrics, RecycleError, RecycleResult};
use duckdb::{Connection, InterruptHandle};

use crate::config::escape_sql_literal;
use crate::engine::{quote_ident, SharedDb};

/// Epoch-guarded execution slot to prevent late interrupts from killing a subsequent query
/// after a pooled connection has been recycled.
#[derive(Debug, Default)]
pub struct ExecSlot {
    pub epoch: u64,
    pub in_duckdb: bool,
}

/// Pooled DuckDB connection wrapper with dirty-state tracking and interrupt coordination.
pub struct PooledConn {
    conn: Connection,
    interrupt_handle: Arc<InterruptHandle>,
    exec_slot: Arc<Mutex<ExecSlot>>,
    dirty: bool,
}

impl PooledConn {
    pub fn new(conn: Connection) -> Self {
        let interrupt_handle = conn.interrupt_handle();
        Self {
            conn,
            interrupt_handle,
            exec_slot: Arc::new(Mutex::new(ExecSlot::default())),
            dirty: false,
        }
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn interrupt_handle(&self) -> Arc<InterruptHandle> {
        Arc::clone(&self.interrupt_handle)
    }

    pub fn exec_slot(&self) -> Arc<Mutex<ExecSlot>> {
        Arc::clone(&self.exec_slot)
    }

    /// Mark this connection as having modified session state (SET/USE/CREATE TEMP).
    /// Dirty connections are discarded instead of recycled on return to the pool.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }
}

/// Zero-`unsafe` deadpool Manager for DuckDB connections.
pub struct DuckDbManager {
    shared_db: Arc<SharedDb>,
    default_catalog: Option<String>,
    timezone: Option<String>,
}

impl DuckDbManager {
    pub fn new(
        shared_db: Arc<SharedDb>,
        default_catalog: Option<String>,
        timezone: Option<String>,
    ) -> Self {
        Self {
            shared_db,
            default_catalog,
            timezone,
        }
    }
}

impl managed::Manager for DuckDbManager {
    type Type = PooledConn;
    type Error = String;

    async fn create(&self) -> Result<PooledConn, String> {
        let shared_db = self.shared_db.clone();
        let default_catalog = self.default_catalog.clone();
        let timezone = self.timezone.clone();
        tokio::task::spawn_blocking(move || {
            let conn = shared_db.connect()?;
            if let Some(ref cat) = default_catalog {
                let _ = conn.execute_batch(&format!("USE {}", quote_ident(cat)));
            }
            if let Some(ref tz) = timezone {
                let tz_esc = escape_sql_literal(tz);
                let _ = conn.execute_batch(&format!("SET TimeZone = '{tz_esc}'"));
            }
            Ok(PooledConn::new(conn))
        })
        .await
        .map_err(|e| format!("spawn_blocking join error: {e}"))?
    }

    async fn recycle(
        &self,
        conn: &mut PooledConn,
        _metrics: &Metrics,
    ) -> RecycleResult<String> {
        // Zero unsafe, zero blocking SELECT 1:
        // In-process DuckDB connections do not drop sockets; discard only if session state was mutated.
        if conn.is_dirty() {
            return Err(RecycleError::Message(
                "Discarding pooled connection with mutated session state".into(),
            ));
        }
        Ok(())
    }
}

pub type DuckDbPool = managed::Pool<DuckDbManager>;

pub fn create_pool(
    shared_db: Arc<SharedDb>,
    pool_size: usize,
    default_catalog: Option<String>,
    timezone: Option<String>,
) -> Result<DuckDbPool, String> {
    let manager = DuckDbManager::new(shared_db, default_catalog, timezone);
    managed::Pool::builder(manager)
        .max_size(pool_size)
        .build()
        .map_err(|e| format!("Failed to build connection pool: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_pool_borrow_and_dirty_discard() {
        let db = Arc::new(SharedDb::open_in_memory().unwrap());
        let pool = create_pool(db, 2, None, Some("Asia/Shanghai".into())).unwrap();

        {
            let mut c = pool.get().await.unwrap();
            let val: i32 = c.conn().query_row("SELECT 42", [], |r| r.get(0)).unwrap();
            assert_eq!(val, 42);
            c.mark_dirty();
        }

        // Next borrow should discard the dirty connection and create a clean one
        let c2 = pool.get().await.unwrap();
        assert!(!c2.is_dirty());
    }
}
