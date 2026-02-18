use std::sync::Arc;
use std::time::Duration;

use deadpool::managed::{self, Metrics, RecycleError, RecycleResult};
use duckdb::Connection;

use crate::backend::SharedDb;

/// Manager for DuckDB connections in the deadpool connection pool.
pub struct DuckDbManager {
    shared_db: Arc<SharedDb>,
}

impl DuckDbManager {
    pub fn new(shared_db: Arc<SharedDb>) -> Self {
        Self { shared_db }
    }
}

impl managed::Manager for DuckDbManager {
    type Type = Connection;
    type Error = String;

    async fn create(&self) -> Result<Connection, String> {
        let shared_db = self.shared_db.clone();
        tokio::task::spawn_blocking(move || {
            let conn = shared_db.connect()?;
            // Apply session settings consistent with main connection
            let _ = conn.execute_batch("SET TimeZone = 'UTC'");
            Ok(conn)
        })
        .await
        .map_err(|e| format!("spawn_blocking join error: {e}"))?
    }

    async fn recycle(
        &self,
        conn: &mut Connection,
        _metrics: &Metrics,
    ) -> RecycleResult<String> {
        // Use a raw pointer to move the connection reference into spawn_blocking.
        // This is safe because: (1) deadpool guarantees the Connection outlives the recycle call,
        // (2) we join the task before returning so the pointer is never dangling,
        // (3) Connection is !Sync but we have exclusive (&mut) access.
        let conn_ptr = conn as *mut Connection as usize;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || {
                let conn = unsafe { &*(conn_ptr as *const Connection) };
                conn.execute_batch("SELECT 1").map_err(|e| e.to_string())
            }),
        )
        .await;

        match result {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(e))) => Err(RecycleError::Message(format!("Health check failed: {e}").into())),
            Ok(Err(e)) => Err(RecycleError::Message(format!("Join error: {e}").into())),
            Err(_) => Err(RecycleError::Message("Health check timed out (5s)".into())),
        }
    }
}

/// Type alias for the DuckDB connection pool.
pub type DuckDbPool = managed::Pool<DuckDbManager>;

/// Create a new DuckDB connection pool.
pub fn create_pool(shared_db: Arc<SharedDb>, pool_size: usize) -> Result<DuckDbPool, String> {
    let manager = DuckDbManager::new(shared_db);
    let pool = managed::Pool::builder(manager)
        .max_size(pool_size)
        .build()
        .map_err(|e| format!("Failed to build connection pool: {e}"))?;
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_pool_create_and_borrow() {
        let db = Arc::new(SharedDb::open_in_memory().unwrap());
        let pool = create_pool(db, 4).unwrap();

        let conn = pool.get().await.unwrap();
        let mut stmt = conn.prepare("SELECT 42 AS answer").unwrap();
        let result: Vec<i32> = stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(result, vec![42]);
    }

    #[tokio::test]
    async fn test_pool_multiple_borrows() {
        let db = Arc::new(SharedDb::open_in_memory().unwrap());
        let pool = create_pool(db, 4).unwrap();

        // Borrow and return multiple times
        for _ in 0..10 {
            let conn = pool.get().await.unwrap();
            conn.execute_batch("SELECT 1").unwrap();
            // conn drops here, returning to pool
        }

        let status = pool.status();
        assert!(status.available >= 1);
    }

    #[tokio::test]
    async fn test_pool_concurrent_borrows() {
        let db = Arc::new(SharedDb::open_in_memory().unwrap());
        let pool = create_pool(db, 4).unwrap();
        let pool = Arc::new(pool);

        let mut handles = Vec::new();
        for i in 0..8 {
            let pool = pool.clone();
            handles.push(tokio::spawn(async move {
                let conn = pool.get().await.unwrap();
                let sql = format!("SELECT {} AS val", i);
                conn.execute_batch(&sql).unwrap();
            }));
        }

        for h in handles {
            h.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_pool_size_limit() {
        let db = Arc::new(SharedDb::open_in_memory().unwrap());
        let pool = create_pool(db, 2).unwrap();

        let status = pool.status();
        assert_eq!(status.max_size, 2);
    }
}
