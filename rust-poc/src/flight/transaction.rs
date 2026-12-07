use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use tonic::Status;

use crate::engine::executor::TxnConn;
use crate::engine::Engine;
use crate::error::FlightSqlError;
use crate::middleware::metrics::ServerMetrics;

const MAX_OPEN_TRANSACTIONS: usize = 10_000;

struct TransactionEntry {
    connection: Arc<tokio::sync::Mutex<TxnConn>>,
    last_used: Instant,
}

/// Manages explicit Flight SQL transactions with idle-time TTL (`last_used`)
/// and non-blocking `BEGIN`/`COMMIT`/`ROLLBACK` via `spawn_blocking`.
pub struct TransactionManager {
    transactions: DashMap<Vec<u8>, TransactionEntry>,
    ttl_secs: u64,
    metrics: ServerMetrics,
}

impl TransactionManager {
    pub fn new(ttl_secs: u64, metrics: ServerMetrics) -> Self {
        Self {
            transactions: DashMap::new(),
            ttl_secs: ttl_secs.max(1),
            metrics,
        }
    }

    pub async fn begin(&self, engine: Arc<Engine>) -> Result<Vec<u8>, Status> {
        if self.transactions.len() >= MAX_OPEN_TRANSACTIONS {
            return Err(Status::from(FlightSqlError::ResourceExhausted(
                "Too many open transactions".to_string(),
            )));
        }

        let txn_id = uuid::Uuid::new_v4().to_string().into_bytes();

        // Execute connection creation + BEGIN TRANSACTION inside spawn_blocking (never block Tokio worker!)
        let txn_conn = tokio::task::spawn_blocking(move || -> Result<TxnConn, String> {
            let conn = engine.open_dedicated_connection()?;
            conn.execute_batch("BEGIN TRANSACTION")
                .map_err(|e| format!("BEGIN TRANSACTION failed: {e}"))?;
            Ok(TxnConn::new(conn))
        })
        .await
        .map_err(|e| Status::internal(format!("Begin transaction join error: {e}")))?
        .map_err(Status::internal)?;

        tracing::info!(txn_id = %hex_encode(&txn_id), "Transaction started");

        self.transactions.insert(
            txn_id.clone(),
            TransactionEntry {
                connection: Arc::new(tokio::sync::Mutex::new(txn_conn)),
                last_used: Instant::now(),
            },
        );
        self.metrics.transactions_active.inc();
        self.metrics.transactions_total.inc();

        Ok(txn_id)
    }

    /// Look up an active transaction and refresh its `last_used` timestamp.
    pub fn get(&self, txn_id: &[u8]) -> Result<Arc<tokio::sync::Mutex<TxnConn>>, Status> {
        let mut entry = self.transactions.get_mut(txn_id).ok_or_else(|| {
            Status::from(FlightSqlError::TransactionNotFound(hex_encode(txn_id)))
        })?;
        entry.last_used = Instant::now();
        Ok(entry.connection.clone())
    }

    pub async fn end(&self, txn_id: &[u8], commit: bool) -> Result<(), Status> {
        let sql = if commit { "COMMIT" } else { "ROLLBACK" };

        let conn_arc = {
            let entry = self.transactions.get(txn_id).ok_or_else(|| {
                Status::from(FlightSqlError::TransactionNotFound(hex_encode(txn_id)))
            })?;
            entry.connection.clone()
        };

        let guard = conn_arc.lock_owned().await;
        tracing::info!(txn_id = %hex_encode(txn_id), action = sql, "Ending transaction");

        let sql_owned = sql.to_string();
        let res = tokio::task::spawn_blocking(move || guard.conn.execute_batch(&sql_owned))
            .await
            .map_err(|e| Status::internal(format!("End transaction join error: {e}")))?;

        if self.transactions.remove(txn_id).is_some() {
            self.metrics.transactions_active.dec();
        }

        res.map_err(|e| Status::internal(format!("{sql} failed: {e}")))
    }

    /// Reclaim idle abandoned transactions whose `last_used` exceeded `ttl_secs`.
    pub fn cleanup_expired(&self) -> usize {
        let now = Instant::now();
        let expired: Vec<Vec<u8>> = self
            .transactions
            .iter()
            .filter(|e| now.duration_since(e.value().last_used).as_secs() >= self.ttl_secs)
            .map(|e| e.key().clone())
            .collect();

        let mut removed = 0usize;
        for tid in expired {
            if let Some((_, entry)) = self.transactions.remove(&tid) {
                removed += 1;
                tracing::warn!(
                    txn_id = %hex_encode(&tid),
                    "TTL cleanup: rolling back abandoned idle transaction"
                );
                self.metrics.transactions_expired_total.inc();
                self.metrics.transactions_active.dec();
                let conn_arc = entry.connection;
                tokio::task::spawn_blocking(move || {
                    if let Ok(guard) = conn_arc.try_lock() {
                        let _ = guard.conn.execute_batch("ROLLBACK");
                    }
                });
            }
        }
        removed
    }
}

pub fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
