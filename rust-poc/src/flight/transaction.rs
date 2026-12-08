use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use dashmap::DashMap;
use tonic::Status;

use crate::engine::executor::TxnConn;
use crate::engine::Engine;
use crate::error::FlightSqlError;
use crate::middleware::metrics::ServerMetrics;

const MAX_OPEN_TRANSACTIONS: usize = 10_000;

/// Active lease on an explicit transaction.
/// Keeps `in_flight > 0` while a query/update/stream is executing so TTL cleanup NEVER evicts
/// an in-flight transaction, carries a `closed` flag checked AFTER acquiring the connection mutex
/// (preventing a lease queued on QueryGate from executing after `EndTransaction`, P1-10),
/// and refreshes `last_used` when execution finishes.
pub struct TxnLease {
    conn: Arc<tokio::sync::Mutex<TxnConn>>,
    in_flight: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
    last_used: Arc<Mutex<Instant>>,
}

impl TxnLease {
    pub fn conn(&self) -> &Arc<tokio::sync::Mutex<TxnConn>> {
        &self.conn
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl Clone for TxnLease {
    fn clone(&self) -> Self {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        Self {
            conn: self.conn.clone(),
            in_flight: self.in_flight.clone(),
            closed: self.closed.clone(),
            last_used: self.last_used.clone(),
        }
    }
}

impl Drop for TxnLease {
    fn drop(&mut self) {
        if let Ok(mut g) = self.last_used.lock() {
            *g = Instant::now();
        }
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

struct TransactionEntry {
    connection: Arc<tokio::sync::Mutex<TxnConn>>,
    owner_sub: String,
    owner_role: String,
    in_flight: Arc<AtomicUsize>,
    closing: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    last_used: Arc<Mutex<Instant>>,
}

/// Manages explicit Flight SQL transactions with owner binding (P0-02),
/// in-flight protection + terminal `closed` barrier + cancel-safe `end()` (P1-10),
/// and non-blocking `BEGIN`/`COMMIT`/`ROLLBACK` via `spawn_blocking`.
pub struct TransactionManager {
    transactions: Arc<DashMap<Vec<u8>, TransactionEntry>>,
    ttl_secs: u64,
    metrics: ServerMetrics,
}

impl TransactionManager {
    pub fn new(ttl_secs: u64, metrics: ServerMetrics) -> Self {
        Self {
            transactions: Arc::new(DashMap::new()),
            ttl_secs: ttl_secs.max(1),
            metrics,
        }
    }

    pub async fn begin(
        &self,
        engine: Arc<Engine>,
        owner_sub: &str,
        owner_role: &str,
    ) -> Result<Vec<u8>, Status> {
        if self.transactions.len() >= MAX_OPEN_TRANSACTIONS {
            return Err(Status::from(FlightSqlError::ResourceExhausted(
                "Too many open transactions".to_string(),
            )));
        }

        let txn_id = uuid::Uuid::new_v4().to_string().into_bytes();
        let readonly_txn = engine.config.readonly
            || (engine.config.has_admin_password && owner_role != "admin");

        let txn_conn = tokio::task::spawn_blocking(move || -> Result<TxnConn, String> {
            if readonly_txn {
                // P0-01: Kernel-enforced READ ONLY transaction backed by RawConn for single-handle
                // zero-TOCTOU prepare + verify + streaming execution!
                let raw = engine.open_raw_connection()?;
                raw.exec_ignore("BEGIN TRANSACTION READ ONLY")
                    .map_err(|e| format!("BEGIN TRANSACTION READ ONLY failed: {e}"))?;
                Ok(TxnConn::new_readonly(raw))
            } else {
                let conn = engine.open_dedicated_connection()?;
                conn.execute_batch("BEGIN TRANSACTION")
                    .map_err(|e| format!("BEGIN TRANSACTION failed: {e}"))?;
                Ok(TxnConn::new(conn))
            }
        })
        .await
        .map_err(|e| Status::internal(format!("Begin transaction join error: {e}")))?
        .map_err(Status::internal)?;

        tracing::info!(
            txn_id = %hex_encode(&txn_id),
            sub = owner_sub,
            role = owner_role,
            "Transaction started"
        );

        self.transactions.insert(
            txn_id.clone(),
            TransactionEntry {
                connection: Arc::new(tokio::sync::Mutex::new(txn_conn)),
                owner_sub: owner_sub.to_string(),
                owner_role: owner_role.to_string(),
                in_flight: Arc::new(AtomicUsize::new(0)),
                closing: Arc::new(AtomicBool::new(false)),
                closed: Arc::new(AtomicBool::new(false)),
                last_used: Arc::new(Mutex::new(Instant::now())),
            },
        );
        self.metrics.transactions_active.inc();
        self.metrics.transactions_total.inc();

        Ok(txn_id)
    }

    /// Look up an active transaction, verify owner `(sub, role)`, check not closing/closed,
    /// increment `in_flight`, and return an RAII `TxnLease`.
    pub fn get(
        &self,
        txn_id: &[u8],
        req_sub: &str,
        req_role: &str,
    ) -> Result<TxnLease, Status> {
        let entry = self.transactions.get(txn_id).ok_or_else(|| {
            Status::from(FlightSqlError::TransactionNotFound(hex_encode(txn_id)))
        })?;

        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Transaction does not belong to current authenticated caller",
            ));
        }
        if entry.closing.load(Ordering::Acquire) || entry.closed.load(Ordering::Acquire) {
            return Err(Status::failed_precondition(
                "Transaction is closing or expired",
            ));
        }

        // Increment in_flight BEFORE re-checking closing/closed to close the check-then-act window
        entry.in_flight.fetch_add(1, Ordering::AcqRel);
        if entry.closing.load(Ordering::Acquire) || entry.closed.load(Ordering::Acquire) {
            entry.in_flight.fetch_sub(1, Ordering::AcqRel);
            return Err(Status::failed_precondition(
                "Transaction is closing or expired",
            ));
        }

        if let Ok(mut g) = entry.last_used.lock() {
            *g = Instant::now();
        }

        Ok(TxnLease {
            conn: entry.connection.clone(),
            in_flight: entry.in_flight.clone(),
            closed: entry.closed.clone(),
            last_used: entry.last_used.clone(),
        })
    }

    /// Cancel-safe transaction end (P1-10):
    /// Marks `closing = true`, spawns a detached completion task that acquires the connection lock,
    /// sets `closed = true` (preventing any already-queued lease from executing outside the txn!),
    /// executes `COMMIT`/`ROLLBACK`, and removes the entry even if the caller's gRPC request cancels.
    pub async fn end(
        &self,
        txn_id: &[u8],
        commit: bool,
        req_sub: &str,
        req_role: &str,
    ) -> Result<(), Status> {
        let sql = if commit { "COMMIT" } else { "ROLLBACK" };

        let (conn_arc, closed_flag) = {
            let entry = self.transactions.get(txn_id).ok_or_else(|| {
                Status::from(FlightSqlError::TransactionNotFound(hex_encode(txn_id)))
            })?;
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Transaction does not belong to current authenticated caller",
                ));
            }
            if entry.closing.swap(true, Ordering::AcqRel) {
                return Err(Status::failed_precondition(
                    "Transaction is already ending",
                ));
            }
            (entry.connection.clone(), entry.closed.clone())
        };

        let txns_map = self.transactions.clone();
        let metrics = self.metrics.clone();
        let tid_owned = txn_id.to_vec();
        let sql_owned = sql.to_string();

        // Spawn detached so client cancellation mid-wait can NEVER leak an entry stuck in `closing=true`!
        let handle = tokio::spawn(async move {
            let guard = conn_arc.lock_owned().await;
            // Mark terminal `closed = true` while holding the connection mutex so any lease
            // previously queued on QueryGate immediately sees `is_closed() == true` after acquiring lock.
            closed_flag.store(true, Ordering::Release);
            tracing::info!(txn_id = %hex_encode(&tid_owned), action = %sql_owned, "Ending transaction");

            let sql_exec = sql_owned.clone();
            let join_res =
                tokio::task::spawn_blocking(move || guard.exec_control_sql(&sql_exec)).await;

            // P1-10: ALWAYS reclaim map entry & active gauge even if blocking task join failed!
            if txns_map.remove(&tid_owned).is_some() {
                metrics.transactions_active.dec();
            }

            let res = join_res
                .map_err(|e| Status::internal(format!("End transaction join error: {e}")))?;

            res.map_err(|e| Status::internal(format!("{sql_owned} failed: {e}")))
        });

        handle
            .await
            .map_err(|e| Status::internal(format!("End transaction task panicked: {e}")))?
    }

    /// Reclaim idle abandoned transactions whose `last_used` exceeded `ttl_secs` AND have `in_flight == 0`.
    /// Atomically re-checks BOTH `in_flight == 0` AND `last_used` AFTER setting `closing = true` (P1-10).
    pub fn cleanup_expired(&self) -> usize {
        let now = Instant::now();
        let candidates: Vec<Vec<u8>> = self
            .transactions
            .iter()
            .filter(|e| {
                let v = e.value();
                if v.closing.load(Ordering::Acquire) || v.in_flight.load(Ordering::Acquire) > 0 {
                    return false;
                }
                let idle_secs = v
                    .last_used
                    .lock()
                    .map(|t| now.duration_since(*t).as_secs())
                    .unwrap_or(0);
                idle_secs >= self.ttl_secs
            })
            .map(|e| e.key().clone())
            .collect();

        let mut removed = 0usize;
        for tid in candidates {
            let check_now = Instant::now();
            let should_remove = if let Some(entry) = self.transactions.get(&tid) {
                if entry.closing.swap(true, Ordering::AcqRel) {
                    false
                } else {
                    let in_flight = entry.in_flight.load(Ordering::Acquire);
                    let idle_secs = entry
                        .last_used
                        .lock()
                        .map(|t| check_now.duration_since(*t).as_secs())
                        .unwrap_or(0);
                    if in_flight > 0 || idle_secs < self.ttl_secs {
                        // Refreshed or leased concurrently before closing took effect; restore!
                        entry.closing.store(false, Ordering::Release);
                        false
                    } else {
                        entry.closed.store(true, Ordering::Release);
                        true
                    }
                }
            } else {
                false
            };

            if should_remove {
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
                            let _ = guard.exec_control_sql("ROLLBACK");
                        }
                    });
                }
            }
        }
        removed
    }
}

pub fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EngineConfig;
    use crate::middleware::metrics::MetricsState;

    #[tokio::test]
    async fn test_txn_owner_binding_and_in_flight_ttl_protection() {
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let metrics = MetricsState::new().metrics;
        let mgr = TransactionManager::new(1, metrics);

        let tid = mgr.begin(engine, "alice", "user").await.unwrap();

        // Cross-user hijack rejected (P0-02)
        assert!(mgr.get(&tid, "bob", "user").is_err());
        assert!(mgr.get(&tid, "alice", "admin").is_err());
        assert!(mgr.end(&tid, true, "bob", "user").await.is_err());

        // Hold an in-flight lease past TTL; cleanup_expired MUST NOT evict it (P1-10)
        let queued_lease = {
            let lease = mgr.get(&tid, "alice", "user").unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            assert_eq!(mgr.cleanup_expired(), 0);
            lease
        };
        assert!(!queued_lease.is_closed());

        // End transaction while `queued_lease` was held -> `queued_lease.is_closed()` becomes true (P1-10)
        mgr.end(&tid, true, "alice", "user").await.unwrap();
        assert!(queued_lease.is_closed());
    }
}
