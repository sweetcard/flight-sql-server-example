use std::collections::HashMap;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_schema::Schema;

/// Process-wide lock-free memory budget shared across inbound parameter decoding, stored bound
/// parameters, unpreparable result spooling, and in-flight output channels (closes FA-P1-04).
pub struct MemoryBudget {
    used: AtomicUsize,
    max_bytes: usize,
    #[cfg(test)]
    peak_used_bytes: AtomicUsize,
    #[cfg(test)]
    arrow_schema_export_calls: AtomicU64,
    #[cfg(test)]
    arrow_chunk_export_calls: AtomicU64,
    #[cfg(test)]
    enum_dict_length_reads: AtomicU64,
    #[cfg(test)]
    enum_dict_copied_bytes: AtomicU64,
    #[cfg(test)]
    param_lt_acquired: AtomicU64,
    #[cfg(test)]
    param_lt_destroyed: AtomicU64,
    #[cfg(test)]
    schema_col_name_copy_calls: AtomicU64,
    #[cfg(test)]
    schema_col_name_copied_bytes: AtomicU64,
}

impl MemoryBudget {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            max_bytes: max_bytes.max(1024),
            #[cfg(test)]
            peak_used_bytes: AtomicUsize::new(0),
            #[cfg(test)]
            arrow_schema_export_calls: AtomicU64::new(0),
            #[cfg(test)]
            arrow_chunk_export_calls: AtomicU64::new(0),
            #[cfg(test)]
            enum_dict_length_reads: AtomicU64::new(0),
            #[cfg(test)]
            enum_dict_copied_bytes: AtomicU64::new(0),
            #[cfg(test)]
            param_lt_acquired: AtomicU64::new(0),
            #[cfg(test)]
            param_lt_destroyed: AtomicU64::new(0),
            #[cfg(test)]
            schema_col_name_copy_calls: AtomicU64::new(0),
            #[cfg(test)]
            schema_col_name_copied_bytes: AtomicU64::new(0),
        }
    }

    #[allow(dead_code)]
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[cfg(test)]
    pub fn used_bytes(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn peak_used_bytes(&self) -> usize {
        self.peak_used_bytes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn record_arrow_schema_export(&self) {
        self.arrow_schema_export_calls.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub fn arrow_schema_export_calls(&self) -> u64 {
        self.arrow_schema_export_calls.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn record_arrow_chunk_export(&self) {
        self.arrow_chunk_export_calls.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub fn arrow_chunk_export_calls(&self) -> u64 {
        self.arrow_chunk_export_calls.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn record_enum_dict_length_read(&self, copied_bytes: u64) {
        self.enum_dict_length_reads.fetch_add(1, Ordering::AcqRel);
        if copied_bytes > 0 {
            self.enum_dict_copied_bytes
                .fetch_add(copied_bytes, Ordering::AcqRel);
        }
    }

    #[cfg(test)]
    pub fn enum_dict_length_reads(&self) -> u64 {
        self.enum_dict_length_reads.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn enum_dict_copied_bytes(&self) -> u64 {
        self.enum_dict_copied_bytes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn record_param_lt_acquired(&self) {
        self.param_lt_acquired.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub fn record_param_lt_destroyed(&self) {
        self.param_lt_destroyed.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub fn param_lt_acquired(&self) -> u64 {
        self.param_lt_acquired.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn param_lt_destroyed(&self) -> u64 {
        self.param_lt_destroyed.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn record_schema_col_name_copy(&self, copied_bytes: u64) {
        self.schema_col_name_copy_calls
            .fetch_add(1, Ordering::AcqRel);
        if copied_bytes > 0 {
            self.schema_col_name_copied_bytes
                .fetch_add(copied_bytes, Ordering::AcqRel);
        }
    }

    #[cfg(test)]
    pub fn schema_col_name_copy_calls(&self) -> u64 {
        self.schema_col_name_copy_calls.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn schema_col_name_copied_bytes(&self) -> u64 {
        self.schema_col_name_copied_bytes.load(Ordering::Acquire)
    }

    pub fn try_reserve(self: &Arc<Self>, bytes: usize) -> Result<MemoryReservation, String> {
        if bytes == 0 {
            return Ok(MemoryReservation {
                budget: Arc::clone(self),
                bytes: 0,
                shared_guards: Vec::new(),
            });
        }
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                return Err(format!(
                    "Execution memory budget overflow ({bytes} bytes requested)"
                ));
            };
            if next > self.max_bytes {
                return Err(format!(
                    "Global execution memory budget exceeded (used={cur}, requested={bytes}, limit={})",
                    self.max_bytes
                ));
            }
            match self
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    #[cfg(test)]
                    self.peak_used_bytes.fetch_max(next, Ordering::AcqRel);
                    return Ok(MemoryReservation {
                        budget: Arc::clone(self),
                        bytes,
                        shared_guards: Vec::new(),
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

/// RAII memory reservation guard — automatically releases reserved bytes on drop, error, or cancel.
/// May also hold deduplicated `Arc<MemoryReservation>` handles for immutable shared objects (such
/// as a streaming query's single shared `Arc<Schema>`) so the shared allocation remains accounted
/// until its VERY LAST holder (header, queued batches, or spool) drops without double-charging!
pub struct MemoryReservation {
    budget: Arc<MemoryBudget>,
    bytes: usize,
    shared_guards: Vec<Arc<MemoryReservation>>,
}

impl MemoryReservation {
    pub fn empty(budget: Arc<MemoryBudget>) -> Self {
        Self {
            budget,
            bytes: 0,
            shared_guards: Vec::new(),
        }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Total bytes accounted by this reservation plus any distinct attached shared guards.
    pub fn total_bytes(&self) -> usize {
        let shared: usize = self.shared_guards.iter().map(|g| g.total_bytes()).sum();
        self.bytes.saturating_add(shared)
    }

    /// Attach a shared `Arc<MemoryReservation>` (deduplicated by `Arc::ptr_eq`, zero double-charge).
    pub fn attach_shared(&mut self, shared: Arc<MemoryReservation>) {
        if shared.bytes == 0 && shared.shared_guards.is_empty() {
            return;
        }
        if !self
            .shared_guards
            .iter()
            .any(|existing| Arc::ptr_eq(existing, &shared))
        {
            self.shared_guards.push(shared);
        }
    }

    pub fn reserve_more(&mut self, add: usize) -> Result<(), String> {
        if add == 0 {
            return Ok(());
        }
        let extra = self.budget.try_reserve(add)?;
        // R2-P2-03: Use absorb() (sets extra.bytes = 0 and drops normally) instead of
        // mem::forget so extra's Arc<MemoryBudget> strong count is never leaked!
        self.absorb(extra);
        Ok(())
    }

    pub fn absorb(&mut self, mut other: MemoryReservation) {
        if Arc::ptr_eq(&self.budget, &other.budget) {
            self.bytes = self.bytes.saturating_add(other.bytes);
            other.bytes = 0;
            for g in other.shared_guards.drain(..) {
                self.attach_shared(g);
            }
        }
    }

    /// Atomically shrink this reservation down to `target_bytes`, releasing the difference
    /// immediately back to the shared `MemoryBudget` with zero double-charge window (FA-P1-04).
    pub fn shrink_to(&mut self, target_bytes: usize) {
        if target_bytes < self.bytes {
            let release = self.bytes - target_bytes;
            self.budget.used.fetch_sub(release, Ordering::AcqRel);
            self.bytes = target_bytes;
        }
    }
}

/// Shared immutable Arrow batch bundle coupled tightly to its `MemoryReservation` (FA-P1-04).
/// Passing `Arc<ReservedBatches>` to execution workers guarantees that rebinding, closing a
/// prepared statement, or TTL eviction can NEVER release the memory reservation while any
/// in-flight worker is still using the underlying `RecordBatch` buffers.
pub struct ReservedBatches {
    batches: Vec<RecordBatch>,
    _reservation: MemoryReservation,
}

impl ReservedBatches {
    pub fn new(batches: Vec<RecordBatch>, reservation: MemoryReservation) -> Self {
        Self {
            batches,
            _reservation: reservation,
        }
    }

    pub fn empty(budget: Arc<MemoryBudget>) -> Self {
        Self {
            batches: Vec::new(),
            _reservation: MemoryReservation::empty(budget),
        }
    }

    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    #[allow(dead_code)]
    pub fn reserved_bytes(&self) -> usize {
        self._reservation.bytes()
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
            self.bytes = 0;
        }
    }
}

struct SpoolEntry {
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    byte_size: usize,
    reservation: MemoryReservation,
    created_at: Instant,
    /// Authenticated subject that created this spool entry (prevents cross-user spool theft).
    owner_sub: String,
    owner_role: String,
}

struct SpoolInner {
    entries: HashMap<Vec<u8>, SpoolEntry>,
    total_bytes: usize,
}

/// Bounded TTL result spool used ONLY for unpreparable read-only queries (e.g. PIVOT/UNPIVOT).
/// Shares the process-wide `MemoryBudget` so spooled batches stay counted even AFTER `take_authorized`
/// until the gRPC response stream finishes or drops (FA-P1-04), and rejects expired reads atomically (FA-P2-10).
pub struct ResultSpool {
    inner: Mutex<SpoolInner>,
    total_bytes_atomic: AtomicUsize,
    #[cfg_attr(not(test), allow(dead_code))]
    memory_budget: Arc<MemoryBudget>,
    max_entries: usize,
    max_bytes: usize,
    ttl: Duration,
}

impl ResultSpool {
    #[cfg(test)]
    pub fn new(max_entries: usize, max_bytes: usize, ttl_secs: u64) -> Self {
        let budget = Arc::new(MemoryBudget::new(max_bytes));
        Self::with_budget(max_entries, max_bytes, ttl_secs, budget)
    }

    pub fn with_budget(
        max_entries: usize,
        max_bytes: usize,
        ttl_secs: u64,
        memory_budget: Arc<MemoryBudget>,
    ) -> Self {
        Self {
            inner: Mutex::new(SpoolInner {
                entries: HashMap::new(),
                total_bytes: 0,
            }),
            total_bytes_atomic: AtomicUsize::new(0),
            memory_budget,
            max_entries: max_entries.max(1),
            max_bytes: max_bytes.max(1),
            ttl: Duration::from_secs(ttl_secs.max(1)),
        }
    }

    #[allow(dead_code)]
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[cfg(test)]
    pub fn insert(
        &self,
        key: Vec<u8>,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        owner_sub: String,
        owner_role: String,
    ) -> Result<(), String> {
        let byte_size: usize = batches
            .iter()
            .map(|b| b.get_array_memory_size())
            .sum::<usize>()
            .max(1);

        if byte_size > self.max_bytes {
            return Err(format!(
                "Unpreparable query result ({} bytes) exceeds spool budget ({} bytes)",
                byte_size, self.max_bytes
            ));
        }

        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::evict_expired_locked(&mut g, self.ttl);

        // Evict oldest entry atomically while capacity or byte budget would be exceeded
        while g.entries.len() >= self.max_entries || g.total_bytes + byte_size > self.max_bytes {
            let oldest_key = g
                .entries
                .iter()
                .min_by_key(|(_, e)| e.created_at)
                .map(|(k, _)| k.clone());
            match oldest_key {
                Some(k) => {
                    if let Some(removed) = g.entries.remove(&k) {
                        g.total_bytes = g.total_bytes.saturating_sub(removed.byte_size);
                        drop(removed);
                    }
                }
                None => break,
            }
        }

        // Reserve against the global process MemoryBudget (FA-P1-04) AFTER freeing expired/evicted entries
        let reservation = self.memory_budget.try_reserve(byte_size)?;
        self.insert_with_reservation_locked(&mut g, key, schema, batches, byte_size, reservation, owner_sub, owner_role);
        Ok(())
    }

    /// Insert batches whose memory is ALREADY reserved in `MemoryReservation` (avoids transient
    /// double-accounting between `execute_collect_batches` and `ResultSpool`, FA-P1-04).
    pub fn insert_reserved(
        &self,
        key: Vec<u8>,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        reservation: MemoryReservation,
        owner_sub: String,
        owner_role: String,
    ) -> Result<(), String> {
        let byte_size = reservation.total_bytes().max(1);
        if byte_size > self.max_bytes {
            return Err(format!(
                "Unpreparable query result ({} bytes) exceeds spool budget ({} bytes)",
                byte_size, self.max_bytes
            ));
        }

        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::evict_expired_locked(&mut g, self.ttl);
        while g.entries.len() >= self.max_entries || g.total_bytes + byte_size > self.max_bytes {
            let oldest_key = g
                .entries
                .iter()
                .min_by_key(|(_, e)| e.created_at)
                .map(|(k, _)| k.clone());
            match oldest_key {
                Some(k) => {
                    if let Some(removed) = g.entries.remove(&k) {
                        g.total_bytes = g.total_bytes.saturating_sub(removed.byte_size);
                        drop(removed);
                    }
                }
                None => break,
            }
        }

        self.insert_with_reservation_locked(&mut g, key, schema, batches, byte_size, reservation, owner_sub, owner_role);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_with_reservation_locked(
        &self,
        g: &mut SpoolInner,
        key: Vec<u8>,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        byte_size: usize,
        reservation: MemoryReservation,
        owner_sub: String,
        owner_role: String,
    ) {
        if let Some(old) = g.entries.insert(
            key,
            SpoolEntry {
                schema,
                batches,
                byte_size,
                reservation,
                created_at: Instant::now(),
                owner_sub,
                owner_role,
            },
        ) {
            g.total_bytes = g.total_bytes.saturating_sub(old.byte_size);
        }
        g.total_bytes += byte_size;
        self.total_bytes_atomic
            .store(g.total_bytes, Ordering::Relaxed);
    }

    /// Take a non-expired spooled entry ONLY if the caller matches its authenticated subject and role.
    /// Returns the `MemoryReservation` along with the batches so memory stays budgeted while streaming!
    pub fn take_authorized(
        &self,
        key: &[u8],
        sub: &str,
        role: &str,
    ) -> Option<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation)> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let state = g.entries.get(key).map(|e| {
            let expired = now.duration_since(e.created_at) >= self.ttl;
            let owner_ok = e.owner_sub == sub && e.owner_role == role;
            (expired, owner_ok)
        });
        match state {
            Some((true, _)) => {
                // FA-P2-10: Evict expired entry atomically and never serve stale spooled data!
                if let Some(expired_entry) = g.entries.remove(key) {
                    g.total_bytes = g.total_bytes.saturating_sub(expired_entry.byte_size);
                    self.total_bytes_atomic
                        .store(g.total_bytes, Ordering::Relaxed);
                }
                None
            }
            Some((false, true)) => {
                let removed = g.entries.remove(key)?;
                g.total_bytes = g.total_bytes.saturating_sub(removed.byte_size);
                self.total_bytes_atomic
                    .store(g.total_bytes, Ordering::Relaxed);
                Some((removed.schema, removed.batches, removed.reservation))
            }
            _ => None,
        }
    }

    /// Remove a spooled entry on close (caller must own it).
    pub fn remove_authorized(&self, key: &[u8], sub: &str, role: &str) -> bool {
        self.take_authorized(key, sub, role).is_some()
    }

    pub fn evict_expired(&self) -> usize {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let removed = Self::evict_expired_locked(&mut g, self.ttl);
        self.total_bytes_atomic
            .store(g.total_bytes, Ordering::Relaxed);
        removed
    }

    fn evict_expired_locked(g: &mut SpoolInner, ttl: Duration) -> usize {
        let now = Instant::now();
        let expired: Vec<Vec<u8>> = g
            .entries
            .iter()
            .filter(|(_, e)| now.duration_since(e.created_at) >= ttl)
            .map(|(k, _)| k.clone())
            .collect();
        let mut removed = 0usize;
        for k in expired {
            if let Some(entry) = g.entries.remove(&k) {
                g.total_bytes = g.total_bytes.saturating_sub(entry.byte_size);
                removed += 1;
            }
        }
        removed
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes_atomic.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow_schema::{DataType, Field};

    fn dummy_batch(n: usize) -> (Arc<Schema>, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let arr = Int32Array::from(vec![1i32; n]);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)]).unwrap();
        (schema, batch)
    }

    #[test]
    fn test_spool_enforces_owner_and_budget() {
        let spool = ResultSpool::new(2, 1024 * 1024, 60);
        let (schema, b) = dummy_batch(10);
        spool
            .insert(b"k1".to_vec(), schema.clone(), vec![b.clone()], "root".into(), "admin".into())
            .unwrap();
        assert!(spool.total_bytes() > 0);
        // Different role cannot steal spooled result
        assert!(spool.take_authorized(b"k1", "root", "user").is_none());
        // Matching owner takes it cleanly and holds reservation until dropped
        let taken = spool.take_authorized(b"k1", "root", "admin").unwrap();
        assert_eq!(spool.total_bytes(), 0);
        assert!(taken.2.bytes() > 0);
        drop(taken);
        assert_eq!(spool.memory_budget.used_bytes(), 0);
    }

    #[test]
    fn test_r2_p2_03_reserve_more_does_not_leak_arc_strong_count() {
        let budget = Arc::new(MemoryBudget::new(1024 * 1024));
        assert_eq!(Arc::strong_count(&budget), 1);
        {
            let mut res = budget.try_reserve(1024).unwrap();
            assert_eq!(Arc::strong_count(&budget), 2);
            for _ in 0..10 {
                res.reserve_more(512).unwrap();
                assert_eq!(
                    Arc::strong_count(&budget),
                    2,
                    "R2-P2-03: reserve_more must not leak extra Arc strong references!"
                );
            }
            assert_eq!(res.bytes(), 1024 + 10 * 512);
            assert_eq!(budget.used_bytes(), 1024 + 10 * 512);
        }
        assert_eq!(Arc::strong_count(&budget), 1);
        assert_eq!(budget.used_bytes(), 0);
    }
}
