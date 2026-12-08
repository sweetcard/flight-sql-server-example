use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_schema::Schema;

struct SpoolEntry {
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    byte_size: usize,
    created_at: Instant,
    /// Authenticated subject that created this spool entry (prevents cross-user spool theft).
    owner_sub: String,
    owner_role: String,
}

struct SpoolInner {
    entries: HashMap<Vec<u8>, SpoolEntry>,
    total_bytes: usize,
}

/// Bounded TTL result spool used ONLY for unpreparable read-only queries (e.g. PIVOT/UNPIVOT)
/// or temp-table queries that had to be materialized during schema introspection.
/// Uses atomic mutex-guarded budget accounting so concurrent inserts can NEVER exceed `max_bytes`.
pub struct ResultSpool {
    inner: Mutex<SpoolInner>,
    total_bytes_atomic: AtomicUsize,
    max_entries: usize,
    max_bytes: usize,
    ttl: Duration,
}

impl ResultSpool {
    pub fn new(max_entries: usize, max_bytes: usize, ttl_secs: u64) -> Self {
        Self {
            inner: Mutex::new(SpoolInner {
                entries: HashMap::new(),
                total_bytes: 0,
            }),
            total_bytes_atomic: AtomicUsize::new(0),
            max_entries: max_entries.max(1),
            max_bytes: max_bytes.max(1),
            ttl: Duration::from_secs(ttl_secs.max(1)),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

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
                    }
                }
                None => break,
            }
        }

        if let Some(old) = g.entries.insert(
            key,
            SpoolEntry {
                schema,
                batches,
                byte_size,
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
        Ok(())
    }

    /// Take a spooled entry ONLY if the caller matches its authenticated subject and role.
    pub fn take_authorized(
        &self,
        key: &[u8],
        sub: &str,
        role: &str,
    ) -> Option<(Arc<Schema>, Vec<RecordBatch>)> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let matches_owner = g
            .entries
            .get(key)
            .map(|e| e.owner_sub == sub && e.owner_role == role)
            .unwrap_or(false);
        if !matches_owner {
            return None;
        }
        let removed = g.entries.remove(key)?;
        g.total_bytes = g.total_bytes.saturating_sub(removed.byte_size);
        self.total_bytes_atomic
            .store(g.total_bytes, Ordering::Relaxed);
        Some((removed.schema, removed.batches))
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
        // Matching owner takes it cleanly
        assert!(spool.take_authorized(b"k1", "root", "admin").is_some());
        assert_eq!(spool.total_bytes(), 0);
    }
}
