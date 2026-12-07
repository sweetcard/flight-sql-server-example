use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_schema::Schema;
use dashmap::DashMap;

struct SpoolEntry {
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    byte_size: usize,
    created_at: Instant,
}

/// Bounded TTL result spool used ONLY for unpreparable read-only queries (e.g. PIVOT/UNPIVOT)
/// or temp-table queries that had to be materialized during schema introspection.
/// Prevents both double-execution and unbounded memory leaks (`results_cache` OOM bug).
pub struct ResultSpool {
    entries: DashMap<Vec<u8>, SpoolEntry>,
    total_bytes: AtomicUsize,
    max_entries: usize,
    max_bytes: usize,
    ttl: Duration,
}

impl ResultSpool {
    pub fn new(max_entries: usize, max_bytes: usize, ttl_secs: u64) -> Self {
        Self {
            entries: DashMap::new(),
            total_bytes: AtomicUsize::new(0),
            max_entries,
            max_bytes,
            ttl: Duration::from_secs(ttl_secs),
        }
    }

    pub fn insert(
        &self,
        key: Vec<u8>,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
    ) -> Result<(), String> {
        self.evict_expired();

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

        // Evict oldest entry if capacity or byte budget would be exceeded
        while self.entries.len() >= self.max_entries
            || self.total_bytes.load(Ordering::Relaxed) + byte_size > self.max_bytes
        {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|e| e.value().created_at)
                .map(|e| e.key().clone());
            match oldest {
                Some(k) => {
                    let _ = self.take(&k);
                }
                None => break,
            }
        }

        if let Some(old) = self.entries.insert(
            key,
            SpoolEntry {
                schema,
                batches,
                byte_size,
                created_at: Instant::now(),
            },
        ) {
            self.total_bytes.fetch_sub(old.byte_size, Ordering::Relaxed);
        }
        self.total_bytes.fetch_add(byte_size, Ordering::Relaxed);
        Ok(())
    }

    pub fn take(&self, key: &[u8]) -> Option<(Arc<Schema>, Vec<RecordBatch>)> {
        self.entries.remove(key).map(|(_, entry)| {
            self.total_bytes
                .fetch_sub(entry.byte_size, Ordering::Relaxed);
            (entry.schema, entry.batches)
        })
    }

    pub fn evict_expired(&self) -> usize {
        let now = Instant::now();
        let expired: Vec<Vec<u8>> = self
            .entries
            .iter()
            .filter(|e| now.duration_since(e.value().created_at) >= self.ttl)
            .map(|e| e.key().clone())
            .collect();
        let mut removed = 0;
        for k in expired {
            if self.take(&k).is_some() {
                removed += 1;
            }
        }
        removed
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes.load(Ordering::Relaxed)
    }

    #[allow(dead_code)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow_schema::{DataType, Field};

    #[test]
    fn test_spool_insert_take_and_eviction() {
        let spool = ResultSpool::new(2, 1024 * 1024, 60);
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();

        spool.insert(b"k1".to_vec(), schema.clone(), vec![batch.clone()]).unwrap();
        spool.insert(b"k2".to_vec(), schema.clone(), vec![batch.clone()]).unwrap();
        assert_eq!(spool.len(), 2);

        // Third insert evicts oldest
        spool.insert(b"k3".to_vec(), schema, vec![batch]).unwrap();
        assert_eq!(spool.len(), 2);

        assert!(spool.take(b"k3").is_some());
        assert_eq!(spool.len(), 1);
    }
}
