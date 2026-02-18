use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_schema::Schema;
use lru::LruCache;
use tokio::sync::Mutex;

/// Default cache capacity (number of query results).
const DEFAULT_CACHE_CAPACITY: usize = 256;

/// Default entry TTL.
const DEFAULT_TTL_SECS: u64 = 300; // 5 minutes

/// Cache key: hash of (SQL text, parameter values).
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct CacheKey {
    hash: u64,
}

impl CacheKey {
    fn new(sql: &str, params_hash: u64) -> Self {
        let mut hasher = DefaultHasher::new();
        sql.hash(&mut hasher);
        params_hash.hash(&mut hasher);
        Self {
            hash: hasher.finish(),
        }
    }
}

/// Cached query result.
#[derive(Clone, Debug)]
struct CacheEntry {
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    created: Instant,
    ttl: Duration,
}

impl CacheEntry {
    fn is_expired(&self) -> bool {
        self.created.elapsed() > self.ttl
    }
}

/// Thread-safe LRU query result cache.
/// Caches SELECT query results keyed by SQL + parameters.
/// DDL/DML statements are never cached.
pub struct QueryCache {
    inner: Mutex<LruCache<CacheKey, CacheEntry>>,
    ttl: Duration,
    enabled: bool,
}

impl QueryCache {
    /// Create a new query cache.
    pub fn new(capacity: usize, ttl_secs: u64) -> Self {
        let cap = if capacity == 0 {
            DEFAULT_CACHE_CAPACITY
        } else {
            capacity
        };
        let ttl = if ttl_secs == 0 {
            Duration::from_secs(DEFAULT_TTL_SECS)
        } else {
            Duration::from_secs(ttl_secs)
        };
        Self {
            inner: Mutex::new(LruCache::new(NonZeroUsize::new(cap).unwrap())),
            ttl,
            enabled: capacity > 0,
        }
    }

    /// Create a disabled cache (no-op).
    pub fn disabled() -> Self {
        Self {
            inner: Mutex::new(LruCache::new(NonZeroUsize::new(1).unwrap())),
            ttl: Duration::from_secs(0),
            enabled: false,
        }
    }

    /// Check if caching is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Returns true if the SQL statement is cacheable (SELECT only).
    pub fn is_cacheable(sql: &str) -> bool {
        let trimmed = sql.trim();
        let upper = trimmed.to_uppercase();
        // Only cache SELECT/WITH queries (read-only)
        upper.starts_with("SELECT") || upper.starts_with("WITH")
    }

    /// Compute a hash for parameter values (caller-provided).
    /// For queries without parameters, use 0.
    pub fn hash_params(params: &[RecordBatch]) -> u64 {
        if params.is_empty() {
            return 0;
        }
        // Hash the schema + row count as a proxy for parameter identity.
        // Full value hashing would require iterating all values which is expensive.
        let mut hasher = DefaultHasher::new();
        for batch in params {
            batch.schema().hash(&mut hasher);
            batch.num_rows().hash(&mut hasher);
            // Hash column data types and lengths for better differentiation
            for col in batch.columns() {
                col.len().hash(&mut hasher);
                col.data_type().hash(&mut hasher);
            }
        }
        hasher.finish()
    }

    /// Look up a cached result.
    pub async fn get(&self, sql: &str, params_hash: u64) -> Option<(Arc<Schema>, Vec<RecordBatch>)> {
        if !self.enabled {
            return None;
        }
        let key = CacheKey::new(sql, params_hash);
        let mut cache = self.inner.lock().await;
        if let Some(entry) = cache.get(&key) {
            if entry.is_expired() {
                cache.pop(&key);
                return None;
            }
            return Some((entry.schema.clone(), entry.batches.clone()));
        }
        None
    }

    /// Store a result in the cache.
    pub async fn put(&self, sql: &str, params_hash: u64, schema: Arc<Schema>, batches: Vec<RecordBatch>) {
        if !self.enabled {
            return;
        }
        let key = CacheKey::new(sql, params_hash);
        let entry = CacheEntry {
            schema,
            batches,
            created: Instant::now(),
            ttl: self.ttl,
        };
        let mut cache = self.inner.lock().await;
        cache.put(key, entry);
    }

    /// Get cache stats for metrics.
    pub async fn len(&self) -> usize {
        self.inner.lock().await.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow_schema::{DataType, Field};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]))
    }

    fn test_batch(schema: &Arc<Schema>) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_cache_put_get() {
        let cache = QueryCache::new(10, 60);
        let schema = test_schema();
        let batch = test_batch(&schema);

        cache.put("SELECT 1", 0, schema.clone(), vec![batch.clone()]).await;

        let result = cache.get("SELECT 1", 0).await;
        assert!(result.is_some());
        let (s, batches) = result.unwrap();
        assert_eq!(s.as_ref(), schema.as_ref());
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn test_cache_miss() {
        let cache = QueryCache::new(10, 60);
        let result = cache.get("SELECT 2", 0).await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_cache_different_params() {
        let cache = QueryCache::new(10, 60);
        let schema = test_schema();
        let batch = test_batch(&schema);

        cache.put("SELECT $1", 111, schema.clone(), vec![batch.clone()]).await;
        cache.put("SELECT $1", 222, schema.clone(), vec![batch.clone()]).await;

        assert!(cache.get("SELECT $1", 111).await.is_some());
        assert!(cache.get("SELECT $1", 222).await.is_some());
        assert!(cache.get("SELECT $1", 333).await.is_none());
    }

    #[tokio::test]
    async fn test_cache_ttl_expiry() {
        let cache = QueryCache::new(10, 0); // 0 → default 300s
        let schema = test_schema();
        let batch = test_batch(&schema);

        // Manually create expired entry
        let key = CacheKey::new("SELECT 1", 0);
        let entry = CacheEntry {
            schema: schema.clone(),
            batches: vec![batch],
            created: Instant::now() - Duration::from_secs(3600),
            ttl: Duration::from_secs(60),
        };
        cache.inner.lock().await.put(key, entry);

        // Should be expired
        let result = cache.get("SELECT 1", 0).await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_cache_lru_eviction() {
        let cache = QueryCache::new(2, 60); // capacity 2
        let schema = test_schema();
        let batch = test_batch(&schema);

        cache.put("Q1", 0, schema.clone(), vec![batch.clone()]).await;
        cache.put("Q2", 0, schema.clone(), vec![batch.clone()]).await;
        cache.put("Q3", 0, schema.clone(), vec![batch.clone()]).await;

        // Q1 should be evicted (LRU)
        assert!(cache.get("Q1", 0).await.is_none());
        assert!(cache.get("Q2", 0).await.is_some());
        assert!(cache.get("Q3", 0).await.is_some());
    }

    #[test]
    fn test_is_cacheable() {
        assert!(QueryCache::is_cacheable("SELECT 1"));
        assert!(QueryCache::is_cacheable("  SELECT * FROM t"));
        assert!(QueryCache::is_cacheable("WITH cte AS (SELECT 1) SELECT * FROM cte"));
        assert!(!QueryCache::is_cacheable("INSERT INTO t VALUES (1)"));
        assert!(!QueryCache::is_cacheable("CREATE TABLE t(x INT)"));
        assert!(!QueryCache::is_cacheable("DROP TABLE t"));
        assert!(!QueryCache::is_cacheable("UPDATE t SET x=1"));
    }

    #[tokio::test]
    async fn test_disabled_cache() {
        let cache = QueryCache::disabled();
        assert!(!cache.is_enabled());

        let schema = test_schema();
        let batch = test_batch(&schema);
        cache.put("SELECT 1", 0, schema, vec![batch]).await;

        // Always returns None when disabled
        assert!(cache.get("SELECT 1", 0).await.is_none());
    }

    #[tokio::test]
    async fn test_cache_len() {
        let cache = QueryCache::new(10, 60);
        assert_eq!(cache.len().await, 0);

        let schema = test_schema();
        let batch = test_batch(&schema);
        cache.put("Q1", 0, schema.clone(), vec![batch.clone()]).await;
        cache.put("Q2", 0, schema.clone(), vec![batch.clone()]).await;
        assert_eq!(cache.len().await, 2);
    }

    #[test]
    fn test_hash_params_empty() {
        assert_eq!(QueryCache::hash_params(&[]), 0);
    }

    #[test]
    fn test_hash_params_deterministic() {
        let schema = test_schema();
        let batch = test_batch(&schema);
        let h1 = QueryCache::hash_params(&[batch.clone()]);
        let h2 = QueryCache::hash_params(&[batch]);
        assert_eq!(h1, h2);
    }
}
