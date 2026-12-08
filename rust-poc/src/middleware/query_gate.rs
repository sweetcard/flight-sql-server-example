use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::error::FlightSqlError;

/// Permit returned by `QueryGate::acquire_owned`. `None` when concurrency limit is disabled (`0`).
pub struct QueryPermit {
    _permit: Option<OwnedSemaphorePermit>,
}

/// Concurrency limiter for query execution integrated with graceful shutdown.
pub struct QueryGate {
    semaphore: Option<Arc<Semaphore>>,
    shutdown: CancellationToken,
}

impl QueryGate {
    pub fn new(max_concurrent: u32, shutdown: CancellationToken) -> Self {
        let semaphore = if max_concurrent == 0 {
            None
        } else {
            let permits = (max_concurrent as usize).min(Semaphore::MAX_PERMITS);
            Some(Arc::new(Semaphore::new(permits)))
        };
        Self {
            semaphore,
            shutdown,
        }
    }

    pub async fn acquire_owned(&self) -> Result<QueryPermit, Status> {
        if self.shutdown.is_cancelled() {
            return Err(Status::from(FlightSqlError::ShuttingDown));
        }
        let Some(ref sem) = self.semaphore else {
            return Ok(QueryPermit { _permit: None });
        };
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => {
                Err(Status::from(FlightSqlError::ShuttingDown))
            }
            permit = Arc::clone(sem).acquire_owned() => {
                let p = permit.map_err(|_| Status::from(FlightSqlError::ShuttingDown))?;
                Ok(QueryPermit { _permit: Some(p) })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_query_gate_zero_unlimited_does_not_panic() {
        let shutdown = CancellationToken::new();
        let gate = QueryGate::new(0, shutdown.clone());
        let p1 = gate.acquire_owned().await.unwrap();
        let p2 = gate.acquire_owned().await.unwrap();
        drop((p1, p2));

        shutdown.cancel();
        assert!(gate.acquire_owned().await.is_err());
    }

    #[tokio::test]
    async fn test_query_gate_bounded_limits() {
        let shutdown = CancellationToken::new();
        let gate = QueryGate::new(1, shutdown);
        let p = gate.acquire_owned().await.unwrap();
        assert!(gate.semaphore.as_ref().unwrap().available_permits() == 0);
        drop(p);
        assert!(gate.semaphore.as_ref().unwrap().available_permits() == 1);
    }
}
