use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::error::FlightSqlError;

/// Concurrency limiter for query execution.
/// Uses a semaphore to limit concurrent queries and integrates with shutdown.
pub struct QueryGate {
    semaphore: Arc<Semaphore>,
    shutdown: CancellationToken,
}

impl QueryGate {
    pub fn new(max_concurrent: u32, shutdown: CancellationToken) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrent as usize)),
            shutdown,
        }
    }

    /// Acquire a borrowed permit. Returns error if server is shutting down.
    pub async fn acquire(&self) -> Result<tokio::sync::SemaphorePermit<'_>, Status> {
        // Check shutdown first (biased) to avoid acquiring permits during drain
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => {
                Err(Status::from(FlightSqlError::ShuttingDown))
            }
            permit = self.semaphore.acquire() => {
                permit.map_err(|_| Status::from(FlightSqlError::ShuttingDown))
            }
        }
    }

    /// Acquire an owned permit that can be moved into spawn_blocking closures.
    /// Returns error if server is shutting down.
    pub async fn acquire_owned(&self) -> Result<OwnedSemaphorePermit, Status> {
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => {
                Err(Status::from(FlightSqlError::ShuttingDown))
            }
            permit = Arc::clone(&self.semaphore).acquire_owned() => {
                permit.map_err(|_| Status::from(FlightSqlError::ShuttingDown))
            }
        }
    }

    /// Get the number of available permits.
    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_acquire_succeeds() {
        let token = CancellationToken::new();
        let gate = QueryGate::new(4, token);
        let _permit = gate.acquire().await.unwrap();
        assert_eq!(gate.available_permits(), 3);
    }

    #[tokio::test]
    async fn test_acquire_returns_on_drop() {
        let token = CancellationToken::new();
        let gate = QueryGate::new(2, token);

        {
            let _p1 = gate.acquire().await.unwrap();
            let _p2 = gate.acquire().await.unwrap();
            assert_eq!(gate.available_permits(), 0);
        }
        // Permits dropped
        assert_eq!(gate.available_permits(), 2);
    }

    #[tokio::test]
    async fn test_acquire_fails_on_shutdown() {
        let token = CancellationToken::new();
        let gate = QueryGate::new(4, token.clone());

        token.cancel();

        let result = gate.acquire().await;
        assert!(result.is_err());
    }
}
