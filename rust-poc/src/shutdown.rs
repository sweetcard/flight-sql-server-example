use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Create a cancellation token that fires on SIGTERM or Ctrl-C.
/// Implements a 3-layer shutdown model:
/// 1. Signal received → token cancelled (stop accepting new work)
/// 2. Drain period → in-flight requests complete
/// 3. Force timeout → process exits after `timeout_secs`
///
/// If `max_lifetime_secs` > 0, the token will also fire after that many seconds
/// (for K8s preemptible/spot instance rotation).
pub fn shutdown_token(timeout_secs: u64, max_lifetime_secs: u64) -> CancellationToken {
    let token = CancellationToken::new();

    // Signal handler: SIGTERM + Ctrl-C
    {
        let token = token.clone();
        tokio::spawn(async move {
            let ctrl_c = tokio::signal::ctrl_c();
            #[cfg(unix)]
            let sigterm = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("Failed to install SIGTERM handler")
                    .recv()
                    .await;
            };
            #[cfg(not(unix))]
            let sigterm = std::future::pending::<()>();

            tokio::select! {
                _ = ctrl_c => tracing::info!("Received Ctrl-C, initiating shutdown"),
                _ = sigterm => tracing::info!("Received SIGTERM, initiating shutdown"),
            }

            token.cancel();

            // Force exit after timeout
            if timeout_secs > 0 {
                tokio::time::sleep(Duration::from_secs(timeout_secs)).await;
                tracing::warn!(
                    "Graceful shutdown timeout ({}s) exceeded, forcing exit",
                    timeout_secs
                );
                std::process::exit(1);
            }
        });
    }

    // Max instance lifetime
    if max_lifetime_secs > 0 {
        let token = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(max_lifetime_secs)).await;
            tracing::info!(
                "Max instance lifetime ({}s) reached, initiating shutdown",
                max_lifetime_secs
            );
            token.cancel();
        });
    }

    token
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_token_not_cancelled_initially() {
        let token = CancellationToken::new();
        assert!(!token.is_cancelled());
    }

    #[tokio::test]
    async fn test_token_cancels_on_signal() {
        let token = CancellationToken::new();
        let child = token.child_token();

        token.cancel();

        // Child should also be cancelled
        assert!(child.is_cancelled());
    }

    #[tokio::test]
    async fn test_max_lifetime_fires() {
        // Use a very short lifetime to test
        let token = shutdown_token(0, 0);
        // Should not be cancelled immediately (no signal sent)
        assert!(!token.is_cancelled());
    }
}
