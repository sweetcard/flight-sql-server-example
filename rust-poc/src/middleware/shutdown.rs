use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::middleware::health::HealthState;

/// 4-phase graceful shutdown coordinator:
/// 1. On SIGTERM/Ctrl-C (or max_lifetime): IMMEDIATELY mark `/ready = false` (503).
/// 2. Sleep `prestop_grace_secs` so K8s/L4 LB stops routing new connections.
/// 3. Cancel `shutdown_token` so Tonic drains in-flight streams and stops accepting new work.
/// 4. Force-exit after `timeout_secs` if a stuck stream fails to drain.
pub fn shutdown_token(
    health: HealthState,
    prestop_grace_secs: u64,
    timeout_secs: u64,
    max_lifetime_secs: u64,
) -> CancellationToken {
    let token = CancellationToken::new();

    {
        let token = token.clone();
        let health = health.clone();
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
                _ = ctrl_c => tracing::info!("Received Ctrl-C, marking /ready=false and initiating drain"),
                _ = sigterm => tracing::info!("Received SIGTERM, marking /ready=false and initiating drain"),
            }

            health.set_ready(false);
            if prestop_grace_secs > 0 {
                tokio::time::sleep(Duration::from_secs(prestop_grace_secs)).await;
            }
            token.cancel();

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

    if max_lifetime_secs > 0 {
        let token = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(max_lifetime_secs)).await;
            tracing::info!(
                "Max instance lifetime ({}s) reached, marking /ready=false and initiating drain",
                max_lifetime_secs
            );
            health.set_ready(false);
            if prestop_grace_secs > 0 {
                tokio::time::sleep(Duration::from_secs(prestop_grace_secs)).await;
            }
            token.cancel();
        });
    }

    token
}
