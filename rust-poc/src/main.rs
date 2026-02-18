mod audit;
mod auth;
mod backend;
mod cache;
mod catalog;
mod config;
mod correlation;
mod error;
mod health;
mod keepalive;
mod metrics;
mod pool;
mod query_gate;
mod shutdown;
mod ticket;

use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use tonic::transport::Server;

use auth::{AuthConfig, AuthLayer, RateLimiter};
use backend::DuckDBFlightSqlServer;
use config::ServerConfig;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("flight-sql")
        .build()?
        .block_on(async_main())
}

async fn async_main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = ServerConfig::parse();

    // Initialize tracing
    let filter = match cfg.log_level.as_str() {
        "debug" => "debug",
        "warn" => "warn",
        "error" => "error",
        _ => "info",
    };
    if cfg.log_format == "json" {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .with_target(true)
            .with_current_span(true)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .init();
    }

    // Validate configuration
    match cfg.validate() {
        Err(errors) => {
            for e in &errors {
                eprintln!("Config error: {e}");
            }
            std::process::exit(1);
        }
        Ok(warnings) => {
            for w in &warnings {
                tracing::warn!("Config warning: {w}");
            }
        }
    }

    // Build init SQL with env var expansion and resource limits
    let init_sql = config::build_init_sql(&cfg);
    if !init_sql.is_empty() {
        tracing::info!("  Init SQL: {}", config::redact_sql(&init_sql));
    }

    // Create DuckDB backend
    let service = DuckDBFlightSqlServer::with_options(
        &cfg.database_filename,
        cfg.readonly,
        &init_sql,
        cfg.print_queries,
        cfg.connection_pool_size as usize,
        cfg.query_timeout,
        cfg.duckdb_autoinstall,
    )?;

    // Auth configuration
    let auth_config = Arc::new(AuthConfig::new(
        cfg.username.clone(),
        cfg.password.clone(),
        cfg.effective_secret(),
    ));

    let addr = cfg.listen_addr();

    tracing::info!("Flight SQL Server (Rust) starting");
    tracing::info!("  Listening on {}", addr);
    tracing::info!("  Backend: {}", cfg.backend);
    tracing::info!("  Database: {}", if cfg.database_filename.is_empty() { ":memory:" } else { &cfg.database_filename });
    tracing::info!("  TLS: {}", if cfg.tls.is_some() { "enabled" } else { "disabled" });
    tracing::info!("  Read-only: {}", cfg.readonly);
    tracing::info!("  Pool size: {}", cfg.connection_pool_size);
    tracing::info!("  Query timeout: {}s", cfg.query_timeout);
    tracing::info!("  Health port: {}", cfg.health_port);

    // Start health check + metrics server
    let metrics_state = metrics::MetricsState::new();
    let health_state = health::HealthState::with_metrics(metrics_state.clone());
    metrics_state.metrics.pool_size.set(cfg.connection_pool_size as i64);
    {
        let health_port = cfg.health_port;
        let state = health_state.clone();
        tokio::spawn(async move {
            if let Err(e) = health::serve_health(health_port, state).await {
                tracing::error!("Health server error: {e}");
            }
        });
    }

    // Build gRPC server
    let flight_svc = FlightServiceServer::new(service);
    let rate_limiter = Arc::new(tokio::sync::Mutex::new(RateLimiter::new()));
    let auth_layer = AuthLayer {
        config: auth_config,
        rate_limiter,
    };

    let mut builder = Server::builder()
        .layer(
            tower::ServiceBuilder::new()
                .layer(correlation::CorrelationLayer)
                .layer(auth_layer)
                .into_inner(),
        );

    // Configure TLS
    if let Some(tls) = cfg.tls_config()? {
        builder = builder.tls_config(tls)?;
        tracing::info!("  TLS configured successfully");
    }

    // Set up graceful shutdown
    let shutdown = shutdown::shutdown_token(
        cfg.graceful_shutdown_timeout,
        cfg.max_instance_lifetime,
    );

    // Serve with graceful shutdown
    builder
        .add_service(flight_svc)
        .serve_with_shutdown(addr, shutdown.cancelled_owned())
        .await?;

    tracing::info!("Server shut down gracefully");
    Ok(())
}
