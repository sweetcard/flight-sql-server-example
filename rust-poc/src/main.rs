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
mod metrics_layer;
mod pool;
mod query_gate;
mod run_mode;
mod shutdown;
mod ticket;

use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use tonic::transport::Server;

use audit::AuditPolicy;
use auth::{AuthConfig, AuthLayer, RateLimiter};
use backend::{DuckDBFlightSqlServer, ServerBuildOpts};
use config::ServerConfig;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install ring as the default TLS crypto provider (required by rustls 0.23+)
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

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

    // Parse run mode
    let run_mode = run_mode::RunMode::from_str(&cfg.run_mode)
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    // Auth configuration
    let auth_config = if cfg.admin_password.is_empty() {
        Arc::new(
            AuthConfig::new(
                cfg.username.clone(),
                cfg.password.clone(),
                cfg.effective_secret(),
            )
            .with_previous_secret(&cfg.secret_key_previous),
        )
    } else {
        Arc::new(
            AuthConfig::with_admin_password(
                cfg.username.clone(),
                cfg.password.clone(),
                cfg.admin_password.clone(),
                cfg.effective_secret(),
            )
            .with_previous_secret(&cfg.secret_key_previous),
        )
    };

    // Start health check + metrics server
    let metrics_state = metrics::MetricsState::new();
    let health_state = health::HealthState::with_metrics(metrics_state.clone());
    metrics_state.metrics.pool_size.set(cfg.connection_pool_size as i64);

    // Set up graceful shutdown
    let shutdown = shutdown::shutdown_token(
        cfg.graceful_shutdown_timeout,
        cfg.max_instance_lifetime,
    );

    // Create DuckDB backend with all modules wired in
    let service = DuckDBFlightSqlServer::build(ServerBuildOpts {
        database_filename: cfg.database_filename.clone(),
        readonly: cfg.readonly,
        init_sql,
        print_queries: cfg.print_queries,
        pool_size: cfg.connection_pool_size as usize,
        query_timeout: cfg.query_timeout,
        autoinstall: cfg.duckdb_autoinstall,
        query_concurrency_limit: cfg.query_concurrency_limit,
        audit_policy: AuditPolicy::default(),
        metrics: metrics_state.metrics.clone(),
        query_cache_capacity: 256,
        query_cache_ttl_secs: 300,
        shutdown_token: shutdown.clone(),
        ticket_hmac_key: auth_config.keys.ticket_hmac_key.clone(),
        run_mode,
    })?;

    let addr = cfg.listen_addr();

    tracing::info!("Flight SQL Server (Rust) starting");
    tracing::info!("  Listening on {}", addr);
    tracing::info!("  Backend: {}", cfg.backend);
    tracing::info!("  Database: {}", if cfg.database_filename.is_empty() { ":memory:" } else { &cfg.database_filename });
    tracing::info!("  TLS: {}", if cfg.tls.is_some() { "enabled" } else { "disabled" });
    tracing::info!("  Read-only: {}", cfg.readonly);
    tracing::info!("  Pool size: {}", cfg.connection_pool_size);
    tracing::info!("  Query timeout: {}s", cfg.query_timeout);
    tracing::info!("  Query concurrency limit: {}", cfg.query_concurrency_limit);
    tracing::info!("  Health port: {}", cfg.health_port);
    tracing::info!("  Run mode: {}", run_mode);

    // Spawn health check server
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

    let metrics_layer = metrics_layer::MetricsLayer::new(metrics_state.metrics.clone());

    let mut builder = Server::builder()
        .layer(
            tower::ServiceBuilder::new()
                .layer(metrics_layer) // Outermost: captures full request lifecycle
                .layer(correlation::CorrelationLayer)
                .layer(auth_layer)
                .into_inner(),
        );

    // Configure TLS
    if let Some(tls) = cfg.tls_config()? {
        builder = builder.tls_config(tls)?;
        tracing::info!("  TLS configured successfully");
    }

    // Mark as ready after server is configured
    health_state.set_ready(true);

    // Serve with graceful shutdown
    builder
        .add_service(flight_svc)
        .serve_with_shutdown(addr, shutdown.cancelled_owned())
        .await?;

    // Mark as not ready during shutdown
    health_state.set_ready(false);

    tracing::info!("Server shut down gracefully");
    Ok(())
}
