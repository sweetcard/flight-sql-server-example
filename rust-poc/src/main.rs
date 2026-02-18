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
use catalog::manager::CatalogManager;
use catalog::sync::CatalogState;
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

    // Parse run mode (using effective_run_mode for auto-detection)
    let effective_mode = cfg.effective_run_mode();
    let run_mode = run_mode::RunMode::from_str(&effective_mode)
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

    // Create CatalogManager for multi-instance mode
    let (catalog_manager, catalog_state) = if run_mode.should_start_catalog_sync() {
        let instance_id = uuid::Uuid::new_v4().to_string();
        let state = Arc::new(CatalogState::new());

        // S3 client will be created inside CatalogManager
        let s3 = catalog::s3::S3Client::from_env(&cfg.catalog_s3_bucket, &cfg.catalog_s3_key)
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { format!("S3 client init: {e}").into() })?;

        // Create a dedicated sync connection — will be created after service.build()
        // For now, we'll create it after service is built
        (Some((s3, state.clone(), instance_id)), Some(state))
    } else {
        (None, None)
    };

    // Create DuckDB backend with all modules wired in
    // Note: catalog_manager is wired after service is built (needs shared_db for sync conn)
    let mut service = DuckDBFlightSqlServer::build(ServerBuildOpts {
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
        catalog_manager: None, // Wired below after shared_db is available
    })?;

    // Wire CatalogManager now that shared_db is available
    let catalog_manager_arc = if let Some((s3, state, instance_id)) = catalog_manager {
        let sync_conn = service
            .shared_db()
            .connect()
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        let sync_conn = Arc::new(std::sync::Mutex::new(sync_conn));

        let mgr = Arc::new(CatalogManager::new(s3, sync_conn, state.clone(), instance_id));

        // Start catalog sync loop
        let mgr_clone = mgr.clone();
        let state_clone = state.clone();
        let poll_interval = std::time::Duration::from_secs(cfg.catalog_sync_interval);
        tokio::spawn(async move {
            catalog::sync::catalog_sync_loop(mgr_clone, state_clone, poll_interval).await;
        });

        Some(mgr)
    } else {
        None
    };

    // Inject CatalogManager into the service (needed for CAS DDL)
    service.set_catalog_manager(catalog_manager_arc);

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
    if run_mode.should_start_catalog_sync() {
        tracing::info!("  Catalog S3: s3://{}/{}", cfg.catalog_s3_bucket, cfg.catalog_s3_key);
        tracing::info!("  Catalog sync interval: {}s", cfg.catalog_sync_interval);
    }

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

    // Mark as ready after server is configured.
    // For multi-instance mode, readiness also depends on initial catalog sync completing.
    health_state.set_ready(true);

    // Spawn a task to update readiness based on catalog sync state (multi-instance mode)
    if let Some(cat_state) = catalog_state {
        let hs = health_state.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                hs.set_ready(cat_state.is_ready() || cat_state.initial_sync_done.load(std::sync::atomic::Ordering::SeqCst));
            }
        });
    }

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
