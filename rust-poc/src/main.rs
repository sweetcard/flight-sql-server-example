mod catalog;
mod config;
mod engine;
mod error;
mod flight;
mod middleware;
mod run_mode;

use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use tonic::transport::Server;

use catalog::coordinator::CatalogCoordinator;
use catalog::mysql_store::MysqlCatalogStore;
use catalog::syncer::CatalogSyncer;
use catalog::{CatalogState, CatalogStore};
use config::ServerConfig;
use engine::executor::Executor;
use engine::{Engine, EngineConfig};
use flight::ticket::TicketSigner;
use flight::DuckDBFlightSqlServer;
use middleware::auth::{AuthConfig, AuthLayer, AuthThrottle};
use middleware::correlation::CorrelationLayer;
use middleware::health::{health_router, listen, HealthState};
use middleware::metrics::MetricsState;
use middleware::metrics_layer::MetricsLayer;
use middleware::query_gate::QueryGate;
use middleware::shutdown::shutdown_token;

fn main() -> Result<(), Box<dyn std::error::Error>> {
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

    // Validate configuration (fail-fast)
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

    let run_mode = cfg
        .effective_run_mode_enum()
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let user_init_sql = config::load_user_init_sql(&cfg)
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    if !user_init_sql.is_empty() {
        // FA-P1-12: Never print raw INIT_SQL text in default startup info logs (may contain
        // credentials, tokens, or signed URIs); log only statement count and classified kinds.
        let init_cls = engine::classify::classify_sql(&user_init_sql);
        tracing::info!(
            statement_count = init_cls.statement_count,
            kinds = ?init_cls.statements,
            "Loaded user INIT_SQL (body omitted from startup logs)"
        );
    }

    // Build DuckDB Engine
    let engine_cfg = EngineConfig {
        database_filename: cfg.database_filename.clone(),
        default_catalog: cfg.effective_default_catalog(),
        timezone: cfg.duckdb_timezone.clone(),
        extension_dir: cfg.duckdb_extension_dir.clone(),
        autoinstall: cfg.duckdb_autoinstall,
        memory_limit: cfg.duckdb_memory_limit.clone(),
        threads: cfg.duckdb_threads.clone(),
        temp_directory: cfg.duckdb_temp_directory.clone(),
        max_temp_size: cfg.duckdb_max_temp_size.clone(),
        s3_secret: cfg.s3_config(),
        s3_ca_cert_path: cfg.s3_ca_cert_path.clone(),
        allowed_directories: cfg.allowed_directories()?.into(),
        init_sql: user_init_sql,
        sandbox_enabled: cfg.effective_sandbox(),
        readonly: cfg.readonly,
        pool_size: cfg.connection_pool_size as usize,
        query_timeout: cfg.query_timeout,
        copy_timeout: cfg.copy_timeout,
        prepare_timeout_secs: cfg.prepare_timeout_secs,
        metadata_timeout_secs: cfg.metadata_timeout_secs,
        max_exec_memory_bytes: cfg.max_exec_memory_bytes,
        print_queries: cfg.print_queries,
        run_mode,
        admin_restrict_to_managed_actions: cfg.admin_restrict_to_managed_actions,
        has_admin_password: !cfg.admin_password.is_empty(),
    };

    let engine = Arc::new(
        Engine::open(engine_cfg).map_err(|e| -> Box<dyn std::error::Error> { e.into() })?,
    );

    // Offline self-test mode (for Docker build / CI verification)
    if cfg.self_test {
        engine
            .run_self_test()
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        return Ok(());
    }

    // Observability + Health (starts with ready = false!)
    let mut metrics_state = MetricsState::new();
    metrics_state.execution_budget = Some(engine.memory_budget.clone());
    let health_state = HealthState::with_metrics(metrics_state.clone());
    metrics_state
        .metrics
        .pool_size
        .set(cfg.connection_pool_size as i64);

    let auth_config = Arc::new(
        AuthConfig::new(
            cfg.username.clone(),
            cfg.password.clone(),
            cfg.effective_secret(),
            cfg.jwt_ttl_secs,
        )
        .with_admin_username(cfg.admin_username.clone())
        .with_admin_password(&cfg.admin_password)
        .with_previous_secret(&cfg.secret_key_previous)
        .with_previous_secret_expiry(cfg.secret_key_previous_expires_at),
    );
    let throttle = Arc::new(AuthThrottle::new());
    let slot = Arc::new(std::sync::OnceLock::new());
    let admin = middleware::admin_api::router(middleware::admin_api::Admin {
        auth: auth_config.clone(),
        throttle: throttle.clone(),
        health: health_state.clone(),
        coordinator: slot.clone(),
        readonly: cfg.readonly,
    });
    let mut health = health_router(health_state.clone());
    if cfg.admin_port == 0 {
        health = health.merge(admin);
    } else {
        let ip = if cfg.admin_hostname.is_empty() {
            cfg.listen_addr()?.ip()
        } else {
            cfg.admin_hostname.parse()?
        };
        listen(std::net::SocketAddr::new(ip, cfg.admin_port), admin).await?;
    }
    listen(([0, 0, 0, 0], cfg.health_port).into(), health).await?;

    // Graceful shutdown (marks /ready=false immediately on SIGTERM, waits preStop, then drains)
    let shutdown = shutdown_token(
        health_state.clone(),
        cfg.prestop_grace_secs,
        cfg.graceful_shutdown_timeout,
        cfg.max_instance_lifetime,
    );

    // Multi-instance CatalogStore + blocking initial sync BEFORE /ready=true
    let (coordinator, syncer) = if run_mode.should_start_catalog_sync() {
        let instance_id = uuid::Uuid::new_v4().to_string();
        let store: Arc<dyn CatalogStore> = Arc::new(
            MysqlCatalogStore::from_url(
                &cfg.catalog_mysql_url, cfg.catalog_pool_min_connections,
                cfg.catalog_pool_max_connections, cfg.catalog_schema_mode == "verify-only",
            ).map_err(
                |e| -> Box<dyn std::error::Error> {
                    config::sanitize_error_message(&e.to_string()).into()
                },
            )?,
        );
        let mut cat_state = CatalogState::new().with_drop_failure_flag(health_state.catalog_unhealthy.clone());
        cat_state.managed_views = engine.managed_views.clone();
        let cat_state = Arc::new(cat_state);
        let coord = Arc::new(CatalogCoordinator::new(
            store.clone(),
            engine.clone(),
            cat_state.clone(),
            instance_id,
        ));
        let syncer = Arc::new(
            CatalogSyncer::new(
                store,
                engine.clone(),
                cat_state,
                metrics_state.metrics.clone(),
            )
            .with_critical_views(cfg.critical_view_list()),
        );

        // Blocking startup replay before opening traffic
        syncer
            .initial_sync()
            .await
            .map_err(|e| -> Box<dyn std::error::Error> {
                format!(
                    "Initial catalog sync failed: {}",
                    config::sanitize_error_message(&e.to_string())
                )
                .into()
            })?;

        let poll_ms = cfg.effective_catalog_sync_interval_ms();
        tokio::spawn(syncer.clone().run_background_loop(
            Duration::from_millis(poll_ms),
            shutdown.clone(),
        ));

        let _ = slot.set(coord.clone());
        (Some(coord), Some(syncer))
    } else {
        (None, None)
    };

    // Auth + TicketSigner (with bounded rotation expiry for previous secret, FA-P1-13)
    let signer = TicketSigner::new(
        auth_config.keys.ticket_hmac_key.clone(),
        auth_config
            .keys_previous
            .as_ref()
            .map(|k| k.ticket_hmac_key.clone()),
    )
    .with_previous_expiry(cfg.secret_key_previous_expires_at);

    // Executor + Flight SQL Service
    let query_gate = Arc::new(QueryGate::new(
        cfg.query_concurrency_limit,
        shutdown.clone(),
    ));
    let executor = Arc::new(Executor::new(
        engine.clone(),
        query_gate,
        metrics_state.metrics.clone(),
        coordinator,
        syncer,
    ));

    let service = DuckDBFlightSqlServer::new(
        executor,
        signer,
        metrics_state.metrics.clone(),
        shutdown.clone(),
    );

    let addr = cfg
        .listen_addr()
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    tracing::info!("Flight SQL Server v2 (Rust / DuckDB 2.0 LTS) starting");
    tracing::info!("  Listening on {}", addr);
    tracing::info!(
        "  Database: {}",
        if cfg.database_filename.is_empty() {
            ":memory:"
        } else {
            &cfg.database_filename
        }
    );
    tracing::info!(
        "  Default catalog: {}",
        cfg.effective_default_catalog()
            .as_deref()
            .unwrap_or("(default)")
    );
    tracing::info!("  Run mode: {}", run_mode);
    tracing::info!("  Sandbox: {}", cfg.effective_sandbox());
    tracing::info!("  Read-only: {}", cfg.readonly);
    tracing::info!("  TimeZone: {}", cfg.duckdb_timezone);
    tracing::info!(
        "  Pool: {}, Concurrency: {}, QueryTimeout: {}s, CopyTimeout: {}s",
        cfg.connection_pool_size,
        cfg.query_concurrency_limit,
        cfg.query_timeout,
        cfg.copy_timeout
    );

    // Leave room for protobuf descriptors and IPC headers around a 64 MiB batch.
    // The RPC layer applies its independent 512 KiB limit to SQL text.
    let max_message = flight::statement::MAX_PARAM_BATCH_BYTES + 1024 * 1024;
    let flight_svc = FlightServiceServer::new(service)
        .max_decoding_message_size(max_message)
        .max_encoding_message_size(max_message);
    let auth_layer = AuthLayer {
        config: auth_config,
        throttle,
        metrics: metrics_state.metrics.clone(),
    };
    let metrics_layer = MetricsLayer::new(metrics_state.metrics.clone());

    let mut builder = Server::builder()
        .http2_max_header_list_size(192 * 1024u32)
        .max_concurrent_streams(64)
        .initial_stream_window_size(1024 * 1024)
        .initial_connection_window_size(8 * 1024 * 1024)
        .http2_keepalive_interval(Some(Duration::from_secs(15)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .tcp_keepalive(Some(Duration::from_secs(30)));

    if cfg.max_connection_age_secs > 0 {
        builder = builder.max_connection_age(Duration::from_secs(cfg.max_connection_age_secs));
    }

    if let Some(tls) = cfg.tls_config()? {
        builder = builder.tls_config(tls)?;
        tracing::info!("  TLS configured successfully");
    }

    let router = builder
        .layer(
            tower::ServiceBuilder::new()
                .layer(metrics_layer)
                .layer(CorrelationLayer)
                .layer(auth_layer)
                .into_inner(),
        )
        .add_service(flight_svc);

    // Bind TCP listener BEFORE marking /ready = true (and never flip ready=true if shutdown already began, P2-03)
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    if !shutdown.is_cancelled() {
        health_state.set_ready(true);
        tracing::info!("Server ready on {}", addr);
    }

    // Periodic glibc heap trim on Linux to return freed multi-thread arena pages back to OS
    spawn_memory_trim_task(shutdown.clone());

    router
        .serve_with_incoming_shutdown(incoming, shutdown.cancelled_owned())
        .await?;

    health_state.set_ready(false);
    tracing::info!("Server shut down gracefully");
    Ok(())
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn spawn_memory_trim_task(shutdown: tokio_util::sync::CancellationToken) {
    extern "C" {
        fn malloc_trim(pad: usize) -> i32;
    }
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        interval.tick().await; // skip immediate tick
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let _ = tokio::task::spawn_blocking(|| unsafe { malloc_trim(0) }).await;
                }
                _ = shutdown.cancelled() => break,
            }
        }
    });
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn spawn_memory_trim_task(_shutdown: tokio_util::sync::CancellationToken) {}
