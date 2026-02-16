mod auth;
mod backend;
mod config;

use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use tonic::transport::Server;

use auth::{AuthConfig, AuthLayer};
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
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    // Validate required password
    if cfg.password.is_empty() {
        eprintln!("Error: FLIGHT_PASSWORD environment variable or --password flag is required");
        std::process::exit(1);
    }

    // Load init SQL from file if specified
    let mut init_sql = cfg.init_sql_commands.clone();
    if init_sql.is_empty() && !cfg.init_sql_commands_file.is_empty() {
        init_sql = std::fs::read_to_string(&cfg.init_sql_commands_file)?;
    }

    // Create DuckDB backend
    let service = DuckDBFlightSqlServer::new(
        &cfg.database_filename,
        cfg.readonly,
        &init_sql,
        cfg.print_queries,
    )?;

    // Auth configuration
    let auth_config = Arc::new(AuthConfig {
        username: cfg.username.clone(),
        password: cfg.password.clone(),
        secret: cfg.effective_secret(),
    });

    let addr = cfg.listen_addr();

    tracing::info!("Flight SQL Server (Rust) starting");
    tracing::info!("  Listening on {}", addr);
    tracing::info!("  Backend: {}", cfg.backend);
    tracing::info!("  Database: {}", if cfg.database_filename.is_empty() { ":memory:" } else { &cfg.database_filename });
    tracing::info!("  TLS: {}", if cfg.tls.is_some() { "enabled" } else { "disabled" });
    tracing::info!("  Read-only: {}", cfg.readonly);

    // Build gRPC server
    let flight_svc = FlightServiceServer::new(service);
    let auth_layer = AuthLayer {
        config: auth_config,
    };

    let mut builder = Server::builder()
        .layer(tower::ServiceBuilder::new().layer(auth_layer).into_inner());

    // Configure TLS
    if let Some(tls) = cfg.tls_config()? {
        builder = builder.tls_config(tls)?;
        tracing::info!("  TLS configured successfully");
    }

    // Serve
    builder
        .add_service(flight_svc)
        .serve(addr)
        .await?;

    Ok(())
}
