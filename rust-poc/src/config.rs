use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug, Clone)]
#[command(name = "flight_sql_server", about = "Arrow Flight SQL Server (Rust)")]
pub struct ServerConfig {
    #[arg(short = 'B', long, default_value = "duckdb")]
    pub backend: String,

    #[arg(short = 'H', long, env = "FLIGHT_HOSTNAME", default_value = "0.0.0.0")]
    pub hostname: String,

    #[arg(short = 'R', long, default_value = "31337")]
    pub port: u16,

    #[arg(short = 'D', long, env = "DATABASE_FILENAME", default_value = "")]
    pub database_filename: String,

    #[arg(short = 'U', long, env = "FLIGHT_USERNAME", default_value = "flight_username")]
    pub username: String,

    #[arg(short = 'P', long, env = "FLIGHT_PASSWORD", default_value = "")]
    pub password: String,

    #[arg(short = 'S', long, env = "SECRET_KEY", default_value = "")]
    pub secret_key: String,

    /// TLS cert and key file paths (2 values: cert.pem key.pem)
    #[arg(short = 'T', long, num_args = 2, value_names = ["CERT", "KEY"])]
    pub tls: Option<Vec<PathBuf>>,

    #[arg(short = 'M', long)]
    pub mtls_ca_cert_filename: Option<PathBuf>,

    #[arg(short = 'I', long, env = "INIT_SQL_COMMANDS", default_value = "")]
    pub init_sql_commands: String,

    #[arg(short = 'F', long, env = "INIT_SQL_COMMANDS_FILE", default_value = "")]
    pub init_sql_commands_file: String,

    #[arg(short = 'Q', long, default_value = "false")]
    pub print_queries: bool,

    #[arg(long, env = "READONLY", default_value = "false")]
    pub readonly: bool,

    #[arg(long, env = "QUERY_TIMEOUT", default_value = "0")]
    pub query_timeout: u64,

    #[arg(long, default_value = "info")]
    pub log_level: String,
}

impl ServerConfig {
    pub fn effective_secret(&self) -> String {
        if self.secret_key.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            self.secret_key.clone()
        }
    }

    pub fn listen_addr(&self) -> std::net::SocketAddr {
        format!("{}:{}", self.hostname, self.port)
            .parse()
            .expect("Invalid listen address")
    }

    pub fn tls_config(
        &self,
    ) -> Result<Option<tonic::transport::ServerTlsConfig>, Box<dyn std::error::Error>> {
        let tls_paths = match &self.tls {
            Some(paths) if paths.len() == 2 => paths,
            _ => return Ok(None),
        };

        let cert = std::fs::read_to_string(&tls_paths[0])?;
        let key = std::fs::read_to_string(&tls_paths[1])?;
        let identity = tonic::transport::Identity::from_pem(cert, key);

        let mut tls = tonic::transport::ServerTlsConfig::new().identity(identity);

        if let Some(ca_path) = &self.mtls_ca_cert_filename {
            let ca = std::fs::read_to_string(ca_path)?;
            tls = tls.client_ca_root(tonic::transport::Certificate::from_pem(ca));
        }

        Ok(Some(tls))
    }
}
