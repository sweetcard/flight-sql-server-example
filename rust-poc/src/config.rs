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

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> ServerConfig {
        ServerConfig {
            backend: "duckdb".to_string(),
            hostname: "0.0.0.0".to_string(),
            port: 31337,
            database_filename: "".to_string(),
            username: "flight_username".to_string(),
            password: "flight_password".to_string(),
            secret_key: "".to_string(),
            tls: None,
            mtls_ca_cert_filename: None,
            init_sql_commands: "".to_string(),
            init_sql_commands_file: "".to_string(),
            print_queries: false,
            readonly: false,
            query_timeout: 0,
            log_level: "info".to_string(),
        }
    }

    #[test]
    fn test_effective_secret_generates_uuid_when_empty() {
        let config = default_config();
        let secret1 = config.effective_secret();
        let secret2 = config.effective_secret();
        assert!(!secret1.is_empty());
        // Each call generates a new UUID
        assert_ne!(secret1, secret2);
    }

    #[test]
    fn test_effective_secret_uses_provided_key() {
        let mut config = default_config();
        config.secret_key = "my-secret-key".to_string();
        assert_eq!(config.effective_secret(), "my-secret-key");
    }

    #[test]
    fn test_listen_addr_default() {
        let config = default_config();
        let addr = config.listen_addr();
        assert_eq!(addr.to_string(), "0.0.0.0:31337");
    }

    #[test]
    fn test_listen_addr_custom() {
        let mut config = default_config();
        config.hostname = "127.0.0.1".to_string();
        config.port = 8080;
        let addr = config.listen_addr();
        assert_eq!(addr.to_string(), "127.0.0.1:8080");
    }

    #[test]
    fn test_tls_config_none_when_not_set() {
        let config = default_config();
        let tls = config.tls_config().unwrap();
        assert!(tls.is_none());
    }

    #[test]
    fn test_tls_config_none_with_single_path() {
        let mut config = default_config();
        config.tls = Some(vec![PathBuf::from("cert.pem")]);
        let tls = config.tls_config().unwrap();
        assert!(tls.is_none());
    }
}
