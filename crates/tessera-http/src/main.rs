//! `tessera-http`: standalone OAuth 2.1 / OIDC identity and authorization server
//! plus `/healthz` and `/readyz`.

use anyhow::Context;
use clap::Parser;
use tessera_http::config::{HttpArgs, HttpConfig};
use tessera_http::server::serve;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-http",
    version,
    about = "Tessera OAuth 2.1 / OIDC identity and authorization server"
)]
struct Cli {
    #[command(flatten)]
    args: HttpArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tessera_observability::load_dotenv()?;
    let cli = Cli::parse();
    let config = HttpConfig::from_args(&cli.args)?;

    tessera_observability::init_logging(tessera_observability::DEFAULT_LOG_FILTER)?;

    let auth_config: tessera_auth::AuthConfig = serde_json::from_slice(
        &tokio::fs::read(&config.auth_config_file)
            .await
            .context("reading AUTH_CONFIG_FILE")?,
    )
    .map_err(|_| anyhow::anyhow!("invalid AUTH_CONFIG_FILE"))?;

    let mut aws_loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &config.endpoint_url {
        aws_loader = aws_loader.endpoint_url(endpoint);
    }
    let sdk = aws_loader.load().await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);

    let auth = tessera_auth::Auth::new(auth_config, db)?;

    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.set_keepalive(true)?;
    socket.bind(format!("0.0.0.0:{}", config.port).parse()?)?;
    let listener = socket
        .listen(1024)
        .with_context(|| format!("binding tessera-http port {}", config.port))?;
    let port = listener.local_addr()?.port();
    log::info!(port; "tessera-http listening");

    serve(listener, auth, shutdown_signal())
        .await
        .context("serving tessera-http")
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
    log::info!("shutdown requested; draining tessera-http");
}
