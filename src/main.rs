use std::{env, path::PathBuf};
use ledge9_connector_sdk::ConnectorHost;
use ledge9_public_connectors::gmail::GmailConnector;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = env::var("CONNECTOR_HOST").unwrap_or_else(|_| "0.0.0.0".into());
    let port: u16 = env::var("CONNECTOR_PORT")
        .unwrap_or_else(|_| "8080".into())
        .parse()?;
    let state = PathBuf::from(
        env::var("CONNECTOR_STATE_FILE").unwrap_or_else(|_| "/data/gmail-connections.json".into()),
    );
    let mut builder = ConnectorHost::builder().connector(GmailConnector::load(state).await?);
    if let Ok(token) = env::var("CONNECTOR_AUTH_TOKEN") {
        builder = builder.token(token);
    }
    if let Ok(manifest) = env::var("CONNECTOR_MANIFEST_FILE") {
        builder = builder.remote_manifest(manifest);
    }
    let listener = TcpListener::bind((host.as_str(), port)).await?;
    builder.build()?.serve_tcp(listener).await?;
    Ok(())
}
