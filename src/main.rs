use ledge9_connector_sdk::{ConnectorHost, OutboundConnector, outbound_router};
use ledge9_public_connectors::{gmail::GmailConnector, google_calendar::GoogleCalendarOutbound};
use std::{env, path::PathBuf, sync::Arc};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = env::var("CONNECTOR_HOST").unwrap_or_else(|_| "0.0.0.0".into());
    let port: u16 = env::var("CONNECTOR_PORT")
        .unwrap_or_else(|_| "8080".into())
        .parse()?;
    if env::var("CONNECTOR_KIND").as_deref() == Ok("calendar") {
        let client_id = env::var("GOOGLE_CALENDAR_OAUTH_CLIENT_ID")?;
        let client_secret = env::var("GOOGLE_CALENDAR_OAUTH_CLIENT_SECRET")?;
        if client_id.trim().is_empty() || client_secret.trim().is_empty() {
            return Err("Google Calendar OAuth client credentials are empty".into());
        }
        let connector: Arc<dyn OutboundConnector> = Arc::new(GoogleCalendarOutbound::new(
            "https://www.googleapis.com",
            client_id,
            client_secret,
            "https://oauth2.googleapis.com/token",
        ));
        let listener = TcpListener::bind((host.as_str(), port)).await?;
        axum::serve(listener, outbound_router(connector)).await?;
        return Ok(());
    }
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
