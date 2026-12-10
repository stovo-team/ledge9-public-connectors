//! Google Calendar outbound & user-OAuth connector for Ledge9.

use ledge9_connector_sdk::{
    ActionExecuteRequest, ConnectCallbackRequest, ConnectExchangeResult, OutboundConnector,
    OutboundConnectorError, OutboundConnectorManifest, async_trait,
};
use serde_json::{Value, json};

pub struct GoogleCalendarOutbound {
    client: reqwest::Client,
    api_base_url: String,
    oauth_client_id: String,
    oauth_client_secret: String,
    oauth_token_url: String,
}

impl GoogleCalendarOutbound {
    pub fn new(
        api_base_url: impl Into<String>,
        oauth_client_id: impl Into<String>,
        oauth_client_secret: impl Into<String>,
        oauth_token_url: impl Into<String>,
    ) -> Self {
        Self {
            client: reqwest::Client::new(),
            api_base_url: api_base_url.into().trim_end_matches('/').to_string(),
            oauth_client_id: oauth_client_id.into(),
            oauth_client_secret: oauth_client_secret.into(),
            oauth_token_url: oauth_token_url.into(),
        }
    }
}

#[async_trait]
impl OutboundConnector for GoogleCalendarOutbound {
    fn manifest(&self) -> OutboundConnectorManifest {
        OutboundConnectorManifest {
            schema_version: "v1".into(),
            connector_id: "calendar".into(),
            name: "Google Calendar".into(),
            auth_mode: "oauth2_user".into(),
            capabilities: vec![
                "calendar:create_event".into(),
                "calendar:cancel_event".into(),
            ],
        }
    }

    async fn connect_start_url(
        &self,
        _tenant_id: &str,
        state: &str,
        redirect_uri: &str,
    ) -> Result<String, OutboundConnectorError> {
        let mut url = url::Url::parse("https://accounts.google.com/o/oauth2/v2/auth")
            .map_err(|e| OutboundConnectorError::Upstream(e.to_string()))?;
        url.query_pairs_mut()
            .append_pair("client_id", &self.oauth_client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("response_type", "code")
            .append_pair("scope", "https://www.googleapis.com/auth/calendar.events")
            .append_pair("access_type", "offline")
            .append_pair("state", state);
        Ok(url.into())
    }

    async fn exchange_code(
        &self,
        req: ConnectCallbackRequest,
    ) -> Result<ConnectExchangeResult, OutboundConnectorError> {
        let resp = self
            .client
            .post(&self.oauth_token_url)
            .form(&[
                ("code", req.code.as_str()),
                ("client_id", self.oauth_client_id.as_str()),
                ("client_secret", self.oauth_client_secret.as_str()),
                ("redirect_uri", req.redirect_uri.as_str()),
                ("grant_type", "authorization_code"),
            ])
            .send()
            .await
            .map_err(|e| OutboundConnectorError::Upstream(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(OutboundConnectorError::Unauthorized(
                "google oauth exchange failed".into(),
            ));
        }
        let val: Value = resp
            .json()
            .await
            .map_err(|e| OutboundConnectorError::Upstream(e.to_string()))?;
        let access_token = val["access_token"]
            .as_str()
            .ok_or_else(|| OutboundConnectorError::Upstream("missing access_token".into()))?
            .to_string();
        Ok(ConnectExchangeResult {
            access_token,
            account_label: "Google Calendar".into(),
        })
    }

    async fn execute(
        &self,
        req: ActionExecuteRequest,
        user_bearer_token: &str,
    ) -> Result<Value, OutboundConnectorError> {
        match req.capability.as_str() {
            "calendar:create_event" => {
                let url = format!(
                    "{}/calendar/v3/calendars/{}/events",
                    self.api_base_url, req.target
                );
                let resp = self
                    .client
                    .post(&url)
                    .bearer_auth(user_bearer_token)
                    .json(&req.payload)
                    .send()
                    .await
                    .map_err(|e| OutboundConnectorError::Upstream(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(OutboundConnectorError::Upstream(format!(
                        "calendar api status {}",
                        resp.status()
                    )));
                }
                resp.json::<Value>()
                    .await
                    .map_err(|e| OutboundConnectorError::Upstream(e.to_string()))
            }
            "calendar:cancel_event" => {
                let event_id = req
                    .payload
                    .get("event_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        OutboundConnectorError::InvalidPayload("missing event_id".into())
                    })?;
                let url = format!(
                    "{}/calendar/v3/calendars/{}/events/{}",
                    self.api_base_url, req.target, event_id
                );
                let resp = self
                    .client
                    .delete(&url)
                    .bearer_auth(user_bearer_token)
                    .send()
                    .await
                    .map_err(|e| OutboundConnectorError::Upstream(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(OutboundConnectorError::Upstream(format!(
                        "calendar delete status {}",
                        resp.status()
                    )));
                }
                Ok(json!({ "deleted": true }))
            }
            other => Err(OutboundConnectorError::UnsupportedCapability(
                other.to_string(),
            )),
        }
    }
}
