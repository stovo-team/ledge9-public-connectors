use std::{
    collections::{HashMap, HashSet},
    fs,
    path::PathBuf,
};

use async_trait::async_trait;
use base64::{
    Engine as _,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, Duration, Utc};
use ledge9_connector_sdk::{
    AuthorizationDecision, AuthorizationOperation, BackfillResponse, CitationResolution, Connector,
    ConnectorError, EventsResponse, ResourceSnapshot, ScopeItem, SourceEvent, SourceEventKind,
    TextLocator,
};
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex, RwLock},
    time::Instant,
};
use uuid::Uuid;

const READ: &str = "https://www.googleapis.com/auth/gmail.readonly";
const COMPOSE: &str = "https://www.googleapis.com/auth/gmail.compose";
const SEND: &str = "https://www.googleapis.com/auth/gmail.send";
const MAX_TEXT_CHARS: usize = 200_000;
const MAX_ATTACHMENT_BYTES: u64 = 25 * 1024 * 1024;
// Gmail documents 6,000 user quota units/minute; target 80% to leave headroom.
const GMAIL_QUOTA_UNITS_PER_MINUTE: u64 = 4_800;
const GMAIL_MIN_REQUEST_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
const MAX_RETRY_AFTER_SECS: u64 = 300;

fn gmail_api_operation(path: &str) -> &'static str {
    let mut segments = path.split('/');
    match (segments.next().unwrap_or_default(), segments.next()) {
        ("messages", Some(_)) => "messages.get",
        ("messages", None) => "messages.list",
        ("history", _) => "history.list",
        ("threads", Some(_)) => "threads.get",
        ("threads", None) => "threads.list",
        ("drafts", Some(_)) => "drafts.get",
        ("drafts", None) => "drafts.list",
        ("labels", _) => "labels.list",
        _ => "other",
    }
}

fn safe_provider_label(value: &str) -> Option<&str> {
    (!value.is_empty()
        && value.len() <= 80
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')))
    .then_some(value)
}

fn format_gmail_upstream_rate_limit_log(
    method: &Method,
    path: &str,
    upstream_status: StatusCode,
    payload: &Value,
    retry_after_seconds: u64,
    attempt: usize,
    retrying: bool,
) -> Value {
    let error = &payload["error"];
    let provider_error_status = error["status"].as_str().and_then(safe_provider_label);
    let provider_error_reason = error["errors"][0]["reason"]
        .as_str()
        .and_then(safe_provider_label);
    json!({
        "event": "gmail_upstream_rate_limited",
        "method": method.as_str(),
        "operation": gmail_api_operation(path),
        "upstream_http_status": upstream_status.as_u16(),
        "upstream_error_code": error["code"].as_i64(),
        "upstream_error_status": provider_error_status,
        "upstream_error_reason": provider_error_reason,
        "retry_after_seconds": retry_after_seconds,
        "attempt": attempt,
        "retrying": retrying,
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GmailConnection {
    pub tenant_id: String,
    pub principal_id: String,
    pub connection_id: String,
    pub email_address: String,
    pub client_id: String,
    pub client_secret: String,
    pub access_token: String,
    pub refresh_token: String,
    pub token_expiry: DateTime<Utc>,
    #[serde(default)]
    pub granted_scopes: Vec<String>,
    #[serde(default)]
    pub last_history_id: Option<String>,
    #[serde(default)]
    pub allow_send_policy: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Attachment {
    attachment_id: String,
    filename: String,
    mime_type: String,
    size_bytes: u64,
}
#[derive(Clone, Debug)]
struct Message {
    id: String,
    thread: String,
    history: String,
    labels: Vec<String>,
    subject: String,
    sender: String,
    to: Vec<String>,
    cc: Vec<String>,
    date: DateTime<Utc>,
    body: String,
    attachments: Vec<Attachment>,
}
#[derive(Clone, Debug)]
struct HistoryItem {
    history: String,
    id: String,
    thread: String,
    event: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Cursor {
    history: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page: Option<String>,
    #[serde(default)]
    sequence: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct BackfillCursor {
    page: String,
    fence: String,
}
fn gmail_request_interval(quota_units: u64) -> std::time::Duration {
    let interval_ms = quota_units
        .saturating_mul(60_000)
        .div_ceil(GMAIL_QUOTA_UNITS_PER_MINUTE);
    GMAIL_MIN_REQUEST_INTERVAL.max(std::time::Duration::from_millis(interval_ms))
}

fn gmail_rate_limit_key(config: &GmailConnection) -> (String, String) {
    (
        "gmail.googleapis.com".to_owned(),
        config.email_address.to_ascii_lowercase(),
    )
}
type Connections = HashMap<(String, String), GmailConnection>;

#[derive(Clone, Copy)]
struct RequestGate {
    next_request_at: Instant,
    cooldown_until: Instant,
}

pub struct GmailConnector {
    path: PathBuf,
    connections: RwLock<Connections>,
    connection_mutations: Mutex<()>,
    request_gates: Mutex<HashMap<(String, String), RequestGate>>,
    http: Client,
    sent_keys: RwLock<HashSet<String>>,
}
impl GmailConnector {
    pub async fn load(path: impl Into<PathBuf>) -> Result<Self, Box<dyn std::error::Error>> {
        let path = path.into();
        let mut entries = Connections::new();
        if path.exists() {
            for row in serde_json::from_slice::<Vec<GmailConnection>>(&fs::read(&path)?)? {
                entries.insert((row.tenant_id.clone(), row.connection_id.clone()), row);
            }
        }
        Ok(Self {
            path,
            connections: RwLock::new(entries),
            connection_mutations: Mutex::new(()),
            request_gates: Mutex::new(HashMap::new()),
            http: Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
            sent_keys: RwLock::new(HashSet::new()),
        })
    }
    async fn save(&self) -> Result<(), ConnectorError> {
        let rows: Vec<_> = self.connections.read().await.values().cloned().collect();
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(internal)?;
        }
        let temp = self.path.with_extension("json.tmp");
        fs::write(&temp, serde_json::to_vec(&rows).map_err(internal)?).map_err(internal)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&temp, fs::Permissions::from_mode(0o600)).map_err(internal)?;
        }
        fs::rename(temp, &self.path).map_err(internal)?;
        Ok(())
    }
    async fn persist_refreshed_connection(
        &self,
        config: GmailConnection,
    ) -> Result<(), ConnectorError> {
        let _mutation = self.connection_mutations.lock().await;
        let key = (config.tenant_id.clone(), config.connection_id.clone());
        let mut rows = self.connections.write().await;
        if !rows.contains_key(&key) {
            return Err(ConnectorError::not_found("Gmail connection not found"));
        }
        rows.insert(key, config);
        drop(rows);
        self.save().await
    }
    async fn config(
        &self,
        tenant: Option<&str>,
        connection: Option<&str>,
    ) -> Result<GmailConnection, ConnectorError> {
        let rows = self.connections.read().await;
        let key = match (tenant, connection) {
            (Some(t), Some(c)) => (t.to_owned(), c.to_owned()),
            _ if rows.len() == 1 => rows
                .keys()
                .next()
                .cloned()
                .ok_or_else(|| ConnectorError::not_found("Gmail connection not found"))?,
            _ => {
                return Err(ConnectorError::bad_request(
                    "tenant_id and connection_id are required to select a Gmail connection",
                ));
            }
        };
        rows.get(&key)
            .cloned()
            .ok_or_else(|| ConnectorError::not_found("Gmail connection not found"))
    }
    async fn token(&self, mut config: GmailConnection) -> Result<GmailConnection, ConnectorError> {
        if config.token_expiry > Utc::now() + Duration::seconds(60) {
            return Ok(config);
        }
        let res = self
            .http
            .post("https://oauth2.googleapis.com/token")
            .form(&[
                ("client_id", config.client_id.as_str()),
                ("client_secret", config.client_secret.as_str()),
                ("refresh_token", config.refresh_token.as_str()),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await
            .map_err(|_| ConnectorError::internal("Gmail token refresh transport failure"))?;
        if !res.status().is_success() {
            return Err(ConnectorError::new(401, "Gmail OAuth token refresh failed"));
        }
        let body: Value = res.json().await.map_err(internal)?;
        config.access_token = body["access_token"]
            .as_str()
            .ok_or_else(|| ConnectorError::internal("OAuth response missing access_token"))?
            .to_owned();
        config.token_expiry =
            Utc::now() + Duration::seconds(body["expires_in"].as_i64().unwrap_or(3600).max(0));
        self.persist_refreshed_connection(config.clone()).await?;
        Ok(config)
    }
    async fn wait_for_api_slot(&self, config: &GmailConnection, quota_units: u64) {
        let key = gmail_rate_limit_key(config);
        let interval = gmail_request_interval(quota_units);
        loop {
            let ready_at = {
                let mut gates = self.request_gates.lock().await;
                let now = Instant::now();
                gates.retain(|_, gate| gate.next_request_at > now || gate.cooldown_until > now);
                let gate = gates.entry(key.clone()).or_insert(RequestGate {
                    next_request_at: now,
                    cooldown_until: now,
                });
                let ready_at = gate.next_request_at.max(gate.cooldown_until);
                if ready_at <= now {
                    gate.next_request_at = now + interval;
                    return;
                }
                ready_at
            };
            tokio::time::sleep_until(ready_at).await;
        }
    }
    async fn defer_api_requests(&self, config: &GmailConnection, delay: std::time::Duration) {
        let key = gmail_rate_limit_key(config);
        let mut gates = self.request_gates.lock().await;
        let now = Instant::now();
        let gate = gates.entry(key).or_insert(RequestGate {
            next_request_at: now,
            cooldown_until: now,
        });
        gate.cooldown_until = gate.cooldown_until.max(now + delay);
    }
    async fn request(
        &self,
        config: &GmailConnection,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
        quota_units: u64,
    ) -> Result<Value, ConnectorError> {
        let mut config = self.token(config.clone()).await?;
        let url = format!(
            "https://gmail.googleapis.com/gmail/v1/users/me/{}",
            path.trim_start_matches('/')
        );
        for attempt in 0..3 {
            let mut req = self
                .http
                .request(method.clone(), &url)
                .bearer_auth(&config.access_token)
                .query(query);
            if let Some(payload) = &body {
                req = req.json(payload)
            }
            self.wait_for_api_slot(&config, quota_units).await;
            let res = match req.send().await {
                Ok(response) => response,
                Err(_) if attempt < 2 => {
                    tokio::time::sleep(std::time::Duration::from_millis(500 * (1 << attempt)))
                        .await;
                    continue;
                }
                Err(_) => return Err(ConnectorError::internal("Gmail API transport failure")),
            };
            let upstream_status = res.status();
            if upstream_status == StatusCode::TOO_MANY_REQUESTS {
                let retry_after_seconds = res
                    .headers()
                    .get("Retry-After")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(1u64 << attempt)
                    .clamp(1, MAX_RETRY_AFTER_SECS);
                let payload = res.json::<Value>().await.unwrap_or(Value::Null);
                let delay = std::time::Duration::from_secs(retry_after_seconds);
                self.defer_api_requests(&config, delay).await;
                eprintln!(
                    "{}",
                    format_gmail_upstream_rate_limit_log(
                        &method,
                        path,
                        upstream_status,
                        &payload,
                        retry_after_seconds,
                        attempt + 1,
                        attempt < 2,
                    )
                );
                if attempt < 2 {
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(ConnectorError::new(429, "Gmail API returned HTTP 429"));
            }
            if upstream_status == StatusCode::SERVICE_UNAVAILABLE {
                let delay = res
                    .headers()
                    .get("Retry-After")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(1u64 << attempt)
                    .clamp(1, MAX_RETRY_AFTER_SECS);
                let delay = std::time::Duration::from_secs(delay);
                self.defer_api_requests(&config, delay).await;
                if attempt < 2 {
                    tokio::time::sleep(delay).await;
                    continue;
                }
            }
            if res.status() == StatusCode::NOT_FOUND && path.starts_with("history") {
                return Err(ConnectorError::new(
                    409,
                    "Gmail history cursor expired; full mailbox backfill required",
                ));
            }
            if res.status() == StatusCode::UNAUTHORIZED {
                if attempt == 0 {
                    config.token_expiry = Utc::now() - Duration::seconds(1);
                    config = self.token(config).await?;
                    continue;
                }
                return Err(ConnectorError::new(401, "Gmail authorization revoked"));
            }
            if res.status() == StatusCode::FORBIDDEN {
                let retry_after = res
                    .headers()
                    .get("Retry-After")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("60")
                    .to_owned();
                let payload = res.json::<Value>().await.unwrap_or(Value::Null);
                let reason = payload
                    .pointer("/error/errors/0/reason")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if [
                    "quotaExceeded",
                    "rateLimitExceeded",
                    "userRateLimitExceeded",
                ]
                .contains(&reason)
                {
                    let delay = retry_after
                        .parse::<u64>()
                        .unwrap_or(60)
                        .clamp(1, MAX_RETRY_AFTER_SECS);
                    eprintln!(
                        "{}",
                        format_gmail_upstream_rate_limit_log(
                            &method,
                            path,
                            StatusCode::FORBIDDEN,
                            &payload,
                            delay,
                            attempt + 1,
                            false,
                        )
                    );
                    self.defer_api_requests(&config, std::time::Duration::from_secs(delay))
                        .await;
                    return Err(ConnectorError::new(
                        429,
                        format!("Gmail API quota exceeded; retry after {delay} seconds"),
                    ));
                }
                return Err(ConnectorError::new(403, "Gmail API access denied"));
            }
            if !res.status().is_success() {
                return Err(ConnectorError::new(
                    res.status().as_u16(),
                    format!("Gmail API returned HTTP {}", res.status().as_u16()),
                ));
            }
            return res.json().await.map_err(internal);
        }
        Err(ConnectorError::new(
            429,
            "Gmail API quota retry limit exceeded",
        ))
    }
    async fn require_scope(&self, c: &GmailConnection, scope: &str) -> Result<(), ConnectorError> {
        if c.granted_scopes.iter().any(|s| s == scope) {
            Ok(())
        } else {
            Err(ConnectorError::new(
                403,
                "Required Gmail OAuth scope is missing",
            ))
        }
    }
    async fn page_ids(
        &self,
        c: &GmailConnection,
        page: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<(String, String)>, Option<String>), ConnectorError> {
        self.require_scope(c, READ).await?;
        let mut q = vec![("maxResults", limit.clamp(1, 500).to_string())];
        if let Some(p) = page {
            q.push(("pageToken", p.into()))
        }
        let v = self
            .request(c, Method::GET, "messages", &q, None, 5)
            .await?;
        Ok((
            v["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|x| {
                    let id = x["id"].as_str()?;
                    let thread_id = x["threadId"]
                        .as_str()
                        .filter(|value| !value.is_empty())
                        .unwrap_or(id);
                    Some((id.to_owned(), thread_id.to_owned()))
                })
                .collect(),
            v["nextPageToken"].as_str().map(str::to_owned),
        ))
    }
    async fn get_message(&self, c: &GmailConnection, id: &str) -> Result<Message, ConnectorError> {
        self.require_scope(c, READ).await?;
        let v = self
            .request(
                c,
                Method::GET,
                &format!("messages/{id}"),
                &[("format", "full".into())],
                None,
                60,
            )
            .await?;
        parse_message(&v)
    }
    fn snapshot_for(&self, c: &GmailConnection, m: Message) -> ResourceSnapshot {
        let metadata = json!({"thread_id":m.thread,"subject":m.subject,"from":m.sender,"to":m.to,"cc":m.cc,"labels":m.labels,"attachments":m.attachments,"container_id":format!("thread_{}",m.thread)});
        ResourceSnapshot {
            tenant_id: c.tenant_id.clone(),
            connection_id: c.connection_id.clone(),
            resource_id: format!("msg_{}", m.id),
            revision_id: m.history.clone(),
            content_revision_id: m.history.clone(),
            metadata_revision_id: m.history,
            observed_at: m.date,
            content: m.body,
            metadata,
        }
    }
    fn backfill_reference_snapshot(
        &self,
        c: &GmailConnection,
        message_id: &str,
        thread_id: &str,
        revision_id: &str,
    ) -> ResourceSnapshot {
        let thread_id = if thread_id.is_empty() {
            message_id
        } else {
            thread_id
        };
        ResourceSnapshot {
            tenant_id: c.tenant_id.clone(),
            connection_id: c.connection_id.clone(),
            resource_id: format!("msg_{message_id}"),
            revision_id: revision_id.to_owned(),
            content_revision_id: revision_id.to_owned(),
            metadata_revision_id: revision_id.to_owned(),
            observed_at: Utc::now(),
            content: String::new(),
            metadata: json!({"container_id": format!("thread_{thread_id}")}),
        }
    }
    async fn history(
        &self,
        c: &GmailConnection,
        cursor: &Cursor,
        limit: u32,
    ) -> Result<(Vec<HistoryItem>, Option<String>, String), ConnectorError> {
        self.require_scope(c, READ).await?;
        let mut q = vec![
            ("startHistoryId", cursor.history.clone()),
            ("maxResults", limit.clamp(1, 500).to_string()),
        ];
        if let Some(p) = &cursor.page {
            q.push(("pageToken", p.clone()))
        }
        let v = self.request(c, Method::GET, "history", &q, None, 2).await?;
        let current = v["historyId"]
            .as_str()
            .unwrap_or(&cursor.history)
            .to_owned();
        let mut items = Vec::new();
        for rec in v["history"].as_array().into_iter().flatten() {
            let h = rec["id"].as_str().unwrap_or(&current).to_owned();
            for (key, event) in [
                ("messagesAdded", "messageAdded"),
                ("messagesDeleted", "messageDeleted"),
                ("labelsAdded", "labelsChanged"),
                ("labelsRemoved", "labelsChanged"),
            ] {
                for item in rec[key].as_array().into_iter().flatten() {
                    let m = &item["message"];
                    items.push(HistoryItem {
                        history: h.clone(),
                        id: m["id"].as_str().unwrap_or_default().to_owned(),
                        thread: m["threadId"].as_str().unwrap_or_default().to_owned(),
                        event: event.into(),
                    });
                }
            }
        }
        Ok((
            items,
            v["nextPageToken"].as_str().map(str::to_owned),
            current,
        ))
    }
}

#[async_trait]
impl Connector for GmailConnector {
    fn kind(&self) -> &'static str {
        "gmail"
    }
    fn principal_for(&self, tenant: &str, connection: &str) -> Option<String> {
        self.connections
            .try_read()
            .ok()?
            .get(&(tenant.into(), connection.into()))
            .map(|x| x.principal_id.clone())
    }
    async fn scopes(&self) -> Result<Vec<ScopeItem>, ConnectorError> {
        Ok(self
            .connections
            .read()
            .await
            .values()
            .map(|c| ScopeItem {
                tenant_id: c.tenant_id.clone(),
                connection_id: c.connection_id.clone(),
                principal_id: Some(c.principal_id.clone()),
            })
            .collect())
    }
    async fn begin_backfill(
        &self,
        t: &str,
        cid: &str,
        size: u32,
    ) -> Result<BackfillResponse, ConnectorError> {
        let c = self.config(Some(t), Some(cid)).await?;
        self.require_scope(&c, READ).await?;
        let fence = self
            .request(&c, Method::GET, "profile", &[], None, 1)
            .await?["historyId"]
            .as_str()
            .ok_or_else(|| ConnectorError::internal("Gmail profile missing historyId"))?
            .to_owned();
        let (ids, next) = self.page_ids(&c, None, size).await?;
        let mut snapshots = Vec::new();
        for (id, thread_id) in ids {
            snapshots.push(self.backfill_reference_snapshot(&c, &id, &thread_id, &fence))
        }
        Ok(BackfillResponse {
            snapshots,
            cursor: next.map(|p| {
                encode(&BackfillCursor {
                    page: p,
                    fence: fence.clone(),
                })
            }),
            fence_cursor: Some(enc(&Cursor {
                history: fence,
                page: None,
                sequence: 0,
            })),
            scope_reset: true,
            backfill_id: Some(Uuid::new_v4().simple().to_string()),
        })
    }
    async fn continue_backfill(
        &self,
        cursor: &str,
        size: u32,
        backfill: Option<&str>,
        t: Option<&str>,
        cid: Option<&str>,
    ) -> Result<BackfillResponse, ConnectorError> {
        let position: BackfillCursor = decode(cursor)?;
        let c = self.config(t, cid).await?;
        let (ids, next) = self.page_ids(&c, Some(&position.page), size).await?;
        let mut snapshots = Vec::new();
        for (id, thread_id) in ids {
            snapshots.push(self.backfill_reference_snapshot(&c, &id, &thread_id, &position.fence))
        }
        Ok(BackfillResponse {
            snapshots,
            cursor: next.map(|p| {
                encode(&BackfillCursor {
                    page: p,
                    fence: position.fence.clone(),
                })
            }),
            fence_cursor: Some(enc(&Cursor {
                history: position.fence,
                page: None,
                sequence: 0,
            })),
            scope_reset: false,
            backfill_id: backfill.map(str::to_owned),
        })
    }
    async fn events(
        &self,
        cursor: &str,
        limit: u32,
        t: Option<&str>,
        cid: Option<&str>,
    ) -> Result<EventsResponse, ConnectorError> {
        let mut pos = dec(cursor)?;
        let c = self.config(t, cid).await?;
        let (mut items, mut next, mut current) = self.history(&c, &pos, limit).await?;
        while items.is_empty() && next.is_some() {
            pos.page = next.clone();
            (items, next, current) = self.history(&c, &pos, limit).await?;
        }
        let now = Utc::now();
        let mut events = Vec::new();
        for item in items {
            pos.sequence += 1;
            let kind = match item.event.as_str() {
                "messageAdded" => SourceEventKind::Create,
                "messageDeleted" => SourceEventKind::Delete,
                _ => SourceEventKind::Update,
            };
            events.push(SourceEvent {
                schema_version: "v1".into(),
                event_id: format!("evt_{}_{}_{}", item.history, item.id, pos.sequence),
                tenant_id: c.tenant_id.clone(),
                connection_id: c.connection_id.clone(),
                resource_id: format!("msg_{}", item.id),
                revision_id: item.history.clone(),
                order_token: format!("{}:{}", item.history, pos.sequence),
                source_sequence: pos.sequence,
                container_id: format!("thread_{}", item.thread),
                observed_at: now,
                kind,
                policy_refs: vec![],
                tombstone: Some(kind == SourceEventKind::Delete),
            })
        }
        let has_more = next.is_some();
        let had_events = !events.is_empty();
        if let Some(p) = next {
            pos.page = Some(p)
        } else if !events.is_empty() {
            pos.history = current;
            pos.page = None
        }
        Ok(EventsResponse {
            events,
            cursor: if has_more || had_events {
                enc(&pos)
            } else {
                cursor.into()
            },
            has_more,
        })
    }
    async fn changes(
        &self,
        _t: &str,
        _cid: &str,
        _after: i64,
        _limit: u32,
    ) -> Result<Vec<SourceEvent>, ConnectorError> {
        Ok(vec![])
    }
    async fn snapshot(
        &self,
        r: &str,
        rev: &str,
        t: Option<&str>,
        cid: Option<&str>,
    ) -> Result<ResourceSnapshot, ConnectorError> {
        let c = self.config(t, cid).await?;
        let id = r.strip_prefix("msg_").unwrap_or(r);
        let mut snapshot = self.snapshot_for(&c, self.get_message(&c, id).await?);
        snapshot.revision_id = rev.to_owned();
        snapshot.content_revision_id = rev.to_owned();
        snapshot.metadata_revision_id = rev.to_owned();
        Ok(snapshot)
    }
    async fn authorize(
        &self,
        p: &str,
        _op: AuthorizationOperation,
        ids: &[String],
        t: Option<&str>,
        cid: Option<&str>,
    ) -> Result<Vec<AuthorizationDecision>, ConnectorError> {
        let c = self.config(t, cid).await?;
        let allowed = !p.is_empty() && p == c.principal_id;
        Ok(ids
            .iter()
            .map(|id| AuthorizationDecision {
                resource_id: id.clone(),
                allowed,
                reason: Some(
                    if allowed {
                        "authorized_mailbox_accessor"
                    } else {
                        "unauthorized_principal"
                    }
                    .into(),
                ),
                policy_revision: "1".into(),
            })
            .collect())
    }
    async fn resolve_citation(
        &self,
        r: &str,
        rev: &str,
        _loc: TextLocator,
        t: Option<&str>,
        cid: Option<&str>,
    ) -> Result<CitationResolution, ConnectorError> {
        let _ = self.config(t, cid).await?;
        let id = r.strip_prefix("msg_").unwrap_or(r);
        Ok(CitationResolution {
            resource_id: r.into(),
            revision_id: rev.into(),
            url: format!("https://mail.google.com/mail/u/0/#all/{id}"),
            title: format!("Gmail message {id}"),
            snippet: String::new(),
        })
    }
    async fn extension(
        &self,
        method: &str,
        path: &str,
        query: &str,
        body: Value,
    ) -> Result<Value, ConnectorError> {
        if path == "connections" && method == "GET" {
            let params: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect();
            let tenant = params
                .get("tenant_id")
                .filter(|value| !value.is_empty())
                .ok_or_else(|| ConnectorError::bad_request("tenant_id is required"))?;
            let rows = self.connections.read().await;
            let values:Vec<_>=rows.values().filter(|c|tenant==&c.tenant_id).map(|c|json!({"connection_id":c.connection_id,"email_address":c.email_address,"principal_id":c.principal_id,"granted_scopes":c.granted_scopes})).collect();
            return Ok(json!({"connections":values}));
        }
        if path == "connections" && method == "POST" {
            let c: GmailConnection = serde_json::from_value(body)
                .map_err(|e| ConnectorError::bad_request(e.to_string()))?;
            if c.tenant_id.is_empty()
                || c.connection_id.is_empty()
                || c.principal_id.is_empty()
                || c.refresh_token.is_empty()
            {
                return Err(ConnectorError::bad_request(
                    "tenant, principal, connection and refresh token are required",
                ));
            }
            let _mutation = self.connection_mutations.lock().await;
            self.connections
                .write()
                .await
                .insert((c.tenant_id.clone(), c.connection_id.clone()), c.clone());
            self.save().await?;
            return Ok(
                json!({"connected":true,"tenant_id":c.tenant_id,"connection_id":c.connection_id,"email_address":c.email_address}),
            );
        }
        if method == "DELETE" && path.starts_with("connections/") {
            let parts: Vec<_> = path.split('/').collect();
            if parts.len() != 3 {
                return Err(ConnectorError::bad_request(
                    "expected /connections/{tenant_id}/{connection_id}",
                ));
            }
            let _mutation = self.connection_mutations.lock().await;
            let mut rows = self.connections.write().await;
            rows.remove(&(parts[1].to_owned(), parts[2].to_owned()));
            drop(rows);
            self.save().await?;
            return Ok(json!({"connected":false,"tenant_id":parts[1],"connection_id":parts[2]}));
        }
        if method == "POST" && matches!(path, "actions/drafts" | "actions/send") {
            let tenant = body["tenant_id"].as_str();
            let connection = body["connection_id"].as_str();
            let config = self.config(tenant, connection).await?;
            let recipients: Vec<String> = body["to"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            if recipients.is_empty() {
                return Err(ConnectorError::bad_request(
                    "at least one recipient is required",
                ));
            }
            let subject = body["subject"]
                .as_str()
                .unwrap_or_default()
                .replace(['\r', '\n'], " ");
            let text = body["body_text"].as_str().unwrap_or_default();
            let mut raw = format!(
                "To: {}\r\nSubject: {}\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n",
                recipients.join(", "),
                subject
            );
            if let Some(id) = body["in_reply_to_message_id"].as_str() {
                raw.push_str(&format!(
                    "In-Reply-To: <{}>\r\nReferences: <{}>\r\n",
                    id.replace(['\r', '\n', '<', '>'], ""),
                    id.replace(['\r', '\n', '<', '>'], "")
                ));
            }
            raw.push_str("\r\n");
            raw.push_str(text);
            let encoded = URL_SAFE_NO_PAD.encode(raw.as_bytes());
            if path == "actions/drafts" {
                self.require_scope(&config, COMPOSE).await.or_else(|e| {
                    if config.granted_scopes.iter().any(|s| s == SEND) {
                        Ok(())
                    } else {
                        Err(e)
                    }
                })?;
                let mut message = json!({"raw":encoded});
                if let Some(thread) = body["thread_id"].as_str() {
                    message["threadId"] = json!(thread)
                }
                let result = self
                    .request(
                        &config,
                        Method::POST,
                        "drafts",
                        &[],
                        Some(json!({"message":message})),
                        10,
                    )
                    .await?;
                return Ok(
                    json!({"draft_id":result["id"].as_str().unwrap_or_default(),"message_id":result["message"]["id"].as_str().unwrap_or_default()}),
                );
            }
            if !config.allow_send_policy {
                return Err(ConnectorError::new(
                    403,
                    "Sending email is blocked by connector policy",
                ));
            }
            self.require_scope(&config, SEND).await?;
            let key = body["idempotency_key"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| ConnectorError::bad_request("idempotency_key is required"))?;
            if self.sent_keys.read().await.contains(key) {
                return Ok(json!({"status":"duplicate_suppressed","idempotency_key":key}));
            }
            let mut payload = json!({"raw":encoded});
            if let Some(thread) = body["thread_id"].as_str() {
                payload["threadId"] = json!(thread)
            }
            let result = self
                .request(
                    &config,
                    Method::POST,
                    "messages/send",
                    &[],
                    Some(payload),
                    100,
                )
                .await?;
            self.sent_keys.write().await.insert(key.to_owned());
            return Ok(
                json!({"message_id":result["id"].as_str().unwrap_or_default(),"thread_id":result["threadId"].as_str().unwrap_or_default()}),
            );
        }
        Err(ConnectorError::not_found("Not Found"))
    }
}

fn internal(e: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::internal(e.to_string())
}
fn enc(c: &Cursor) -> String {
    encode(c)
}
fn encode<T: Serialize>(value: &T) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(value).unwrap_or_default())
}
fn decode<T: for<'de> Deserialize<'de>>(s: &str) -> Result<T, ConnectorError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(s)
        .map_err(|_| ConnectorError::bad_request("invalid Gmail cursor"))?;
    serde_json::from_slice(&bytes).map_err(|_| ConnectorError::bad_request("invalid Gmail cursor"))
}
fn dec(s: &str) -> Result<Cursor, ConnectorError> {
    decode(s)
}
fn parse_message(v: &Value) -> Result<Message, ConnectorError> {
    let id = v["id"].as_str().unwrap_or_default().to_owned();
    let thread = v["threadId"].as_str().unwrap_or_default().to_owned();
    let history = v["historyId"].as_str().unwrap_or("0").to_owned();
    let mut subject = String::new();
    let mut sender = String::new();
    let mut to = Vec::new();
    let mut cc = Vec::new();
    for h in v["payload"]["headers"].as_array().into_iter().flatten() {
        let n = h["name"].as_str().unwrap_or_default().to_ascii_lowercase();
        let val = h["value"].as_str().unwrap_or_default().to_owned();
        match n.as_str() {
            "subject" => subject = val,
            "from" => sender = val,
            "to" => to = val.split(',').map(|x| x.trim().to_owned()).collect(),
            "cc" => cc = val.split(',').map(|x| x.trim().to_owned()).collect(),
            _ => {}
        }
    }
    let mut body_parts = Vec::new();
    let mut attachments = Vec::new();
    collect_parts(&v["payload"], &mut body_parts, &mut attachments);
    let mut body = body_parts.join("\n\n").trim().to_owned();
    let snippet = v["snippet"].as_str().unwrap_or_default().to_owned();
    if body.is_empty() {
        body = snippet.clone()
    }
    if body.chars().count() > MAX_TEXT_CHARS {
        body = body.chars().take(MAX_TEXT_CHARS).collect::<String>()
            + "\n...[TRUNCATED: Exceeded 200KB limit]"
    }
    let millis = v["internalDate"]
        .as_str()
        .and_then(|x| x.parse::<i64>().ok())
        .unwrap_or(0);
    let date = DateTime::from_timestamp_millis(millis).unwrap_or_else(Utc::now);
    Ok(Message {
        id,
        thread,
        history,
        labels: v["labelIds"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str().map(str::to_owned))
            .collect(),
        subject,
        sender,
        to,
        cc,
        date,
        body,
        attachments,
    })
}
fn collect_parts(part: &Value, bodies: &mut Vec<String>, attachments: &mut Vec<Attachment>) {
    let mime = part["mimeType"]
        .as_str()
        .unwrap_or("application/octet-stream");
    let filename = part["filename"].as_str().unwrap_or_default();
    let size = part["body"]["size"].as_u64().unwrap_or(0);
    if !filename.is_empty() {
        attachments.push(Attachment {
            attachment_id: part["body"]["attachmentId"]
                .as_str()
                .unwrap_or("attachment")
                .to_owned(),
            filename: filename.chars().take(255).collect(),
            mime_type: mime.to_owned(),
            size_bytes: size.min(MAX_ATTACHMENT_BYTES),
        });
    } else if let Some(data) = part["body"]["data"].as_str()
        && let Ok(bytes) = URL_SAFE_NO_PAD
            .decode(data)
            .or_else(|_| URL_SAFE.decode(data))
    {
        let text = String::from_utf8_lossy(&bytes).into_owned();
        if mime == "text/plain" {
            bodies.push(text)
        } else if mime == "text/html" && bodies.is_empty() {
            bodies.push(strip_html(&text))
        }
    }
    for child in part["parts"].as_array().into_iter().flatten() {
        collect_parts(child, bodies, attachments)
    }
}
fn strip_html(html: &str) -> String {
    let mut out = String::new();
    let mut tag = false;
    for ch in html.chars() {
        match ch {
            '<' => tag = true,
            '>' => {
                tag = false;
                out.push(' ')
            }
            _ if !tag => out.push(ch),
            _ => {}
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_rate_limit_log_identifies_gmail_operation_and_quota_reason() {
        let payload = json!({
            "error": {
                "code": 403,
                "status": "PERMISSION_DENIED",
                "errors": [{"reason": "userRateLimitExceeded", "message": "private details"}]
            }
        });
        let log = format_gmail_upstream_rate_limit_log(
            &Method::GET,
            "messages/private-message-id",
            StatusCode::FORBIDDEN,
            &payload,
            60,
            3,
            false,
        );
        let serialized = log.to_string();

        assert_eq!(log["event"], "gmail_upstream_rate_limited");
        assert_eq!(log["operation"], "messages.get");
        assert_eq!(log["upstream_http_status"], 403);
        assert_eq!(log["upstream_error_code"], 403);
        assert_eq!(log["upstream_error_status"], "PERMISSION_DENIED");
        assert_eq!(log["upstream_error_reason"], "userRateLimitExceeded");
        assert_eq!(log["retry_after_seconds"], 60);
        assert!(!serialized.contains("private-message-id"));
        assert!(!serialized.contains("private details"));
    }

    #[test]
    fn upstream_429_log_includes_status_and_retry_attempt() {
        let payload = json!({
            "error": {
                "code": 429,
                "status": "RESOURCE_EXHAUSTED",
                "errors": [{"reason": "rateLimitExceeded"}]
            }
        });
        let log = format_gmail_upstream_rate_limit_log(
            &Method::GET,
            "messages",
            StatusCode::TOO_MANY_REQUESTS,
            &payload,
            60,
            2,
            false,
        );

        assert_eq!(log["operation"], "messages.list");
        assert_eq!(log["upstream_http_status"], 429);
        assert_eq!(log["upstream_error_reason"], "rateLimitExceeded");
        assert_eq!(log["retry_after_seconds"], 60);
        assert_eq!(log["attempt"], 2);
        assert_eq!(log["retrying"], false);
    }

    #[test]
    fn gmail_api_operation_distinguishes_list_from_get_without_logging_ids() {
        assert_eq!(gmail_api_operation("messages"), "messages.list");
        assert_eq!(gmail_api_operation("messages/message-id"), "messages.get");
    }

    fn test_connection() -> GmailConnection {
        GmailConnection {
            tenant_id: "tenant-a".into(),
            principal_id: "principal-a".into(),
            connection_id: "conn-a".into(),
            email_address: "person@example.com".into(),
            client_id: "client".into(),
            client_secret: "secret".into(),
            access_token: "access".into(),
            refresh_token: "refresh".into(),
            token_expiry: Utc::now() + Duration::hours(1),
            granted_scopes: vec![READ.into()],
            last_history_id: Some("10".into()),
            allow_send_policy: false,
        }
    }

    #[test]
    fn cursor_round_trip_and_invalid_cursor() {
        let c = Cursor {
            history: "123".into(),
            page: Some("next".into()),
            sequence: 4,
        };
        assert_eq!(dec(&enc(&c)).unwrap().sequence, 4);
        assert!(dec("not-base64!").is_err());
        let backfill = BackfillCursor {
            page: "page-token".into(),
            fence: "400".into(),
        };
        let wire: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encode(&backfill)).unwrap()).unwrap();
        assert_eq!(wire, json!({"page":"page-token","fence":"400"}));
    }
    #[test]
    fn message_parsing_bounds_and_trashes() {
        let mut v = json!({"id":"m1","threadId":"t1","historyId":"9","labelIds":["TRASH"],"internalDate":"0","payload":{"mimeType":"text/plain","headers":[{"name":"Subject","value":"Hi"}],"body":{"data":URL_SAFE_NO_PAD.encode("hello")}}});
        let msg = parse_message(&v).unwrap();
        assert_eq!(msg.subject, "Hi");
        assert_eq!(msg.body, "hello");
        assert_eq!(msg.history, "9");
        v["payload"]["body"]["data"] = json!(URL_SAFE_NO_PAD.encode("<b>safe</b>"));
        v["payload"]["mimeType"] = json!("text/html");
        assert_eq!(parse_message(&v).unwrap().body, "safe");
    }

    #[tokio::test]
    async fn connections_persist_and_management_response_matches_contract() {
        let path = std::env::temp_dir().join(format!("gmail-state-{}.json", Uuid::new_v4()));
        let connector = GmailConnector::load(&path).await.unwrap();
        let config = test_connection();
        let added = connector
            .extension(
                "POST",
                "connections",
                "",
                serde_json::to_value(&config).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(added["connected"], true);
        let listed = connector
            .extension("GET", "connections", "tenant_id=tenant-a", Value::Null)
            .await
            .unwrap();
        assert_eq!(listed["connections"][0]["principal_id"], "principal-a");
        assert_eq!(listed["connections"][0]["granted_scopes"][0], READ);
        assert_eq!(connector.scopes().await.unwrap().len(), 1);
        let restored = GmailConnector::load(&path).await.unwrap();
        assert_eq!(restored.scopes().await.unwrap().len(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let deleted = restored
            .extension("DELETE", "connections/tenant-a/conn-a", "", Value::Null)
            .await
            .unwrap();
        assert_eq!(deleted["connected"], false);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn deleted_connection_cannot_be_restored_by_token_refresh() {
        let path = std::env::temp_dir().join(format!("gmail-state-{}.json", Uuid::new_v4()));
        let connector = GmailConnector::load(&path).await.unwrap();
        let config = test_connection();
        connector
            .extension(
                "POST",
                "connections",
                "",
                serde_json::to_value(&config).unwrap(),
            )
            .await
            .unwrap();
        connector
            .extension("DELETE", "connections/tenant-a/conn-a", "", Value::Null)
            .await
            .unwrap();

        assert!(
            connector
                .persist_refreshed_connection(config)
                .await
                .is_err()
        );
        assert!(connector.scopes().await.unwrap().is_empty());
        let restored = GmailConnector::load(&path).await.unwrap();
        assert!(restored.scopes().await.unwrap().is_empty());
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn api_requests_share_pacing_and_retry_cooldown() {
        let path = std::env::temp_dir().join(format!("gmail-state-{}.json", Uuid::new_v4()));
        let connector = GmailConnector::load(&path).await.unwrap();
        let config = test_connection();

        let started = tokio::time::Instant::now();
        tokio::join!(
            connector.wait_for_api_slot(&config, 60),
            connector.wait_for_api_slot(&config, 60)
        );
        assert!(started.elapsed() >= gmail_request_interval(60));

        let cooldown = std::time::Duration::from_millis(150);
        connector.defer_api_requests(&config, cooldown).await;
        let started = tokio::time::Instant::now();
        connector.wait_for_api_slot(&config, 1).await;
        assert!(started.elapsed() >= cooldown);
    }
}
