//! Loopback HTTP server hosting the fake Gmail REST API, control API, and web inspector.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use mailtide_gmail::batch::BATCH_PATH;
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;

use crate::persist::Persistence;
use crate::push::PushNotifier;
use crate::state::FakeGmailState;
use crate::{control, gmail, ui};

const MAX_GMAIL_BODY_BYTES: usize = 64 * 1024 * 1024;
const MAX_CONTROL_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Configuration for starting a [`FakeGmailServer`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Host to bind to (must be loopback: `127.0.0.1`, `::1`, or `localhost`).
    pub host: String,
    /// TCP port to bind (`0` chooses an ephemeral free port).
    pub port: u16,
    /// Optional SQLite file path for persisting mailbox state across restarts.
    pub state_path: Option<PathBuf>,
    /// Optional webhook URL receiving debounced `{emailAddress, historyId}` POSTs on mutations.
    pub push_url: Option<String>,
    /// Coalescing window for debounced push notifications.
    pub push_debounce: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 0,
            state_path: None,
            push_url: None,
            push_debounce: Duration::from_millis(150),
        }
    }
}

/// Why [`FakeGmailServer::start`] failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError(pub String);

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ServerError {}

/// Shared server context passed into HTTP handlers.
pub(crate) struct AppContext {
    pub(crate) state: Mutex<FakeGmailState>,
    pub(crate) persist: Persistence,
    pub(crate) push: PushNotifier,
    pub(crate) bursts: Mutex<BTreeMap<String, (u64, AbortHandle)>>,
    pub(crate) burst_gen: AtomicU64,
}

impl AppContext {
    fn abort_background_tasks(&self) {
        let mut bursts = self
            .bursts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, (_, handle)) in std::mem::take(&mut *bursts) {
            handle.abort();
        }
        self.push.abort_all();
    }
}

/// Simple buffered HTTP reply built by handlers.
pub(crate) struct HttpReply {
    pub(crate) status: StatusCode,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Bytes,
}

pub(crate) fn json_reply<T: Serialize + ?Sized>(status: StatusCode, body: &T) -> HttpReply {
    let data = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    HttpReply {
        status,
        headers: vec![("content-type".to_owned(), "application/json".to_owned())],
        body: Bytes::from(data),
    }
}

pub(crate) fn text_reply(status: StatusCode, content_type: &str, body: String) -> HttpReply {
    HttpReply {
        status,
        headers: vec![("content-type".to_owned(), content_type.to_owned())],
        body: Bytes::from(body),
    }
}

pub(crate) fn no_content_reply() -> HttpReply {
    HttpReply {
        status: StatusCode::NO_CONTENT,
        headers: Vec::new(),
        body: Bytes::new(),
    }
}

/// Running fake Gmail HTTP server.
pub struct FakeGmailServer {
    addr: SocketAddr,
    origin: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
    ctx: Arc<AppContext>,
}

impl FakeGmailServer {
    /// Start the server on a loopback address.
    pub async fn start(config: ServerConfig) -> Result<Self, ServerError> {
        let ip = parse_loopback_host(&config.host)?;
        let persist = match &config.state_path {
            Some(path) => Persistence::open(path).await.map_err(ServerError)?,
            None => Persistence::memory(),
        };
        let loaded = persist.load_all().await.map_err(ServerError)?;
        let ctx = Arc::new(AppContext {
            state: Mutex::new(loaded),
            persist,
            push: PushNotifier::new(config.push_url, config.push_debounce),
            bursts: Mutex::new(BTreeMap::new()),
            burst_gen: AtomicU64::new(0),
        });

        let listener = TcpListener::bind(SocketAddr::new(ip, config.port))
            .await
            .map_err(|e| {
                ServerError(format!(
                    "failed to bind {}:{}: {e}",
                    config.host, config.port
                ))
            })?;
        let addr = listener
            .local_addr()
            .map_err(|e| ServerError(format!("failed to inspect local addr: {e}")))?;
        let origin = match addr {
            SocketAddr::V4(v4) => format!("http://{}:{}", v4.ip(), v4.port()),
            SocketAddr::V6(v6) => format!("http://[{}]:{}", v6.ip(), v6.port()),
        };

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let server_ctx = Arc::clone(&ctx);
        let join = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(pair) => pair,
                            Err(err) => {
                                eprintln!("mailtide-fake accept error (retrying): {err}");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                continue;
                            }
                        };
                        let conn_ctx = Arc::clone(&server_ctx);
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let req_ctx = Arc::clone(&conn_ctx);
                                async move { dispatch(req_ctx, req).await }
                            });
                            let _ = http1::Builder::new().serve_connection(io, svc).await;
                        });
                    }
                }
            }
            server_ctx.abort_background_tasks();
        });

        Ok(Self {
            addr,
            origin,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
            ctx,
        })
    }

    /// Base HTTP origin (e.g. `http://127.0.0.1:8200`).
    #[must_use]
    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Bound socket address.
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Bound TCP port.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Inspect or mutate the in-memory state directly (useful in Rust tests).
    pub fn with_state<R>(&self, f: impl FnOnce(&mut FakeGmailState) -> R) -> R {
        let mut guard = self.ctx.state.lock().expect("state lock");
        f(&mut guard)
    }

    /// Shut down the server cleanly, abort pending background tasks, and flush SQLite writes.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
        self.ctx.abort_background_tasks();
        self.ctx.persist.flush().await;
    }
}

impl Drop for FakeGmailServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
        self.ctx.abort_background_tasks();
    }
}

fn parse_loopback_host(host: &str) -> Result<IpAddr, ServerError> {
    let trimmed = host.trim();
    if trimmed.eq_ignore_ascii_case("localhost") {
        return Ok(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    }
    let ip: IpAddr = trimmed
        .parse()
        .map_err(|_| ServerError(format!("invalid host {host:?}: expected loopback IP")))?;
    if !ip.is_loopback() {
        return Err(ServerError(format!(
            "refusing to bind non-loopback address {host:?}"
        )));
    }
    Ok(ip)
}

async fn dispatch(
    ctx: Arc<AppContext>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::io::Error> {
    let (parts, incoming) = req.into_parts();
    let method = parts.method;
    let path = parts.uri.path().to_owned();
    let query = parts.uri.query().unwrap_or("").to_owned();
    let headers = parts.headers;
    let auth = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let content_type = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let is_gmail = path.starts_with("/gmail/v1/users/") || path == BATCH_PATH;
    let max_body = if is_gmail {
        MAX_GMAIL_BODY_BYTES
    } else {
        MAX_CONTROL_BODY_BYTES
    };

    let body_bytes = match Limited::new(incoming, max_body).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            let too_large = err.is::<LengthLimitError>();
            let reply = if too_large {
                if is_gmail {
                    gmail::gmail_error(413, "requestTooLarge", "Request body too large", None)
                } else {
                    json_reply(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        &json!({ "error": "Request body too large" }),
                    )
                }
            } else if is_gmail {
                gmail::gmail_error(400, "invalidArgument", "Failed to read request body", None)
            } else {
                json_reply(
                    StatusCode::BAD_REQUEST,
                    &json!({ "error": "Failed to read request body" }),
                )
            };
            return Ok(build_http_response(reply));
        }
    };

    let reply = if path.starts_with("/gmail/v1/users/") {
        match gmail::handle(&ctx, method, &path, &query, auth.as_deref(), body_bytes).await {
            Ok(reply) => reply,
            Err(()) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected connection drop",
                ));
            }
        }
    } else if path == BATCH_PATH {
        match gmail::handle_batch(
            &ctx,
            method,
            content_type.as_deref(),
            auth.as_deref(),
            body_bytes,
        )
        .await
        {
            Ok(reply) => reply,
            Err(()) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected connection drop",
                ));
            }
        }
    } else if path.starts_with("/_control") {
        control::handle(&ctx, method, &path, &query, &headers, body_bytes).await
    } else if path == "/_health" {
        let count = ctx.state.lock().expect("state lock").accounts.len();
        json_reply(
            StatusCode::OK,
            &json!({ "status": "ok", "accounts": count }),
        )
    } else if path == "/_ui" || path == "/_ui/" {
        ui::index()
    } else if path == "/" {
        HttpReply {
            status: StatusCode::FOUND,
            headers: vec![("location".to_owned(), "/_ui".to_owned())],
            body: Bytes::new(),
        }
    } else {
        json_reply(StatusCode::NOT_FOUND, &json!({ "error": "not found" }))
    };

    Ok(build_http_response(reply))
}

fn build_http_response(reply: HttpReply) -> Response<Full<Bytes>> {
    let mut builder = Response::builder().status(reply.status);
    for (k, v) in reply.headers {
        builder = builder.header(k, v);
    }
    builder
        .body(Full::new(reply.body))
        .expect("valid HTTP response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use base64::engine::general_purpose::{STANDARD as BASE64_STD, URL_SAFE_NO_PAD};
    use mailtide_gmail::batch::{BatchPlan, decode as decode_batch, encode as encode_batch};
    use mailtide_gmail::http::{HttpRequest, HttpResponse, Method as GmailMethod};

    async fn resp_json(resp: reqwest::Response) -> serde_json::Value {
        let bytes = resp.bytes().await.expect("bytes");
        serde_json::from_slice(&bytes).expect("json")
    }

    #[tokio::test]
    async fn concurrent_reset_during_delayed_gmail_request_does_not_panic() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();

        // Configure artificial delay on alice@example.com.
        let r = client
            .post(format!(
                "{}/_control/accounts/alice@example.com/faults",
                server.origin()
            ))
            .header("content-type", "application/json")
            .body(json!({ "delay_ms": 80 }).to_string())
            .send()
            .await
            .expect("faults");
        assert_eq!(r.status(), 200);

        // Fire several Gmail requests concurrently with `/_control/reset`.
        let origin = server.origin().to_owned();
        let mut handles = Vec::new();
        for route in [
            "/gmail/v1/users/me/profile",
            "/gmail/v1/users/me/labels",
            "/gmail/v1/users/me/messages",
            "/gmail/v1/users/me/drafts",
        ] {
            let c = client.clone();
            let url = format!("{origin}{route}");
            handles.push(tokio::spawn(async move {
                c.get(url)
                    .header("authorization", "Bearer fake:alice@example.com")
                    .send()
                    .await
                    .expect("gmail get")
                    .status()
            }));
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
        let reset = client
            .post(format!("{}/_control/reset", server.origin()))
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("reset");
        assert_eq!(reset.status(), 200);

        for h in handles {
            let status = h.await.expect("join");
            assert_eq!(status, 200);
        }

        // Mutex must remain unpoisoned and healthy.
        let health = client
            .get(format!("{}/_health", server.origin()))
            .send()
            .await
            .expect("health");
        assert_eq!(health.status(), 200);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn burst_lifecycle_clears_flag_and_generation_prevents_stale_removal() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();

        // Start a 1-message burst (finishes almost immediately) and verify burst_active clears.
        let r = client
            .post(format!(
                "{}/_control/accounts/alice@example.com/burst",
                server.origin()
            ))
            .header("content-type", "application/json")
            .body(json!({ "count": 1, "interval_ms": 10 }).to_string())
            .send()
            .await
            .expect("burst 1");
        assert_eq!(r.status(), 202);

        tokio::time::sleep(Duration::from_millis(80)).await;
        let status = resp_json(
            client
                .get(format!(
                    "{}/_control/accounts/alice@example.com",
                    server.origin()
                ))
                .send()
                .await
                .expect("get acct"),
        )
        .await;
        assert_eq!(status["summary"]["burst_active"], false);

        // Start a long burst, immediately replace it with another long burst, then stop it.
        client
            .post(format!(
                "{}/_control/accounts/alice@example.com/burst",
                server.origin()
            ))
            .header("content-type", "application/json")
            .body(json!({ "count": 100, "interval_ms": 500 }).to_string())
            .send()
            .await
            .expect("burst 2");
        client
            .post(format!(
                "{}/_control/accounts/alice@example.com/burst",
                server.origin()
            ))
            .header("content-type", "application/json")
            .body(json!({ "count": 100, "interval_ms": 500 }).to_string())
            .send()
            .await
            .expect("burst 3");

        let status2 = resp_json(
            client
                .get(format!(
                    "{}/_control/accounts/alice@example.com",
                    server.origin()
                ))
                .send()
                .await
                .expect("get acct"),
        )
        .await;
        assert_eq!(status2["summary"]["burst_active"], true);

        let stopped = resp_json(
            client
                .delete(format!(
                    "{}/_control/accounts/alice@example.com/burst",
                    server.origin()
                ))
                .send()
                .await
                .expect("stop"),
        )
        .await;
        assert_eq!(stopped["stopped"], true);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn system_label_protection_and_strict_json_and_color_validation() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();
        let auth = "Bearer fake:alice@example.com";

        // PATCH/DELETE on system label INBOX -> 400 invalidArgument.
        let r = client
            .patch(format!(
                "{}/gmail/v1/users/me/labels/INBOX",
                server.origin()
            ))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(json!({ "name": "Renamed" }).to_string())
            .send()
            .await
            .expect("patch system");
        assert_eq!(r.status(), 400);

        let r = client
            .delete(format!(
                "{}/gmail/v1/users/me/labels/INBOX",
                server.origin()
            ))
            .header("authorization", auth)
            .send()
            .await
            .expect("delete system");
        assert_eq!(r.status(), 400);

        // Empty / whitespace label name -> 400.
        let r = client
            .post(format!("{}/gmail/v1/users/me/labels", server.origin()))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(json!({ "name": "   " }).to_string())
            .send()
            .await
            .expect("empty label");
        assert_eq!(r.status(), 400);

        // Off-palette color -> 400.
        let r = client
            .post(format!("{}/gmail/v1/users/me/labels", server.origin()))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(
                json!({
                    "name": "BadColor",
                    "color": { "textColor": "#123456", "backgroundColor": "#ffffff" }
                })
                .to_string(),
            )
            .send()
            .await
            .expect("bad color");
        assert_eq!(r.status(), 400);

        // Malformed JSON -> 400.
        let r = client
            .post(format!(
                "{}/gmail/v1/users/me/messages/send",
                server.origin()
            ))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body("{not valid json")
            .send()
            .await
            .expect("bad json");
        assert_eq!(r.status(), 400);

        // Watch without topicName -> 400; with topicName -> 200.
        let r = client
            .post(format!("{}/gmail/v1/users/me/watch", server.origin()))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("watch empty");
        assert_eq!(r.status(), 400);

        let r = client
            .post(format!("{}/gmail/v1/users/me/watch", server.origin()))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(json!({ "topicName": "projects/p/topics/t" }).to_string())
            .send()
            .await
            .expect("watch valid");
        assert_eq!(r.status(), 200);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn batch_endpoint_roundtrips_with_mailtide_gmail_codec() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();
        let auth = "Bearer fake:alice@example.com";

        let m1 = resp_json(
            client
                .post(format!(
                    "{}/_control/accounts/alice@example.com/messages",
                    server.origin()
                ))
                .header("content-type", "application/json")
                .body(json!({ "subject": "Batch One", "text": "Hello 1" }).to_string())
                .send()
                .await
                .expect("inject 1"),
        )
        .await;
        let id1 = m1["id"].as_str().expect("id1");

        let plan = BatchPlan::new(vec![
            HttpRequest {
                method: GmailMethod::Get,
                path: format!("/gmail/v1/users/me/messages/{id1}"),
                query: vec![("format".to_owned(), "minimal".to_owned())],
                body: None,
            },
            HttpRequest {
                method: GmailMethod::Get,
                path: "/gmail/v1/users/me/messages/does-not-exist".to_owned(),
                query: vec![("format".to_owned(), "minimal".to_owned())],
                body: None,
            },
        ])
        .expect("valid plan");
        let encoded = encode_batch(&plan);

        let resp = client
            .post(format!("{}{BATCH_PATH}", server.origin()))
            .header("authorization", auth)
            .header("content-type", encoded.content_type)
            .body(encoded.body)
            .send()
            .await
            .expect("batch post");
        assert_eq!(resp.status(), 200);
        let headers: Vec<(String, String)> = resp
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();
        let body = resp.bytes().await.expect("bytes").to_vec();
        let decoded = decode_batch(
            &plan,
            &HttpResponse {
                status: 200,
                headers,
                body,
            },
        )
        .expect("decode batch");
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].status, 200);
        assert_eq!(decoded[1].status, 404);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn control_csrf_guard_blocks_cross_site_and_text_plain() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();

        // Sec-Fetch-Site: cross-site -> 403.
        let r = client
            .post(format!("{}/_control/reset", server.origin()))
            .header("sec-fetch-site", "cross-site")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("cross-site");
        assert_eq!(r.status(), 403);

        // Non-loopback Origin -> 403.
        let r = client
            .post(format!("{}/_control/reset", server.origin()))
            .header("origin", "https://evil.example")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("evil origin");
        assert_eq!(r.status(), 403);

        // text/plain non-empty body (simple CSRF) -> 415.
        let r = client
            .post(format!(
                "{}/_control/accounts/alice@example.com/import-eml",
                server.origin()
            ))
            .header("content-type", "text/plain")
            .body(r#"{"dir":"/tmp"}"#)
            .send()
            .await
            .expect("text/plain");
        assert_eq!(r.status(), 415);

        // Loopback Origin + application/json -> 200.
        let r = client
            .post(format!("{}/_control/reset", server.origin()))
            .header("origin", server.origin())
            .header("sec-fetch-site", "same-origin")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("same-origin");
        assert_eq!(r.status(), 200);

        // Empty-body POST without Content-Type -> 200.
        let r = client
            .post(format!("{}/_control/reset", server.origin()))
            .send()
            .await
            .expect("empty reset");
        assert_eq!(r.status(), 200);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn web_draft_edit_preserves_bcc_and_attachments_and_drops_stale_html() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();

        let created = resp_json(
            client
                .post(format!(
                    "{}/_control/accounts/alice@example.com/drafts",
                    server.origin()
                ))
                .header("content-type", "application/json")
                .body(
                    json!({
                        "to": ["bob@example.com"],
                        "bcc": ["secret@example.com"],
                        "subject": "With Attachment",
                        "text": "Old text",
                        "html": "<p>Old HTML</p>",
                        "attachments": [{
                            "filename": "note.txt",
                            "content_type": "text/plain",
                            "data_base64": BASE64_STD.encode(b"attachment content"),
                        }],
                    })
                    .to_string(),
                )
                .send()
                .await
                .expect("create draft"),
        )
        .await;
        let did = created["draft_id"].as_str().expect("did");

        // Plain-text web-edit without `html` must drop stale HTML and preserve Bcc + attachment.
        let edited = resp_json(
            client
                .post(format!(
                    "{}/_control/accounts/alice@example.com/drafts/{did}/web-edit",
                    server.origin()
                ))
                .header("content-type", "application/json")
                .body(json!({ "body": "New plain body" }).to_string())
                .send()
                .await
                .expect("web-edit"),
        )
        .await;
        let new_mid = edited["message_id"].as_str().expect("mid");

        let raw = client
            .get(format!(
                "{}/_control/accounts/alice@example.com/messages/{new_mid}/raw",
                server.origin()
            ))
            .send()
            .await
            .expect("raw")
            .bytes()
            .await
            .expect("bytes");
        let parsed = mailtide_mime::parse(&raw).expect("parse");
        assert_eq!(parsed.text.as_deref(), Some("New plain body"));
        assert!(
            !mailtide_mime::parts(&raw)
                .iter()
                .any(|p| p.content_type.eq_ignore_ascii_case("text/html")),
            "stale HTML part should be cleared"
        );
        assert!(!String::from_utf8_lossy(&raw).contains("Old HTML"));
        assert_eq!(parsed.attachments.len(), 1);
        assert_eq!(parsed.attachments[0].filename.as_deref(), Some("note.txt"));
        assert!(
            parsed
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("bcc") && v.contains("secret@example.com")),
            "Bcc header must be preserved"
        );

        server.shutdown().await;
    }

    #[tokio::test]
    async fn drop_next_send_not_consumed_on_invalid_target_and_draft_validation() {
        let server = FakeGmailServer::start(ServerConfig::default())
            .await
            .expect("server");
        let client = reqwest::Client::new();
        let auth = "Bearer fake:alice@example.com";

        // Arm drop_next_send = not_applied.
        client
            .post(format!(
                "{}/_control/accounts/alice@example.com/faults",
                server.origin()
            ))
            .header("content-type", "application/json")
            .body(json!({ "drop_next_send": "not_applied" }).to_string())
            .send()
            .await
            .expect("arm");

        // Sending to a missing threadId must return 404 WITHOUT consuming drop_next_send.
        let raw_b64 =
            URL_SAFE_NO_PAD.encode(b"From: alice@example.com\r\nSubject: Hi\r\n\r\nBody\r\n");
        let r = client
            .post(format!(
                "{}/gmail/v1/users/me/messages/send",
                server.origin()
            ))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(json!({ "raw": raw_b64, "threadId": "thr-missing" }).to_string())
            .send()
            .await
            .expect("bad thread");
        assert_eq!(r.status(), 404);

        // Sending a missing draft must return 404 WITHOUT consuming drop_next_send.
        let r = client
            .post(format!("{}/gmail/v1/users/me/drafts/send", server.origin()))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(json!({ "id": "r-missing" }).to_string())
            .send()
            .await
            .expect("bad draft");
        assert_eq!(r.status(), 404);

        // drop_next_send must STILL be armed!
        let acct = resp_json(
            client
                .get(format!(
                    "{}/_control/accounts/alice@example.com",
                    server.origin()
                ))
                .send()
                .await
                .expect("get"),
        )
        .await;
        assert_eq!(acct["summary"]["faults"]["drop_next_send"], "not_applied");

        // drafts.create with missing threadId -> 404.
        let r = client
            .post(format!("{}/gmail/v1/users/me/drafts", server.origin()))
            .header("authorization", auth)
            .header("content-type", "application/json")
            .body(json!({ "message": { "raw": raw_b64, "threadId": "thr-nope" } }).to_string())
            .send()
            .await
            .expect("draft bad thread");
        assert_eq!(r.status(), 404);

        // Valid draft creation + withhold -> drafts.get?format=raw returns 503.
        let created = resp_json(
            client
                .post(format!("{}/gmail/v1/users/me/drafts", server.origin()))
                .header("authorization", auth)
                .header("content-type", "application/json")
                .body(json!({ "message": { "raw": raw_b64 } }).to_string())
                .send()
                .await
                .expect("draft ok"),
        )
        .await;
        let did = created["id"].as_str().expect("did");
        let mid = created["message"]["id"].as_str().expect("mid");

        client
            .post(format!(
                "{}/_control/accounts/alice@example.com/faults",
                server.origin()
            ))
            .header("content-type", "application/json")
            .body(json!({ "withhold_message_ids": [mid] }).to_string())
            .send()
            .await
            .expect("withhold");

        let r = client
            .get(format!(
                "{}/gmail/v1/users/me/drafts/{did}?format=raw",
                server.origin()
            ))
            .header("authorization", auth)
            .send()
            .await
            .expect("draft raw");
        assert_eq!(r.status(), 503);

        server.shutdown().await;
    }
}
