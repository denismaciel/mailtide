//! Gmail REST API v1 wire handler (`/gmail/v1/users/{user}/...` and `/batch/gmail/v1`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use bytes::Bytes;
use http::{Method, StatusCode};
use mailtide_gmail::batch::{BATCH_PATH, MAX_BATCH};
use mailtide_gmail::labels::PALETTE;
use serde_json::{Value, json};

use crate::persist::{AccountDelta, PersistAck};
use crate::server::{AppContext, HttpReply, json_reply, no_content_reply};
use crate::state::{DropSendMode, RefusalFault, RequestLogEntry, account_from_auth, now_ms};

const BATCH_RESPONSE_BOUNDARY: &str = "batch_mailtide_fake_boundary";

static JITTER_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Handle any `/gmail/v1/users/...` request. Returns `Err(())` to drop the TCP connection
/// without answering (used for `drop_next_send` fault injection).
pub(crate) async fn handle(
    ctx: &Arc<AppContext>,
    method: Method,
    path: &str,
    query_str: &str,
    auth_header: Option<&str>,
    body_bytes: Bytes,
) -> Result<HttpReply, ()> {
    let started = Instant::now();
    let full_path = if query_str.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{query_str}")
    };

    let Some(account_email) = resolve_account(path, auth_header) else {
        let reply = gmail_error(401, "authError", "Invalid or missing bearer token", None);
        log_req(ctx, None, &method, &full_path, 401, started);
        return Ok(reply);
    };

    let subpath = strip_user_prefix(path);
    let query = parse_query(query_str);
    let is_raw_fetch = method == Method::GET
        && (subpath.starts_with("messages/") || subpath.starts_with("drafts/"))
        && query_first(&query, "format") == Some("raw");

    apply_account_delay(ctx, &account_email, is_raw_fetch).await;

    // Check blanket account refusal fault.
    if let Some(fault) = take_refusal(ctx, &account_email, RefusalSlot::Blanket).await {
        let reply = refusal_reply(&fault);
        log_req(
            ctx,
            Some(account_email),
            &method,
            &full_path,
            fault.status,
            started,
        );
        return Ok(reply);
    }

    let parts: Vec<&str> = subpath.split('/').filter(|s| !s.is_empty()).collect();
    let result =
        dispatch_gmail_route(ctx, &method, &parts, &account_email, &query, &body_bytes).await;

    let status = match &result {
        Ok(reply) => reply.status.as_u16(),
        Err(()) => 0,
    };
    log_req(
        ctx,
        Some(account_email),
        &method,
        &full_path,
        status,
        started,
    );
    result
}

async fn apply_account_delay(ctx: &Arc<AppContext>, account_email: &str, is_raw_fetch: bool) {
    // Compute artificial latency before taking the state lock for execution.
    let (delay_ms, jitter_ms, raw_delay_ms, created_ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let g_delay = guard.global_faults.delay_ms;
        let g_jitter = guard.global_faults.jitter_ms;
        let (acc, created) = guard.ensure_account(account_email);
        let a_delay = acc.faults.delay_ms;
        let a_jitter = acc.faults.jitter_ms;
        let a_raw = if is_raw_fetch {
            acc.faults.raw_delay_ms
        } else {
            0
        };
        let ack = if created && ctx.persist.is_enabled() {
            Some(ctx.persist.enqueue_delta(AccountDelta::meta_only(
                account_email.to_owned(),
                acc.meta(),
            )))
        } else {
            None
        };
        (
            g_delay.saturating_add(a_delay),
            g_jitter.saturating_add(a_jitter),
            a_raw,
            ack,
        )
    };
    if let Some(ack) = created_ack {
        ack.finish().await;
    }

    let total_sleep = delay_ms
        .saturating_add(raw_delay_ms)
        .saturating_add(jitter_for(jitter_ms));
    if total_sleep > 0 {
        tokio::time::sleep(Duration::from_millis(total_sleep)).await;
    }
}

/// Dispatch one sub-part inside `/batch/gmail/v1` without re-applying batch-level latency
/// or blanket refusal faults.
async fn dispatch_batch_part(
    ctx: &Arc<AppContext>,
    part: BatchPart,
    auth_header: Option<&str>,
) -> Result<HttpReply, ()> {
    if !part.path.starts_with("/gmail/v1/users/") {
        return Ok(gmail_error(
            404,
            "notFound",
            "Unknown Gmail batch target",
            None,
        ));
    }
    let started = Instant::now();
    let full_path = if part.query.is_empty() {
        part.path.clone()
    } else {
        format!("{}?{}", part.path, part.query)
    };
    let Some(account_email) = resolve_account(&part.path, auth_header) else {
        let reply = gmail_error(401, "authError", "Invalid or missing bearer token", None);
        log_req(ctx, None, &part.method, &full_path, 401, started);
        return Ok(reply);
    };
    let subpath = strip_user_prefix(&part.path);
    let query = parse_query(&part.query);
    let route_parts: Vec<&str> = subpath.split('/').filter(|s| !s.is_empty()).collect();
    let result = dispatch_gmail_route(
        ctx,
        &part.method,
        &route_parts,
        &account_email,
        &query,
        &part.body,
    )
    .await;
    let status = match &result {
        Ok(reply) => reply.status.as_u16(),
        Err(()) => 0,
    };
    log_req(
        ctx,
        Some(account_email),
        &part.method,
        &full_path,
        status,
        started,
    );
    result
}

async fn dispatch_gmail_route(
    ctx: &Arc<AppContext>,
    method: &Method,
    parts: &[&str],
    account_email: &str,
    query: &BTreeMap<String, Vec<String>>,
    body_bytes: &Bytes,
) -> Result<HttpReply, ()> {
    match (method.as_str(), parts) {
        ("GET", ["profile"]) => Ok(handle_profile(ctx, account_email)),
        ("POST", ["watch"]) => Ok(handle_watch(ctx, account_email, body_bytes).await),
        ("GET", ["history"]) => Ok(handle_history(ctx, account_email, query)),
        ("GET", ["labels"]) => Ok(handle_labels_list(ctx, account_email)),
        ("GET", ["labels", id]) => Ok(handle_label_get(ctx, account_email, &pct_decode(id))),
        ("POST", ["labels"]) => Ok(handle_label_create(ctx, account_email, body_bytes).await),
        ("PATCH", ["labels", id]) => {
            Ok(handle_label_patch(ctx, account_email, &pct_decode(id), body_bytes).await)
        }
        ("DELETE", ["labels", id]) => {
            Ok(handle_label_delete(ctx, account_email, &pct_decode(id)).await)
        }
        ("GET", ["messages"]) => Ok(handle_messages_list(ctx, account_email, query)),
        ("GET", ["threads"]) => Ok(handle_threads_list(ctx, account_email, query)),
        ("GET", ["messages", id]) => Ok(handle_message_get(
            ctx,
            account_email,
            &pct_decode(id),
            query,
        )),
        ("POST", ["messages", "send"]) => handle_message_send(ctx, account_email, body_bytes).await,
        ("POST", ["messages", "batchModify"]) => {
            Ok(handle_batch_modify(ctx, account_email, body_bytes).await)
        }
        ("POST", ["messages", "batchDelete"]) => {
            Ok(handle_batch_delete(ctx, account_email, body_bytes).await)
        }
        ("POST", ["messages", id, "modify"]) => {
            Ok(handle_message_modify(ctx, account_email, &pct_decode(id), body_bytes).await)
        }
        ("DELETE", ["messages", id]) => {
            Ok(handle_message_delete(ctx, account_email, &pct_decode(id)).await)
        }
        ("GET", ["drafts"]) => Ok(handle_drafts_list(ctx, account_email, query)),
        ("GET", ["drafts", id]) => Ok(handle_draft_get(ctx, account_email, &pct_decode(id), query)),
        ("POST", ["drafts"]) => Ok(handle_draft_create(ctx, account_email, body_bytes).await),
        ("PUT", ["drafts", id]) => {
            Ok(handle_draft_update(ctx, account_email, &pct_decode(id), body_bytes).await)
        }
        ("DELETE", ["drafts", id]) => {
            Ok(handle_draft_delete(ctx, account_email, &pct_decode(id)).await)
        }
        ("POST", ["drafts", "send"]) => handle_draft_send(ctx, account_email, body_bytes).await,
        _ => Ok(gmail_error(404, "notFound", "Unknown Gmail route", None)),
    }
}

/// Handle `POST /batch/gmail/v1` (`multipart/mixed` batch requests).
pub(crate) async fn handle_batch(
    ctx: &Arc<AppContext>,
    method: Method,
    content_type: Option<&str>,
    auth_header: Option<&str>,
    body_bytes: Bytes,
) -> Result<HttpReply, ()> {
    let started = Instant::now();
    if method != Method::POST {
        return Ok(gmail_error(
            405,
            "methodNotAllowed",
            "Batch endpoint only accepts POST",
            None,
        ));
    }
    let Some(account_email) = account_from_auth(auth_header) else {
        let reply = gmail_error(401, "authError", "Invalid or missing bearer token", None);
        log_req(ctx, None, &method, BATCH_PATH, 401, started);
        return Ok(reply);
    };
    let Some(boundary) = content_type.and_then(extract_multipart_boundary) else {
        return Ok(gmail_error(
            400,
            "invalidArgument",
            "Content-Type must be multipart/mixed with a boundary parameter",
            None,
        ));
    };

    let parts = match parse_batch_parts(&body_bytes, &boundary) {
        Ok(parts) => parts,
        Err(msg) => return Ok(gmail_error(400, "invalidArgument", &msg, None)),
    };
    if parts.is_empty() {
        return Ok(gmail_error(
            400,
            "invalidArgument",
            "Batch request must contain at least one part",
            None,
        ));
    }
    if parts.len() > MAX_BATCH {
        return Ok(gmail_error(
            400,
            "invalidArgument",
            &format!("Batch request exceeds maximum of {MAX_BATCH} parts"),
            None,
        ));
    }

    // Apply artificial latency and blanket refusal once per batch HTTP request rather than
    // multiplying by the number of sub-parts.
    apply_account_delay(ctx, &account_email, false).await;
    if let Some(fault) = take_refusal(ctx, &account_email, RefusalSlot::Blanket).await {
        let reply = refusal_reply(&fault);
        log_req(
            ctx,
            Some(account_email),
            &method,
            BATCH_PATH,
            fault.status,
            started,
        );
        return Ok(reply);
    }

    let mut replies = Vec::with_capacity(parts.len());
    for part in parts {
        let content_id = part.content_id.clone();
        let reply = dispatch_batch_part(ctx, part, auth_header).await?;
        replies.push((content_id, reply));
    }

    let response_boundary = pick_response_boundary(&replies);
    let mut out = Vec::new();
    for (content_id, reply) in &replies {
        write_batch_response_part(&mut out, &response_boundary, content_id.as_deref(), reply);
    }
    out.extend_from_slice(format!("--{response_boundary}--\r\n").as_bytes());

    Ok(HttpReply {
        status: StatusCode::OK,
        headers: vec![(
            "content-type".to_owned(),
            format!("multipart/mixed; boundary={response_boundary}"),
        )],
        body: Bytes::from(out),
    })
}

struct BatchPart {
    content_id: Option<String>,
    method: Method,
    path: String,
    query: String,
    body: Bytes,
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let mut parts = content_type.split(';').map(str::trim);
    let media = parts.next()?;
    if !media.eq_ignore_ascii_case("multipart/mixed") {
        return None;
    }
    for param in parts {
        if let Some((k, v)) = param.split_once('=')
            && k.trim().eq_ignore_ascii_case("boundary")
        {
            let cleaned = v.trim().trim_matches('"');
            if !cleaned.is_empty() {
                return Some(cleaned.to_owned());
            }
        }
    }
    None
}

/// Split a multipart body only on line-anchored boundary delimiters so text inside a JSON body
/// matching `--{boundary}` is never treated as a boundary.
fn split_multipart_parts<'a>(text: &'a str, boundary: &str) -> Result<Vec<&'a str>, String> {
    let open = format!("--{boundary}");
    let close = format!("--{boundary}--");
    let mut parts = Vec::new();
    let mut current_start: Option<usize> = None;
    let mut offset = 0;
    let mut saw_close = false;
    for raw_line in text.split_inclusive('\n') {
        let line_end = offset + raw_line.len();
        let without_nl = raw_line.strip_suffix('\n').unwrap_or(raw_line);
        let without_crlf = without_nl.strip_suffix('\r').unwrap_or(without_nl);
        let trimmed = without_crlf.trim_end_matches([' ', '\t']);
        if trimmed == open {
            if let Some(start) = current_start {
                parts.push(&text[start..offset]);
            }
            current_start = Some(line_end);
        } else if trimmed == close {
            if let Some(start) = current_start.take() {
                parts.push(&text[start..offset]);
            }
            saw_close = true;
            break;
        }
        offset = line_end;
    }
    if !saw_close {
        return Err("Missing closing batch boundary".to_owned());
    }
    Ok(parts)
}

fn parse_batch_parts(body: &[u8], boundary: &str) -> Result<Vec<BatchPart>, String> {
    let text = String::from_utf8_lossy(body);
    let mut parsed = Vec::new();
    for raw in split_multipart_parts(&text, boundary)? {
        if raw.trim().is_empty() {
            continue;
        }
        let (mime_head, inner_http) =
            split_double_newline(raw).ok_or_else(|| "Malformed batch MIME part".to_owned())?;
        let mut content_id = None;
        for line in mime_head.lines() {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-id")
            {
                let id = v.trim().trim_matches(|c| c == '<' || c == '>').to_owned();
                if !id.is_empty() {
                    content_id = Some(id);
                }
            }
        }
        let inner = inner_http
            .strip_suffix("\r\n")
            .or_else(|| inner_http.strip_suffix('\n'))
            .unwrap_or(inner_http);
        let (req_line, rest) = inner
            .split_once('\n')
            .map_or((inner, ""), |(first, r)| (first.trim_end_matches('\r'), r));
        let mut req_tokens = req_line.split_whitespace();
        let method_str = req_tokens
            .next()
            .ok_or_else(|| "Missing HTTP method in batch part".to_owned())?;
        let target = req_tokens
            .next()
            .ok_or_else(|| "Missing request target in batch part".to_owned())?;
        let method = Method::from_bytes(method_str.as_bytes())
            .map_err(|_| format!("Invalid HTTP method in batch part: {method_str}"))?;
        let (path, query) = target.split_once('?').map_or_else(
            || (target.to_owned(), String::new()),
            |(p, q)| (p.to_owned(), q.to_owned()),
        );
        // Handle both headerless inner requests (`POST ... HTTP/1.1\r\n\r\n{body}`) and inner
        // requests carrying HTTP headers (`POST ... HTTP/1.1\r\nContent-Type: ...\r\n\r\n{body}`).
        let inner_body = if let Some(b) = rest
            .strip_prefix("\r\n")
            .or_else(|| rest.strip_prefix('\n'))
        {
            Bytes::from(b.as_bytes().to_vec())
        } else if let Some((_, b)) = split_double_newline(rest) {
            Bytes::from(b.as_bytes().to_vec())
        } else {
            Bytes::new()
        };
        parsed.push(BatchPart {
            content_id,
            method,
            path,
            query,
            body: inner_body,
        });
    }
    Ok(parsed)
}

/// Split at the earliest blank-line separator (`\r\n\r\n` vs `\n\n`).
fn split_double_newline(text: &str) -> Option<(&str, &str)> {
    let crlf = text.find("\r\n\r\n").map(|pos| (pos, 4));
    let lf = text.find("\n\n").map(|pos| (pos, 2));
    let (pos, sep_len) = match (crlf, lf) {
        (Some(a), Some(b)) => {
            if a.0 <= b.0 {
                a
            } else {
                b
            }
        }
        (Some(a), None) | (None, Some(a)) => a,
        (None, None) => return None,
    };
    Some((&text[..pos], &text[pos + sep_len..]))
}

/// Pick a response boundary guaranteed not to collide with any serialized part payload.
fn pick_response_boundary(parts: &[(Option<String>, HttpReply)]) -> String {
    let collides = |candidate: &str| {
        let needle = candidate.as_bytes();
        parts.iter().any(|(cid, reply)| {
            cid.as_deref().is_some_and(|id| id.contains(candidate))
                || reply
                    .headers
                    .iter()
                    .any(|(k, v)| k.contains(candidate) || v.contains(candidate))
                || reply.body.windows(needle.len()).any(|w| w == needle)
        })
    };
    if !collides(BATCH_RESPONSE_BOUNDARY) {
        return BATCH_RESPONSE_BOUNDARY.to_owned();
    }
    for suffix in 1_u64.. {
        let candidate = format!("{BATCH_RESPONSE_BOUNDARY}_{suffix}");
        if !collides(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

fn write_batch_response_part(
    out: &mut Vec<u8>,
    boundary: &str,
    content_id: Option<&str>,
    reply: &HttpReply,
) {
    let mut header = format!("--{boundary}\r\nContent-Type: application/http\r\n");
    if let Some(id) = content_id {
        let _ = write!(header, "Content-ID: <response-{id}>\r\n");
    }
    let reason = reply.status.canonical_reason().unwrap_or("");
    let _ = write!(
        header,
        "\r\nHTTP/1.1 {} {reason}\r\n",
        reply.status.as_u16()
    );
    for (k, v) in &reply.headers {
        let _ = write!(header, "{k}: {v}\r\n");
    }
    header.push_str("\r\n");
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(&reply.body);
    out.extend_from_slice(b"\r\n");
}

fn log_req(
    ctx: &Arc<AppContext>,
    account: Option<String>,
    method: &Method,
    path: &str,
    status: u16,
    started: Instant,
) {
    let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let mut guard = ctx.state.lock().expect("state lock");
    guard.log_request(RequestLogEntry {
        at_ms: now_ms(),
        account,
        method: method.as_str().to_owned(),
        path: path.to_owned(),
        status,
        duration_ms,
    });
}

fn resolve_account(path: &str, auth_header: Option<&str>) -> Option<String> {
    if let Some(email) = account_from_auth(auth_header) {
        return Some(email);
    }
    // If path names an explicit email instead of `me`, require an Authorization header
    // but allow routing by path user.
    if auth_header.is_some() {
        let rest = path.strip_prefix("/gmail/v1/users/")?;
        let user = rest.split('/').next()?;
        if user != "me" && user.contains('@') {
            return Some(pct_decode(user).to_ascii_lowercase());
        }
    }
    None
}

fn strip_user_prefix(path: &str) -> &str {
    let rest = path.strip_prefix("/gmail/v1/users/").unwrap_or(path);
    match rest.find('/') {
        Some(idx) => &rest[idx + 1..],
        None => "",
    }
}

fn parse_json_object(body_bytes: &Bytes) -> Result<Value, HttpReply> {
    let val: Value = serde_json::from_slice(body_bytes)
        .map_err(|_| gmail_error(400, "invalidArgument", "Malformed JSON body", None))?;
    if !val.is_object() {
        return Err(gmail_error(
            400,
            "invalidArgument",
            "JSON body must be an object",
            None,
        ));
    }
    Ok(val)
}

fn validate_label_color(color: &Value) -> Result<(), HttpReply> {
    let Some(obj) = color.as_object() else {
        return Err(gmail_error(
            400,
            "invalidArgument",
            "Label color must be an object",
            None,
        ));
    };
    let Some(text) = obj.get("textColor").and_then(Value::as_str) else {
        return Err(gmail_error(
            400,
            "invalidArgument",
            "Label color requires textColor",
            None,
        ));
    };
    let Some(bg) = obj.get("backgroundColor").and_then(Value::as_str) else {
        return Err(gmail_error(
            400,
            "invalidArgument",
            "Label color requires backgroundColor",
            None,
        ));
    };
    if !PALETTE.contains(&text) || !PALETTE.contains(&bg) {
        return Err(gmail_error(
            400,
            "invalidArgument",
            "Label color is not on Gmail's palette",
            None,
        ));
    }
    Ok(())
}

fn handle_profile(ctx: &Arc<AppContext>, email: &str) -> HttpReply {
    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    let threads: BTreeSet<&str> = acc
        .messages
        .values()
        .map(|m| m.thread_id.as_str())
        .collect();
    json_reply(
        StatusCode::OK,
        &json!({
            "emailAddress": acc.email,
            "messagesTotal": acc.messages.len(),
            "threadsTotal": threads.len(),
            "historyId": acc.history_id.to_string(),
        }),
    )
}

async fn handle_watch(ctx: &Arc<AppContext>, email: &str, body_bytes: &Bytes) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let Some(topic) = body
        .get("topicName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return gmail_error(400, "invalidArgument", "topicName is required", None);
    };
    let (history_id, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        acc.watch_topic = Some(topic);
        let ack = enqueue_meta_if_enabled(ctx, email, acc.meta());
        (acc.history_id, ack)
    };
    ack.finish().await;
    let expiration = now_ms() + 7 * 86_400_000;
    json_reply(
        StatusCode::OK,
        &json!({
            "historyId": history_id.to_string(),
            "expiration": expiration.to_string(),
        }),
    )
}

fn handle_history(
    ctx: &Arc<AppContext>,
    email: &str,
    query: &BTreeMap<String, Vec<String>>,
) -> HttpReply {
    let Some(start_str) = query_first(query, "startHistoryId") else {
        return gmail_error(400, "invalidArgument", "startHistoryId is required", None);
    };
    let Ok(start) = start_str.parse::<u64>() else {
        return gmail_error(400, "invalidArgument", "Invalid startHistoryId", None);
    };
    let max_results = query_first(query, "maxResults")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(500)
        .clamp(1, 500);
    let offset = query_first(query, "pageToken")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);

    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    if start < acc.history_floor {
        return gmail_error(404, "notFound", "History id expired", None);
    }
    let matching: Vec<&Value> = acc
        .history
        .iter()
        .filter(|h| h.id > start)
        .map(|h| &h.record)
        .collect();
    let end = offset.saturating_add(max_results).min(matching.len());
    let slice: Vec<&Value> = if offset < matching.len() {
        matching[offset..end].to_vec()
    } else {
        Vec::new()
    };
    let mut resp = json!({
        "historyId": acc.history_id.to_string(),
    });
    if !slice.is_empty() {
        resp["history"] = json!(slice);
    }
    if end < matching.len() {
        resp["nextPageToken"] = json!(end.to_string());
    }
    json_reply(StatusCode::OK, &resp)
}

fn handle_labels_list(ctx: &Arc<AppContext>, email: &str) -> HttpReply {
    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    let labels: Vec<&crate::state::LabelDef> = acc.labels.values().collect();
    json_reply(StatusCode::OK, &json!({ "labels": labels }))
}

fn handle_label_get(ctx: &Arc<AppContext>, email: &str, lid: &str) -> HttpReply {
    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    match acc.labels.get(lid) {
        Some(label) => json_reply(StatusCode::OK, label),
        None => gmail_error(404, "notFound", "Label not found", None),
    }
}

async fn handle_label_create(ctx: &Arc<AppContext>, email: &str, body_bytes: &Bytes) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let Some(name) = body
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    else {
        return gmail_error(400, "invalidArgument", "Label name required", None);
    };
    let list_vis = body
        .get("labelListVisibility")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let msg_vis = body
        .get("messageListVisibility")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let color = body.get("color").filter(|v| !v.is_null()).cloned();
    if let Some(ref c) = color
        && let Err(reply) = validate_label_color(c)
    {
        return reply;
    }

    let (def, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        if acc.label_holder(name, None).is_some() {
            return gmail_error(409, "aborted", "Label name exists or conflicts", None);
        }
        let def = acc.create_label(name.to_owned(), list_vis, msg_vis, color);
        let ack = enqueue_meta_if_enabled(ctx, email, acc.meta());
        (def, ack)
    };
    ack.finish().await;
    json_reply(StatusCode::OK, &def)
}

async fn handle_label_patch(
    ctx: &Arc<AppContext>,
    email: &str,
    lid: &str,
    body_bytes: &Bytes,
) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let new_name = if let Some(raw_name) = body.get("name") {
        let Some(name) = raw_name.as_str().filter(|s| !s.trim().is_empty()) else {
            return gmail_error(400, "invalidArgument", "Label name must be non-empty", None);
        };
        Some(name.to_owned())
    } else {
        None
    };
    if let Some(color) = body.get("color")
        && !color.is_null()
        && let Err(reply) = validate_label_color(color)
    {
        return reply;
    }

    let (def, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        let Some(existing) = acc.labels.get(lid) else {
            return gmail_error(404, "notFound", "Label not found", None);
        };
        if existing.kind == "system" {
            return gmail_error(400, "invalidArgument", "Cannot modify system label", None);
        }
        if let Some(ref name) = new_name
            && acc.label_holder(name, Some(lid)).is_some()
        {
            return gmail_error(409, "aborted", "Label name exists or conflicts", None);
        }
        let Some(label) = acc.labels.get_mut(lid) else {
            return gmail_error(404, "notFound", "Label not found", None);
        };
        if let Some(name) = new_name {
            label.name = name;
        }
        if let Some(vis) = body.get("labelListVisibility").and_then(Value::as_str) {
            label.list_visibility = Some(vis.to_owned());
        }
        if let Some(vis) = body.get("messageListVisibility").and_then(Value::as_str) {
            label.message_visibility = Some(vis.to_owned());
        }
        if let Some(color) = body.get("color") {
            if color.is_null() {
                label.color = None;
            } else {
                label.color = Some(color.clone());
            }
        }
        let def = label.clone();
        let ack = enqueue_meta_if_enabled(ctx, email, acc.meta());
        (def, ack)
    };
    ack.finish().await;
    json_reply(StatusCode::OK, &def)
}

async fn handle_label_delete(ctx: &Arc<AppContext>, email: &str, lid: &str) -> HttpReply {
    let ack = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        let Some(existing) = acc.labels.get(lid) else {
            return gmail_error(404, "notFound", "Label not found", None);
        };
        if existing.kind == "system" {
            return gmail_error(400, "invalidArgument", "Cannot delete system label", None);
        }
        let Some(updates) = acc.delete_label(lid) else {
            return gmail_error(404, "notFound", "Label not found", None);
        };
        let mut msgs = Vec::new();
        let mut hist = Vec::new();
        for (m, evs) in updates {
            msgs.push(m);
            hist.extend(evs);
        }
        ctx.persist.enqueue_delta(AccountDelta {
            email: email.to_owned(),
            meta: Box::new(acc.meta()),
            upsert_messages: msgs,
            delete_messages: Vec::new(),
            upsert_drafts: Vec::new(),
            delete_drafts: Vec::new(),
            append_history: hist,
            append_sent: Vec::new(),
            prune_history_below: None,
        })
    };
    ack.finish().await;
    no_content_reply()
}

fn handle_messages_list(
    ctx: &Arc<AppContext>,
    email: &str,
    query: &BTreeMap<String, Vec<String>>,
) -> HttpReply {
    let max_results = query_first(query, "maxResults")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 500);
    let include_spam_trash = query_first(query, "includeSpamTrash") == Some("true");
    let label_ids = query.get("labelIds").cloned().unwrap_or_default();

    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);

    // Audit partial listing (`fields=messages(id),nextPageToken`).
    if query_first(query, "fields") == Some("messages(id),nextPageToken") {
        let cursor = query_first(query, "pageToken");
        let filtered: Vec<&crate::state::StoredMessage> = if let Some(q) = query_first(query, "q") {
            acc.search_messages(q, &label_ids, include_spam_trash)
        } else {
            acc.messages
                .values()
                .filter(|m| {
                    if !include_spam_trash && m.labels.iter().any(|l| l == "TRASH" || l == "SPAM") {
                        return false;
                    }
                    label_ids.iter().all(|l| m.labels.contains(l))
                })
                .collect()
        };
        let mut ids: Vec<&str> = filtered
            .into_iter()
            .map(|m| m.id.as_str())
            .filter(|id| cursor.is_none_or(|c| *id < c))
            .collect();
        ids.sort_by(|a, b| b.cmp(a));
        let has_more = ids.len() > max_results;
        let page_ids = &ids[..ids.len().min(max_results)];
        let mut resp = json!({
            "messages": page_ids.iter().map(|id| json!({"id": id})).collect::<Vec<_>>(),
        });
        if has_more && let Some(last) = page_ids.last() {
            resp["nextPageToken"] = json!(last);
        }
        return json_reply(StatusCode::OK, &resp);
    }

    let offset = query_first(query, "pageToken")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);

    let matches: Vec<(&str, &str)> = if let Some(q) = query_first(query, "q") {
        acc.search_messages(q, &label_ids, include_spam_trash)
            .into_iter()
            .map(|m| (m.id.as_str(), m.thread_id.as_str()))
            .collect()
    } else {
        let mut msgs: Vec<&crate::state::StoredMessage> = acc
            .messages
            .values()
            .filter(|m| {
                if !include_spam_trash && m.labels.iter().any(|l| l == "TRASH" || l == "SPAM") {
                    return false;
                }
                label_ids.iter().all(|l| m.labels.contains(l))
            })
            .collect();
        msgs.sort_by(|a, b| {
            b.internal_date_ms
                .cmp(&a.internal_date_ms)
                .then_with(|| b.id.cmp(&a.id))
        });
        msgs.into_iter()
            .map(|m| (m.id.as_str(), m.thread_id.as_str()))
            .collect()
    };

    let end = offset.saturating_add(max_results).min(matches.len());
    let slice = if offset < matches.len() {
        &matches[offset..end]
    } else {
        &[]
    };
    let mut resp = json!({
        "messages": slice.iter().map(|(id, tid)| json!({"id": id, "threadId": tid})).collect::<Vec<_>>(),
        "resultSizeEstimate": matches.len(),
    });
    if end < matches.len() {
        resp["nextPageToken"] = json!(end.to_string());
    }
    json_reply(StatusCode::OK, &resp)
}

fn handle_threads_list(
    ctx: &Arc<AppContext>,
    email: &str,
    query: &BTreeMap<String, Vec<String>>,
) -> HttpReply {
    let max_results = query_first(query, "maxResults")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 500);
    let offset = query_first(query, "pageToken")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let include_spam_trash = query_first(query, "includeSpamTrash") == Some("true");
    let label_ids = query.get("labelIds").cloned().unwrap_or_default();
    let q = query_first(query, "q").unwrap_or("");

    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    let mut thread_max_hid: BTreeMap<&str, u64> = BTreeMap::new();
    for m in acc.messages.values() {
        thread_max_hid
            .entry(m.thread_id.as_str())
            .and_modify(|h| *h = (*h).max(m.history_id))
            .or_insert(m.history_id);
    }

    let msgs = acc.search_messages(q, &label_ids, include_spam_trash);
    let mut seen = BTreeSet::new();
    let mut threads = Vec::new();
    for m in msgs {
        if seen.insert(m.thread_id.as_str()) {
            let max_hid = thread_max_hid
                .get(m.thread_id.as_str())
                .copied()
                .unwrap_or(m.history_id);
            threads.push((m.thread_id.as_str(), m.snippet.as_str(), max_hid));
        }
    }
    let end = offset.saturating_add(max_results).min(threads.len());
    let slice = if offset < threads.len() {
        &threads[offset..end]
    } else {
        &[]
    };
    let mut resp = json!({
        "threads": slice.iter().map(|(tid, snip, hid)| json!({
            "id": tid,
            "snippet": snip,
            "historyId": hid.to_string(),
        })).collect::<Vec<_>>(),
        "resultSizeEstimate": threads.len(),
    });
    if end < threads.len() {
        resp["nextPageToken"] = json!(end.to_string());
    }
    json_reply(StatusCode::OK, &resp)
}

fn handle_message_get(
    ctx: &Arc<AppContext>,
    email: &str,
    mid: &str,
    query: &BTreeMap<String, Vec<String>>,
) -> HttpReply {
    let format = query_first(query, "format").unwrap_or("full");
    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    let Some(msg) = acc.messages.get(mid) else {
        return gmail_error(404, "notFound", "Message not found", None);
    };
    if format == "raw" && acc.faults.withheld_messages.contains(mid) {
        return gmail_error(503, "backendError", "Injected withheld raw fetch", None);
    }
    let mut resp = json!({
        "id": msg.id,
        "threadId": msg.thread_id,
        "labelIds": msg.labels,
        "historyId": msg.history_id.to_string(),
        "internalDate": msg.internal_date_ms.to_string(),
        "sizeEstimate": msg.raw.len(),
        "snippet": msg.snippet,
    });
    if format == "raw" {
        resp["raw"] = json!(URL_SAFE_NO_PAD.encode(&msg.raw));
    }
    json_reply(StatusCode::OK, &resp)
}

enum SendOutcome {
    NotFound,
    DroppedNotApplied(PersistAck),
    Stored {
        msg_id: String,
        thread_id: String,
        labels: Vec<String>,
        drop_applied: bool,
        ack: PersistAck,
    },
}

async fn finish_send_outcome(outcome: SendOutcome) -> Result<HttpReply, ()> {
    match outcome {
        SendOutcome::NotFound => Ok(gmail_error(
            404,
            "notFound",
            "Requested entity was not found.",
            None,
        )),
        SendOutcome::DroppedNotApplied(ack) => {
            ack.finish().await;
            Err(())
        }
        SendOutcome::Stored {
            msg_id,
            thread_id,
            labels,
            drop_applied,
            ack,
        } => {
            ack.finish().await;
            if drop_applied {
                return Err(());
            }
            Ok(json_reply(
                StatusCode::OK,
                &json!({
                    "id": msg_id,
                    "threadId": thread_id,
                    "labelIds": labels,
                }),
            ))
        }
    }
}

async fn handle_message_send(
    ctx: &Arc<AppContext>,
    email: &str,
    body_bytes: &Bytes,
) -> Result<HttpReply, ()> {
    if let Some(fault) = take_refusal(ctx, email, RefusalSlot::Send).await {
        return Ok(refusal_reply(&fault));
    }
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return Ok(reply),
    };
    let Some(raw_b64) = body.get("raw").and_then(Value::as_str) else {
        return Ok(gmail_error(400, "invalidArgument", "raw is required", None));
    };
    let Ok(raw) = decode_base64url(raw_b64) else {
        return Ok(gmail_error(
            400,
            "invalidArgument",
            "Invalid base64url raw",
            None,
        ));
    };
    let thread_id = body
        .get("threadId")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let outcome = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        // Validate threadId BEFORE consuming drop_next_send.
        if let Some(ref tid) = thread_id
            && !acc.messages.values().any(|m| m.thread_id == *tid)
        {
            SendOutcome::NotFound
        } else {
            let drop_mode = acc.faults.drop_next_send.take();
            if drop_mode == Some(DropSendMode::NotApplied) {
                let ack = enqueue_meta_if_enabled(ctx, email, acc.meta());
                SendOutcome::DroppedNotApplied(ack)
            } else {
                let (msg, event) =
                    acc.store_stamped(&raw, vec!["SENT".to_owned()], thread_id, false);
                let rec = acc.record_sent(&msg, "messages.send");
                let msg_id = msg.id.clone();
                let tid = msg.thread_id.clone();
                let labels = msg.labels.clone();
                let ack = ctx.persist.enqueue_delta(AccountDelta {
                    email: email.to_owned(),
                    meta: Box::new(acc.meta()),
                    upsert_messages: vec![msg],
                    delete_messages: Vec::new(),
                    upsert_drafts: Vec::new(),
                    delete_drafts: Vec::new(),
                    append_history: vec![event],
                    append_sent: vec![rec],
                    prune_history_below: None,
                });
                SendOutcome::Stored {
                    msg_id,
                    thread_id: tid,
                    labels,
                    drop_applied: drop_mode == Some(DropSendMode::Applied),
                    ack,
                }
            }
        }
    };

    finish_send_outcome(outcome).await
}

async fn handle_message_modify(
    ctx: &Arc<AppContext>,
    email: &str,
    mid: &str,
    body_bytes: &Bytes,
) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let add = string_array(body.get("addLabelIds"));
    let remove = string_array(body.get("removeLabelIds"));

    let (msg, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        if !add.iter().all(|l| acc.defines_label(l)) {
            return gmail_error(400, "invalidArgument", "labelId not found", None);
        }
        let Some((msg, events)) = acc.modify_labels(mid, &add, &remove) else {
            return gmail_error(404, "notFound", "Message not found", None);
        };
        let ack = if events.is_empty() {
            PersistAck::noop()
        } else {
            ctx.persist.enqueue_delta(AccountDelta {
                email: email.to_owned(),
                meta: Box::new(acc.meta()),
                upsert_messages: vec![msg.clone()],
                delete_messages: Vec::new(),
                upsert_drafts: Vec::new(),
                delete_drafts: Vec::new(),
                append_history: events,
                append_sent: Vec::new(),
                prune_history_below: None,
            })
        };
        (msg, ack)
    };
    ack.finish().await;
    json_reply(
        StatusCode::OK,
        &json!({
            "id": msg.id,
            "threadId": msg.thread_id,
            "labelIds": msg.labels,
        }),
    )
}

async fn handle_batch_modify(ctx: &Arc<AppContext>, email: &str, body_bytes: &Bytes) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let ids = string_array(body.get("ids"));
    let add = string_array(body.get("addLabelIds"));
    let remove = string_array(body.get("removeLabelIds"));

    let ack = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        if !add.iter().all(|l| acc.defines_label(l)) {
            return gmail_error(400, "invalidArgument", "labelId not found", None);
        }
        let mut msgs = Vec::new();
        let mut hist = Vec::new();
        for mid in &ids {
            if let Some((msg, evs)) = acc.modify_labels(mid, &add, &remove)
                && !evs.is_empty()
            {
                msgs.push(msg);
                hist.extend(evs);
            }
        }
        if hist.is_empty() {
            PersistAck::noop()
        } else {
            ctx.persist.enqueue_delta(AccountDelta {
                email: email.to_owned(),
                meta: Box::new(acc.meta()),
                upsert_messages: msgs,
                delete_messages: Vec::new(),
                upsert_drafts: Vec::new(),
                delete_drafts: Vec::new(),
                append_history: hist,
                append_sent: Vec::new(),
                prune_history_below: None,
            })
        }
    };
    ack.finish().await;
    no_content_reply()
}

async fn handle_message_delete(ctx: &Arc<AppContext>, email: &str, mid: &str) -> HttpReply {
    if let Some(reply) = check_delete_guards(ctx, email).await {
        return reply;
    }
    let ack = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        let Some((event, deleted_drafts)) = acc.delete_message_with_drafts(mid) else {
            return gmail_error(404, "notFound", "Message not found", None);
        };
        ctx.persist.enqueue_delta(AccountDelta {
            email: email.to_owned(),
            meta: Box::new(acc.meta()),
            upsert_messages: Vec::new(),
            delete_messages: vec![mid.to_owned()],
            upsert_drafts: Vec::new(),
            delete_drafts: deleted_drafts,
            append_history: vec![event],
            append_sent: Vec::new(),
            prune_history_below: None,
        })
    };
    ack.finish().await;
    no_content_reply()
}

async fn handle_batch_delete(ctx: &Arc<AppContext>, email: &str, body_bytes: &Bytes) -> HttpReply {
    if let Some(reply) = check_delete_guards(ctx, email).await {
        return reply;
    }
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let ids = string_array(body.get("ids"));
    let ack = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        let mut deleted = Vec::new();
        let mut deleted_drafts = Vec::new();
        let mut hist = Vec::new();
        for mid in ids {
            if let Some((ev, drafts)) = acc.delete_message_with_drafts(&mid) {
                deleted.push(mid);
                deleted_drafts.extend(drafts);
                hist.push(ev);
            }
        }
        if deleted.is_empty() {
            PersistAck::noop()
        } else {
            ctx.persist.enqueue_delta(AccountDelta {
                email: email.to_owned(),
                meta: Box::new(acc.meta()),
                upsert_messages: Vec::new(),
                delete_messages: deleted,
                upsert_drafts: Vec::new(),
                delete_drafts: deleted_drafts,
                append_history: hist,
                append_sent: Vec::new(),
                prune_history_below: None,
            })
        }
    };
    ack.finish().await;
    no_content_reply()
}

async fn check_delete_guards(ctx: &Arc<AppContext>, email: &str) -> Option<HttpReply> {
    let full_scope = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        acc.faults.full_scope
    };
    if !full_scope {
        return Some(json_reply(
            StatusCode::FORBIDDEN,
            &json!({
                "error": {
                    "code": 403,
                    "message": "Request had insufficient authentication scopes.",
                    "errors": [{ "reason": "insufficientPermissions" }],
                    "status": "PERMISSION_DENIED",
                    "details": [{ "reason": "ACCESS_TOKEN_SCOPE_INSUFFICIENT" }],
                }
            }),
        ));
    }
    if let Some(fault) = take_refusal(ctx, email, RefusalSlot::Delete).await {
        return Some(refusal_reply(&fault));
    }
    None
}

fn handle_drafts_list(
    ctx: &Arc<AppContext>,
    email: &str,
    query: &BTreeMap<String, Vec<String>>,
) -> HttpReply {
    let max_results = query_first(query, "maxResults")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(500)
        .clamp(1, 500);
    let offset = query_first(query, "pageToken")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let include_spam_trash = query_first(query, "includeSpamTrash") == Some("true");

    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    let items: Vec<Value> = acc
        .drafts
        .iter()
        .filter_map(|(did, mid)| {
            let msg = acc.messages.get(mid)?;
            if !include_spam_trash && msg.labels.iter().any(|l| l == "TRASH" || l == "SPAM") {
                return None;
            }
            Some(json!({
                "id": did,
                "message": { "id": mid, "threadId": msg.thread_id },
            }))
        })
        .collect();
    let end = offset.saturating_add(max_results).min(items.len());
    let slice = if offset < items.len() {
        &items[offset..end]
    } else {
        &[]
    };
    let mut resp = json!({
        "drafts": slice,
        "resultSizeEstimate": items.len(),
    });
    if end < items.len() {
        resp["nextPageToken"] = json!(end.to_string());
    }
    json_reply(StatusCode::OK, &resp)
}

fn handle_draft_get(
    ctx: &Arc<AppContext>,
    email: &str,
    did: &str,
    query: &BTreeMap<String, Vec<String>>,
) -> HttpReply {
    let raw = query_first(query, "format") == Some("raw");
    let mut guard = ctx.state.lock().expect("state lock");
    let (acc, _) = guard.ensure_account(email);
    draft_reply(acc, did, raw)
}

async fn handle_draft_create(ctx: &Arc<AppContext>, email: &str, body_bytes: &Bytes) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let message = body.get("message").cloned().unwrap_or_else(|| json!({}));
    let Some(raw_b64) = message.get("raw").and_then(Value::as_str) else {
        return gmail_error(400, "invalidArgument", "message.raw is required", None);
    };
    let Ok(raw) = decode_base64url(raw_b64) else {
        return gmail_error(400, "invalidArgument", "Invalid base64url raw", None);
    };
    let thread_id = message
        .get("threadId")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let (reply, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        if let Some(ref tid) = thread_id
            && !acc.messages.values().any(|m| m.thread_id == *tid)
        {
            return gmail_error(404, "notFound", "Requested entity was not found.", None);
        }
        let (did, msg, ev) = acc.create_draft(&raw, thread_id, false);
        let reply = draft_reply(acc, &did, false);
        let ack = ctx.persist.enqueue_delta(AccountDelta {
            email: email.to_owned(),
            meta: Box::new(acc.meta()),
            upsert_messages: vec![msg.clone()],
            delete_messages: Vec::new(),
            upsert_drafts: vec![(did, msg.id)],
            delete_drafts: Vec::new(),
            append_history: vec![ev],
            append_sent: Vec::new(),
            prune_history_below: None,
        });
        (reply, ack)
    };
    ack.finish().await;
    reply
}

async fn handle_draft_update(
    ctx: &Arc<AppContext>,
    email: &str,
    did: &str,
    body_bytes: &Bytes,
) -> HttpReply {
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return reply,
    };
    let message = body.get("message").cloned().unwrap_or_else(|| json!({}));
    let Some(raw_b64) = message.get("raw").and_then(Value::as_str) else {
        return gmail_error(400, "invalidArgument", "message.raw is required", None);
    };
    let Ok(raw) = decode_base64url(raw_b64) else {
        return gmail_error(400, "invalidArgument", "Invalid base64url raw", None);
    };
    let thread_id = message
        .get("threadId")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let (reply, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        if !acc.drafts.contains_key(did) {
            return gmail_error(404, "notFound", "Requested entity was not found.", None);
        }
        if let Some(ref tid) = thread_id
            && !acc.messages.values().any(|m| m.thread_id == *tid)
        {
            return gmail_error(404, "notFound", "Requested entity was not found.", None);
        }
        let Some((old_mid, msg, evs)) = acc.update_draft(did, &raw, thread_id, false) else {
            return gmail_error(404, "notFound", "Requested entity was not found.", None);
        };
        let reply = draft_reply(acc, did, false);
        let ack = ctx.persist.enqueue_delta(AccountDelta {
            email: email.to_owned(),
            meta: Box::new(acc.meta()),
            upsert_messages: vec![msg.clone()],
            delete_messages: vec![old_mid],
            upsert_drafts: vec![(did.to_owned(), msg.id)],
            delete_drafts: Vec::new(),
            append_history: evs,
            append_sent: Vec::new(),
            prune_history_below: None,
        });
        (reply, ack)
    };
    ack.finish().await;
    reply
}

async fn handle_draft_delete(ctx: &Arc<AppContext>, email: &str, did: &str) -> HttpReply {
    let ack = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        let Some((old_mid, ev)) = acc.delete_draft(did) else {
            return gmail_error(404, "notFound", "Requested entity was not found.", None);
        };
        ctx.persist.enqueue_delta(AccountDelta {
            email: email.to_owned(),
            meta: Box::new(acc.meta()),
            upsert_messages: Vec::new(),
            delete_messages: vec![old_mid],
            upsert_drafts: Vec::new(),
            delete_drafts: vec![did.to_owned()],
            append_history: ev.into_iter().collect(),
            append_sent: Vec::new(),
            prune_history_below: None,
        })
    };
    ack.finish().await;
    no_content_reply()
}

async fn handle_draft_send(
    ctx: &Arc<AppContext>,
    email: &str,
    body_bytes: &Bytes,
) -> Result<HttpReply, ()> {
    if let Some(fault) = take_refusal(ctx, email, RefusalSlot::Send).await {
        return Ok(refusal_reply(&fault));
    }
    let body = match parse_json_object(body_bytes) {
        Ok(v) => v,
        Err(reply) => return Ok(reply),
    };
    let did = body
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let outcome = {
        let mut guard = ctx.state.lock().expect("state lock");
        let (acc, _) = guard.ensure_account(email);
        // Validate draft_id exists BEFORE consuming drop_next_send.
        let draft_exists = acc
            .drafts
            .get(&did)
            .is_some_and(|mid| acc.messages.contains_key(mid));
        if draft_exists {
            let drop_mode = acc.faults.drop_next_send.take();
            if drop_mode == Some(DropSendMode::NotApplied) {
                let ack = enqueue_meta_if_enabled(ctx, email, acc.meta());
                SendOutcome::DroppedNotApplied(ack)
            } else if let Some((old_mid, sent_msg, evs, rec)) = acc.send_draft(&did, false) {
                let msg_id = sent_msg.id.clone();
                let thread_id = sent_msg.thread_id.clone();
                let labels = sent_msg.labels.clone();
                let ack = ctx.persist.enqueue_delta(AccountDelta {
                    email: email.to_owned(),
                    meta: Box::new(acc.meta()),
                    upsert_messages: vec![sent_msg],
                    delete_messages: vec![old_mid],
                    upsert_drafts: Vec::new(),
                    delete_drafts: vec![did],
                    append_history: evs,
                    append_sent: vec![rec],
                    prune_history_below: None,
                });
                SendOutcome::Stored {
                    msg_id,
                    thread_id,
                    labels,
                    drop_applied: drop_mode == Some(DropSendMode::Applied),
                    ack,
                }
            } else {
                SendOutcome::NotFound
            }
        } else {
            SendOutcome::NotFound
        }
    };

    finish_send_outcome(outcome).await
}

fn draft_reply(acc: &crate::state::AccountState, did: &str, include_raw: bool) -> HttpReply {
    let Some(mid) = acc.drafts.get(did) else {
        return gmail_error(404, "notFound", "Requested entity was not found.", None);
    };
    let Some(msg) = acc.messages.get(mid) else {
        return gmail_error(404, "notFound", "Requested entity was not found.", None);
    };
    if include_raw
        && (acc.faults.withheld_messages.contains(&msg.id)
            || acc.faults.withheld_messages.contains(did))
    {
        return gmail_error(503, "backendError", "Injected withheld raw fetch", None);
    }
    let mut message = json!({
        "id": msg.id,
        "threadId": msg.thread_id,
        "labelIds": msg.labels,
    });
    if include_raw {
        message["raw"] = json!(URL_SAFE_NO_PAD.encode(&msg.raw));
    }
    json_reply(StatusCode::OK, &json!({ "id": did, "message": message }))
}

fn enqueue_meta_if_enabled(
    ctx: &Arc<AppContext>,
    email: &str,
    meta: crate::state::AccountMeta,
) -> PersistAck {
    if ctx.persist.is_enabled() {
        ctx.persist
            .enqueue_delta(AccountDelta::meta_only(email.to_owned(), meta))
    } else {
        PersistAck::noop()
    }
}

enum RefusalSlot {
    Blanket,
    Send,
    Delete,
}

async fn take_refusal(
    ctx: &Arc<AppContext>,
    email: &str,
    slot: RefusalSlot,
) -> Option<RefusalFault> {
    let (fault, ack) = {
        let mut guard = ctx.state.lock().expect("state lock");
        let acc = guard.accounts.get_mut(email)?;
        let target = match slot {
            RefusalSlot::Blanket => &mut acc.faults.refuse,
            RefusalSlot::Send => &mut acc.faults.send_refusal,
            RefusalSlot::Delete => &mut acc.faults.delete_failure,
        };
        let current = target.clone()?;
        let mut changed = false;
        if let Some(rem) = current.remaining {
            changed = true;
            if rem <= 1 {
                *target = None;
            } else if let Some(slot_mut) = target.as_mut() {
                slot_mut.remaining = Some(rem - 1);
            }
        }
        let ack = if changed {
            enqueue_meta_if_enabled(ctx, email, acc.meta())
        } else {
            PersistAck::noop()
        };
        (Some(current), ack)
    };
    ack.finish().await;
    fault
}

fn refusal_reply(fault: &RefusalFault) -> HttpReply {
    gmail_error(
        fault.status,
        &fault.reason,
        &fault.message,
        fault.retry_after_s,
    )
}

pub(crate) fn gmail_error(
    status: u16,
    reason: &str,
    message: &str,
    retry_after_s: Option<u64>,
) -> HttpReply {
    let mut reply = json_reply(
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        &json!({
            "error": {
                "code": status,
                "message": message,
                "errors": [{ "reason": reason, "message": message }],
            }
        }),
    );
    if let Some(secs) = retry_after_s {
        reply
            .headers
            .push(("retry-after".to_owned(), secs.to_string()));
    }
    reply
}

fn decode_base64url(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    URL_SAFE_NO_PAD
        .decode(raw.trim())
        .or_else(|_| URL_SAFE.decode(raw.trim()))
}

fn string_array(val: Option<&Value>) -> Vec<String> {
    val.and_then(Value::as_array).map_or_default(|arr| {
        arr.iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect()
    })
}

pub(crate) fn parse_query(query: &str) -> BTreeMap<String, Vec<String>> {
    let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
        map.entry(k.into_owned()).or_default().push(v.into_owned());
    }
    map
}

pub(crate) fn query_first<'a>(
    query: &'a BTreeMap<String, Vec<String>>,
    key: &str,
) -> Option<&'a str> {
    query.get(key).and_then(|v| v.first()).map(String::as_str)
}

pub(crate) fn pct_decode(segment: &str) -> String {
    let mut out = Vec::with_capacity(segment.len());
    let bytes = segment.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn jitter_for(max_ms: u64) -> u64 {
    if max_ms == 0 {
        return 0;
    }
    let seq = JITTER_COUNTER.fetch_add(1, Ordering::Relaxed);
    let ts = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| {
        u64::try_from(d.as_nanos() & u128::from(u64::MAX)).unwrap_or(0)
    });
    // SplitMix64 mixing so concurrent requests get distinct jitter values.
    let mut z = ts.wrapping_add(seq.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    z % max_ms
}
