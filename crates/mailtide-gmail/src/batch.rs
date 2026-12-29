//! Gmail batch requests (`multipart/mixed`), with membership validated up
//! front and responses correlated to requests by part id (review #18).
//!
//! At most 50 calls per batch (Google's recommendation; larger batches trip
//! the per-user concurrency limit). Raw message gets are never batched.

use std::collections::BTreeMap;

use crate::http::{HttpRequest, HttpResponse, Method};

/// The largest batch mailtide sends.
pub const MAX_BATCH: usize = 50;

const BOUNDARY: &str = "mailtide_batch_boundary";

/// A validated batch: 1 to [`MAX_BATCH`] requests, none of them raw gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchPlan {
    parts: Vec<HttpRequest>,
}

/// Why a batch couldn't be built or read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchError {
    /// No requests.
    Empty,
    /// More than [`MAX_BATCH`] requests.
    TooLarge(usize),
    /// A raw message get (too large to batch).
    RawNotBatchable,
    /// The response isn't `multipart/mixed` with a boundary.
    NotMultipart,
    /// A part couldn't be parsed.
    MalformedPart(String),
    /// A request has no response.
    Missing(usize),
    /// A request got two responses.
    Duplicate(usize),
    /// A response names no request of this batch.
    Unexpected(String),
}

impl BatchPlan {
    /// Validate `requests` as one batch.
    pub fn new(requests: Vec<HttpRequest>) -> Result<Self, BatchError> {
        match requests.len() {
            0 => Err(BatchError::Empty),
            n if n > MAX_BATCH => Err(BatchError::TooLarge(n)),
            _ if requests
                .iter()
                .any(|r| r.query.iter().any(|(k, v)| k == "format" && v == "raw")) =>
            {
                Err(BatchError::RawNotBatchable)
            }
            _ => Ok(Self { parts: requests }),
        }
    }

    /// The requests, in part order.
    #[must_use]
    pub fn requests(&self) -> &[HttpRequest] {
        &self.parts
    }
}

/// A batch ready to POST to `/batch/gmail/v1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedBatch {
    /// The `Content-Type` header, with boundary.
    pub content_type: String,
    /// The multipart body.
    pub body: Vec<u8>,
}

/// The batch endpoint's path.
pub const BATCH_PATH: &str = "/batch/gmail/v1";

/// Pick a boundary that does not appear in any inner request.
fn pick_boundary(plan: &BatchPlan) -> String {
    let collides = |candidate: &str| {
        let needle = candidate.as_bytes();
        plan.parts.iter().any(|req| {
            req.path.contains(candidate)
                || req
                    .query
                    .iter()
                    .any(|(k, v)| k.contains(candidate) || v.contains(candidate))
                || req
                    .body
                    .as_deref()
                    .is_some_and(|b| b.windows(needle.len()).any(|w| w == needle))
        })
    };
    if !collides(BOUNDARY) {
        return BOUNDARY.to_owned();
    }
    for suffix in 1_u64.. {
        let candidate = format!("{BOUNDARY}_{suffix}");
        if !collides(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

/// Encode a plan. Part `i` has `Content-ID: <item-i>`.
#[must_use]
pub fn encode(plan: &BatchPlan) -> EncodedBatch {
    let boundary = pick_boundary(plan);
    let mut body = Vec::new();
    for (index, request) in plan.parts.iter().enumerate() {
        let header = format!(
            "--{boundary}\r\nContent-Type: application/http\r\nContent-ID: <item-{index}>\r\n\r\n{} {} HTTP/1.1\r\n",
            request.method.as_str(),
            request.path_and_query()
        );
        body.extend_from_slice(header.as_bytes());
        match (&request.method, &request.body) {
            (Method::Get, _) | (_, None) => body.extend_from_slice(b"\r\n"),
            (Method::Post | Method::Put | Method::Patch | Method::Delete, Some(payload)) => {
                body.extend_from_slice(b"Content-Type: application/json\r\n\r\n");
                body.extend_from_slice(payload);
                body.extend_from_slice(b"\r\n");
            }
        }
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    EncodedBatch {
        content_type: format!("multipart/mixed; boundary={boundary}"),
        body,
    }
}

/// Split a batch response into one response per request, in plan order.
pub fn decode(plan: &BatchPlan, response: &HttpResponse) -> Result<Vec<HttpResponse>, BatchError> {
    let content_type = response
        .header("content-type")
        .ok_or(BatchError::NotMultipart)?;
    let mut segments = content_type.split(';').map(str::trim);
    let media_type = segments.next().ok_or(BatchError::NotMultipart)?;
    if !media_type
        .as_bytes()
        .get(..10)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"multipart/"))
    {
        return Err(BatchError::NotMultipart);
    }
    let boundary = segments
        .find_map(|param| {
            let (name, value) = param.split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case("boundary")
                .then(|| value.trim().trim_matches('"').to_owned())
        })
        .filter(|b| !b.is_empty())
        .ok_or(BatchError::NotMultipart)?;
    let mut by_index: BTreeMap<usize, HttpResponse> = BTreeMap::new();
    for part in split_parts(&response.body, &boundary)? {
        if part.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let (headers, rest) =
            split_head(part).ok_or_else(|| BatchError::MalformedPart(first_line(part)))?;
        let id = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("content-id"))
            .map(|(_, v)| v.trim_matches(|c| c == '<' || c == '>').to_owned())
            .ok_or_else(|| BatchError::MalformedPart("part without Content-ID".into()))?;
        let index = id
            .strip_prefix("response-item-")
            .and_then(|n| n.parse::<usize>().ok())
            .filter(|n| *n < plan.parts.len())
            .ok_or_else(|| BatchError::Unexpected(id.clone()))?;
        let inner = parse_http(rest)?;
        if by_index.insert(index, inner).is_some() {
            return Err(BatchError::Duplicate(index));
        }
    }
    (0..plan.parts.len())
        .map(|index| by_index.remove(&index).ok_or(BatchError::Missing(index)))
        .collect()
}

fn trim_end_ows(mut bytes: &[u8]) -> &[u8] {
    while let Some((last, rest)) = bytes.split_last() {
        if matches!(*last, b' ' | b'\t') {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

/// Strip at most one boundary-preceding CRLF or LF (RFC 2046 §5.1.1).
fn strip_one_eol(part: &[u8]) -> &[u8] {
    part.strip_suffix(b"\r\n")
        .or_else(|| part.strip_suffix(b"\n"))
        .unwrap_or(part)
}

/// Split a multipart body only on line-anchored boundary delimiters so text
/// inside a body matching `--{boundary}` is never treated as a boundary.
/// Fails with [`BatchError::MalformedPart`] when the closing `--{boundary}--`
/// delimiter is missing.
fn split_parts<'a>(body: &'a [u8], boundary: &str) -> Result<Vec<&'a [u8]>, BatchError> {
    let open = format!("--{boundary}");
    let close = format!("--{boundary}--");
    let open = open.as_bytes();
    let close = close.as_bytes();
    let mut parts = Vec::new();
    let mut current_start: Option<usize> = None;
    let mut closed = false;
    let mut offset = 0;
    for raw_line in body.split_inclusive(|&b| b == b'\n') {
        let line_end = offset + raw_line.len();
        let without_nl = raw_line.strip_suffix(b"\n").unwrap_or(raw_line);
        let without_crlf = without_nl.strip_suffix(b"\r").unwrap_or(without_nl);
        let trimmed = trim_end_ows(without_crlf);
        if trimmed == open {
            if let Some(start) = current_start {
                parts.push(strip_one_eol(&body[start..offset]));
            }
            current_start = Some(line_end);
        } else if trimmed == close {
            if let Some(start) = current_start.take() {
                parts.push(strip_one_eol(&body[start..offset]));
            }
            closed = true;
            break;
        }
        offset = line_end;
    }
    if !closed {
        return Err(BatchError::MalformedPart(format!(
            "missing closing boundary --{boundary}--"
        )));
    }
    Ok(parts)
}

fn first_line(bytes: &[u8]) -> String {
    let line = bytes.split(|&b| b == b'\n').next().unwrap_or_default();
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    String::from_utf8_lossy(line).chars().take(80).collect()
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

type Headers = Vec<(String, String)>;

fn parse_headers(head: &[u8]) -> Headers {
    head.split(|&b| b == b'\n')
        .filter_map(|line| {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let text = String::from_utf8_lossy(line);
            let (k, v) = text.split_once(':')?;
            Some((k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        })
        .collect()
}

/// Headers and the rest of a MIME part or HTTP message, picking the earliest
/// blank-line separator (`\r\n\r\n` vs `\n\n`).
fn split_head(bytes: &[u8]) -> Option<(Headers, &[u8])> {
    let crlf = find_subslice(bytes, b"\r\n\r\n").map(|pos| (pos, 4));
    let lf = find_subslice(bytes, b"\n\n").map(|pos| (pos, 2));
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
    let head = &bytes[..pos];
    let rest = &bytes[pos + sep_len..];
    Some((parse_headers(head), rest))
}

fn parse_http(bytes: &[u8]) -> Result<HttpResponse, BatchError> {
    let status_line = first_line(bytes);
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| BatchError::MalformedPart(status_line.clone()))?;
    let after_status = bytes
        .iter()
        .position(|&b| b == b'\n')
        .map(|pos| &bytes[pos + 1..])
        .ok_or_else(|| BatchError::MalformedPart(status_line.clone()))?;
    let (headers, body) = if let Some(body) = after_status
        .strip_prefix(b"\r\n")
        .or_else(|| after_status.strip_prefix(b"\n"))
    {
        (Vec::new(), body)
    } else {
        split_head(after_status).ok_or_else(|| {
            BatchError::MalformedPart(format!("missing header terminator after {status_line}"))
        })?
    };
    Ok(HttpResponse {
        status,
        headers,
        body: body.to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(path: &str) -> HttpRequest {
        HttpRequest {
            method: Method::Get,
            path: path.into(),
            query: vec![("format".into(), "minimal".into())],
            body: None,
        }
    }

    #[test]
    fn plans_are_validated() {
        assert_eq!(BatchPlan::new(Vec::new()), Err(BatchError::Empty));
        assert_eq!(
            BatchPlan::new(vec![get("/x"); 51]),
            Err(BatchError::TooLarge(51))
        );
        let mut raw = get("/x");
        raw.query = vec![("format".into(), "raw".into())];
        assert_eq!(BatchPlan::new(vec![raw]), Err(BatchError::RawNotBatchable));
    }

    #[test]
    fn encodes_one_part_per_request() {
        let plan = BatchPlan::new(vec![get("/a"), get("/b")]).expect("valid");
        let encoded = encode(&plan);
        let body = String::from_utf8(encoded.body).expect("utf8");
        assert!(body.contains("Content-ID: <item-0>\r\n\r\nGET /a?format=minimal HTTP/1.1"));
        assert!(body.contains("Content-ID: <item-1>"));
        assert!(body.ends_with(&format!("--{BOUNDARY}--\r\n")));
    }

    #[test]
    fn a_body_goes_with_any_method_but_get() {
        let patch = HttpRequest {
            method: Method::Patch,
            path: "/l".into(),
            query: Vec::new(),
            body: Some(b"{\"name\":\"x\"}".to_vec()),
        };
        let delete = HttpRequest {
            method: Method::Delete,
            path: "/d".into(),
            query: Vec::new(),
            body: None,
        };
        let plan = BatchPlan::new(vec![patch, delete]).expect("valid");
        let body = String::from_utf8(encode(&plan).body).expect("utf8");
        assert!(body.contains(
            "PATCH /l HTTP/1.1\r\nContent-Type: application/json\r\n\r\n{\"name\":\"x\"}\r\n"
        ));
        assert!(body.contains("DELETE /d HTTP/1.1\r\n\r\n--"));
        assert!(body.ends_with(&format!("--{BOUNDARY}--\r\n")));
    }

    fn response(body: &str) -> HttpResponse {
        HttpResponse {
            status: 200,
            headers: vec![(
                "content-type".into(),
                "multipart/mixed; boundary=batch_x".into(),
            )],
            body: body.as_bytes().to_vec(),
        }
    }

    #[test]
    fn decodes_out_of_order_parts_into_plan_order() {
        let plan = BatchPlan::new(vec![get("/a"), get("/b")]).expect("valid");
        let body = "--batch_x\r\nContent-Type: application/http\r\nContent-ID: <response-item-1>\r\n\r\nHTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\n\r\n{\"error\":{}}\r\n--batch_x\r\nContent-Type: application/http\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"id\":\"a\"}\r\n--batch_x--\r\n";
        let parts = decode(&plan, &response(body)).expect("decodes");
        assert_eq!(parts[0].status, 200);
        assert_eq!(parts[0].body, b"{\"id\":\"a\"}");
        assert_eq!(parts[1].status, 404);
    }

    #[test]
    fn missing_and_duplicate_parts_are_errors() {
        let plan = BatchPlan::new(vec![get("/a"), get("/b")]).expect("valid");
        let one = "--batch_x\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 200 OK\r\n\r\n{}\r\n--batch_x--\r\n";
        assert_eq!(decode(&plan, &response(one)), Err(BatchError::Missing(1)));
        let twice = format!("{}{}", &one[..one.len() - 13], one);
        assert_eq!(
            decode(&plan, &response(&twice)),
            Err(BatchError::Duplicate(0))
        );
    }

    #[test]
    fn decode_checks_multipart_media_type_and_case_insensitive_boundary() {
        let plan = BatchPlan::new(vec![get("/a")]).expect("valid");
        let body = "--batch_x\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 200 OK\r\n\r\n{\"id\":\"a\"}\r\n--batch_x--\r\n";

        let non_multipart = HttpResponse {
            status: 200,
            headers: vec![(
                "content-type".into(),
                "application/json; boundary=batch_x".into(),
            )],
            body: body.as_bytes().to_vec(),
        };
        assert_eq!(decode(&plan, &non_multipart), Err(BatchError::NotMultipart));

        let upper = HttpResponse {
            status: 200,
            headers: vec![(
                "content-type".into(),
                "MULTIPART/MIXED; BOUNDARY=\"batch_x\"".into(),
            )],
            body: body.as_bytes().to_vec(),
        };
        let parts = decode(&plan, &upper).expect("decodes case-insensitive multipart");
        assert_eq!(parts[0].body, b"{\"id\":\"a\"}");
    }

    #[test]
    fn decode_ignores_inline_boundary_text_and_picks_earliest_header_separator() {
        let plan = BatchPlan::new(vec![get("/a")]).expect("valid");
        let body = concat!(
            "--batch_x\n",
            "Content-Type: application/http\n",
            "Content-ID: <response-item-0>\n\n",
            "HTTP/1.1 200 OK\n",
            "Content-Type: application/json\n\n",
            "{\"snippet\":\"contains --batch_x inline and \\r\\n\\r\\n\",\r\n\r\n\"ok\":true}\n",
            "--batch_x--\n"
        );
        let parts = decode(&plan, &response(body)).expect("decodes");
        assert_eq!(parts[0].status, 200);
        assert_eq!(
            parts[0].body,
            b"{\"snippet\":\"contains --batch_x inline and \\r\\n\\r\\n\",\r\n\r\n\"ok\":true}"
        );
    }

    #[test]
    fn encode_avoids_boundary_collision_with_inner_body() {
        let req = HttpRequest {
            method: Method::Post,
            path: "/x".into(),
            query: Vec::new(),
            body: Some(format!("{{\"note\":\"--{BOUNDARY}\"}}").into_bytes()),
        };
        let plan = BatchPlan::new(vec![req]).expect("valid");
        let encoded = encode(&plan);
        assert_ne!(
            encoded.content_type,
            format!("multipart/mixed; boundary={BOUNDARY}")
        );
        assert!(encoded.content_type.contains(&format!("{BOUNDARY}_1")));
        let body = String::from_utf8(encoded.body).expect("utf8");
        assert!(body.starts_with(&format!("--{BOUNDARY}_1\r\n")));
        assert!(body.ends_with(&format!("--{BOUNDARY}_1--\r\n")));
    }

    #[test]
    fn decode_rejects_truncated_204_missing_header_terminator_and_closing_boundary() {
        let plan = BatchPlan::new(vec![get("/a")]).expect("valid");
        let truncated = "--batch_x\r\nContent-Type: application/http\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 204 No Content\r\nContent-Length: 0\r\n";
        assert!(matches!(
            decode(&plan, &response(truncated)),
            Err(BatchError::MalformedPart(_))
        ));
    }

    #[test]
    fn decode_rejects_missing_closing_boundary_with_complete_inner_http() {
        let plan = BatchPlan::new(vec![get("/a")]).expect("valid");
        let truncated = "--batch_x\r\nContent-Type: application/http\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"id\":\"a\"}\r\n";
        assert!(matches!(
            decode(&plan, &response(truncated)),
            Err(BatchError::MalformedPart(_))
        ));
    }

    #[test]
    fn decode_rejects_inner_http_without_header_terminator() {
        let plan = BatchPlan::new(vec![get("/a")]).expect("valid");
        let bad = "--batch_x\r\nContent-Type: application/http\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/json\r\n--batch_x--\r\n";
        assert!(matches!(
            decode(&plan, &response(bad)),
            Err(BatchError::MalformedPart(_))
        ));
    }

    #[test]
    fn decode_preserves_trailing_newlines_and_valid_204_empty_response() {
        let plan = BatchPlan::new(vec![get("/a"), get("/b")]).expect("valid");
        let body = concat!(
            "--batch_x\r\n",
            "Content-Type: application/http\r\n",
            "Content-ID: <response-item-0>\r\n\r\n",
            "HTTP/1.1 200 OK\r\n",
            "Content-Type: text/plain\r\n\r\n",
            "line\n\n\r\n",
            "--batch_x\r\n",
            "Content-Type: application/http\r\n",
            "Content-ID: <response-item-1>\r\n\r\n",
            "HTTP/1.1 204 No Content\r\n\r\n",
            "\r\n",
            "--batch_x--\r\n",
        );
        let parts = decode(&plan, &response(body)).expect("decodes");
        assert_eq!(parts[0].status, 200);
        assert_eq!(parts[0].body, b"line\n\n");
        assert_eq!(parts[1].status, 204);
        assert!(parts[1].body.is_empty());
    }

    #[test]
    fn encode_and_decode_preserve_non_utf8_binary_payloads() {
        let payload = vec![0xff, 0xfe, 0x00, 0x80, b'\n', b'\n', 0xc0, 0xaf];
        let post = HttpRequest {
            method: Method::Post,
            path: "/upload".into(),
            query: Vec::new(),
            body: Some(payload.clone()),
        };
        let plan = BatchPlan::new(vec![post]).expect("valid");
        let encoded = encode(&plan);
        assert!(
            encoded
                .body
                .windows(payload.len())
                .any(|w| w == payload.as_slice()),
            "encoded batch body must preserve raw bytes losslessly"
        );

        let mut raw_resp = Vec::new();
        raw_resp.extend_from_slice(
            b"--batch_x\r\nContent-Type: application/http\r\nContent-ID: <response-item-0>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n\r\n",
        );
        raw_resp.extend_from_slice(&payload);
        raw_resp.extend_from_slice(b"\r\n--batch_x--\r\n");
        let resp = HttpResponse {
            status: 200,
            headers: vec![(
                "content-type".into(),
                "multipart/mixed; boundary=batch_x".into(),
            )],
            body: raw_resp,
        };
        let decoded = decode(&plan, &resp).expect("decodes binary payload");
        assert_eq!(decoded[0].status, 200);
        assert_eq!(decoded[0].body, payload);
    }
}
