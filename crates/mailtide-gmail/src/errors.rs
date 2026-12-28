//! Gmail and OAuth errors → engine failures.
//!
//! Gmail reports rate limits as 403 or 429. Either can mean the per-user
//! concurrency limit, the per-user bandwidth cap, a per-user rate limit, or a
//! project-wide limit; the reason and message say which.
//! Account problems (domain policy, mail disabled, delegation revoked, user
//! deleted) block instead of retrying.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mailtide::retry::{
    AccountProblem, Blocking, BlockingFailure, Failure, Retryable, RetryableFailure,
};
use serde::Deserialize;

use crate::http::HttpResponse;

/// Structured classification of a failed Gmail HTTP response, exposing HTTP
/// status, primary reason, and error message alongside the engine [`Failure`]
/// so callers do not need to parse `detail` strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassifiedError {
    /// Engine failure classification.
    pub failure: Failure,
    /// HTTP status code returned by Gmail.
    pub status: u16,
    /// Primary error reason (e.g. `insufficientPermissions`,
    /// `ACCESS_TOKEN_SCOPE_INSUFFICIENT`, `userRateLimitExceeded`), or Google
    /// RPC `status` if no reason was given.
    pub reason: Option<String>,
    /// Error message from Gmail's JSON body, if present.
    pub message: Option<String>,
}

impl ClassifiedError {
    /// Whether Gmail refused this request because the token lacks an OAuth
    /// scope.
    #[must_use]
    pub fn is_missing_scope(&self) -> bool {
        self.status == 403
            && matches!(
                self.reason.as_deref(),
                Some("insufficientPermissions" | "ACCESS_TOKEN_SCOPE_INSUFFICIENT")
            )
    }

    /// Whether Gmail's HTTP status leaves server-side application uncertain
    /// (408 or 5xx).
    #[must_use]
    pub fn may_have_applied(&self) -> bool {
        matches!(self.status, 408 | 500..=599)
    }

    /// Whether Gmail rejected authentication (401) before applying anything.
    #[must_use]
    pub fn is_auth_rejected(&self) -> bool {
        self.status == 401
    }

    /// Whether Gmail answered a draft call with HTTP 400 `invalidArgument` and
    /// a `"Message not a draft"` message (case-insensitive): Gmail's draft and
    /// message ids share a namespace, so a draft-by-id call on an id that is
    /// no longer (or never was) a draft answers this instead of 404.
    #[must_use]
    pub fn is_message_not_a_draft(&self) -> bool {
        self.status == 400
            && self.reason.as_deref().is_some_and(|reason| {
                reason.eq_ignore_ascii_case("invalidArgument")
                    || reason.eq_ignore_ascii_case("INVALID_ARGUMENT")
            })
            && self
                .message
                .as_deref()
                .is_some_and(|msg| msg.to_ascii_lowercase().contains("message not a draft"))
    }
}

#[derive(Deserialize, Default)]
struct WireErrorBody {
    #[serde(default)]
    error: WireError,
}

#[derive(Deserialize, Default)]
struct WireError {
    #[serde(default)]
    message: String,
    #[serde(default)]
    errors: Vec<WireReason>,
    #[serde(default)]
    status: String,
    #[serde(default)]
    details: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct WireReason {
    #[serde(default)]
    reason: String,
}

/// Classify a failed Gmail response.
#[must_use]
pub fn classify(response: &HttpResponse) -> Failure {
    classify_detailed(response).failure
}

/// Classify a failed Gmail response, returning structured metadata alongside
/// the engine [`Failure`].
#[must_use]
pub fn classify_detailed(response: &HttpResponse) -> ClassifiedError {
    classify_response(response, false, current_unix_secs())
}

/// Classify a failed `messages.send` response. `None` means the response
/// does not prove refusal. A retry class still governs the shared quota
/// gate, but any positive refusal here has already consumed the request.
#[must_use]
pub fn classify_send(response: &HttpResponse) -> Option<Failure> {
    classify_send_detailed(response).map(|classified| classified.failure)
}

/// Classify a failed `messages.send` response with structured metadata.
#[must_use]
pub fn classify_send_detailed(response: &HttpResponse) -> Option<ClassifiedError> {
    matches!(response.status, 400 | 401 | 403 | 404 | 413 | 429)
        .then(|| classify_response(response, true, current_unix_secs()))
}

fn current_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .unwrap_or(0)
}

/// Parse an HTTP `Retry-After` header value: either non-negative integer
/// delay-seconds or an RFC 9110 IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`),
/// relative to `now_unix_secs`.
#[must_use]
pub fn parse_retry_after(value: &str, now_unix_secs: i64) -> Option<Duration> {
    let trimmed = value.trim();
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let target = parse_imf_fixdate(trimmed)?;
    let delta = target.saturating_sub(now_unix_secs).max(0);
    Some(Duration::from_secs(u64::try_from(delta).unwrap_or(0)))
}

fn parse_imf_fixdate(value: &str) -> Option<i64> {
    let (day_name, rest) = value.split_once(", ")?;
    if !matches!(
        day_name,
        "Mon" | "Tue" | "Wed" | "Thu" | "Fri" | "Sat" | "Sun"
    ) {
        return None;
    }
    let mut parts = rest.split(' ');
    let day_str = parts.next()?;
    let month_str = parts.next()?;
    let year_str = parts.next()?;
    let time_str = parts.next()?;
    let tz = parts.next()?;
    if parts.next().is_some() || tz != "GMT" {
        return None;
    }
    if day_str.len() != 2 || year_str.len() != 4 {
        return None;
    }
    let day: u8 = day_str.parse().ok()?;
    let month: u8 = match month_str {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = year_str.parse().ok()?;
    if year < 1970 || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let mut hms = time_str.split(':');
    let hh_str = hms.next()?;
    let mm_str = hms.next()?;
    let ss_str = hms.next()?;
    if hms.next().is_some() || hh_str.len() != 2 || mm_str.len() != 2 || ss_str.len() != 2 {
        return None;
    }
    let hh: u8 = hh_str.parse().ok()?;
    let mm: u8 = mm_str.parse().ok()?;
    let ss: u8 = ss_str.parse().ok()?;
    if hh > 23 || mm > 59 || ss > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)?
        .checked_add(i64::from(hh) * 3_600 + i64::from(mm) * 60 + i64::from(ss.min(59)))?;
    Some(secs)
}

fn days_in_month(year: i64, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
fn days_from_civil(year: i64, month: u8, day: u8) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Classify a 429 or 403 rate-limit response from its lowercased error
/// message, falling back to `default` when no specific sub-limit is named.
fn classify_rate_limit(message: &str, default: Retryable) -> Retryable {
    if message.contains("concurrent") {
        Retryable::AccountConcurrency
    } else if message.contains("bandwidth") {
        Retryable::AccountBandwidth
    } else if message.contains("user-rate")
        || message.contains("user rate")
        || message.contains("per-user")
        || message.contains("per user")
        || message.contains("for user")
    {
        Retryable::AccountRateLimited
    } else {
        default
    }
}

fn classify_response(
    response: &HttpResponse,
    keep_not_found_detail: bool,
    now_unix_secs: i64,
) -> ClassifiedError {
    let body: WireErrorBody = serde_json::from_slice(&response.body).unwrap_or_default();
    let reasons: Vec<&str> = body
        .error
        .errors
        .iter()
        .map(|r| r.reason.as_str())
        .collect();
    let message = body.error.message.to_lowercase();
    let scope_reason = if response.status == 403 {
        reasons
            .iter()
            .copied()
            .find(|reason| *reason == "insufficientPermissions")
            .or_else(|| {
                body.error
                    .details
                    .iter()
                    .any(|detail| {
                        detail.get("reason").and_then(serde_json::Value::as_str)
                            == Some("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
                    })
                    .then_some("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
            })
    } else {
        None
    };
    let primary_reason = scope_reason
        .or_else(|| reasons.first().copied())
        .filter(|r| !r.is_empty())
        .or_else(|| (!body.error.status.is_empty()).then_some(body.error.status.as_str()));
    let detail = format!(
        "{} {} {}",
        response.status,
        primary_reason.unwrap_or_default(),
        body.error.message.chars().take(120).collect::<String>()
    )
    .trim()
    .to_owned();
    let retry_after = response
        .header("retry-after")
        .and_then(|value| parse_retry_after(value, now_unix_secs));
    let retryable = |class| {
        Failure::Retryable(RetryableFailure {
            class,
            retry_after,
            detail: detail.clone(),
        })
    };
    let blocking = |class| {
        Failure::Blocking(BlockingFailure {
            class,
            detail: detail.clone(),
        })
    };
    let has = |reason: &str| reasons.contains(&reason);
    let failure = match response.status {
        404 if !keep_not_found_detail => Failure::NotFound,
        // 401: the token expired between minting and use; retrying mints a new one.
        401 | 408 | 500..=599 => retryable(Retryable::Transient),
        429 => retryable(classify_rate_limit(&message, Retryable::AccountRateLimited)),
        403 if has("domainPolicy") => blocking(Blocking::Account(AccountProblem::DomainPolicy)),
        403 if scope_reason.is_some() || has("accessNotConfigured") || has("forbidden") => {
            blocking(Blocking::Account(AccountProblem::ApiAccessDenied))
        }
        403 if has("userRateLimitExceeded") => {
            retryable(classify_rate_limit(&message, Retryable::AccountRateLimited))
        }
        403 if has("rateLimitExceeded") || has("quotaExceeded") || has("dailyLimitExceeded") => {
            retryable(classify_rate_limit(&message, Retryable::ProjectRateLimited))
        }
        400 if message.contains("mail service not enabled") => {
            blocking(Blocking::Account(AccountProblem::MailDisabled))
        }
        _ => blocking(Blocking::Permanent),
    };
    ClassifiedError {
        failure,
        status: response.status,
        reason: primary_reason.map(str::to_owned),
        message: (!body.error.message.is_empty()).then_some(body.error.message),
    }
}

/// Classify an error from minting a delegated access token.
#[must_use]
pub fn classify_token_error(error: &str, description: Option<&str>) -> Failure {
    let detail = format!("{error}: {}", description.unwrap_or_default());
    let blocking = |problem| {
        Failure::Blocking(BlockingFailure {
            class: Blocking::Account(problem),
            detail: detail.clone(),
        })
    };
    let description = description.unwrap_or_default().to_lowercase();
    match error {
        "unauthorized_client" | "access_denied" => blocking(AccountProblem::DelegationRevoked),
        "invalid_grant"
            if description.contains("invalid email") || description.contains("user id") =>
        {
            blocking(AccountProblem::UserDeleted)
        }
        _ => Failure::Retryable(RetryableFailure {
            class: Retryable::Transient,
            retry_after: None,
            detail,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_definitive_send_refusals_count_as_refused() {
        for status in [400, 401, 403, 404, 413, 429] {
            let refusal = response(status, "test", "message refused");
            assert!(classify_send(&refusal).is_some(), "{status}");
        }
        for status in [204, 308, 408, 500, 503] {
            assert_eq!(classify_send(&response(status, "", "")), None, "{status}");
        }
        assert!(matches!(
            classify_send(&response(404, "notFound", "thread is gone")),
            Some(Failure::Blocking(failure)) if failure.detail == "404 notFound thread is gone"
        ));
    }

    fn response(status: u16, reason: &str, message: &str) -> HttpResponse {
        HttpResponse {
            status,
            headers: vec![("retry-after".into(), "7".into())],
            body: format!(r#"{{"error":{{"code":{status},"message":"{message}","errors":[{{"reason":"{reason}"}}]}}}}"#)
                .into_bytes(),
        }
    }

    fn class(failure: &Failure) -> Option<Retryable> {
        match failure {
            Failure::Retryable(retryable) => Some(retryable.class),
            Failure::NotFound | Failure::Blocking(_) => None,
        }
    }

    #[test]
    fn missing_scopes_and_disabled_apis_are_account_problems() {
        for reason in [
            "insufficientPermissions",
            "accessNotConfigured",
            "forbidden",
        ] {
            assert!(
                matches!(
                    classify(&response(403, reason, "x")),
                    Failure::Blocking(BlockingFailure {
                        class: Blocking::Account(AccountProblem::ApiAccessDenied),
                        ..
                    })
                ),
                "{reason}"
            );
        }
    }

    #[test]
    fn rate_limits_come_as_403_or_429() {
        assert_eq!(
            class(&classify(&response(403, "userRateLimitExceeded", "x"))),
            Some(Retryable::AccountRateLimited)
        );
        assert_eq!(
            class(&classify(&response(403, "rateLimitExceeded", "x"))),
            Some(Retryable::ProjectRateLimited)
        );
        assert_eq!(
            class(&classify(&response(
                429,
                "rateLimitExceeded",
                "Too many concurrent requests for user"
            ))),
            Some(Retryable::AccountConcurrency)
        );
        assert_eq!(
            class(&classify(&response(
                429,
                "rateLimitExceeded",
                "User-rate limit exceeded: bandwidth"
            ))),
            Some(Retryable::AccountBandwidth)
        );
    }

    #[test]
    fn http_403_account_scoped_rate_limits_share_message_classifier() {
        assert_eq!(
            class(&classify(&response(
                403,
                "rateLimitExceeded",
                "Too many concurrent requests for user"
            ))),
            Some(Retryable::AccountConcurrency)
        );
        assert_eq!(
            class(&classify(&response(
                403,
                "rateLimitExceeded",
                "User-rate limit exceeded: bandwidth"
            ))),
            Some(Retryable::AccountBandwidth)
        );
        assert_eq!(
            class(&classify(&response(
                403,
                "rateLimitExceeded",
                "Mail service bandwidth limit exceeded"
            ))),
            Some(Retryable::AccountBandwidth)
        );
        for message in [
            "User-rate limit exceeded",
            "User rate limit exceeded",
            "Per-user limit exceeded",
            "Quota exceeded per user",
            "Rate limit exceeded for user",
        ] {
            assert_eq!(
                class(&classify(&response(403, "rateLimitExceeded", message))),
                Some(Retryable::AccountRateLimited),
                "{message}"
            );
        }
        assert_eq!(
            class(&classify(&response(403, "rateLimitExceeded", "x"))),
            Some(Retryable::ProjectRateLimited)
        );
        assert_eq!(
            class(&classify(&response(
                403,
                "rateLimitExceeded",
                "Rate limit exceeded"
            ))),
            Some(Retryable::ProjectRateLimited)
        );
        assert_eq!(
            class(&classify(&response(
                403,
                "userRateLimitExceeded",
                "Too many concurrent requests for user"
            ))),
            Some(Retryable::AccountConcurrency)
        );
        assert_eq!(
            class(&classify(&response(
                403,
                "userRateLimitExceeded",
                "Bandwidth limit exceeded"
            ))),
            Some(Retryable::AccountBandwidth)
        );
        assert_eq!(
            class(&classify(&response(403, "quotaExceeded", "Quota exceeded"))),
            Some(Retryable::ProjectRateLimited)
        );
        assert_eq!(
            class(&classify(&response(
                403,
                "dailyLimitExceeded",
                "Daily limit exceeded"
            ))),
            Some(Retryable::ProjectRateLimited)
        );
    }

    #[test]
    fn retry_after_is_kept() {
        let Failure::Retryable(failure) = classify(&response(429, "x", "y")) else {
            panic!("retryable");
        };
        assert_eq!(failure.retry_after, Some(Duration::from_secs(7)));
    }

    #[test]
    fn account_problems_block() {
        assert!(matches!(
            classify(&response(403, "domainPolicy", "disabled")),
            Failure::Blocking(BlockingFailure {
                class: Blocking::Account(AccountProblem::DomainPolicy),
                ..
            })
        ));
        assert!(matches!(
            classify(&response(
                400,
                "failedPrecondition",
                "Mail service not enabled"
            )),
            Failure::Blocking(BlockingFailure {
                class: Blocking::Account(AccountProblem::MailDisabled),
                ..
            })
        ));
        assert!(matches!(
            classify_token_error("unauthorized_client", None),
            Failure::Blocking(BlockingFailure {
                class: Blocking::Account(AccountProblem::DelegationRevoked),
                ..
            })
        ));
        assert!(matches!(
            classify_token_error("invalid_grant", Some("Invalid email or User ID")),
            Failure::Blocking(BlockingFailure {
                class: Blocking::Account(AccountProblem::UserDeleted),
                ..
            })
        ));
    }

    #[test]
    fn not_found_and_server_errors() {
        assert_eq!(classify(&response(404, "notFound", "x")), Failure::NotFound);
        assert_eq!(
            class(&classify(&response(503, "backendError", "x"))),
            Some(Retryable::Transient)
        );
        assert!(matches!(
            classify(&response(400, "invalidArgument", "x")),
            Failure::Blocking(_)
        ));
    }

    /// PUT, PATCH and DELETE answers are classified like any other: a
    /// conflict or a bad field is refused for good, a 404 is the resource
    /// missing, and a 5xx may be retried.
    #[test]
    fn answers_to_writes_classify_like_reads() {
        assert_eq!(classify(&response(404, "notFound", "x")), Failure::NotFound);
        for (status, reason) in [(409, "alreadyExists"), (400, "invalidArgument")] {
            assert!(
                matches!(
                    classify(&response(status, reason, "x")),
                    Failure::Blocking(BlockingFailure {
                        class: Blocking::Permanent,
                        ..
                    })
                ),
                "{status}"
            );
        }
        assert_eq!(
            class(&classify(&response(500, "backendError", "x"))),
            Some(Retryable::Transient)
        );
    }

    #[test]
    fn failed_precondition_without_mail_disabled_message_is_not_mail_disabled() {
        let generic = HttpResponse {
            status: 400,
            headers: Vec::new(),
            body: br#"{"error":{"code":400,"status":"FAILED_PRECONDITION","message":"Precondition check failed."}}"#
                .to_vec(),
        };
        assert!(matches!(
            classify(&generic),
            Failure::Blocking(BlockingFailure {
                class: Blocking::Permanent,
                ..
            })
        ));
        let disabled = HttpResponse {
            status: 400,
            headers: Vec::new(),
            body: br#"{"error":{"code":400,"status":"FAILED_PRECONDITION","message":"Mail service not enabled"}}"#
                .to_vec(),
        };
        assert!(matches!(
            classify(&disabled),
            Failure::Blocking(BlockingFailure {
                class: Blocking::Account(AccountProblem::MailDisabled),
                ..
            })
        ));
    }

    #[test]
    fn retry_after_parses_imf_fixdate_and_integer_seconds() {
        // Sun, 06 Nov 1994 08:49:37 GMT == 784_111_777
        let target = 784_111_777;
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", target - 45),
            Some(Duration::from_secs(45))
        );
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", target + 10),
            Some(Duration::ZERO)
        );
        assert_eq!(
            parse_retry_after("120", target),
            Some(Duration::from_secs(120))
        );
        assert_eq!(
            parse_retry_after("Sat, 29 Feb 2024 00:00:00 GMT", 1_709_164_700),
            Some(Duration::from_secs(100))
        );
        assert_eq!(parse_retry_after("Thu, 29 Feb 2023 00:00:00 GMT", 0), None);
        assert_eq!(parse_retry_after("not a date", 0), None);
    }

    #[test]
    fn classify_detailed_exposes_structured_status_reason_and_message() {
        let scope = HttpResponse {
            status: 403,
            headers: Vec::new(),
            body: br#"{"error":{"status":"PERMISSION_DENIED","message":"Insufficient scopes","details":[{"reason":"ACCESS_TOKEN_SCOPE_INSUFFICIENT"}]}}"#.to_vec(),
        };
        let detailed = classify_detailed(&scope);
        assert_eq!(detailed.status, 403);
        assert_eq!(
            detailed.reason.as_deref(),
            Some("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
        );
        assert_eq!(detailed.message.as_deref(), Some("Insufficient scopes"));
        assert!(detailed.is_missing_scope());
        assert!(!detailed.may_have_applied());
        assert!(!detailed.is_auth_rejected());

        let unauth = classify_detailed(&response(401, "authError", "Invalid Credentials"));
        assert!(unauth.is_auth_rejected());
        assert!(!unauth.may_have_applied());

        let server = classify_detailed(&response(503, "backendError", "Try again"));
        assert!(server.may_have_applied());
        assert!(!server.is_auth_rejected());
    }

    #[test]
    fn message_not_a_draft_matches_only_400_invalid_argument_with_expected_message() {
        let exact = classify_detailed(&response(400, "invalidArgument", "Message not a draft"));
        assert!(exact.is_message_not_a_draft());

        let lower = classify_detailed(&response(
            400,
            "invalidArgument",
            "message not a draft: already sent",
        ));
        assert!(lower.is_message_not_a_draft());

        let rpc_status = HttpResponse {
            status: 400,
            headers: Vec::new(),
            body: br#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"Message not a draft"}}"#
                .to_vec(),
        };
        assert!(classify_detailed(&rpc_status).is_message_not_a_draft());

        // Different message, reason, or status must not match.
        assert!(
            !classify_detailed(&response(400, "invalidArgument", "Invalid id"))
                .is_message_not_a_draft()
        );
        assert!(
            !classify_detailed(&response(400, "failedPrecondition", "Message not a draft"))
                .is_message_not_a_draft()
        );
        assert!(
            !classify_detailed(&response(403, "invalidArgument", "Message not a draft"))
                .is_message_not_a_draft()
        );
    }
}
