//! Async and blocking Python runner bindings, configuration arguments, and tokio bridge.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use mailtide::gmail::PartRef;
use mailtide::ids::{AccountId, DraftId, LabelId, MessageId, ThreadId, Timestamp};
use mailtide::outbox::{
    Action, ActionRequest, Importance, LabelDelta, ReadState, RestoreDestination, StarState,
};
use mailtide::quota::Priority;
use mailtide::retry::AccountProblem;
use mailtide::revision::{
    AckOutcome, ConsumerName, FeedCursor, FeedPosition, MAX_CONSUMERS, StateSeq,
};
use mailtide::search::{SearchPageToken, SearchQuery};
use mailtide::submission::{SubmissionKey, SubmissionState};
use mailtide_io::auth::{AccessToken, CachedTokens, TokenError, TokenSource};
use mailtide_io::blobs::{BlobStore, ObjectBlobs, blob_key};
use mailtide_io::drafts::Deleted;
use mailtide_io::labels::{LabelError, SublabelDeletion, Sublabels};
use mailtide_io::quota_gate::LocalGate;
use mailtide_io::runner::{self, RunnerConfig};
use mailtide_io::send::{self as runner_send, SendOptions, SendSource};
use mailtide_io::transport::ReqwestTransport;
use mailtide_store::Store;
use mailtide_store::sql::{SchemaState, SqlStore};

use crate::errors::{
    DelegationRevoked, blob_error, draft_error, error, label_error, part_error, part_ref,
    purge_error, run_error, search_error, send_error, store_error,
};
use crate::mime::{ForwardPlan, ReplyPlan, forward_view};
use crate::types::{
    AccountHead, AccountStatus, ConsumerCursor, DraftContent, DraftRef, DraftView, DriftResult,
    EmptyOutcome, FactsRefresh, ForgetResult, Health, Label, LabelColor, LabelDeletion,
    LabelUpdate, MessageView, NotifyResult, PartInfo, PartStream, PrioritiseResult, Progress,
    PurgeOutcome, ResumeResult, RunOutcome, SchemaStatus, SearchPage, SendOutcome, SentDraft,
    StreamSlot, Submission, ThreadSearchPage, ThreadView, TrackResult, change_page,
    consumer_cursor, message_view, parse_since, parse_state, thread_view, too_old,
};

/// `read_part` refuses larger parts unless told otherwise: 25 MiB, as
/// large as a part Gmail lets a sender attach.
const DEFAULT_MAX_PART_BYTES: u64 = 25 * 1024 * 1024;

/// `open_part` yields chunks of at most 256 KiB unless told otherwise.
const DEFAULT_PART_CHUNK: usize = 256 * 1024;

/// Fast `SplitMix64` PRNG seeded from OS entropy for reservoir sampling.
struct ReservoirRng(u64);

impl ReservoirRng {
    fn from_seed(seed: u64) -> Self {
        Self(seed)
    }

    fn from_os() -> Result<Self, getrandom::Error> {
        let mut seed = [0u8; 8];
        getrandom::fill(&mut seed)?;
        Ok(Self::from_seed(u64::from_le_bytes(seed)))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform integer in `0..upper` (requires `upper > 0`).
    fn gen_range(&mut self, upper: u64) -> u64 {
        debug_assert!(upper > 0);
        let threshold = upper.wrapping_neg() % upper;
        loop {
            let value = self.next_u64();
            if value >= threshold {
                return value % upper;
            }
        }
    }
}

/// Algorithm R reservoir push: retains at most `size` items uniformly across
/// an arbitrarily long stream.
fn reservoir_push<T>(
    reservoir: &mut Vec<T>,
    size: usize,
    seen: &mut u64,
    item: T,
    rng: &mut ReservoirRng,
) {
    if size == 0 {
        return;
    }
    *seen += 1;
    if reservoir.len() < size {
        reservoir.push(item);
    } else {
        let slot = rng.gen_range(*seen);
        if let Ok(index) = usize::try_from(slot)
            && index < size
        {
            reservoir[index] = item;
        }
    }
}

fn reservoir_shuffle<T>(reservoir: &mut [T], rng: &mut ReservoirRng) {
    for i in (1..reservoir.len()).rev() {
        if let Ok(upper) = u64::try_from(i + 1)
            && let Ok(j) = usize::try_from(rng.gen_range(upper))
        {
            reservoir.swap(i, j);
        }
    }
}

/// The process-wide Tokio runtime both runners share (created lazily, so
/// create runners after forking).
pub(crate) fn runtime() -> &'static tokio::runtime::Runtime {
    pyo3_async_runtimes::tokio::get_runtime()
}

fn seconds(value: f64, what: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value).map_err(|e| PyValueError::new_err(format!("{what}: {e}")))
}

fn account_id(account: &str) -> PyResult<AccountId> {
    AccountId::parse(account)
        .map_err(|e| PyValueError::new_err(format!("invalid account {account:?}: {e:?}")))
}

fn consumer_name(name: &str) -> PyResult<ConsumerName> {
    ConsumerName::parse(name).map_err(|_| {
        PyValueError::new_err(format!(
            "invalid consumer name {name:?}: 1 to 64 letters, digits, '.', '-' or '_'"
        ))
    })
}

fn max_idle(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds).map_err(|_| {
        PyValueError::new_err(format!(
            "max_idle_s must be a non-negative number of seconds, got {seconds}"
        ))
    })
}

fn list_visibility(value: &str) -> PyResult<mailtide::gmail::LabelListVisibility> {
    use mailtide::gmail::LabelListVisibility;
    match value {
        "show" => Ok(LabelListVisibility::Show),
        "show_if_unread" => Ok(LabelListVisibility::ShowIfUnread),
        "hide" => Ok(LabelListVisibility::Hide),
        other => Err(PyValueError::new_err(format!(
            "list_visibility must be show, show_if_unread or hide, not {other:?}"
        ))),
    }
}

fn message_visibility(value: &str) -> PyResult<mailtide::gmail::MessageListVisibility> {
    use mailtide::gmail::MessageListVisibility;
    match value {
        "show" => Ok(MessageListVisibility::Show),
        "hide" => Ok(MessageListVisibility::Hide),
        other => Err(PyValueError::new_err(format!(
            "message_visibility must be show or hide, not {other:?}"
        ))),
    }
}

/// Refuse a keyword a method does not take (its signature is in
/// the stubs), as Python would.
fn check_keywords(given: &Bound<'_, PyDict>, method: &str, takes: &[&str]) -> PyResult<()> {
    for key in given.keys() {
        let key: String = key.extract()?;
        if !takes.contains(&key.as_str()) {
            return Err(PyTypeError::new_err(format!(
                "{method}() got an unexpected keyword argument {key:?}"
            )));
        }
    }
    Ok(())
}

/// Keyword `key`, if given and not None.
fn keyword<'py, T>(given: &Bound<'py, PyDict>, key: &str) -> PyResult<Option<T>>
where
    T: for<'a> FromPyObject<'a, 'py>,
{
    match given.get_item(key)? {
        Some(value) if !value.is_none() => value.extract().map(Some).map_err(Into::into),
        Some(_) | None => Ok(None),
    }
}

/// The `budget_s` keyword, 30 s by default.
fn budget(given: &Bound<'_, PyDict>) -> PyResult<Duration> {
    seconds(keyword(given, "budget_s")?.unwrap_or(30.0), "budget_s")
}

fn label_color(color: &LabelColor) -> mailtide::gmail::LabelColor {
    mailtide::gmail::LabelColor {
        text: color.text.clone(),
        background: color.background.clone(),
    }
}

/// `create_label`'s keywords: the label to create, and the budget.
fn new_label(
    name: String,
    given: &Bound<'_, PyDict>,
) -> PyResult<(mailtide::gmail::NewLabel, Duration)> {
    check_keywords(
        given,
        "create_label",
        &["list_visibility", "message_visibility", "color", "budget_s"],
    )?;
    let visibility = |key: &str| -> PyResult<String> {
        Ok(keyword::<String>(given, key)?.unwrap_or_else(|| "show".into()))
    };
    let label = mailtide::gmail::NewLabel {
        name,
        list_visibility: list_visibility(&visibility("list_visibility")?)?,
        message_visibility: message_visibility(&visibility("message_visibility")?)?,
        color: match given.get_item("color")? {
            Some(value) if !value.is_none() => {
                let color: PyRef<'_, LabelColor> = value.extract()?;
                Some(label_color(&color))
            }
            Some(_) | None => None,
        },
    };
    Ok((label, budget(given)?))
}

/// `update_label`'s keywords: the patch, what the sublabels do, and the
/// budget. `color` is kept unless given: `None` clears it.
fn label_patch(
    given: &Bound<'_, PyDict>,
) -> PyResult<(mailtide::gmail::LabelPatch, Sublabels, Duration)> {
    use mailtide::gmail::{ColorChange, LabelPatch};
    check_keywords(
        given,
        "update_label",
        &[
            "name",
            "list_visibility",
            "message_visibility",
            "color",
            "sublabels",
            "budget_s",
        ],
    )?;
    let color = match given.get_item("color")? {
        None => ColorChange::Keep,
        Some(value) if value.is_none() => ColorChange::Clear,
        Some(value) => match value.extract::<String>() {
            Ok(word) if word == "keep" => ColorChange::Keep,
            Ok(other) => {
                return Err(PyValueError::new_err(format!(
                    "color must be a LabelColor, None (clear it) or \"keep\", not {other:?}"
                )));
            }
            Err(_) => {
                let color: PyRef<'_, LabelColor> = value.extract()?;
                ColorChange::Set(label_color(&color))
            }
        },
    };
    let patch = LabelPatch {
        name: keyword(given, "name")?,
        list_visibility: keyword::<String>(given, "list_visibility")?
            .map(|v| list_visibility(&v))
            .transpose()?,
        message_visibility: keyword::<String>(given, "message_visibility")?
            .map(|v| message_visibility(&v))
            .transpose()?,
        color,
    };
    let sublabels = match keyword::<String>(given, "sublabels")?.as_deref() {
        None | Some("follow") => Sublabels::Follow,
        Some("leave") => Sublabels::Leave,
        Some(other) => {
            return Err(PyValueError::new_err(format!(
                "sublabels must be follow or leave, not {other:?}"
            )));
        }
    };
    Ok((patch, sublabels, budget(given)?))
}

fn sublabel_deletion(value: &str) -> PyResult<SublabelDeletion> {
    match value {
        "refuse" => Ok(SublabelDeletion::Refuse),
        "delete" => Ok(SublabelDeletion::Delete),
        other => Err(PyValueError::new_err(format!(
            "sublabels must be refuse or delete, not {other:?}"
        ))),
    }
}

fn send_options(given: &Bound<'_, PyDict>) -> PyResult<SendOptions> {
    Ok(SendOptions {
        thread_id: keyword(given, "thread_id")?.map(ThreadId),
        thread_of: keyword(given, "thread_of")?.map(MessageId),
        send_at: keyword(given, "send_at_ms")?.map(Timestamp),
    })
}

fn submit_options(given: &Bound<'_, PyDict>) -> PyResult<(Option<SubmissionKey>, SendOptions)> {
    check_keywords(
        given,
        "submit",
        &["key", "thread_id", "thread_of", "send_at_ms"],
    )?;
    Ok((
        keyword(given, "key")?.map(SubmissionKey),
        send_options(given)?,
    ))
}

fn send_source(raw: Option<&[u8]>, given: &Bound<'_, PyDict>) -> PyResult<SendSource> {
    check_keywords(
        given,
        "send",
        &[
            "draft_id",
            "if_message_id",
            "key",
            "thread_id",
            "thread_of",
            "send_at_ms",
        ],
    )?;
    let draft_id = keyword(given, "draft_id")?;
    let if_message_id: Option<String> = keyword(given, "if_message_id")?;
    let key = keyword(given, "key")?;
    let options = send_options(given)?;
    match (raw, draft_id) {
        (Some(raw), None) if if_message_id.is_none() => Ok(SendSource::Raw {
            key: key.map(SubmissionKey),
            raw: raw.to_vec(),
            options,
        }),
        (None, Some(draft)) if key.is_none() && options == SendOptions::default() => {
            Ok(SendSource::Draft {
                draft_id: DraftId(draft),
                if_message_id: if_message_id.map(MessageId),
            })
        }
        _ => Err(PyValueError::new_err(
            "supply raw bytes with raw options, or one draft id with its optional version",
        )),
    }
}

fn submission_states(states: Vec<String>) -> PyResult<Vec<SubmissionState>> {
    states
        .into_iter()
        .map(|state| {
            Ok(match state.as_str() {
                "pending" => SubmissionState::Pending,
                "claimed" => SubmissionState::Claimed,
                "sending" => SubmissionState::Sending,
                "confirming" => SubmissionState::Confirming,
                "sent" => SubmissionState::Sent,
                "unknown" => SubmissionState::Unknown,
                "refused" => SubmissionState::Refused,
                "canceled" => SubmissionState::Canceled,
                _ => {
                    return Err(PyValueError::new_err(format!(
                        "unknown submission state {state:?}"
                    )));
                }
            })
        })
        .collect()
}

fn parse_action(
    action: &str,
    add_labels: Vec<String>,
    remove_labels: Vec<String>,
    destination: &str,
) -> PyResult<Action> {
    let destination = match destination {
        "inbox" => RestoreDestination::Inbox,
        "archive" => RestoreDestination::Archive,
        other => {
            return Err(PyValueError::new_err(format!(
                "destination must be inbox or archive, not {other:?}"
            )));
        }
    };
    Ok(match action {
        "mark_read" => Action::SetRead(ReadState::Read),
        "mark_unread" => Action::SetRead(ReadState::Unread),
        "star" => Action::SetStar(StarState::Starred),
        "unstar" => Action::SetStar(StarState::Unstarred),
        "mark_important" => Action::SetImportance(Importance::Important),
        "mark_not_important" => Action::SetImportance(Importance::Normal),
        "archive" => Action::Archive,
        "move_to_inbox" => Action::MoveToInbox,
        "trash" => Action::MoveToTrash,
        "restore" => Action::RestoreFromTrash(destination),
        "spam" => Action::MarkSpam,
        "not_spam" => Action::MarkNotSpam(destination),
        "change_labels" => Action::ChangeLabels(
            LabelDelta::new(
                add_labels.into_iter().map(LabelId).collect(),
                remove_labels.into_iter().map(LabelId).collect(),
            )
            .map_err(|e| PyValueError::new_err(e.to_string()))?,
        ),
        other => return Err(PyValueError::new_err(format!("unknown action {other:?}"))),
    })
}

fn action_request(
    action: &str,
    message_ids: Option<Vec<String>>,
    thread_id: Option<String>,
    add_labels: Vec<String>,
    remove_labels: Vec<String>,
    destination: &str,
) -> PyResult<ActionRequest> {
    let action = parse_action(action, add_labels, remove_labels, destination)?;
    match (message_ids, thread_id) {
        (Some(ids), None) => Ok(ActionRequest::Messages {
            ids: ids.into_iter().map(MessageId).collect(),
            action,
        }),
        (None, Some(thread)) => Ok(ActionRequest::Thread {
            id: ThreadId(thread),
            action,
        }),
        _ => Err(PyValueError::new_err(
            "pass exactly one of message_ids or thread_id",
        )),
    }
}

/// A search's keyword arguments (`label_ids`, `include_spam_trash`,
/// `limit`, `page_token`, `priority`, `budget_s`), checked: an unknown
/// keyword is a `TypeError`, as for a Python function.
fn search_args(
    query: String,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<(SearchQuery, Duration)> {
    let mut search = SearchQuery::new(query);
    let mut budget = Duration::from_secs(10);
    for (key, value) in options.into_iter().flat_map(PyDictMethods::iter) {
        match key.extract::<String>()?.as_str() {
            "label_ids" => {
                search.label_ids = value
                    .extract::<Vec<String>>()?
                    .into_iter()
                    .map(LabelId)
                    .collect();
            }
            "include_spam_trash" => search.include_spam_trash = value.extract()?,
            "limit" => search.limit = value.extract()?,
            "page_token" => {
                search.page_token = value.extract::<Option<String>>()?.map(SearchPageToken);
            }
            "priority" => {
                search.priority = match value.extract::<String>()?.as_str() {
                    "foreground" => Priority::Foreground,
                    "live" => Priority::Live,
                    "backfill" => Priority::Backfill,
                    other => {
                        return Err(PyValueError::new_err(format!(
                            "priority must be foreground, live or backfill, not {other:?}"
                        )));
                    }
                };
            }
            "budget_s" => budget = seconds(value.extract()?, "budget_s")?,
            other => {
                return Err(PyTypeError::new_err(format!(
                    "search got an unexpected keyword argument {other:?}"
                )));
            }
        }
    }
    Ok((search, budget))
}

fn purge_target(
    message_ids: Option<Vec<String>>,
    thread_id: Option<String>,
) -> PyResult<mailtide::purge::PurgeTarget> {
    match (message_ids, thread_id) {
        (Some(ids), None) => Ok(mailtide::purge::PurgeTarget::Messages(
            ids.into_iter().map(MessageId).collect(),
        )),
        (None, Some(thread)) => Ok(mailtide::purge::PurgeTarget::Thread(ThreadId(thread))),
        _ => Err(PyValueError::new_err(
            "pass exactly one of message_ids or thread_id",
        )),
    }
}

fn bin(name: &str) -> PyResult<mailtide::purge::Bin> {
    match name {
        "trash" => Ok(mailtide::purge::Bin::Trash),
        "spam" => Ok(mailtide::purge::Bin::Spam),
        other => Err(PyValueError::new_err(format!(
            "bin must be \"trash\" or \"spam\", not {other:?}"
        ))),
    }
}

/// Tokens from a Python callable `(account) -> (token, expires_at_ms)`,
/// sync or async. A sync callable runs on Tokio's blocking pool (minting
/// may do network I/O); an async one is awaited on the caller's event loop
/// (async `Runner` only).
struct PyTokens(Py<PyAny>);

fn token_failure(py: Python<'_>, err: &PyErr) -> TokenError {
    if err.is_instance_of::<DelegationRevoked>(py) {
        TokenError::Account(
            AccountProblem::DelegationRevoked,
            "token source raised DelegationRevoked".into(),
        )
    } else {
        TokenError::Transient(format!("token source failed: {}", err.get_type(py)))
    }
}

fn transient(detail: &str) -> TokenError {
    TokenError::Transient(detail.to_owned())
}

impl TokenSource for PyTokens {
    async fn token(&self, account: &AccountId) -> Result<AccessToken, TokenError> {
        let callable = Python::attach(|py| self.0.clone_ref(py));
        let account = account.as_str().to_owned();
        let called = tokio::task::spawn_blocking(move || {
            Python::attach(|py| {
                callable
                    .call1(py, (account,))
                    .map_err(|e| token_failure(py, &e))
            })
        })
        .await
        .map_err(|_| transient("token source panicked"))??;
        // An async token source returned an awaitable: await it on the
        // event loop that awaits this run.
        let awaitable = Python::attach(|py| {
            let value = called.bind(py);
            if value.hasattr("__await__").unwrap_or(false) {
                if let Ok(future) = pyo3_async_runtimes::tokio::into_future(value.clone()) {
                    Ok(Some(future))
                } else {
                    let _ = value.call_method0("close");
                    Err(transient("async token sources need the async Runner"))
                }
            } else {
                Ok(None)
            }
        })?;
        let value = match awaitable {
            Some(future) => future
                .await
                .map_err(|e| Python::attach(|py| token_failure(py, &e)))?,
            None => called,
        };
        Python::attach(|py| {
            value
                .extract::<(String, i64)>(py)
                .map(|(secret, expires_at)| AccessToken {
                    secret,
                    expires_at: Timestamp(expires_at),
                })
                .map_err(|_| transient("token source must return (token, expires_at_ms)"))
        })
    }
}

type Inner =
    runner::Runner<SqlStore, ObjectBlobs, ReqwestTransport, LocalGate, CachedTokens<PyTokens>>;

// ------------------------------------------------------------ configuration

/// `mailtide.config.Database`, read by attribute.
#[derive(FromPyObject)]
struct DatabaseArg {
    url: String,
    max_connections: i64,
    min_connections: i64,
    acquire_timeout_s: f64,
    idle_timeout_s: Option<f64>,
    max_lifetime_s: Option<f64>,
    connect: String,
}

#[derive(FromPyObject)]
struct BlobsArg {
    url: String,
    options: BTreeMap<String, String>,
}

#[derive(FromPyObject)]
struct WatchArg {
    kind: String,
    #[pyo3(default)]
    name: Option<String>,
}

#[derive(FromPyObject)]
struct HttpArg {
    request_timeout_s: f64,
    connect_timeout_s: f64,
    user_agent: Option<String>,
    gmail_origin: Option<String>,
}

#[derive(FromPyObject)]
#[allow(clippy::struct_field_names)] // names match the Python attributes
struct EngineArg {
    poll_active_s: f64,
    poll_idle_s: f64,
    idle_after_s: f64,
    watch_renew_margin_s: f64,
    draft_settle_s: f64,
    confirm_timeout_s: f64,
    label_refresh_s: f64,
    draft_refresh_delay_s: f64,
    draft_refresh_every_s: f64,
    draft_send_grace_s: f64,
    audit_interval_s: f64,
}

#[derive(FromPyObject)]
struct QuotaArg {
    account_per_minute: i64,
    project_per_minute: i64,
    project_per_day: i64,
    account_concurrency: i64,
    project_concurrency: i64,
    account_bytes_per_day: i64,
}

#[derive(FromPyObject)]
struct LogArg {
    level: String,
    accounts: String,
    logger: String,
}

/// `mailtide.config.Config`.
#[derive(FromPyObject)]
struct ConfigArg {
    access: String,
    purge: String,
    database: DatabaseArg,
    blobs: BlobsArg,
    watch: WatchArg,
    http: HttpArg,
    engine: EngineArg,
    quota: QuotaArg,
    log: LogArg,
    token_cache_margin_s: f64,
    max_message_bytes: i64,
}

impl From<ConfigArg> for crate::settings::RawConfig {
    fn from(c: ConfigArg) -> Self {
        Self {
            access: c.access,
            purge: c.purge,
            database: crate::settings::RawDatabase {
                url: c.database.url,
                max_connections: c.database.max_connections,
                min_connections: c.database.min_connections,
                acquire_timeout_s: c.database.acquire_timeout_s,
                idle_timeout_s: c.database.idle_timeout_s,
                max_lifetime_s: c.database.max_lifetime_s,
                connect: c.database.connect,
            },
            blobs_url: c.blobs.url,
            blobs_options: c.blobs.options,
            watch: crate::settings::RawWatch {
                kind: c.watch.kind,
                name: c.watch.name,
            },
            http: crate::settings::RawHttp {
                request_timeout_s: c.http.request_timeout_s,
                connect_timeout_s: c.http.connect_timeout_s,
                user_agent: c.http.user_agent,
                gmail_origin: c.http.gmail_origin,
            },
            engine: crate::settings::RawEngine {
                poll_active_s: c.engine.poll_active_s,
                poll_idle_s: c.engine.poll_idle_s,
                idle_after_s: c.engine.idle_after_s,
                watch_renew_margin_s: c.engine.watch_renew_margin_s,
                draft_settle_s: c.engine.draft_settle_s,
                confirm_timeout_s: c.engine.confirm_timeout_s,
                label_refresh_s: c.engine.label_refresh_s,
                draft_refresh_delay_s: c.engine.draft_refresh_delay_s,
                draft_refresh_every_s: c.engine.draft_refresh_every_s,
                draft_send_grace_s: c.engine.draft_send_grace_s,
                audit_interval_s: c.engine.audit_interval_s,
            },
            quota: crate::settings::RawQuota {
                account_per_minute: c.quota.account_per_minute,
                project_per_minute: c.quota.project_per_minute,
                project_per_day: c.quota.project_per_day,
                account_concurrency: c.quota.account_concurrency,
                project_concurrency: c.quota.project_concurrency,
                account_bytes_per_day: c.quota.account_bytes_per_day,
            },
            log: crate::settings::RawLog {
                level: c.log.level,
                accounts: c.log.accounts,
                logger: c.log.logger,
            },
            token_cache_margin_s: c.token_cache_margin_s,
            max_message_bytes: c.max_message_bytes,
        }
    }
}

/// Everything both runners share.
pub(crate) struct Shared {
    inner: Inner,
    /// This runner's log bridge; every future it runs carries it.
    dispatch: tracing::Dispatch,
}

impl Drop for Shared {
    fn drop(&mut self) {
        // Close file-backed SQLite pools synchronously before returning from
        // Python `del runner` so the background sqlx worker finishes
        // `sqlite3_close()` (and WAL checkpoint) instead of racing with a
        // subsequent same-process `sqlite3` connection (two `libsqlite3`
        // copies sharing a WAL file in one process drop each other's POSIX
        // `fcntl` SHM locks on close).
        if self.inner.store().is_sqlite_file()
            && !crate::logbridge::is_shutting_down()
            && tokio::runtime::Handle::try_current().is_err()
        {
            runtime().block_on(self.inner.store().close());
        }
    }
}

/// Parse and validate the configuration, then build the runner. Nothing
/// connects unless the database is configured `connect="eager"` (or is
/// SQLite).
fn open(
    py: Python<'_>,
    config: ConfigArg,
    token_source: Py<PyAny>,
    clock: Option<Py<PyAny>>,
) -> PyResult<Arc<Shared>> {
    let settings = crate::settings::validate(config.into())
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let store = py
        .detach(|| runtime().block_on(SqlStore::connect(&settings.database_url, &settings.pool)))
        .map_err(store_error)?;
    let blobs = if settings.blobs_url == "memory:///" {
        ObjectBlobs::memory()
    } else {
        ObjectBlobs::from_url_with(&settings.blobs_url, &settings.blobs_options)
            .map_err(blob_error)?
    };
    let transport =
        ReqwestTransport::with_config(&settings.http).map_err(|e| error("http client", e))?;
    let clock = clock.map(|clock| {
        mailtide_io::Clock::from_fn(move || {
            let Some(result) = crate::logbridge::try_attach(|py| {
                if crate::logbridge::is_shutting_down() {
                    return None;
                }
                Some(
                    clock
                        .call0(py)
                        .and_then(|v| v.extract::<i64>(py))
                        .map_err(|err| err.get_type(py).to_string()),
                )
            })
            .flatten() else {
                return mailtide_io::now();
            };
            match result {
                Ok(ms) => Timestamp(ms),
                Err(error_type) => {
                    tracing::warn!(
                        target: "mailtide::py",
                        error_type = %error_type,
                        "clock callback failed; falling back to system clock"
                    );
                    mailtide_io::now()
                }
            }
        })
    });
    let mut gate = LocalGate::new(settings.budget);
    let mut tokens = CachedTokens::new(PyTokens(token_source), settings.token_cache_margin);
    if let Some(clock) = clock.clone() {
        gate = gate.with_clock(clock.clone());
        tokens = tokens.with_clock(clock);
    }
    let inner = runner::Runner::new(
        store,
        blobs,
        transport,
        gate,
        tokens,
        RunnerConfig {
            access: settings.access,
            engine: settings.engine,
            watch: settings.watch,
            log_accounts: settings.log_accounts,
            writes: settings.writes,
        },
    )
    .with_purge(settings.purge);
    let dispatch = crate::logbridge::dispatch(settings.log_verbosity, settings.logger);
    let inner = match clock {
        None => inner,
        Some(clock) => inner.with_clock(clock),
    };
    Ok(Arc::new(Shared { inner, dispatch }))
}

pub(crate) fn future<'py, T>(
    py: Python<'py>,
    shared: &Shared,
    fut: impl Future<Output = PyResult<T>> + Send + 'static,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    use tracing::instrument::WithSubscriber as _;
    pyo3_async_runtimes::tokio::future_into_py(py, fut.with_subscriber(shared.dispatch.clone()))
}

pub(crate) fn block<T: Send>(
    py: Python<'_>,
    shared: &Shared,
    fut: impl Future<Output = PyResult<T>> + Send,
) -> PyResult<T> {
    use tracing::instrument::WithSubscriber as _;
    let fut = fut.with_subscriber(shared.dispatch.clone());
    py.detach(|| runtime().block_on(fut))
}

// The operations, as futures both runners drive.
impl Shared {
    async fn schema(self: Arc<Self>) -> PyResult<SchemaStatus> {
        Ok(
            match self.inner.store().schema().await.map_err(store_error)? {
                SchemaState::Current { version } => SchemaStatus {
                    state: "current",
                    applied: version,
                    expected: version,
                },
                SchemaState::Behind { applied, expected } => SchemaStatus {
                    state: "behind",
                    applied,
                    expected,
                },
                SchemaState::Ahead { applied, expected } => SchemaStatus {
                    state: "ahead",
                    applied,
                    expected,
                },
            },
        )
    }

    async fn migrate(self: Arc<Self>) -> PyResult<()> {
        self.inner.store().migrate().await.map_err(store_error)
    }

    async fn run(
        self: Arc<Self>,
        account: AccountId,
        budget: Duration,
        on_progress: Option<Py<PyAny>>,
    ) -> PyResult<RunOutcome> {
        let report = |p: &runner::Progress| {
            if let Some(callback) = &on_progress {
                Python::attach(|py| {
                    let progress = Progress {
                        commits: p.commits,
                        imported: p.imported,
                        gmail_requests: p.gmail_requests,
                        elapsed_ms: u64::try_from(p.elapsed.as_millis()).unwrap_or(u64::MAX),
                    };
                    // A failing callback must not fail the sync.
                    let _ = callback.call1(py, (progress,));
                });
            }
        };
        let progress: Option<&(dyn Fn(&runner::Progress) + Sync)> = match on_progress {
            Some(_) => Some(&report),
            None => None,
        };
        self.inner
            .run_reporting(&account, budget, progress)
            .await
            .map(RunOutcome::from)
            .map_err(run_error)
    }

    async fn act(
        self: Arc<Self>,
        account: AccountId,
        request: ActionRequest,
        budget: Duration,
    ) -> PyResult<RunOutcome> {
        self.inner
            .act(&account, request, budget)
            .await
            .map(RunOutcome::from)
            .map_err(run_error)
    }

    async fn admit(self: Arc<Self>, account: AccountId, request: ActionRequest) -> PyResult<u32> {
        self.inner
            .admit(&account, &request)
            .await
            .map_err(run_error)
    }

    async fn prioritise(
        self: Arc<Self>,
        account: AccountId,
        ids: Vec<MessageId>,
    ) -> PyResult<PrioritiseResult> {
        self.inner
            .prioritise(&account, &ids)
            .await
            .map(PrioritiseResult::from)
            .map_err(run_error)
    }

    async fn head(self: Arc<Self>, account: AccountId) -> PyResult<Option<AccountHead>> {
        Ok(self
            .inner
            .head(&account)
            .await
            .map_err(run_error)?
            .map(AccountHead::from))
    }

    async fn status(self: Arc<Self>, account: AccountId) -> PyResult<Option<AccountStatus>> {
        Ok(self
            .inner
            .status(&account)
            .await
            .map_err(run_error)?
            .map(AccountStatus::from))
    }

    async fn accounts(self: Arc<Self>) -> PyResult<Vec<String>> {
        let accounts = self.inner.accounts().await.map_err(run_error)?;
        Ok(accounts
            .into_iter()
            .map(|a| a.as_str().to_owned())
            .collect())
    }

    async fn sample_message_ids(
        &self,
        account: &AccountId,
        size: usize,
    ) -> PyResult<Vec<MessageId>> {
        if size == 0 {
            return Ok(Vec::new());
        }
        let mut rng = ReservoirRng::from_os().map_err(|e| error("random source", e))?;
        let mut reservoir = Vec::with_capacity(size.min(1000));
        let mut seen = 0u64;
        let mut after: Option<MessageId> = None;
        loop {
            let page = self
                .inner
                .store()
                .message_ids(account, after.as_ref(), 1000)
                .await
                .map_err(store_error)?;
            let Some(last) = page.last().cloned() else {
                break;
            };
            for id in page {
                reservoir_push(&mut reservoir, size, &mut seen, id, &mut rng);
            }
            after = Some(last);
        }
        reservoir_shuffle(&mut reservoir, &mut rng);
        Ok(reservoir)
    }

    async fn drift(
        self: Arc<Self>,
        account: AccountId,
        ids: Option<Vec<MessageId>>,
        sample: usize,
        budget: Duration,
    ) -> PyResult<Vec<DriftResult>> {
        let ids = match ids {
            Some(ids) => ids,
            None => self.sample_message_ids(&account, sample).await?,
        };
        let checked = self
            .inner
            .drift(&account, &ids, budget)
            .await
            .map_err(run_error)?;
        Ok(checked
            .into_iter()
            .map(|(id, checked)| DriftResult::new(id, checked))
            .collect())
    }

    async fn notify(
        self: Arc<Self>,
        account: AccountId,
        history_id: u64,
        budget: Duration,
    ) -> PyResult<NotifyResult> {
        let notified = self
            .inner
            .notify(&account, mailtide::ids::HistoryId(history_id), budget)
            .await
            .map_err(run_error)?;
        Ok(match notified {
            runner::Notified::Current => NotifyResult {
                outcome: "current",
                run: None,
            },
            runner::Notified::UnknownAccount => NotifyResult {
                outcome: "unknown_account",
                run: None,
            },
            runner::Notified::Ran(outcome) => NotifyResult {
                outcome: "ran",
                run: Some(Python::attach(|py| {
                    Py::new(py, RunOutcome::from(*outcome))
                })?),
            },
        })
    }

    async fn resume(self: Arc<Self>, account: AccountId) -> PyResult<ResumeResult> {
        self.inner
            .resume(&account)
            .await
            .map(ResumeResult::from)
            .map_err(run_error)
    }

    async fn forget(self: Arc<Self>, account: AccountId) -> PyResult<ForgetResult> {
        self.inner
            .forget(&account)
            .await
            .map(ForgetResult::from)
            .map_err(run_error)
    }

    async fn health(self: Arc<Self>) -> PyResult<Health> {
        Ok(match self.inner.store().ping().await {
            Ok(()) => Health {
                database: "ok",
                detail: None,
            },
            Err(e) => Health {
                database: "unavailable",
                detail: Some(format!("{e:?}")),
            },
        })
    }

    async fn search(
        self: Arc<Self>,
        account: AccountId,
        query: SearchQuery,
        budget: Duration,
    ) -> PyResult<SearchPage> {
        self.inner
            .search(&account, &query, budget)
            .await
            .map(SearchPage::from)
            .map_err(search_error)
    }

    async fn search_threads(
        self: Arc<Self>,
        account: AccountId,
        query: SearchQuery,
        budget: Duration,
    ) -> PyResult<ThreadSearchPage> {
        self.inner
            .search_threads(&account, &query, budget)
            .await
            .map(ThreadSearchPage::from)
            .map_err(search_error)
    }

    async fn purge(
        self: Arc<Self>,
        account: AccountId,
        target: mailtide::purge::PurgeTarget,
        anywhere: bool,
        budget: Duration,
    ) -> PyResult<PurgeOutcome> {
        self.inner
            .purge(&account, &target, anywhere, budget)
            .await
            .map(PurgeOutcome::from)
            .map_err(purge_error)
    }

    async fn empty(
        self: Arc<Self>,
        account: AccountId,
        bin: mailtide::purge::Bin,
        budget: Duration,
    ) -> PyResult<EmptyOutcome> {
        self.inner
            .empty(&account, bin, budget)
            .await
            .map(EmptyOutcome::from)
            .map_err(purge_error)
    }

    async fn labels(self: Arc<Self>, account: AccountId) -> PyResult<Vec<Label>> {
        let labels = self.inner.labels(&account).await.map_err(run_error)?;
        let parents = mailtide::label_names::parents(&labels);
        Ok(labels
            .into_iter()
            .map(|label| Label::new(label, &parents))
            .collect())
    }

    /// `labels` as the host reads them, each with its parent among the
    /// mirror's definitions (and `labels` themselves).
    async fn described(
        &self,
        account: &AccountId,
        labels: &[mailtide::gmail::Label],
    ) -> PyResult<Vec<Label>> {
        let mut known = self.inner.labels(account).await.map_err(run_error)?;
        for label in labels {
            if known.iter().all(|stored| stored.id != label.id) {
                known.push(label.clone());
            }
        }
        let parents = mailtide::label_names::parents(&known);
        Ok(labels
            .iter()
            .cloned()
            .map(|label| Label::new(label, &parents))
            .collect())
    }

    /// `labels` as the host reads them, falling back to `labels` alone when
    /// reading the store's label catalogue fails transiently so successful
    /// writes and `LabelNameTaken`/`.done` failures are never dropped.
    async fn described_or_fallback(
        &self,
        account: &AccountId,
        labels: Vec<mailtide::gmail::Label>,
    ) -> Vec<Label> {
        if let Ok(described) = self.described(account, &labels).await {
            described
        } else {
            let parents = mailtide::label_names::parents(&labels);
            labels
                .into_iter()
                .map(|label| Label::new(label, &parents))
                .collect()
        }
    }

    /// A label write's failure, raised; `NameTaken`'s label described.
    async fn label_failure(&self, account: &AccountId, error: LabelError) -> PyErr {
        let cause = match &error {
            LabelError::Partial { error, .. } => error.as_ref(),
            other => other,
        };
        let taken = match cause {
            LabelError::NameTaken { existing } => existing.clone(),
            _ => None,
        };
        let existing = match taken {
            Some(label) => self.described_or_fallback(account, vec![label]).await.pop(),
            None => None,
        };
        label_error(error, existing)
    }

    async fn create_label(
        self: Arc<Self>,
        account: AccountId,
        label: mailtide::gmail::NewLabel,
        budget: Duration,
    ) -> PyResult<Label> {
        match self.inner.create_label(&account, label, budget).await {
            Ok(label) => Ok(self
                .described_or_fallback(&account, vec![label])
                .await
                .remove(0)),
            Err(error) => Err(self.label_failure(&account, error).await),
        }
    }

    async fn update_label(
        self: Arc<Self>,
        account: AccountId,
        id: LabelId,
        patch: mailtide::gmail::LabelPatch,
        sublabels: Sublabels,
        budget: Duration,
    ) -> PyResult<LabelUpdate> {
        match self
            .inner
            .update_label(&account, &id, patch, sublabels, budget)
            .await
        {
            Ok(update) => {
                let mut labels = self
                    .described_or_fallback(
                        &account,
                        std::iter::once(update.label)
                            .chain(update.sublabels)
                            .collect(),
                    )
                    .await;
                let label = labels.remove(0);
                Ok(LabelUpdate {
                    label,
                    sublabels: labels,
                })
            }
            Err(error) => Err(self.label_failure(&account, error).await),
        }
    }

    async fn delete_label(
        self: Arc<Self>,
        account: AccountId,
        id: LabelId,
        sublabels: SublabelDeletion,
        budget: Duration,
    ) -> PyResult<LabelDeletion> {
        match self
            .inner
            .delete_label(&account, &id, sublabels, budget)
            .await
        {
            Ok(deletion) => Ok(LabelDeletion {
                deleted: deletion.deleted.into_iter().map(|id| id.0).collect(),
                already_gone: deletion.already_gone.into_iter().map(|id| id.0).collect(),
            }),
            Err(error) => Err(self.label_failure(&account, error).await),
        }
    }

    async fn messages(
        self: Arc<Self>,
        account: AccountId,
        ids: Vec<MessageId>,
    ) -> PyResult<Vec<MessageView>> {
        let views = self
            .inner
            .store()
            .messages(&account, &ids)
            .await
            .map_err(store_error)?;
        Python::attach(|py| views.into_iter().map(|v| message_view(py, v)).collect())
    }

    async fn threads(
        self: Arc<Self>,
        account: AccountId,
        ids: Vec<ThreadId>,
    ) -> PyResult<Vec<ThreadView>> {
        let views = self
            .inner
            .threads(&account, &ids)
            .await
            .map_err(run_error)?;
        Python::attach(|py| views.into_iter().map(|v| thread_view(py, v)).collect())
    }

    async fn create_draft(
        self: Arc<Self>,
        account: AccountId,
        raw: Vec<u8>,
        thread_id: Option<ThreadId>,
        budget: Duration,
    ) -> PyResult<DraftRef> {
        self.inner
            .create_draft(&account, raw, thread_id, budget)
            .await
            .map(DraftRef::from)
            .map_err(draft_error)
    }

    async fn update_draft(
        self: Arc<Self>,
        account: AccountId,
        draft_id: DraftId,
        raw: Vec<u8>,
        thread_id: Option<ThreadId>,
        if_message_id: Option<MessageId>,
        budget: Duration,
    ) -> PyResult<DraftRef> {
        self.inner
            .update_draft(&account, &draft_id, raw, thread_id, if_message_id, budget)
            .await
            .map(DraftRef::from)
            .map_err(draft_error)
    }

    async fn delete_draft(
        self: Arc<Self>,
        account: AccountId,
        draft_id: DraftId,
        budget: Duration,
    ) -> PyResult<&'static str> {
        let deleted = self
            .inner
            .delete_draft(&account, &draft_id, budget)
            .await
            .map_err(draft_error)?;
        Ok(match deleted {
            Deleted::Deleted => "deleted",
            Deleted::AlreadyGone => "already_gone",
        })
    }

    async fn submit(
        self: Arc<Self>,
        account: AccountId,
        raw: Vec<u8>,
        key: Option<SubmissionKey>,
        options: SendOptions,
    ) -> PyResult<Submission> {
        self.inner
            .submit(&account, key, raw, options)
            .await
            .map(Submission::from)
            .map_err(send_error)
    }

    async fn send(
        self: Arc<Self>,
        account: AccountId,
        source: SendSource,
        budget: Duration,
    ) -> PyResult<Py<PyAny>> {
        let sent = self
            .inner
            .send(&account, source, budget)
            .await
            .map_err(send_error)?;
        Python::attach(|py| {
            Ok(match sent {
                runner_send::SendOutcome::Raw(outcome) => Py::new(
                    py,
                    SendOutcome {
                        submission: Py::new(py, Submission::from(outcome.submission))?,
                        run: Py::new(py, RunOutcome::from(outcome.run))?,
                    },
                )?
                .into_any(),
                runner_send::SendOutcome::Draft(draft) => Py::new(
                    py,
                    SentDraft {
                        message_id: draft.message_id.0,
                        thread_id: draft.thread_id.0,
                    },
                )?
                .into_any(),
            })
        })
    }

    async fn cancel_submission(
        self: Arc<Self>,
        account: AccountId,
        key: SubmissionKey,
    ) -> PyResult<Submission> {
        self.inner
            .cancel_submission(&account, &key)
            .await
            .map(Submission::from)
            .map_err(send_error)
    }

    async fn submission(
        self: Arc<Self>,
        account: AccountId,
        key: SubmissionKey,
    ) -> PyResult<Option<Submission>> {
        self.inner
            .submission(&account, &key)
            .await
            .map(|row| row.map(Submission::from))
            .map_err(send_error)
    }

    async fn submissions(
        self: Arc<Self>,
        account: AccountId,
        after: Option<SubmissionKey>,
        states: Vec<SubmissionState>,
        limit: u32,
    ) -> PyResult<Vec<Submission>> {
        self.inner
            .submissions(&account, after.as_ref(), &states, limit)
            .await
            .map(|rows| rows.into_iter().map(Submission::from).collect())
            .map_err(send_error)
    }

    async fn submission_content(
        self: Arc<Self>,
        account: AccountId,
        key: SubmissionKey,
    ) -> PyResult<Option<Py<PyBytes>>> {
        let raw = self
            .inner
            .submission_content(&account, &key)
            .await
            .map_err(send_error)?;
        Ok(raw.map(|bytes| Python::attach(|py| PyBytes::new(py, &bytes).unbind())))
    }

    async fn reply_plan(
        self: Arc<Self>,
        account: AccountId,
        message: MessageId,
        own_addresses: Vec<String>,
        all: bool,
    ) -> PyResult<ReplyPlan> {
        let addrs: Vec<_> = own_addresses.iter().map(String::as_str).collect();
        self.inner
            .reply_plan(&account, &message, &addrs, all)
            .await
            .map(ReplyPlan::from)
            .map_err(send_error)
    }

    async fn forward_plan(
        self: Arc<Self>,
        account: AccountId,
        message: MessageId,
    ) -> PyResult<ForwardPlan> {
        let plan = self
            .inner
            .forward_plan(&account, &message)
            .await
            .map_err(send_error)?;
        Python::attach(|py| forward_view(py, plan))
    }

    async fn send_draft(
        self: Arc<Self>,
        account: AccountId,
        draft_id: DraftId,
        if_message_id: Option<MessageId>,
        budget: Duration,
    ) -> PyResult<SentDraft> {
        let sent = self
            .inner
            .send_draft(&account, &draft_id, if_message_id, budget)
            .await
            .map_err(draft_error)?;
        Ok(SentDraft {
            message_id: sent.message_id.0,
            thread_id: sent.thread_id.0,
        })
    }

    async fn drafts(
        self: Arc<Self>,
        account: AccountId,
        after: Option<DraftId>,
        limit: u32,
    ) -> PyResult<Vec<DraftView>> {
        let views = self
            .inner
            .drafts(&account, after.as_ref(), limit)
            .await
            .map_err(run_error)?;
        Ok(views.into_iter().map(DraftView::from).collect())
    }

    async fn draft(
        self: Arc<Self>,
        account: AccountId,
        draft_id: DraftId,
    ) -> PyResult<Option<DraftView>> {
        let view = self
            .inner
            .draft(&account, &draft_id)
            .await
            .map_err(run_error)?;
        Ok(view.map(DraftView::from))
    }

    async fn drafts_for_threads(
        self: Arc<Self>,
        account: AccountId,
        thread_ids: Vec<ThreadId>,
    ) -> PyResult<Vec<DraftView>> {
        let views = self
            .inner
            .drafts_for_threads(&account, &thread_ids)
            .await
            .map_err(run_error)?;
        Ok(views.into_iter().map(DraftView::from).collect())
    }

    async fn read_draft(
        self: Arc<Self>,
        account: AccountId,
        draft_id: DraftId,
        fresh: bool,
        budget: Duration,
    ) -> PyResult<DraftContent> {
        let content = self
            .inner
            .read_draft(&account, &draft_id, fresh, budget)
            .await
            .map_err(draft_error)?;
        let draft = content.draft;
        Ok(DraftContent {
            draft_id: draft.id.0,
            message_id: draft.message.0,
            thread_id: draft.thread_id.0,
            raw: Python::attach(|py| PyBytes::new(py, &content.raw).unbind()),
        })
    }

    async fn changes(
        self: Arc<Self>,
        account: AccountId,
        since: Option<FeedPosition>,
        limit: u32,
    ) -> PyResult<Py<PyAny>> {
        let at = since.map_or(FeedCursor::from(StateSeq(0)), |since| since.at);
        let feed = self
            .inner
            .store()
            .changes(&account, at, limit)
            .await
            .map_err(store_error)?;
        match feed {
            mailtide::revision::ChangeFeed::Page(page) => {
                // A position from another incarnation of the account, or
                // beyond its log, can't be resumed from: rebuild.
                if let Some(at) = since
                    && !at.fits(page.generation, page.head)
                {
                    return too_old(page.generation, page.head);
                }
                let page = change_page(&page)?;
                Python::attach(|py| Ok(Py::new(py, page)?.into_any()))
            }
            mailtide::revision::ChangeFeed::TooOld { generation, oldest } => {
                too_old(generation, oldest)
            }
        }
    }

    async fn compact(
        self: Arc<Self>,
        account: AccountId,
        through: Option<FeedPosition>,
        max_idle: Duration,
    ) -> PyResult<u64> {
        self.inner
            .compact(&account, through, max_idle)
            .await
            .map_err(run_error)
    }

    async fn ack(
        self: Arc<Self>,
        account: AccountId,
        consumer: ConsumerName,
        at: FeedPosition,
    ) -> PyResult<Py<PyAny>> {
        match self
            .inner
            .ack(&account, &consumer, at)
            .await
            .map_err(run_error)?
        {
            AckOutcome::Acked(cursor) => Python::attach(|py| {
                // Just acknowledged: the position is at or after the floor.
                let cursor = consumer_cursor(at.generation, StateSeq(0), &cursor);
                Ok(Py::new(py, cursor)?.into_any())
            }),
            AckOutcome::TooOld { generation, oldest } => too_old(generation, oldest),
            AckOutcome::TooManyConsumers => Err(PyValueError::new_err(format!(
                "an account has at most {MAX_CONSUMERS} consumers: drop_consumer one first"
            ))),
        }
    }

    async fn consumers(self: Arc<Self>, account: AccountId) -> PyResult<Vec<ConsumerCursor>> {
        let list = self.inner.consumers(&account).await.map_err(run_error)?;
        Ok(list
            .cursors
            .iter()
            .map(|cursor| consumer_cursor(list.generation, list.floor, cursor))
            .collect())
    }

    async fn drop_consumer(
        self: Arc<Self>,
        account: AccountId,
        consumer: ConsumerName,
    ) -> PyResult<bool> {
        self.inner
            .drop_consumer(&account, &consumer)
            .await
            .map_err(run_error)
    }

    async fn track(self: Arc<Self>, account: AccountId) -> PyResult<TrackResult> {
        use mailtide::status::TrackOutcome;
        Ok(match self.inner.track(&account).await.map_err(run_error)? {
            TrackOutcome::Tracked { generation } => TrackResult {
                outcome: "tracked",
                generation: Some(generation),
            },
            TrackOutcome::AlreadyTracked => TrackResult {
                outcome: "already_tracked",
                generation: None,
            },
        })
    }

    async fn message_ids(
        self: Arc<Self>,
        account: AccountId,
        after: Option<MessageId>,
        limit: u32,
    ) -> PyResult<Vec<String>> {
        let ids = self
            .inner
            .store()
            .message_ids(&account, after.as_ref(), limit)
            .await
            .map_err(store_error)?;
        Ok(ids.into_iter().map(|id| id.0).collect())
    }

    async fn read_blob(
        self: Arc<Self>,
        account: AccountId,
        message: MessageId,
    ) -> PyResult<Py<PyBytes>> {
        let bytes = self
            .inner
            .blobs()
            .get(&blob_key(&account, &message))
            .await
            .map_err(blob_error)?;
        Ok(Python::attach(|py| PyBytes::new(py, &bytes).unbind()))
    }

    async fn parts(
        self: Arc<Self>,
        account: AccountId,
        message: MessageId,
    ) -> PyResult<Vec<PartInfo>> {
        let parts = self
            .inner
            .parts(&account, &message)
            .await
            .map_err(part_error)?;
        Ok(parts.into_iter().map(PartInfo::from).collect())
    }

    async fn refresh_facts(
        self: Arc<Self>,
        account: AccountId,
        after: Option<MessageId>,
        limit: u32,
        budget: Duration,
    ) -> PyResult<FactsRefresh> {
        let done = self
            .inner
            .refresh_facts(&account, after.as_ref(), limit, budget)
            .await
            .map_err(run_error)?;
        Ok(FactsRefresh {
            examined: done.examined,
            refreshed: done.refreshed,
            unreadable: done.unreadable.into_iter().map(|id| id.0).collect(),
            next: done.next.map(|id| id.0),
        })
    }

    async fn open_part(
        self: Arc<Self>,
        account: AccountId,
        message: MessageId,
        part: PartRef,
        chunk_size: usize,
    ) -> PyResult<PartStream> {
        let stream = self
            .inner
            .open_part(&account, &message, &part, chunk_size)
            .await
            .map_err(part_error)?;
        Ok(PartStream {
            size: stream.size(),
            part: part.to_string(),
            slot: Arc::new(StreamSlot::new(stream)),
            shared: self,
        })
    }

    async fn read_part(
        self: Arc<Self>,
        account: AccountId,
        message: MessageId,
        part: PartRef,
        max_bytes: u64,
    ) -> PyResult<Py<PyBytes>> {
        let bytes = self
            .inner
            .read_part(&account, &message, &part, max_bytes)
            .await
            .map_err(part_error)?;
        Ok(Python::attach(|py| PyBytes::new(py, &bytes).unbind()))
    }
}

/// The async runner core (`mailtide.Runner` wraps it in coroutines).
#[pyclass(frozen, module = "mailtide._core")]
pub(crate) struct Runner {
    shared: Arc<Shared>,
}

/// The same methods, blocking, for code without an event loop. Calls
/// release the GIL while Rust works. Its token source must be sync.
#[pyclass(frozen, module = "mailtide._core")]
pub(crate) struct BlockingRunner {
    shared: Arc<Shared>,
}

/// Generates identical method tables for both `Runner` (returning an asyncio
/// future) and `BlockingRunner` (blocking with the GIL released), so their
/// signatures and argument preparation cannot drift.
macro_rules! runner_impls {
    (
        with ($py:ident, $shared:ident);
        $(
            $(#[$attr:meta])*
            fn $name:ident ($($params:tt)*) -> $ret:ty $body:block
        )*
    ) => {
        #[pymethods]
        impl Runner {
            /// `config`: a `mailtide.config.Config`. `token_source(account)`
            /// returns `(access_token, expires_at_ms)`, sync or async, or raises
            /// `DelegationRevoked`.
            #[new]
            #[pyo3(signature = (config, token_source, *, clock=None))]
            fn new(
                py: Python<'_>,
                config: ConfigArg,
                token_source: Py<PyAny>,
                clock: Option<Py<PyAny>>,
            ) -> PyResult<Self> {
                Ok(Self {
                    shared: open(py, config, token_source, clock)?,
                })
            }

            $(
                $(#[$attr])*
                fn $name<'py>(
                    &self,
                    $py: Python<'py>,
                    $($params)*
                ) -> PyResult<Bound<'py, PyAny>> {
                    let $shared = &self.shared;
                    let fut = $body;
                    future($py, $shared, fut)
                }
            )*
        }

        #[pymethods]
        impl BlockingRunner {
            /// See `mailtide.Runner`.
            #[new]
            #[pyo3(signature = (config, token_source, *, clock=None))]
            fn new(
                py: Python<'_>,
                config: ConfigArg,
                token_source: Py<PyAny>,
                clock: Option<Py<PyAny>>,
            ) -> PyResult<Self> {
                Ok(Self {
                    shared: open(py, config, token_source, clock)?,
                })
            }

            $(
                $(#[$attr])*
                #[allow(clippy::elidable_lifetime_names)]
                fn $name<'py>(
                    &self,
                    $py: Python<'py>,
                    $($params)*
                ) -> PyResult<$ret> {
                    let $shared = &self.shared;
                    let fut = $body;
                    block($py, $shared, fut)
                }
            )*
        }
    };
}

runner_impls! {
    with (py, shared);

    /// Create or upgrade mailtide's tables (safe to call concurrently).
    fn migrate() -> () {
        shared.clone().migrate()
    }

    /// Where the database's schema stands against this build.
    fn schema() -> SchemaStatus {
        shared.clone().schema()
    }

    /// Start mirroring `account`; see `mailtide.Runner.track`.
    fn track(account: &str) -> TrackResult {
        shared.clone().track(account_id(account)?)
    }

    /// Sync `account` until caught up, blocked or `budget_s` elapses.
    /// `on_progress(Progress)` is called between commands at most once a
    /// second, from a mailtide thread.
    #[pyo3(signature = (account, budget_s=60.0, on_progress=None))]
    fn run(
        account: &str,
        budget_s: f64,
        on_progress: Option<Py<PyAny>>,
    ) -> RunOutcome {
        shared.clone().run(
            account_id(account)?,
            seconds(budget_s, "budget_s")?,
            on_progress,
        )
    }

    /// Admit an action and deliver it; see `mailtide.Runner.act`.
    #[pyo3(signature = (account, action, *, message_ids=None, thread_id=None, add_labels=Vec::new(), remove_labels=Vec::new(), destination="inbox", budget_s=30.0))]
    #[allow(clippy::too_many_arguments)]
    fn act(
        account: &str,
        action: &str,
        message_ids: Option<Vec<String>>,
        thread_id: Option<String>,
        add_labels: Vec<String>,
        remove_labels: Vec<String>,
        destination: &str,
        budget_s: f64,
    ) -> RunOutcome {
        let request = action_request(
            action,
            message_ids,
            thread_id,
            add_labels,
            remove_labels,
            destination,
        )?;
        shared.clone().act(
            account_id(account)?,
            request,
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Admit an action without delivering it; see `mailtide.Runner.admit`.
    #[pyo3(signature = (account, action, *, message_ids=None, thread_id=None, add_labels=Vec::new(), remove_labels=Vec::new(), destination="inbox"))]
    #[allow(clippy::too_many_arguments)]
    fn admit(
        account: &str,
        action: &str,
        message_ids: Option<Vec<String>>,
        thread_id: Option<String>,
        add_labels: Vec<String>,
        remove_labels: Vec<String>,
        destination: &str,
    ) -> u32 {
        let request = action_request(
            action,
            message_ids,
            thread_id,
            add_labels,
            remove_labels,
            destination,
        )?;
        shared.clone().admit(account_id(account)?, request)
    }

    /// Fetch these messages' bodies ahead of the backlog; see
    /// `mailtide.Runner.prioritise`.
    fn prioritise(account: &str, message_ids: Vec<String>) -> PrioritiseResult {
        let ids = message_ids.into_iter().map(MessageId).collect();
        shared.clone().prioritise(account_id(account)?, ids)
    }

    /// Lightweight per-account head state, read without claiming it or counting rows.
    fn head(account: &str) -> Option<AccountHead> {
        shared.clone().head(account_id(account)?)
    }

    /// What the store holds about `account`, without claiming it.
    fn status(account: &str) -> Option<AccountStatus> {
        shared.clone().status(account_id(account)?)
    }

    /// Every account the store holds.
    fn accounts() -> Vec<String> {
        shared.clone().accounts()
    }

    /// Compare the mirror with Gmail for `message_ids` or a random `sample`
    /// of mirrored messages; see `mailtide.Runner.drift`.
    #[pyo3(signature = (account, message_ids=None, budget_s=120.0, *, sample=50))]
    fn drift(
        account: &str,
        message_ids: Option<Vec<String>>,
        budget_s: f64,
        sample: i64,
    ) -> Vec<DriftResult> {
        let ids = message_ids.map(|ids| ids.into_iter().map(MessageId).collect());
        let sample = usize::try_from(sample.max(0)).unwrap_or(usize::MAX);
        let budget = seconds(budget_s, "budget_s")?;
        shared
            .clone()
            .drift(account_id(account)?, ids, sample, budget)
    }

    /// A verified push reached `history_id`; see `mailtide.Runner.notify`.
    #[pyo3(signature = (account, history_id, budget_s=60.0))]
    fn notify(account: &str, history_id: u64, budget_s: f64) -> NotifyResult {
        shared.clone().notify(
            account_id(account)?,
            history_id,
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Resume a blocked account once its cause is fixed.
    fn resume(account: &str) -> ResumeResult {
        shared.clone().resume(account_id(account)?)
    }

    /// Delete everything stored for `account` (rows and raw content).
    fn forget(account: &str) -> ForgetResult {
        shared.clone().forget(account_id(account)?)
    }

    /// Whether the database answers.
    fn health() -> Health {
        shared.clone().health()
    }

    /// One page of Gmail's search, each hit marked against the mirror;
    /// see `mailtide.Runner.search`.
    #[pyo3(signature = (account, query, **options))]
    fn search(
        account: &str,
        query: String,
        options: Option<&Bound<'py, PyDict>>,
    ) -> SearchPage {
        let (query, budget) = search_args(query, options)?;
        shared
            .clone()
            .search(account_id(account)?, query, budget)
    }

    /// One page of Gmail's thread search; see
    /// `mailtide.Runner.search_threads`.
    #[pyo3(signature = (account, query, **options))]
    fn search_threads(
        account: &str,
        query: String,
        options: Option<&Bound<'py, PyDict>>,
    ) -> ThreadSearchPage {
        let (query, budget) = search_args(query, options)?;
        shared
            .clone()
            .search_threads(account_id(account)?, query, budget)
    }

    /// Permanently delete messages; see `mailtide.Runner.purge`.
    #[pyo3(signature = (account, *, message_ids=None, thread_id=None, anywhere=false, budget_s=30.0))]
    fn purge(
        account: &str,
        message_ids: Option<Vec<String>>,
        thread_id: Option<String>,
        anywhere: bool,
        budget_s: f64,
    ) -> PurgeOutcome {
        let target = purge_target(message_ids, thread_id)?;
        shared.clone().purge(
            account_id(account)?,
            target,
            anywhere,
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Permanently delete what the mirror holds in trash or spam; see
    /// `mailtide.Runner.empty`.
    #[pyo3(signature = (account, bin, *, budget_s=60.0))]
    fn empty(account: &str, bin: &str, budget_s: f64) -> EmptyOutcome {
        let bin = self::bin(bin)?;
        shared.clone().empty(
            account_id(account)?,
            bin,
            seconds(budget_s, "budget_s")?,
        )
    }

    /// The account's label definitions as last synced, in id order.
    fn labels(account: &str) -> Vec<Label> {
        shared.clone().labels(account_id(account)?)
    }

    /// Create a user label in Gmail and record it; see
    /// `mailtide.Runner.create_label`.
    #[pyo3(signature = (account, name, **options))]
    fn create_label(
        account: &str,
        name: String,
        options: Option<Bound<'py, PyDict>>,
    ) -> Label {
        let options = options.unwrap_or_else(|| PyDict::new(py));
        let (label, budget) = new_label(name, &options)?;
        shared
            .clone()
            .create_label(account_id(account)?, label, budget)
    }

    /// Change a label in Gmail and record it; see
    /// `mailtide.Runner.update_label`.
    #[pyo3(signature = (account, label_id, **options))]
    fn update_label(
        account: &str,
        label_id: String,
        options: Option<Bound<'py, PyDict>>,
    ) -> LabelUpdate {
        let options = options.unwrap_or_else(|| PyDict::new(py));
        let (patch, sublabels, budget) = label_patch(&options)?;
        shared.clone().update_label(
            account_id(account)?,
            LabelId(label_id),
            patch,
            sublabels,
            budget,
        )
    }

    /// Delete a label in Gmail and record it; see
    /// `mailtide.Runner.delete_label`.
    #[pyo3(signature = (account, label_id, *, sublabels="refuse", budget_s=30.0))]
    fn delete_label(
        account: &str,
        label_id: String,
        sublabels: &str,
        budget_s: f64,
    ) -> LabelDeletion {
        shared.clone().delete_label(
            account_id(account)?,
            LabelId(label_id),
            sublabel_deletion(sublabels)?,
            seconds(budget_s, "budget_s")?,
        )
    }

    /// How these messages should look; unknown ids are left out.
    fn messages(account: &str, message_ids: Vec<String>) -> Vec<MessageView> {
        let ids = message_ids.into_iter().map(MessageId).collect();
        shared.clone().messages(account_id(account)?, ids)
    }

    /// How these threads should look, in the order asked; threads the
    /// mirror has no message in are left out.
    fn threads(account: &str, thread_ids: Vec<String>) -> Vec<ThreadView> {
        let ids = thread_ids.into_iter().map(ThreadId).collect();
        shared.clone().threads(account_id(account)?, ids)
    }

    /// Save a new draft; see `mailtide.Runner.create_draft`.
    #[pyo3(signature = (account, raw, *, thread_id=None, budget_s=60.0))]
    fn create_draft(
        account: &str,
        raw: &[u8],
        thread_id: Option<String>,
        budget_s: f64,
    ) -> DraftRef {
        shared.clone().create_draft(
            account_id(account)?,
            raw.to_vec(),
            thread_id.map(ThreadId),
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Replace a draft's message; see `mailtide.Runner.update_draft`.
    #[pyo3(signature = (account, draft_id, raw, *, thread_id=None, if_message_id=None, budget_s=60.0))]
    #[allow(clippy::too_many_arguments)]
    fn update_draft(
        account: &str,
        draft_id: String,
        raw: &[u8],
        thread_id: Option<String>,
        if_message_id: Option<String>,
        budget_s: f64,
    ) -> DraftRef {
        shared.clone().update_draft(
            account_id(account)?,
            DraftId(draft_id),
            raw.to_vec(),
            thread_id.map(ThreadId),
            if_message_id.map(MessageId),
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Delete a draft for good; see `mailtide.Runner.delete_draft`.
    #[pyo3(signature = (account, draft_id, *, budget_s=60.0))]
    fn delete_draft(account: &str, draft_id: String, budget_s: f64) -> &'static str {
        shared.clone().delete_draft(
            account_id(account)?,
            DraftId(draft_id),
            seconds(budget_s, "budget_s")?,
        )
    }

    #[pyo3(signature = (account, raw, **options))]
    fn submit(
        account: &str,
        raw: &[u8],
        options: Option<Bound<'py, PyDict>>,
    ) -> Submission {
        let options = options.unwrap_or_else(|| PyDict::new(py));
        let (key, options) = submit_options(&options)?;
        shared
            .clone()
            .submit(account_id(account)?, raw.to_vec(), key, options)
    }

    #[pyo3(signature = (account, raw=None, *, budget_s=60.0, **options))]
    fn send(
        account: &str,
        raw: Option<&[u8]>,
        budget_s: f64,
        options: Option<Bound<'py, PyDict>>,
    ) -> Py<PyAny> {
        let options = options.unwrap_or_else(|| PyDict::new(py));
        let source = send_source(raw, &options)?;
        shared.clone().send(
            account_id(account)?,
            source,
            seconds(budget_s, "budget_s")?,
        )
    }

    #[pyo3(signature = (account, key))]
    fn cancel_submission(account: &str, key: String) -> Submission {
        shared
            .clone()
            .cancel_submission(account_id(account)?, SubmissionKey(key))
    }

    #[pyo3(signature = (account, key))]
    fn submission(account: &str, key: String) -> Option<Submission> {
        shared
            .clone()
            .submission(account_id(account)?, SubmissionKey(key))
    }

    #[pyo3(signature = (account, *, after=None, states=Vec::new(), limit=100))]
    fn submissions(
        account: &str,
        after: Option<String>,
        states: Vec<String>,
        limit: u32,
    ) -> Vec<Submission> {
        shared.clone().submissions(
            account_id(account)?,
            after.map(SubmissionKey),
            submission_states(states)?,
            limit,
        )
    }

    #[pyo3(signature = (account, key))]
    fn submission_content(account: &str, key: String) -> Option<Py<PyBytes>> {
        shared
            .clone()
            .submission_content(account_id(account)?, SubmissionKey(key))
    }

    #[pyo3(signature = (account, message_id, *, own_addresses=Vec::new(), all=false))]
    fn reply_plan(
        account: &str,
        message_id: String,
        own_addresses: Vec<String>,
        all: bool,
    ) -> ReplyPlan {
        shared.clone().reply_plan(
            account_id(account)?,
            MessageId(message_id),
            own_addresses,
            all,
        )
    }

    #[pyo3(signature = (account, message_id))]
    fn forward_plan(account: &str, message_id: String) -> ForwardPlan {
        shared
            .clone()
            .forward_plan(account_id(account)?, MessageId(message_id))
    }

    /// Send a draft at most once; see `mailtide.Runner.send_draft`.
    #[pyo3(signature = (account, draft_id, *, if_message_id=None, budget_s=60.0))]
    fn send_draft(
        account: &str,
        draft_id: String,
        if_message_id: Option<String>,
        budget_s: f64,
    ) -> SentDraft {
        shared.clone().send_draft(
            account_id(account)?,
            DraftId(draft_id),
            if_message_id.map(MessageId),
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Up to `limit` drafts of the index after `after`, in draft id
    /// order (no Gmail call).
    #[pyo3(signature = (account, *, after=None, limit=100))]
    fn drafts(account: &str, after: Option<String>, limit: u32) -> Vec<DraftView> {
        shared
            .clone()
            .drafts(account_id(account)?, after.map(DraftId), limit)
    }

    /// One draft of the index, `None` if it has none (no Gmail call).
    fn draft(account: &str, draft_id: String) -> Option<DraftView> {
        shared
            .clone()
            .draft(account_id(account)?, DraftId(draft_id))
    }

    /// Drafts of the index belonging to any of `thread_ids`, in draft id
    /// order (no Gmail call).
    fn drafts_for_threads(account: &str, thread_ids: Vec<String>) -> Vec<DraftView> {
        let ids = thread_ids.into_iter().map(ThreadId).collect();
        shared
            .clone()
            .drafts_for_threads(account_id(account)?, ids)
    }

    /// A draft's message as Gmail stores it; see
    /// `mailtide.Runner.read_draft`.
    #[pyo3(signature = (account, draft_id, *, fresh=false, budget_s=60.0))]
    fn read_draft(
        account: &str,
        draft_id: String,
        fresh: bool,
        budget_s: f64,
    ) -> DraftContent {
        shared.clone().read_draft(
            account_id(account)?,
            DraftId(draft_id),
            fresh,
            seconds(budget_s, "budget_s")?,
        )
    }

    /// Mirror changes for `account` after state string `since`.
    #[pyo3(signature = (account, since=None, limit=500))]
    fn changes(account: &str, since: Option<&str>, limit: u32) -> Py<PyAny> {
        shared
            .clone()
            .changes(account_id(account)?, parse_since(since)?, limit)
    }

    /// Drop whole commits of the feed: no further than state string
    /// `through` (when given; a `through` inside a commit keeps that
    /// commit), nor past the slowest consumer heard from within
    /// `max_idle_s`. With neither a bound nor a consumer, nothing goes.
    #[pyo3(signature = (account, through=None, max_idle_s=604_800.0))]
    fn compact(account: &str, through: Option<&str>, max_idle_s: f64) -> u64 {
        shared.clone().compact(
            account_id(account)?,
            parse_since(through)?,
            max_idle(max_idle_s)?,
        )
    }

    /// Consumer `consumer` has durably processed the feed up to state
    /// string `through`: hold the log from there. A `ConsumerCursor`, or
    /// `StateTooOld` (nothing stored; rebuild).
    fn ack(account: &str, consumer: &str, through: &str) -> Py<PyAny> {
        shared.clone().ack(
            account_id(account)?,
            consumer_name(consumer)?,
            parse_state(through)?,
        )
    }

    /// The account's registered consumers, in name order.
    fn consumers(account: &str) -> Vec<ConsumerCursor> {
        shared.clone().consumers(account_id(account)?)
    }

    /// Forget a consumer: it no longer holds the log. Whether it was
    /// registered.
    fn drop_consumer(account: &str, consumer: &str) -> bool {
        shared
            .clone()
            .drop_consumer(account_id(account)?, consumer_name(consumer)?)
    }

    /// Up to `limit` message ids after `after`, in id order.
    #[pyo3(signature = (account, after=None, limit=1000))]
    fn message_ids(account: &str, after: Option<String>, limit: u32) -> Vec<String> {
        shared
            .clone()
            .message_ids(account_id(account)?, after.map(MessageId), limit)
    }

    /// The raw RFC 822 bytes of an imported message.
    fn read_blob(account: &str, message_id: &str) -> Py<PyBytes> {
        shared
            .clone()
            .read_blob(account_id(account)?, MessageId(message_id.to_owned()))
    }

    /// Every leaf part of an imported message, with its reference and
    /// role (the blob is read and parsed in Rust; metadata only).
    fn parts(account: &str, message_id: &str) -> Vec<PartInfo> {
        shared
            .clone()
            .parts(account_id(account)?, MessageId(message_id.to_owned()))
    }

    /// Bring older messages' facts up to date from their stored content,
    /// without a Gmail call; continue from `next` until it is `None`.
    #[pyo3(signature = (account, after=None, limit=1_000, budget_s=60.0))]
    fn refresh_facts(
        account: &str,
        after: Option<String>,
        limit: u32,
        budget_s: f64,
    ) -> FactsRefresh {
        let budget = seconds(budget_s, "budget_s")?;
        shared.clone().refresh_facts(
            account_id(account)?,
            after.map(MessageId),
            limit,
            budget,
        )
    }

    /// Stream one part's decoded bytes in chunks of at most
    /// `chunk_size`; iterate it with `for`, close it with `with`.
    #[pyo3(signature = (account, message_id, part, chunk_size=DEFAULT_PART_CHUNK))]
    fn open_part(
        account: &str,
        message_id: &str,
        part: &str,
        chunk_size: usize,
    ) -> PartStream {
        shared.clone().open_part(
            account_id(account)?,
            MessageId(message_id.to_owned()),
            part_ref(part)?,
            chunk_size,
        )
    }

    /// The decoded bytes of one part, by its reference: one ranged read.
    #[pyo3(signature = (account, message_id, part, max_bytes=DEFAULT_MAX_PART_BYTES))]
    fn read_part(
        account: &str,
        message_id: &str,
        part: &str,
        max_bytes: u64,
    ) -> Py<PyBytes> {
        shared.clone().read_part(
            account_id(account)?,
            MessageId(message_id.to_owned()),
            part_ref(part)?,
            max_bytes,
        )
    }
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Runner>()?;
    m.add_class::<BlockingRunner>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservoir_sampling_bounds_memory_and_covers_stream() {
        let mut rng = ReservoirRng::from_seed(42);
        let mut empty: Vec<u32> = Vec::new();
        let mut seen = 0u64;
        for i in 0..100 {
            reservoir_push(&mut empty, 0, &mut seen, i, &mut rng);
        }
        assert!(empty.is_empty());

        let mut reservoir = Vec::new();
        let mut seen = 0u64;
        for i in 0..10_000u32 {
            reservoir_push(&mut reservoir, 25, &mut seen, i, &mut rng);
            assert!(reservoir.len() <= 25);
        }
        reservoir_shuffle(&mut reservoir, &mut rng);
        assert_eq!(reservoir.len(), 25);
        let unique: std::collections::BTreeSet<_> = reservoir.iter().copied().collect();
        assert_eq!(unique.len(), 25);

        let mut small = Vec::new();
        let mut seen = 0u64;
        for i in 0..3u32 {
            reservoir_push(&mut small, 10, &mut seen, i, &mut rng);
        }
        assert_eq!(small.len(), 3);
    }
}
