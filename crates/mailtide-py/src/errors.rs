//! Python exception hierarchy and Rust-to-Python error mappings.

use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyList;

use mailtide::gmail::PartRef;
use mailtide::retry::{AccountProblem, Blocking, BlockingFailure};
use mailtide_io::blobs::BlobError;
use mailtide_io::drafts::DraftError;
use mailtide_io::labels::LabelError;
use mailtide_io::parts::PartError;
use mailtide_io::purge::{PurgeError, Stale};
use mailtide_io::runner::{self, RunError};
use mailtide_io::search::SearchError;
use mailtide_io::send::SendError;
use mailtide_store::StoreError;

use crate::types::Label;

create_exception!(
    _core,
    MailtideError,
    PyException,
    "Base class for mailtide errors."
);
create_exception!(
    _core,
    DelegationRevoked,
    MailtideError,
    "Raise from a token source when the account can no longer be accessed; the account blocks."
);
create_exception!(
    _core,
    InvalidPush,
    MailtideError,
    "A push request that failed verification."
);
create_exception!(
    _core,
    StoreUnavailable,
    MailtideError,
    "The database couldn't be reached or failed; nothing was applied. Retry."
);
create_exception!(
    _core,
    OutcomeUnknown,
    MailtideError,
    "The database failed mid-commit: it may or may not have applied. Retry; commits are fenced and idempotent."
);
create_exception!(
    _core,
    CorruptState,
    MailtideError,
    "Stored data failed validation when read back. Needs an operator."
);
create_exception!(
    _core,
    BlobUnavailable,
    MailtideError,
    "Blob storage couldn't be reached or failed. Retry."
);
create_exception!(
    _core,
    QuotaGateError,
    MailtideError,
    "The quota gate failed (not a deferral, which is an outcome). Retry."
);
create_exception!(
    _core,
    QuotaDeferred,
    MailtideError,
    "The quota gate would make this call wait past its budget; nothing was sent. `until_ms`: when the gate would admit it, at the earliest."
);
create_exception!(
    _core,
    WriteOutcomeUnknown,
    MailtideError,
    "A write reached Gmail, or may have, and its answer was lost (a timeout, a dropped connection): it may or may not have been applied."
);
create_exception!(
    _core,
    DraftNotFound,
    MailtideError,
    "Gmail has no such draft (deleted or sent), or, for `send_draft`, the draft index does not know it."
);
create_exception!(
    _core,
    DraftConflict,
    MailtideError,
    "The draft holds another message than the caller saw: it changed. `current_message_id`: the message it holds."
);
create_exception!(
    _core,
    DraftTooLarge,
    MailtideError,
    "The message is above the size limit; nothing was sent. `limit`: the limit, in bytes."
);
create_exception!(
    _core,
    DraftRefused,
    MailtideError,
    "Gmail refused the draft call for good (400, 403); the account is not blocked."
);
create_exception!(
    _core,
    DraftRetryable,
    MailtideError,
    "The draft call failed and nothing was applied: worth trying again later."
);
create_exception!(
    _core,
    SendInProgress,
    MailtideError,
    "Another send of the draft may still be in flight; nothing was sent. `retry_after_ms`: when a retry may read the draft."
);
create_exception!(
    _core,
    SendUnconfirmed,
    MailtideError,
    "A send's answer was lost and the draft is gone: it was sent at most once. A `DraftSent` or `DraftRemoved(send_unconfirmed)` feed entry settles it."
);
create_exception!(
    _core,
    SchemaOutOfDate,
    MailtideError,
    "The database's mailtide schema doesn't match this build: run migrations (or upgrade)."
);
create_exception!(
    _core,
    ReadOnlyMode,
    MailtideError,
    "The runner is read-only: actions are refused."
);
create_exception!(
    _core,
    AccountNotTracked,
    MailtideError,
    "The account isn't tracked: call track(account) to start mirroring it."
);
create_exception!(
    _core,
    BlobNotFound,
    MailtideError,
    "No stored content for that message (never imported, or deleted)."
);
create_exception!(
    _core,
    PartNotFound,
    MailtideError,
    "The part reference names no part of that message: unreadable, outside it, or made for other content."
);
create_exception!(
    _core,
    PartTooLarge,
    MailtideError,
    "The part is larger than `max_bytes`; refused before any read. Stream it with `open_part`."
);
create_exception!(
    _core,
    Superseded,
    MailtideError,
    "A newer mailtide version already wrote to this account; this one must not."
);
create_exception!(
    _core,
    ComposeError,
    PyValueError,
    "`compose_message` refused its input: `field`, `index` (the entry of a list field, or None) and `reason` say where and why. The message never holds the offending value."
);
create_exception!(
    _core,
    SearchRefused,
    MailtideError,
    "Gmail refused the search for good (a query or filter it rejects, a missing scope, an account problem): the caller's error; the account is not blocked by it."
);
create_exception!(
    _core,
    UnknownLabel,
    SearchRefused,
    "A search's label filter names an id Gmail does not have (deleted, or never created: its labels.get answered 404); `label_id` names it. Gmail would answer the search with no hits, so it was not sent."
);
create_exception!(
    _core,
    InvalidPageToken,
    MailtideError,
    "The page token was not issued by mailtide for this very search (account, scope, query, label ids, `include_spam_trash` and limit); nothing was sent."
);
create_exception!(
    _core,
    PageTokenRejected,
    InvalidPageToken,
    "Gmail refused a continuation mailtide issued: start again from the first page."
);
create_exception!(
    _core,
    GmailUnavailable,
    MailtideError,
    "Gmail failed or limited the call (a 5xx, a timeout, a rate limit): retry later."
);
create_exception!(
    _core,
    AccountBlocked,
    MailtideError,
    "The account is blocked until an operator acts (see `status`); nothing was sent."
);
create_exception!(
    _core,
    LabelNotFound,
    MailtideError,
    "Gmail has no label with that id."
);
create_exception!(
    _core,
    LabelNameTaken,
    MailtideError,
    "Another label holds the name (Gmail compares names case-insensitively): `existing` is that label, or None if a listing could not tell. Nothing was written."
);
create_exception!(
    _core,
    InvalidLabel,
    MailtideError,
    "Refused before any request: a blank name, a control character, a colour off Gmail's palette, a system label, or nothing to change."
);
create_exception!(
    _core,
    LabelHasSublabels,
    MailtideError,
    "The label has sublabels (`ids`, deepest first) and the delete was asked to refuse then: pass sublabels=\"delete\" to delete them too."
);
create_exception!(
    _core,
    LabelRefused,
    MailtideError,
    "Gmail refused the label write for good (another 400, or a 403 such as a scope the token lacks): the caller's error; nothing was recorded and the account is not blocked."
);
create_exception!(
    _core,
    PurgeDisabled,
    MailtideError,
    "Permanent deletion is off (Config.purge=\"off\", the default), or the call asked for anywhere=True and Config.purge is not \"anywhere\". Nothing was read or sent."
);
create_exception!(
    _core,
    PurgeScopeRequired,
    MailtideError,
    "The token lacks <https://mail.google.com/>, the only scope Gmail's deletes accept. Nothing was deleted, nothing was trashed instead, and the account keeps syncing."
);
create_exception!(
    _core,
    MirrorStale,
    MailtideError,
    "The mirror can't vouch for a purge (no cursor, not live, history lost, or too far behind): run the account, then call again. Nothing was sent."
);
create_exception!(
    _core,
    TooManyMessages,
    PyValueError,
    "A purge names at most 1,000 messages (a thread at most 1,000 members): split the set. Nothing was sent."
);
create_exception!(
    _core,
    CannotUnsend,
    MailtideError,
    "The send has already been claimed."
);
create_exception!(
    _core,
    SubmissionConflict,
    MailtideError,
    "The key already identifies a different send request."
);
create_exception!(
    _core,
    DuplicateTrackingId,
    MailtideError,
    "The tracking token already belongs to another send."
);
create_exception!(
    _core,
    SubmissionNotFound,
    MailtideError,
    "The submission does not exist."
);
create_exception!(
    _core,
    OriginalUnavailable,
    MailtideError,
    "The original message or a carried part is unavailable. `reason` is `\"missing_original\"` or `\"unreadable_part\"`."
);
create_exception!(
    _core,
    SendTooLarge,
    MailtideError,
    "The raw message exceeds the configured size limit."
);

/// Non-data descriptor attached to `MailtideError` so accessing `.done` on
/// shared exceptions raised by non-label calls returns an empty `list[str]`
/// instead of `AttributeError`, while label writes override `.done` on the
/// instance with the ids already changed.
#[pyclass(frozen, module = "mailtide._core")]
struct DefaultEmptyList;

#[pymethods]
impl DefaultEmptyList {
    fn __get__<'py>(
        slf: &Bound<'py, Self>,
        instance: &Bound<'py, PyAny>,
        _owner: Option<&Bound<'py, PyAny>>,
    ) -> Bound<'py, PyAny> {
        if instance.is_none() {
            return slf.clone().into_any();
        }
        PyList::empty(slf.py()).into_any()
    }
}

pub(crate) fn register_exceptions(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    let mailtide_error = py.get_type::<MailtideError>();
    mailtide_error.setattr("done", Py::new(py, DefaultEmptyList)?)?;
    m.add("MailtideError", mailtide_error)?;
    m.add("DelegationRevoked", py.get_type::<DelegationRevoked>())?;
    m.add("InvalidPush", py.get_type::<InvalidPush>())?;
    m.add("StoreUnavailable", py.get_type::<StoreUnavailable>())?;
    m.add("OutcomeUnknown", py.get_type::<OutcomeUnknown>())?;
    m.add("CorruptState", py.get_type::<CorruptState>())?;
    m.add("BlobUnavailable", py.get_type::<BlobUnavailable>())?;
    m.add("QuotaGateError", py.get_type::<QuotaGateError>())?;
    m.add("QuotaDeferred", py.get_type::<QuotaDeferred>())?;
    m.add("WriteOutcomeUnknown", py.get_type::<WriteOutcomeUnknown>())?;
    m.add("CannotUnsend", py.get_type::<CannotUnsend>())?;
    m.add("SubmissionConflict", py.get_type::<SubmissionConflict>())?;
    m.add("DuplicateTrackingId", py.get_type::<DuplicateTrackingId>())?;
    m.add("SubmissionNotFound", py.get_type::<SubmissionNotFound>())?;
    m.add("OriginalUnavailable", py.get_type::<OriginalUnavailable>())?;
    m.add("SendTooLarge", py.get_type::<SendTooLarge>())?;
    m.add("DraftNotFound", py.get_type::<DraftNotFound>())?;
    m.add("DraftConflict", py.get_type::<DraftConflict>())?;
    m.add("DraftTooLarge", py.get_type::<DraftTooLarge>())?;
    m.add("DraftRefused", py.get_type::<DraftRefused>())?;
    m.add("DraftRetryable", py.get_type::<DraftRetryable>())?;
    m.add("SendInProgress", py.get_type::<SendInProgress>())?;
    m.add("SendUnconfirmed", py.get_type::<SendUnconfirmed>())?;
    m.add("Superseded", py.get_type::<Superseded>())?;
    m.add("SchemaOutOfDate", py.get_type::<SchemaOutOfDate>())?;
    m.add("ReadOnlyMode", py.get_type::<ReadOnlyMode>())?;
    m.add("AccountNotTracked", py.get_type::<AccountNotTracked>())?;
    m.add("BlobNotFound", py.get_type::<BlobNotFound>())?;
    m.add("ComposeError", py.get_type::<ComposeError>())?;
    m.add("SearchRefused", py.get_type::<SearchRefused>())?;
    m.add("UnknownLabel", py.get_type::<UnknownLabel>())?;
    m.add("InvalidPageToken", py.get_type::<InvalidPageToken>())?;
    m.add("PageTokenRejected", py.get_type::<PageTokenRejected>())?;
    m.add("GmailUnavailable", py.get_type::<GmailUnavailable>())?;
    m.add("AccountBlocked", py.get_type::<AccountBlocked>())?;
    m.add("PartNotFound", py.get_type::<PartNotFound>())?;
    m.add("PartTooLarge", py.get_type::<PartTooLarge>())?;
    m.add("LabelNotFound", py.get_type::<LabelNotFound>())?;
    m.add("LabelNameTaken", py.get_type::<LabelNameTaken>())?;
    m.add("InvalidLabel", py.get_type::<InvalidLabel>())?;
    m.add("LabelHasSublabels", py.get_type::<LabelHasSublabels>())?;
    m.add("LabelRefused", py.get_type::<LabelRefused>())?;
    m.add("PurgeDisabled", py.get_type::<PurgeDisabled>())?;
    m.add("PurgeScopeRequired", py.get_type::<PurgeScopeRequired>())?;
    m.add("MirrorStale", py.get_type::<MirrorStale>())?;
    m.add("TooManyMessages", py.get_type::<TooManyMessages>())?;
    Ok(())
}

/// An internal failure with no better class (encoding, runtime).
pub(crate) fn error(what: &str, detail: impl std::fmt::Debug) -> PyErr {
    MailtideError::new_err(format!("{what}: {detail:?}"))
}

pub(crate) fn describe(failure: &BlockingFailure) -> String {
    let class = match failure.class {
        Blocking::Account(AccountProblem::DelegationRevoked) => "delegation_revoked",
        Blocking::Account(AccountProblem::UserDeleted) => "user_deleted",
        Blocking::Account(AccountProblem::MailDisabled) => "mail_disabled",
        Blocking::Account(AccountProblem::DomainPolicy) => "domain_policy",
        Blocking::Account(AccountProblem::ApiAccessDenied) => "api_access_denied",
        Blocking::Permanent => "permanent",
    };
    format!("{class}: {}", failure.detail)
}

pub(crate) fn store_error(error: StoreError) -> PyErr {
    match error {
        StoreError::Unavailable(detail) => StoreUnavailable::new_err(detail),
        StoreError::OutcomeUnknown(detail) => OutcomeUnknown::new_err(detail),
        StoreError::Corrupt(detail) => CorruptState::new_err(detail),
        StoreError::Misconfigured(detail) => PyValueError::new_err(detail),
        StoreError::Rejected(rejection) => Superseded::new_err(format!("{rejection:?}")),
        StoreError::NotTracked => AccountNotTracked::new_err(
            "the account isn't tracked: call track(account) to start mirroring it",
        ),
        StoreError::SchemaOutOfDate { applied, expected } if applied < expected => {
            SchemaOutOfDate::new_err(format!(
                "mailtide schema is at version {applied}, this build needs {expected}: run migrate() (or mailtide.migrations()) first"
            ))
        }
        StoreError::SchemaOutOfDate { applied, expected } => SchemaOutOfDate::new_err(format!(
            "mailtide schema is at version {applied}, newer than this build ({expected}): upgrade mailtide"
        )),
    }
}

pub(crate) fn blob_error(error: BlobError) -> PyErr {
    match error {
        BlobError::Unavailable(detail) => BlobUnavailable::new_err(detail),
        BlobError::Misconfigured(detail) => PyValueError::new_err(detail),
        BlobError::NotFound => BlobNotFound::new_err("no stored content for that message"),
        BlobError::OutOfRange { total } => {
            PartNotFound::new_err(format!("outside the stored content ({total} bytes)"))
        }
    }
}

pub(crate) fn part_error(error: PartError) -> PyErr {
    match error {
        PartError::BlobNotFound => BlobNotFound::new_err("no stored content for that message"),
        PartError::BlobUnavailable(detail) => BlobUnavailable::new_err(detail),
        PartError::InvalidPart(detail) => PartNotFound::new_err(detail),
        PartError::TooLarge { size, limit } => PartTooLarge::new_err(format!(
            "the part is {size} bytes, over max_bytes={limit}: use open_part"
        )),
    }
}

pub(crate) fn part_ref(part: &str) -> PyResult<PartRef> {
    PartRef::parse(part).map_err(|e| PartNotFound::new_err(e.to_string()))
}

pub(crate) fn run_error(error: RunError) -> PyErr {
    match error {
        RunError::Store(e) => store_error(e),
        RunError::Corrupt(detail) => CorruptState::new_err(detail),
        RunError::Quota(detail) => QuotaGateError::new_err(detail),
        RunError::Blobs(detail) => BlobUnavailable::new_err(detail),
        RunError::Invariant(detail) => MailtideError::new_err(detail),
        RunError::ReadOnly => ReadOnlyMode::new_err(
            "this runner is read-only (config access=\"read_only\"): actions are refused",
        ),
        RunError::TooManyIds { given } => PyValueError::new_err(format!(
            "prioritise takes at most {} message ids per call, got {given}",
            mailtide::jobs::PRIORITISE_MAX_IDS
        )),
    }
}

/// `error` with `name` set to `value` on the exception instance.
pub(crate) fn with_attribute<'py>(
    error: PyErr,
    name: &str,
    value: impl IntoPyObject<'py>,
    py: Python<'py>,
) -> PyErr {
    match error.value(py).setattr(name, value) {
        Ok(()) => error,
        Err(failed) => failed,
    }
}

pub(crate) fn quota_deferred(deferred: runner::QuotaDeferred) -> PyErr {
    Python::attach(|py| {
        let error = QuotaDeferred::new_err(format!(
            "the quota gate would hold this call until {} ms; nothing was sent",
            deferred.until.0
        ));
        with_attribute(error, "until_ms", deferred.until.0, py)
    })
}

pub(crate) fn search_error(error: SearchError) -> PyErr {
    match error {
        SearchError::EmptyQuery => PyValueError::new_err(
            "search needs a non-blank query: a label-only listing is the mirror's to answer",
        ),
        SearchError::InvalidPageToken => InvalidPageToken::new_err(
            "this page token was not issued for this search: start from the first page",
        ),
        SearchError::UnknownLabel(label) => Python::attach(|py| {
            let error = UnknownLabel::new_err(format!(
                "Gmail has no label {:?} (deleted, or never created)",
                label.0
            ));
            with_attribute(error, "label_id", label.0, py)
        }),
        SearchError::PageTokenRejected => {
            PageTokenRejected::new_err("Gmail refused the page token: start from the first page")
        }
        SearchError::Refused(refusal) => SearchRefused::new_err(describe(&refusal)),
        SearchError::Deferred(deferred) => quota_deferred(deferred),
        SearchError::Retryable(failure) => GmailUnavailable::new_err(failure.detail),
        SearchError::AccountBlocked(reason) => AccountBlocked::new_err(describe(&reason)),
        SearchError::NotTracked => store_error(StoreError::NotTracked),
        SearchError::Run(error) => run_error(error),
    }
}

/// A label write's failure as its exception; `existing` is the label a
/// `NameTaken` names, as the host reads labels. A write that stopped
/// half-way raises its cause with `done`, the ids already changed.
pub(crate) fn label_error(error: LabelError, existing: Option<Label>) -> PyErr {
    let (error, done) = match error {
        LabelError::Partial { done, error } => (*error, Some(done)),
        other => (other, None),
    };
    Python::attach(|py| {
        let raised = match error {
            LabelError::NotFound => LabelNotFound::new_err("Gmail has no label with that id"),
            LabelError::NameTaken { .. } => with_attribute(
                LabelNameTaken::new_err("another label holds that name"),
                "existing",
                existing,
                py,
            ),
            LabelError::Invalid(detail) => InvalidLabel::new_err(detail),
            LabelError::HasSublabels { ids } => with_attribute(
                LabelHasSublabels::new_err(
                    "the label has sublabels: pass sublabels=\"delete\" to delete them too",
                ),
                "ids",
                ids.into_iter().map(|id| id.0).collect::<Vec<_>>(),
                py,
            ),
            // A cause is never partial itself.
            LabelError::Partial { .. } => MailtideError::new_err("label write stopped half-way"),
            LabelError::Deferred(deferred) => quota_deferred(deferred),
            LabelError::ReadOnly => ReadOnlyMode::new_err(
                "this runner is read-only (config access=\"read_only\"): label writes are refused",
            ),
            LabelError::Refused(refusal) => LabelRefused::new_err(describe(&refusal)),
            LabelError::Retryable(failure) => GmailUnavailable::new_err(failure.detail),
            LabelError::OutcomeUnknown(detail) => WriteOutcomeUnknown::new_err(detail),
            LabelError::Run(error) => run_error(error),
        };
        // Every label write's exception says what it changed: nothing,
        // unless it stopped half-way.
        with_attribute(
            raised,
            "done",
            done.unwrap_or_default()
                .into_iter()
                .map(|id| id.0)
                .collect::<Vec<_>>(),
            py,
        )
    })
}

pub(crate) fn purge_error(error: PurgeError) -> PyErr {
    match error {
        PurgeError::ReadOnly => run_error(RunError::ReadOnly),
        PurgeError::Disabled => PurgeDisabled::new_err(
            "permanent deletion is off: set Config.purge to \"trash_and_spam\" or \"anywhere\"",
        ),
        PurgeError::AnywhereNotAllowed => {
            PurgeDisabled::new_err("anywhere=True needs Config.purge=\"anywhere\"")
        }
        PurgeError::TooMany { limit, given } => TooManyMessages::new_err(format!(
            "a purge takes at most {limit} messages, got {given}"
        )),
        PurgeError::MirrorStale(stale) => MirrorStale::new_err(match stale {
            Stale::NoCursor => "the account has not finished its first sync: run it first",
            Stale::NotLive => "the account is reconciling: run it until it is live",
            Stale::HistoryExpired => {
                "Gmail no longer has history from the mirror's cursor: run the account first"
            }
            Stale::TooFarBehind => "the mirror is too far behind Gmail: run the account first",
        }),
        PurgeError::ScopeRequired(detail) => PurgeScopeRequired::new_err(format!(
            "Gmail refused the delete: the token lacks {}; nothing was deleted ({detail})",
            mailtide_gmail::purge::FULL_SCOPE
        )),
        PurgeError::Deferred(deferred) => quota_deferred(deferred),
        PurgeError::Retryable(failure) => GmailUnavailable::new_err(failure.detail),
        PurgeError::Refused(refusal) => MailtideError::new_err(format!(
            "Gmail refused the history read: {}",
            describe(&refusal)
        )),
        PurgeError::AccountBlocked(reason) => AccountBlocked::new_err(describe(&reason)),
        PurgeError::NotTracked => store_error(StoreError::NotTracked),
        PurgeError::Run(error) => run_error(error),
    }
}

pub(crate) fn draft_error(error: DraftError) -> PyErr {
    match error {
        DraftError::NotFound => DraftNotFound::new_err("no such draft"),
        DraftError::Conflict { current } => Python::attach(|py| {
            let error =
                DraftConflict::new_err(format!("the draft now holds message {}", current.0));
            with_attribute(error, "current_message_id", current.0, py)
        }),
        DraftError::TooLarge { limit } => Python::attach(|py| {
            let error = DraftTooLarge::new_err(format!("the message is above {limit} bytes"));
            with_attribute(error, "limit", limit, py)
        }),
        DraftError::Invalid(detail) => PyValueError::new_err(detail),
        DraftError::Deferred(deferred) => quota_deferred(deferred),
        DraftError::ReadOnly => ReadOnlyMode::new_err(
            "this runner is read-only (config access=\"read_only\"): draft writes are refused",
        ),
        DraftError::Refused(failure) => DraftRefused::new_err(describe(&failure)),
        DraftError::Retryable(failure) => DraftRetryable::new_err(failure.detail),
        DraftError::OutcomeUnknown(detail) => WriteOutcomeUnknown::new_err(detail),
        DraftError::SendInProgress { retry_after } => Python::attach(|py| {
            let error = SendInProgress::new_err("another send of the draft may still be in flight");
            with_attribute(error, "retry_after_ms", retry_after.0, py)
        }),
        DraftError::SendUnconfirmed => SendUnconfirmed::new_err(
            "a send's answer was lost and the draft is gone: it was sent at most once",
        ),
        DraftError::Run(error) => run_error(error),
    }
}

pub(crate) fn original_unavailable(message: impl Into<String>, reason: &'static str) -> PyErr {
    Python::attach(|py| {
        with_attribute(
            OriginalUnavailable::new_err(message.into()),
            "reason",
            reason,
            py,
        )
    })
}

pub(crate) fn send_error(error: SendError) -> PyErr {
    match error {
        SendError::ReadOnly => ReadOnlyMode::new_err("raw sends are disabled in read-only mode"),
        SendError::InvalidTrackingId => {
            PyValueError::new_err("supply exactly one valid X-Mailtide-Id")
        }
        SendError::NoRecipients => PyValueError::new_err("the message has no recipient"),
        SendError::TooLarge { limit } => Python::attach(|py| {
            with_attribute(
                SendTooLarge::new_err(format!("the message is above {limit} bytes")),
                "limit",
                limit,
                py,
            )
        }),
        SendError::InvalidOptions => {
            PyValueError::new_err("use a nonempty key and at most one thread selector")
        }
        SendError::UnknownOriginal => original_unavailable(
            "the original message is missing or not imported",
            "missing_original",
        ),
        SendError::OriginalUnavailable => original_unavailable(
            "the original message or a carried part could not be read",
            "unreadable_part",
        ),
        SendError::KeyConflict => {
            SubmissionConflict::new_err("this key already has a different send request")
        }
        SendError::DuplicateTrackingId => {
            DuplicateTrackingId::new_err("the token already belongs to another send")
        }
        SendError::CannotUnsend(state) => Python::attach(|py| {
            with_attribute(
                CannotUnsend::new_err("the submission is already claimed"),
                "state",
                state.as_str(),
                py,
            )
        }),
        SendError::UnknownSubmission => SubmissionNotFound::new_err("no such submission"),
        SendError::Draft(error) => draft_error(error),
        SendError::Run(error) => run_error(error),
    }
}

pub(crate) fn compose_error(py: Python<'_>, e: &mailtide_mime::ComposeError) -> PyErr {
    let err = ComposeError::new_err(e.to_string());
    let value = err.value(py);
    let set = value
        .setattr("field", e.field)
        .and_then(|()| value.setattr("index", e.index))
        .and_then(|()| value.setattr("reason", e.reason.to_string()));
    match set {
        Ok(()) => err,
        Err(other) => other,
    }
}
