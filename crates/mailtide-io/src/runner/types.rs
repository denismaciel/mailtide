//! Public and internal types for [`super::Runner`].

use std::future::Future;
use std::time::{Duration, Instant};

use mailtide::EngineConfig;
use mailtide::command::GmailRequest;
use mailtide::ids::{HistoryId, Timestamp};
use mailtide::retry::{Blocking, BlockingFailure, Failure, Retryable, RetryableFailure};
use mailtide::search::SearchScope;
use mailtide::status::{ForgetOutcome, Status};
use mailtide_store::StoreError;

use super::direct::QuotaDeferred;

/// How the runner treats `users.watch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchMode {
    /// Publish changes to this Pub/Sub topic (`projects/p/topics/t`).
    Topic(String),
    /// No push: the engine never calls `users.watch`; polling (or the
    /// host's own verified pushes) finds changes.
    Disabled,
}

impl WatchMode {
    /// The engine policy this mode implies.
    #[must_use]
    pub fn policy(&self) -> mailtide::engine::WatchPolicy {
        match self {
            Self::Topic(_) => mailtide::engine::WatchPolicy::Renew,
            Self::Disabled => mailtide::engine::WatchPolicy::Off,
        }
    }
}

/// Whether the runner may change the mailbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Access {
    /// Deliver users' actions to Gmail.
    #[default]
    ReadWrite,
    /// Shadow mode: mirror only. Admitting actions is refused, and actions
    /// admitted before the switch are blocked (visible as blocked) rather
    /// than sent. Works with the `gmail.readonly` scope.
    ReadOnly,
}

/// Runner settings.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Whether actions reach Gmail.
    pub access: Access,
    /// Engine tunables. Its `watch` policy is ignored: `watch` decides it.
    pub engine: EngineConfig,
    /// Push notifications.
    pub watch: WatchMode,
    /// How accounts appear in logs.
    pub log_accounts: LogAccounts,
    /// Limits of the calls that write messages (drafts, and `send`).
    pub writes: WriteSettings,
}

/// Limits of the calls that write a message to Gmail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteSettings {
    /// The largest message a draft or a send carries, in RFC 5322 bytes.
    /// It always goes inline (base64url in the JSON body, about 4/3 its
    /// size); a larger one is refused before any call. Gmail stores drafts
    /// of 40 MiB through that route but delivers sends only up to 34 MiB,
    /// and a draft that cannot be sent is of no use.
    pub max_message_bytes: usize,
    /// The transport's request timeout: a send whose answer was lost may
    /// still be in flight until then, so a retry waits it out. It must
    /// cover the largest message (Gmail took 5 to 7 s for 40 MiB).
    pub request_timeout: Duration,
}

impl Default for WriteSettings {
    /// 34 MiB (35,651,584 bytes) and a 60 s timeout.
    fn default() -> Self {
        Self {
            max_message_bytes: 34 * 1024 * 1024,
            request_timeout: Duration::from_mins(1),
        }
    }
}

/// How accounts (email addresses) appear in log events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogAccounts {
    /// A stable 16-hex-digit hash: correlatable, not personal data.
    #[default]
    Hashed,
    /// The address itself.
    Plain,
}

/// A running sync's progress, for heartbeats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// Commits applied so far.
    pub commits: u32,
    /// Messages imported so far.
    pub imported: u32,
    /// Gmail requests sent so far.
    pub gmail_requests: u32,
    /// Time since the run started.
    pub elapsed: Duration,
}

/// What one run did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SyncReport {
    /// The cursor before.
    pub cursor_before: Option<HistoryId>,
    /// The cursor after.
    pub cursor_after: Option<HistoryId>,
    /// Commits applied.
    pub commits: u32,
    /// Messages imported.
    pub imported: u32,
    /// Gmail requests sent.
    pub gmail_requests: u32,
    /// For [`super::Runner::act`]: messages the action admitted intents for.
    pub admitted: u32,
    /// Requests that failed (token source, Gmail or blob store); they are
    /// retried after backoff, so a run can end `Idle` with work failing.
    pub failed_requests: u32,
    /// The last failure's class (`transient`, `not_found`, ...), if any.
    pub last_failure: Option<&'static str>,
    /// The account's status at the end.
    pub status: Option<Status>,
}

/// Per-command metric delta accumulated by concurrent in-flight tasks.
#[derive(Clone, Copy, Default)]
pub(super) struct CommandMetrics {
    pub(super) imported: u32,
    pub(super) gmail_requests: u32,
    pub(super) failed_requests: u32,
    pub(super) last_failure: Option<&'static str>,
}

impl SyncReport {
    pub(super) fn merge(&mut self, metrics: CommandMetrics) {
        self.imported += metrics.imported;
        self.gmail_requests += metrics.gmail_requests;
        self.failed_requests += metrics.failed_requests;
        if let Some(failure) = metrics.last_failure {
            self.last_failure = Some(failure);
        }
    }
}

/// Why a run stopped (review #16): expected outcomes, not errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    /// Nothing left to do now; the next scheduled work is at `next`, if any.
    Idle {
        /// The earliest scheduled work.
        next: Option<Timestamp>,
    },
    /// The time budget ran out with work left.
    BudgetExhausted,
    /// Gmail asked us to slow down until `until`.
    CoolingDown {
        /// When work can resume.
        until: Timestamp,
    },
    /// The account is blocked until an operator acts.
    Blocked(BlockingFailure),
    /// Another run took the account over.
    Superseded,
}

impl StopReason {
    /// A stable name for logs and hosts.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Idle { .. } => "idle",
            Self::BudgetExhausted => "budget_exhausted",
            Self::CoolingDown { .. } => "cooling_down",
            Self::Blocked(_) => "blocked",
            Self::Superseded => "superseded",
        }
    }
}

/// The outcome of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOutcome {
    /// What happened.
    pub report: SyncReport,
    /// Why it stopped.
    pub stop: StopReason,
}

/// What forgetting an account removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Forgotten {
    /// What the store removed.
    pub store: ForgetOutcome,
    /// Raw content objects deleted.
    pub blobs: u64,
}

/// Infrastructure failures (the run may be retried).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunError {
    /// The store failed or the outcome of a commit is unknown.
    Store(StoreError),
    /// The stored state didn't validate.
    Corrupt(String),
    /// The quota gate failed.
    Quota(String),
    /// Blob storage failed.
    Blobs(String),
    /// mailtide broke one of its own rules (a bug; please report it).
    Invariant(&'static str),
    /// The runner is read-only: actions are refused.
    ReadOnly,
    /// A `prioritise` call named more than [`mailtide::jobs::PRIORITISE_MAX_IDS`] ids;
    /// nothing was written.
    TooManyIds {
        /// How many it named.
        given: usize,
    },
}

impl RunError {
    /// A stable name for logs (no detail: it may carry data).
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Store(StoreError::Unavailable(_)) => "store_unavailable",
            Self::Store(StoreError::OutcomeUnknown(_)) => "outcome_unknown",
            Self::Store(StoreError::Corrupt(_)) | Self::Corrupt(_) => "corrupt",
            Self::Store(StoreError::Misconfigured(_)) => "misconfigured",
            Self::Store(StoreError::Rejected(_)) => "superseded",
            Self::Store(StoreError::NotTracked) => "not_tracked",
            Self::Store(StoreError::SchemaOutOfDate { .. }) => "schema_out_of_date",
            Self::Quota(_) => "quota_gate",
            Self::Blobs(_) => "blobs",
            Self::Invariant(_) => "invariant",
            Self::ReadOnly => "read_only",
            Self::TooManyIds { .. } => "too_many_ids",
        }
    }
}

/// What a push did.
#[derive(Debug, Clone)]
pub enum Notified {
    /// The mirror had already reached the pushed history id.
    Current,
    /// The mirror was behind: this run synced it.
    Ran(Box<RunOutcome>),
    /// The account isn't synced here; pushes don't start accounts.
    UnknownAccount,
}

/// One message of a drift check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checked {
    /// Both sides were read and compared.
    Compared(mailtide::drift::Verdict),
    /// The quota gate deferred the fetch: try later.
    Deferred,
    /// Gmail failed the fetch (its failure class).
    Failed(&'static str),
}

/// Why a direct call ([`super::Runner::call_gmail`]) brought back no answer.
/// Nothing here is recorded on the account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// The request changes the mailbox and the runner is read-only: nothing
    /// was sent.
    ReadOnly,
    /// The quota gate would make it wait past its budget: nothing was sent.
    Deferred(QuotaDeferred),
    /// Gmail has no such resource (404). A message get answers
    /// [`mailtide::event::EventKind::MessageNotFound`] instead, as for the engine.
    NotFound,
    /// Refused for good, the caller's to report: a 400, a 403 (a missing
    /// scope or a disabled API is [`Blocking::Account`] with
    /// `ApiAccessDenied`), an account problem from Gmail or the token
    /// source, or an answer that does not decode. The account is not
    /// blocked by it.
    Refused(BlockingFailure),
    /// Worth asking again later: a 5xx, a rate limit (the gate is cooled
    /// down), an expired token, a request that certainly wasn't sent.
    Retryable(RetryableFailure),
    /// The request may have reached Gmail and its answer was lost (a
    /// timeout, a dropped connection): a write may have been applied.
    OutcomeUnknown(String),
    /// The runner's own resources failed (the quota gate, blob storage).
    Run(RunError),
}

impl From<RunError> for CallError {
    fn from(error: RunError) -> Self {
        Self::Run(error)
    }
}

impl CallError {
    /// A stable name for logs (no detail: Gmail's error text can quote
    /// data).
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::Deferred(_) => "deferred",
            Self::NotFound => failure_kind(&Failure::NotFound),
            Self::Refused(refusal) => failure_kind(&Failure::Blocking(refusal.clone())),
            Self::Retryable(failure) => failure_kind(&Failure::Retryable(failure.clone())),
            Self::OutcomeUnknown(_) => "outcome_unknown",
            Self::Run(error) => error.code(),
        }
    }
}

/// The request kind, for logs (no ids).
pub(super) fn request_kind(request: &GmailRequest) -> &'static str {
    match request {
        GmailRequest::GetProfile => "get_profile",
        GmailRequest::ListHistory { .. } => "list_history",
        GmailRequest::ListMessages { .. } => "list_messages",
        GmailRequest::AuditMessages { .. } => "audit_messages",
        GmailRequest::GetMessage { .. } => "get_message",
        GmailRequest::ImportMessage { .. } => "import_message",
        GmailRequest::ListLabels => "list_labels",
        GmailRequest::Watch => "watch",
        GmailRequest::Modify(_) => "modify",
        // The request kind only: never the query, its label ids or hits.
        GmailRequest::Search(search) => match search.scope {
            SearchScope::Messages => "search_messages",
            SearchScope::Threads => "search_threads",
        },
        GmailRequest::GetLabel { .. } => "get_label",
        GmailRequest::CreateLabel(_) => "create_label",
        GmailRequest::PatchLabel { .. } => "patch_label",
        GmailRequest::DeleteLabel { .. } => "delete_label",
        GmailRequest::MessagesSend { .. } => "messages_send",
        GmailRequest::DeleteMessage { .. } => "delete_message",
        GmailRequest::BatchDeleteMessages { .. } => "batch_delete_messages",
        GmailRequest::ListDrafts { .. } => "list_drafts",
        GmailRequest::GetDraft { .. } => "get_draft",
        GmailRequest::CreateDraft { .. } => "create_draft",
        GmailRequest::UpdateDraft { .. } => "update_draft",
        GmailRequest::DeleteDraft { .. } => "delete_draft",
        GmailRequest::SendDraft { .. } => "send_draft",
    }
}

/// The failure class, for logs (no detail: Gmail error text can quote data).
pub(super) fn failure_kind(failure: &Failure) -> &'static str {
    match failure {
        Failure::NotFound => "not_found",
        Failure::Retryable(retryable) => match retryable.class {
            Retryable::Transient => "transient",
            Retryable::AccountRateLimited => "account_rate_limited",
            Retryable::AccountConcurrency => "account_concurrency",
            Retryable::AccountBandwidth => "account_bandwidth",
            Retryable::ProjectRateLimited => "project_rate_limited",
        },
        Failure::Blocking(blocking) => match blocking.class {
            Blocking::Permanent => "refused",
            Blocking::Account(_) => "account_problem",
        },
    }
}

/// Whether `request` changes the mailbox. Read-only mode refuses these
/// before any credential or quota is spent. Every request kind says which
/// it is: a new kind must choose.
pub(super) fn changes_mailbox(request: &GmailRequest) -> bool {
    match request {
        GmailRequest::Modify(_)
        | GmailRequest::CreateLabel(_)
        | GmailRequest::PatchLabel { .. }
        | GmailRequest::DeleteLabel { .. }
        | GmailRequest::MessagesSend { .. }
        | GmailRequest::DeleteMessage { .. }
        | GmailRequest::BatchDeleteMessages { .. }
        | GmailRequest::CreateDraft { .. }
        | GmailRequest::UpdateDraft { .. }
        | GmailRequest::DeleteDraft { .. }
        | GmailRequest::SendDraft { .. } => true,
        GmailRequest::ListDrafts { .. }
        | GmailRequest::GetDraft { .. }
        | GmailRequest::GetProfile
        | GmailRequest::ListHistory { .. }
        | GmailRequest::ListMessages { .. }
        | GmailRequest::AuditMessages { .. }
        | GmailRequest::GetMessage { .. }
        | GmailRequest::ImportMessage { .. }
        | GmailRequest::ListLabels
        | GmailRequest::Watch
        | GmailRequest::Search(_)
        | GmailRequest::GetLabel { .. } => false,
    }
}

pub(super) async fn before_budget<T>(
    budget: Option<Instant>,
    work: impl Future<Output = T>,
) -> Option<T> {
    match budget {
        Some(deadline) if crate::monotonic_now() >= deadline => None,
        Some(deadline) => tokio::time::timeout_at(deadline.into(), work).await.ok(),
        None => Some(work.await),
    }
}
