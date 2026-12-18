//! The loop: build an engine from the store, feed it events, perform its
//! commands, until the account is caught up or the budget runs out. Hosts call
//! it from their scheduler (a cron job, a queue worker, a durable workflow). Each run
//! claims the account (a new epoch), so overlapping runs fence each other.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use tracing::Instrument as _;

use mailtide::command::{Command, CommandKind, GmailCall, GmailRequest};
use mailtide::commit::{AccountOp, CommitOutcome, Rejection};
use mailtide::engine::Stopped;
use mailtide::event::{Event, EventKind};
use mailtide::gmail::{ImportedMessage, Label, MessageFacts};
use mailtide::ids::{
    AccountId, CommandId, ENGINE_VERSION, HistoryId, LabelId, MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{ClaimOutcome, PRIORITISE_MAX_IDS, Prioritised};
use mailtide::outbox::ActionRequest;
use mailtide::purge::PurgePolicy;
use mailtide::quota::{Admission, Priority};
use mailtide::retry::{Backoff, Blocking, BlockingFailure, Failure, Retryable, RetryableFailure};
use mailtide::revision::{AckOutcome, ConsumerList, ConsumerName, FeedPosition, Retention};
use mailtide::schedule::TimerKind;
use mailtide::search::SearchScope;
use mailtide::status::{AccountStatus, ForgetOutcome, ResumeOutcome, Status, TrackOutcome};
use mailtide::thread::ThreadView;
use mailtide::{Engine, EngineConfig};
use mailtide_gmail::errors::ClassifiedError;
use mailtide_gmail::request::{self, RequestConfig};
use mailtide_gmail::{decode, errors, headers};
use mailtide_store::{Store, StoreError};

use crate::auth::TokenSource;
use crate::blobs::{BlobError, BlobStore, blob_key};
use crate::quota_gate::QuotaGate;
use crate::transport::{GmailTransport, TransportError};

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

/// Progress reports go out at most this often.
const PROGRESS_EVERY: Duration = Duration::from_secs(1);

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

/// The request kind, for logs (no ids).
fn request_kind(request: &GmailRequest) -> &'static str {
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

/// Everything the runner needs.
#[derive(Debug)]
pub struct Runner<S, B, T, Q, A> {
    store: S,
    blobs: B,
    transport: T,
    quota: Q,
    tokens: A,
    pub(crate) config: RunnerConfig,
    pub(crate) clock: crate::Clock,
    extract: fn(&[u8]) -> MessageFacts,
    purge: PurgePolicy,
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
    /// For [`Runner::act`]: messages the action admitted intents for.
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
struct CommandMetrics {
    imported: u32,
    gmail_requests: u32,
    failed_requests: u32,
    last_failure: Option<&'static str>,
}

impl SyncReport {
    fn merge(&mut self, metrics: CommandMetrics) {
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
    /// A `prioritise` call named more than [`PRIORITISE_MAX_IDS`] ids;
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

/// The failure class, for logs (no detail: Gmail error text can quote data).
fn failure_kind(failure: &Failure) -> &'static str {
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

/// The quota gate would make a direct call wait past its budget: nothing
/// was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaDeferred {
    /// When the gate would admit it, at the earliest.
    pub until: Timestamp,
}

/// Why a direct call ([`Runner::call_gmail`]) brought back no answer.
/// Nothing here is recorded on the account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// The request changes the mailbox and the runner is read-only: nothing
    /// was sent.
    ReadOnly,
    /// The quota gate would make it wait past its budget: nothing was sent.
    Deferred(QuotaDeferred),
    /// Gmail has no such resource (404). A message get answers
    /// [`EventKind::MessageNotFound`] instead, as for the engine.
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

/// The command id of a direct call: epoch 0 never matches a live engine.
const DIRECT_CALL: CommandId = CommandId {
    epoch: mailtide::ids::Epoch(0),
    seq: 0,
};

/// One Gmail response, decoded into the engine's terms.
enum Outcome {
    Event(EventKind),
    Failed(Failure, Option<ClassifiedError>),
    NotSent(Failure),
    DispatchExpired,
    /// The request may have reached Gmail, but no answer came back (a
    /// timeout, a dropped connection): a write may have been applied.
    Unanswered(String),
    /// Gmail answered but the content couldn't be stored.
    StoreFailed(BlobError),
}

/// Commands that can execute concurrently in the engine loop.
enum AsyncCommand {
    Gmail(GmailCall),
    DeleteBlob {
        account: AccountId,
        message: MessageId,
    },
}

/// What the quota gate made of one request.
enum Attempt {
    /// Not sent: the gate admits it at `until` at the earliest.
    Deferred(Timestamp),
    /// Sent (or failed before Gmail answered).
    Done {
        outcome: Outcome,
        cleanup: Option<RunError>,
    },
}

#[derive(Debug)]
pub(crate) struct DirectCallResponse {
    pub(crate) outcome: Result<EventKind, CallError>,
    pub(crate) cleanup: Option<RunError>,
    pub(crate) retry_at: Option<Timestamp>,
    pub(crate) not_sent: bool,
    pub(crate) classified: Option<ClassifiedError>,
}

#[derive(Clone, Copy)]
enum DirectTiming {
    WaitUntil(Instant),
    SendBefore(DispatchDeadline),
}

#[derive(Clone, Copy)]
struct DispatchDeadline {
    fresh_until: Instant,
    budget: Instant,
}

impl DispatchDeadline {
    fn expired(self) -> bool {
        Instant::now() >= self.fresh_until.min(self.budget)
    }
}

async fn before_budget<T>(budget: Option<Instant>, work: impl Future<Output = T>) -> Option<T> {
    match budget {
        Some(deadline) if Instant::now() >= deadline => None,
        Some(deadline) => tokio::time::timeout_at(deadline.into(), work).await.ok(),
        None => Some(work.await),
    }
}

#[cfg(test)]
mod direct_call_tests {
    use super::*;
    use crate::auth::{AccessToken, StaticTokens};
    use crate::blobs::ObjectBlobs;
    use crate::quota_gate::{GateError, LocalGate};
    use mailtide::quota::{Budget, Lease, QuotaUnits};
    use mailtide::retry::Cooldown;
    use mailtide_gmail::http::{HttpRequest, HttpResponse};
    use mailtide_store::memory::MemoryStore;

    fn account() -> AccountId {
        AccountId("alice@example.com".into())
    }

    struct Answer(std::sync::Mutex<Option<Result<HttpResponse, TransportError>>>);

    impl GmailTransport for Answer {
        async fn send(
            &self,
            _request: HttpRequest,
            _token: &AccessToken,
        ) -> Result<HttpResponse, TransportError> {
            self.0.lock().expect("lock").take().expect("one call")
        }
    }

    struct FailingCleanup {
        inner: LocalGate,
        release: bool,
    }

    impl QuotaGate for FailingCleanup {
        async fn admit(
            &self,
            account: &AccountId,
            cost: QuotaUnits,
            priority: Priority,
            now: Timestamp,
        ) -> Result<Admission, GateError> {
            self.inner.admit(account, cost, priority, now).await
        }

        async fn release(&self, lease: Lease, bytes: u64, now: Timestamp) -> Result<(), GateError> {
            if self.release {
                return Err(GateError("release failed".into()));
            }
            self.inner.release(lease, bytes, now).await
        }

        async fn cool_down(&self, _cooldown: Cooldown) -> Result<(), GateError> {
            Err(GateError("cooldown failed".into()))
        }
    }

    fn direct_runner(
        answer: Result<HttpResponse, TransportError>,
        fail_release: bool,
    ) -> Runner<MemoryStore, ObjectBlobs, Answer, FailingCleanup, StaticTokens> {
        let tokens = StaticTokens(BTreeMap::from([(
            account(),
            AccessToken {
                secret: "test-token".into(),
                expires_at: Timestamp(i64::MAX),
            },
        )]));
        Runner::new(
            MemoryStore::tracking(&[account()]),
            ObjectBlobs::memory(),
            Answer(std::sync::Mutex::new(Some(answer))),
            FailingCleanup {
                inner: LocalGate::new(Budget::GMAIL_DEFAULT),
                release: fail_release,
            },
            tokens,
            RunnerConfig {
                access: Access::ReadWrite,
                engine: EngineConfig::default(),
                watch: WatchMode::Disabled,
                log_accounts: LogAccounts::default(),
                writes: crate::runner::WriteSettings::default(),
            },
        )
    }

    async fn call_with_cleanup(
        answer: Result<HttpResponse, TransportError>,
        fail_release: bool,
    ) -> DirectCallResponse {
        direct_runner(answer, fail_release)
            .direct_call_with_cleanup(
                &account(),
                GmailRequest::GetProfile,
                Priority::Foreground,
                Instant::now(),
            )
            .await
            .expect("an attempted call")
    }

    #[tokio::test]
    async fn release_failure_keeps_the_answer_or_unknown_disposition() {
        let answer = call_with_cleanup(
            Ok(HttpResponse {
                status: 200,
                headers: Vec::new(),
                body: br#"{"historyId":"42"}"#.to_vec(),
            }),
            true,
        )
        .await;
        assert_eq!(
            answer.outcome,
            Ok(EventKind::ProfileFetched {
                command: DIRECT_CALL,
                history_id: HistoryId(42),
            })
        );
        assert_eq!(
            answer.cleanup,
            Some(RunError::Quota("release failed".into()))
        );

        let lost =
            call_with_cleanup(Err(TransportError::OutcomeUnknown("timeout".into())), true).await;
        assert_eq!(
            lost.outcome,
            Err(CallError::OutcomeUnknown("timeout".into()))
        );
        assert_eq!(lost.cleanup, Some(RunError::Quota("release failed".into())));
    }

    #[tokio::test]
    async fn cooldown_failure_keeps_the_rate_limit_disposition() {
        let answer = call_with_cleanup(
            Ok(HttpResponse {
                status: 429,
                headers: Vec::new(),
                body: Vec::new(),
            }),
            false,
        )
        .await;
        assert!(matches!(
            answer.outcome,
            Err(CallError::Retryable(RetryableFailure {
                class: Retryable::AccountRateLimited,
                ..
            }))
        ));
        assert_eq!(
            answer.cleanup,
            Some(RunError::Quota("cooldown failed".into()))
        );
    }

    #[tokio::test]
    async fn raw_send_keeps_its_disposition_when_quota_cleanup_fails() {
        for (status, body, release_error) in [
            (200, r#"{"id":"m","threadId":"t"}"#, true),
            (200, r#"{"id":"m"}"#, true),
            (400, r#"{"error":{"message":"Message refused"}}"#, true),
            (429, "", false),
            (503, "", true),
        ] {
            let runner = direct_runner(
                Ok(HttpResponse {
                    status,
                    headers: Vec::new(),
                    body: body.as_bytes().to_vec(),
                }),
                release_error,
            );
            let deadline = Instant::now() + Duration::from_secs(5);
            let response = runner
                .direct_call_before(
                    &account(),
                    GmailRequest::MessagesSend {
                        raw: b"To: a@example.com\r\n\r\nhello\r\n".to_vec(),
                        thread_id: None,
                    },
                    Priority::Foreground,
                    deadline,
                    deadline,
                )
                .await
                .expect("a direct call")
                .expect("issued before the deadline");
            assert!(!response.not_sent);
            let error = if release_error {
                "release failed"
            } else {
                "cooldown failed"
            };
            assert_eq!(response.cleanup, Some(RunError::Quota(error.into())));
            match status {
                200 if body.contains("threadId") => assert!(matches!(
                    response.outcome,
                    Ok(EventKind::MessageSent { message_id, thread_id, .. })
                        if message_id.0 == "m" && thread_id.0 == "t"
                )),
                400 => assert!(matches!(
                    response.outcome,
                    Err(CallError::Refused(failure)) if failure.detail.contains("Message refused")
                )),
                429 => assert!(matches!(
                    response.outcome,
                    Err(CallError::Retryable(failure)) if failure.class == Retryable::AccountRateLimited
                )),
                _ => assert!(matches!(
                    response.outcome,
                    Err(CallError::OutcomeUnknown(_))
                )),
            }
        }
    }
}

impl<S, B, T, Q, A> Runner<S, B, T, Q, A>
where
    S: Store,
    B: BlobStore,
    T: GmailTransport,
    Q: QuotaGate,
    A: TokenSource,
{
    /// A runner over these resources.
    pub fn new(
        store: S,
        blobs: B,
        transport: T,
        quota: Q,
        tokens: A,
        config: RunnerConfig,
    ) -> Self {
        Self {
            store,
            blobs,
            transport,
            quota,
            tokens,
            config,
            clock: crate::Clock::system(),
            extract: mailtide_mime::facts,
            purge: PurgePolicy::Off,
        }
    }

    pub(crate) fn writable(&self) -> Result<(), RunError> {
        match self.config.access {
            Access::ReadWrite => Ok(()),
            Access::ReadOnly => Err(RunError::ReadOnly),
        }
    }

    /// The time on the runner's clock.
    pub(crate) fn now(&self) -> Timestamp {
        self.clock.now()
    }

    /// Read the time from `clock` instead of the system.
    #[must_use]
    pub fn with_clock(mut self, clock: crate::Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Extract the facts stored at import with `extract` instead of
    /// [`mailtide_mime::facts`] (tests inject an extractor that fails).
    #[must_use]
    pub fn with_facts_extractor(mut self, extract: fn(&[u8]) -> MessageFacts) -> Self {
        self.extract = extract;
        self
    }

    /// The facts extractor imports and refreshes use.
    pub(crate) fn facts_extractor(&self) -> fn(&[u8]) -> MessageFacts {
        self.extract
    }

    /// Allow permanent deletion up to `policy` (off by default): see
    /// [`Self::purge`] and [`Self::empty`].
    #[must_use]
    pub fn with_purge(mut self, policy: PurgePolicy) -> Self {
        self.purge = policy;
        self
    }

    /// The purge ceiling this runner was built with.
    #[must_use]
    pub fn purge_policy(&self) -> PurgePolicy {
        self.purge
    }

    /// Whether the runner may change the mailbox.
    #[must_use]
    pub fn access(&self) -> Access {
        self.config.access
    }

    /// The store, for reads.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// The blob store, for reads.
    pub fn blobs(&self) -> &B {
        &self.blobs
    }

    /// The transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Admit a user action without delivering it: the next run of the
    /// account (whichever process holds it) delivers. Returns how many
    /// messages it reached. Use this from request paths.
    pub async fn admit(
        &self,
        account: &AccountId,
        action: &ActionRequest,
    ) -> Result<u32, RunError> {
        self.writable()?;
        self.store
            .admit(account, action, self.clock.now())
            .await
            .map_err(RunError::Store)
    }

    /// A user opened these messages: raise their queued body imports to the
    /// Foreground class so they are fetched ahead of the backlog, by
    /// whichever engine holds the account (call [`Self::run`] if none is
    /// running). One store write, unfenced like [`Self::admit`]; use it from
    /// request paths. Allowed read-only: an import changes nothing in Gmail.
    /// At most [`PRIORITISE_MAX_IDS`] ids per call. The feed's
    /// `MessageImported` entry (or `messages`) says when a body is stored.
    pub async fn prioritise(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Prioritised, RunError> {
        if ids.len() > PRIORITISE_MAX_IDS {
            return Err(RunError::TooManyIds { given: ids.len() });
        }
        self.store
            .prioritise(account, ids, self.clock.now())
            .await
            .map_err(RunError::Store)
    }

    /// Start mirroring `account` (a no-op if it already is). Its feed gets a
    /// fresh store-allocated generation so old claims and feed positions are stale.
    pub async fn track(&self, account: &AccountId) -> Result<TrackOutcome, RunError> {
        self.store.track_new(account).await.map_err(RunError::Store)
    }

    /// What the store holds about `account`, without claiming it.
    pub async fn status(&self, account: &AccountId) -> Result<Option<AccountStatus>, RunError> {
        self.store.status(account).await.map_err(RunError::Store)
    }

    /// Every account the store holds.
    pub async fn accounts(&self) -> Result<Vec<AccountId>, RunError> {
        self.store.accounts().await.map_err(RunError::Store)
    }

    /// Consumer `consumer` has durably processed `account`'s feed up to
    /// `at`: its cursor is set there, at the runner's clock, and the log is
    /// held from there for [`Self::compact`]. Allowed read-only: it writes
    /// mailtide's own tables, never Gmail.
    pub async fn ack(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
        at: FeedPosition,
    ) -> Result<AckOutcome, RunError> {
        self.store
            .ack(account, consumer, at, self.clock.now())
            .await
            .map_err(RunError::Store)
    }

    /// `account`'s registered consumers: who holds the log, since when, and
    /// who is lost (behind the floor).
    pub async fn consumers(&self, account: &AccountId) -> Result<ConsumerList, RunError> {
        self.store.consumers(account).await.map_err(RunError::Store)
    }

    /// Forget consumer `consumer` (decommissioned): it no longer holds the
    /// log. Whether it was registered.
    pub async fn drop_consumer(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
    ) -> Result<bool, RunError> {
        self.store
            .drop_consumer(account, consumer)
            .await
            .map_err(RunError::Store)
    }

    /// Drop whole commits of `account`'s feed: no further than `through`
    /// (when given), nor past the slowest consumer heard from within
    /// `max_idle`, at the runner's clock (see
    /// [`mailtide::revision::compaction_target`]). With neither a bound nor
    /// a registered consumer nothing goes. A `through` of another
    /// generation compacts nothing. Returns how many entries were removed.
    pub async fn compact(
        &self,
        account: &AccountId,
        through: Option<FeedPosition>,
        max_idle: Duration,
    ) -> Result<u64, RunError> {
        let mut retention = Retention::new(self.clock.now());
        retention.max_idle = max_idle;
        if let Some(through) = through {
            let status = self.status(account).await?;
            if status.is_none_or(|s| s.generation != through.generation) {
                return Ok(0);
            }
            // Whole commits only: a position inside a commit keeps that
            // commit until the reader is through it.
            retention = retention.through(through.at.compactable());
        }
        self.store
            .compact(account, &retention)
            .await
            .map_err(RunError::Store)
    }

    /// `account`'s label definitions as the mirror last synced them, in id
    /// order (empty before the first label sync); read again after a
    /// `LabelDefinitionsChanged` feed entry. Resolves label ids to names.
    pub async fn labels(&self, account: &AccountId) -> Result<Vec<Label>, RunError> {
        self.store.labels(account).await.map_err(RunError::Store)
    }

    /// `account`'s threads `ids` as the mirror holds them, in the order asked
    /// (see [`Store::threads`]): a store read that claims nothing and calls
    /// no Gmail, so it needs no token and works while the account is blocked
    /// or cooling down. Ids the mirror has no message in are left out.
    pub async fn threads(
        &self,
        account: &AccountId,
        ids: &[ThreadId],
    ) -> Result<Vec<ThreadView>, RunError> {
        self.store
            .threads(account, ids)
            .await
            .map_err(RunError::Store)
    }

    /// Compare the mirror with Gmail for `ids` (a sample the host picks),
    /// read-only: nothing is fixed, and the requests go through the quota
    /// gate like a sync's, waiting out its deferrals within `budget`. Ids the
    /// mirror doesn't have are left out.
    pub async fn drift(
        &self,
        account: &AccountId,
        ids: &[MessageId],
        budget: Duration,
    ) -> Result<Vec<(MessageId, Checked)>, RunError> {
        let deadline = crate::deadline_from_now(budget);
        let views = self
            .store
            .messages(account, ids)
            .await
            .map_err(RunError::Store)?;
        let mut checked = Vec::with_capacity(views.len());
        for view in views {
            let request = GmailRequest::GetMessage {
                id: view.id.clone(),
            };
            let result = match self
                .call_gmail(account, request, Priority::Backfill, deadline)
                .await
            {
                Ok(EventKind::MessageFetched { message, .. }) => {
                    Checked::Compared(mailtide::drift::compare(&view, Some(&message)))
                }
                Ok(EventKind::MessageNotFound { .. }) => {
                    Checked::Compared(mailtide::drift::compare(&view, None))
                }
                Ok(_) => return Err(RunError::Invariant("unexpected answer to a message get")),
                Err(CallError::Deferred(_)) => Checked::Deferred,
                // An unanswered read is only a transient failure.
                Err(CallError::OutcomeUnknown(_)) => Checked::Failed("transient"),
                Err(CallError::Run(error)) => return Err(error),
                Err(error) => Checked::Failed(error.code()),
            };
            checked.push((view.id, result));
        }
        Ok(checked)
    }

    /// One Gmail read outside the engine: the shared path of every call
    /// whose answer a host needs at once (drift checks, searches; the
    /// features' writes take the same path through `direct_call`). It
    ///
    /// - admits the request through the quota gate at `priority` with its
    ///   declared cost ([`mailtide::quota::cost`]), waits out deferrals while
    ///   that ends before `deadline`, and otherwise returns
    ///   [`CallError::Deferred`] without sending it;
    /// - sends it with the account's token (a 401 drops the token, so the
    ///   next call mints another) and decodes the answer as the engine's
    ///   commands are decoded;
    /// - cools the gate down after a rate limit, as the engine would, so
    ///   later calls and syncs wait instead of being refused too.
    ///
    /// It claims nothing and commits nothing: its command id has epoch 0,
    /// which no engine has, so it can neither supersede a sync nor be
    /// fenced by one, and it never moves the history cursor. A refusal is
    /// the caller's, never the account's: a 400, a 403 (a scope the token
    /// lacks is [`AccountProblem::ApiAccessDenied`]) or an account problem
    /// comes back as [`CallError::Refused`] and blocks nothing; a real
    /// account problem is recorded by the account's next run.
    ///
    /// A caller that keeps Gmail's answer in the mirror records it after
    /// this returns, with an unfenced store method (no epoch, as
    /// [`Store::admit`]): the answer only, never the cursor. A crash between
    /// the answer and the record loses nothing the next sync does not bring
    /// back.
    ///
    /// It only reads: a request that changes the mailbox is refused
    /// ([`CallError::Refused`]) before any credential or quota is spent, so
    /// a host cannot bypass the checks of the features that write (label
    /// edits, drafts, purges), which go through the crate's `direct_call`.
    ///
    /// [`AccountProblem::ApiAccessDenied`]: mailtide::retry::AccountProblem::ApiAccessDenied
    pub async fn call_gmail(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        deadline: Instant,
    ) -> Result<EventKind, CallError> {
        if changes_mailbox(&request) {
            return Err(CallError::Refused(BlockingFailure {
                class: Blocking::Permanent,
                detail: format!(
                    "Runner::call_gmail only reads: {} changes the mailbox",
                    request_kind(&request)
                ),
            }));
        }
        self.direct_call(account, request, priority, deadline).await
    }

    /// [`Self::call_gmail`] for any request, writes included: the features
    /// inside this crate send their writes through it, after their own
    /// checks. Read-only mode still refuses a write before any credential
    /// or quota is spent.
    pub(crate) async fn direct_call(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        deadline: Instant,
    ) -> Result<EventKind, CallError> {
        let response = self
            .direct_call_with_cleanup(account, request, priority, deadline)
            .await?;
        match response.cleanup {
            Some(error) => Err(error.into()),
            None => response.outcome,
        }
    }

    /// Preserve the request disposition and any later quota error. A write
    /// that needs to report what happened to Gmail uses both fields.
    pub(crate) async fn direct_call_with_cleanup(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        deadline: Instant,
    ) -> Result<DirectCallResponse, CallError> {
        self.direct_call_timed(
            account,
            request,
            priority,
            DirectTiming::WaitUntil(deadline),
        )
        .await?
        .ok_or(CallError::Run(RunError::Invariant(
            "a waiting direct call has no dispatch deadline",
        )))
    }

    /// Send one request without waiting on quota. `None` means the dispatch
    /// deadline elapsed before any request reached the transport.
    pub(crate) async fn direct_call_before(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        fresh_until: Instant,
        budget: Instant,
    ) -> Result<Option<DirectCallResponse>, CallError> {
        self.direct_call_timed(
            account,
            request,
            priority,
            DirectTiming::SendBefore(DispatchDeadline {
                fresh_until,
                budget,
            }),
        )
        .await
    }

    async fn direct_call_timed(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        timing: DirectTiming,
    ) -> Result<Option<DirectCallResponse>, CallError> {
        if changes_mailbox(&request) && self.config.access == Access::ReadOnly {
            return Err(CallError::ReadOnly);
        }
        let send_before = match timing {
            DirectTiming::WaitUntil(_) => None,
            DirectTiming::SendBefore(deadline) if deadline.expired() => return Ok(None),
            DirectTiming::SendBefore(deadline) => Some(deadline),
        };
        let call = GmailCall {
            account: account.clone(),
            cost: mailtide::quota::cost(&request),
            request,
            priority,
        };
        let mut metrics = CommandMetrics::default();
        let (outcome, mut cleanup) = loop {
            match self
                .attempt(DIRECT_CALL, &call, &mut metrics, send_before)
                .await?
            {
                Attempt::Done { outcome, cleanup } => break (outcome, cleanup),
                Attempt::Deferred(until) => {
                    let wait = crate::duration_until(until, self.clock.now());
                    if !matches!(timing, DirectTiming::WaitUntil(deadline)
                        if self.clock.can_wait()
                            && crate::fits_before_deadline(Instant::now(), wait, deadline))
                    {
                        return Err(CallError::Deferred(QuotaDeferred { until }));
                    }
                    tokio::time::sleep(wait).await;
                }
            }
        };
        let mut retry_at = None;
        let not_sent = matches!(outcome, Outcome::NotSent(_));
        let mut classified = None;
        let outcome = match outcome {
            Outcome::Event(event) => Ok(event),
            Outcome::Unanswered(detail) => Err(CallError::OutcomeUnknown(detail)),
            Outcome::DispatchExpired => return cleanup.map_or(Ok(None), |error| Err(error.into())),
            Outcome::Failed(failure, details) => {
                classified = details;
                Err(self
                    .direct_failure(account, failure, &mut cleanup, &mut retry_at)
                    .await)
            }
            Outcome::NotSent(failure) => Err(self
                .direct_failure(account, failure, &mut cleanup, &mut retry_at)
                .await),
            Outcome::StoreFailed(error) => match blob_failure(error) {
                Ok(failure) => Err(self
                    .direct_failure(account, failure, &mut cleanup, &mut retry_at)
                    .await),
                Err(error) => Err(error.into()),
            },
        };
        Ok(Some(DirectCallResponse {
            outcome,
            cleanup,
            retry_at,
            not_sent,
            classified,
        }))
    }

    async fn direct_failure(
        &self,
        account: &AccountId,
        failure: Failure,
        cleanup: &mut Option<RunError>,
        retry_at: &mut Option<Timestamp>,
    ) -> CallError {
        match failure {
            Failure::NotFound => CallError::NotFound,
            Failure::Blocking(refusal) => CallError::Refused(refusal),
            Failure::Retryable(failure) => {
                let now = self.clock.now();
                let seed = mailtide::ids::stable_hash(account.as_str().as_bytes())
                    ^ u64::try_from(now.0).unwrap_or(0);
                if let Some(cooldown) = Backoff::DEFAULT.cooldown(&failure, account, now, seed) {
                    let deadline =
                        Some(crate::deadline_from_now(self.config.writes.request_timeout));
                    match before_budget(deadline, self.quota.cool_down_until(cooldown)).await {
                        None => {
                            cleanup.get_or_insert(RunError::Quota(
                                "cooldown exceeded the request timeout".into(),
                            ));
                        }
                        Some(Ok(until)) => *retry_at = Some(until),
                        Some(Err(error)) => {
                            cleanup.get_or_insert(RunError::Quota(error.0));
                        }
                    }
                }
                CallError::Retryable(failure)
            }
        }
    }

    /// Resume a blocked account once its cause is fixed.
    pub async fn resume(&self, account: &AccountId) -> Result<ResumeOutcome, RunError> {
        self.store
            .resume(account, self.clock.now())
            .await
            .map_err(RunError::Store)
    }

    /// Delete everything stored for `account`: rows, then raw content.
    pub async fn forget(&self, account: &AccountId) -> Result<Forgotten, RunError> {
        let store = self.store.forget(account).await.map_err(RunError::Store)?;
        let blobs = self
            .blobs
            .delete_account(account)
            .await
            .map_err(|e| RunError::Blobs(format!("{e:?}")))?;
        Ok(Forgotten { store, blobs })
    }

    /// Admit a user action and deliver it, syncing as [`Self::run`] does.
    /// Admission goes straight to the store, so it holds even when this run
    /// is superseded by a concurrent one (which then delivers it).
    pub async fn act(
        &self,
        account: &AccountId,
        action: ActionRequest,
        budget: Duration,
    ) -> Result<RunOutcome, RunError> {
        self.writable()?;
        let admitted = self
            .store
            .admit(account, &action, self.clock.now())
            .await
            .map_err(RunError::Store)?;
        let mut outcome = self.run(account, budget).await?;
        outcome.report.admitted = admitted;
        Ok(outcome)
    }

    /// How `account` appears in logs.
    fn log_account(&self, account: &AccountId) -> String {
        match self.config.log_accounts {
            LogAccounts::Hashed => format!(
                "{:016x}",
                mailtide::ids::stable_hash(account.as_str().as_bytes())
            ),
            LogAccounts::Plain => account.as_str().to_owned(),
        }
    }

    /// A verified push (the host's own, e.g. its existing Pub/Sub handler)
    /// says Gmail reached `history_id`: sync only if the mirror is behind it.
    /// Unknown accounts are not started by a push.
    pub async fn notify(
        &self,
        account: &AccountId,
        history_id: HistoryId,
        budget: Duration,
    ) -> Result<Notified, RunError> {
        let status = self.store.status(account).await.map_err(RunError::Store)?;
        match status {
            None => Ok(Notified::UnknownAccount),
            Some(status) if status.cursor.is_some_and(|cursor| cursor >= history_id) => {
                Ok(Notified::Current)
            }
            Some(_) => self
                .run(account, budget)
                .await
                .map(|outcome| Notified::Ran(Box::new(outcome))),
        }
    }

    /// Sync `account` until caught up, stopped, or `budget` elapses.
    pub async fn run(&self, account: &AccountId, budget: Duration) -> Result<RunOutcome, RunError> {
        self.run_reporting(account, budget, None).await
    }

    /// [`Self::run`], calling `progress` between commands at most once a
    /// second (for heartbeats).
    pub async fn run_reporting(
        &self,
        account: &AccountId,
        budget: Duration,
        progress: Option<&(dyn Fn(&Progress) + Sync)>,
    ) -> Result<RunOutcome, RunError> {
        let span = tracing::info_span!("mailtide.run", account = %self.log_account(account));
        let started = Instant::now();
        let outcome = self
            .run_inner(account, budget, progress)
            .instrument(span.clone())
            .await;
        let _entered = span.enter();
        match &outcome {
            Ok(RunOutcome { report, stop }) => {
                if let StopReason::Blocked(failure) = stop {
                    tracing::error!(class = ?failure.class, "account blocked; resume it once the cause is fixed");
                }
                tracing::info!(
                    stop = stop.code(),
                    commits = report.commits,
                    imported = report.imported,
                    gmail_requests = report.gmail_requests,
                    duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "run finished"
                );
            }
            Err(error) => tracing::warn!(error = error.code(), "run failed"),
        }
        outcome
    }

    /// Claim the account and build its engine; `None` when a newer engine
    /// holds it.
    async fn claim_engine(&self, account: &AccountId) -> Result<Option<Engine>, RunError> {
        let snapshot = match self.store.claim(account, ENGINE_VERSION).await {
            Ok(snapshot) => snapshot,
            Err(StoreError::Rejected(_)) => return Ok(None),
            Err(error) => return Err(RunError::Store(error)),
        };
        // Expiry is local work, even when an account cannot claim delivery jobs.
        self.store
            .write_submission(
                account,
                snapshot.account_generation,
                &mailtide::submission::SubmissionWrite::Expire,
                self.clock.now(),
            )
            .await
            .map_err(RunError::Store)?;
        let snapshot = snapshot
            .validate()
            .map_err(|e| RunError::Corrupt(format!("{e:?}")))?;
        let config = EngineConfig {
            watch: self.config.watch.policy(),
            ..self.config.engine.clone()
        };
        Ok(Some(Engine::new(snapshot, config)))
    }

    /// Queued work (jobs deferred by the quota gate or backing off, a
    /// cooldown ending) due within the budget: the account isn't caught up,
    /// so the run waits for it. Polls, watch renewals and label refreshes end
    /// the run; the host schedules those. Only on the system clock: a host
    /// clock moves when the host moves it.
    fn due_soon(
        &self,
        timers: &BTreeMap<TimerKind, Timestamp>,
        now: Timestamp,
        deadline: Instant,
    ) -> Option<Duration> {
        if !self.clock.can_wait() {
            return None;
        }
        timers
            .iter()
            .filter(|(timer, _)| match timer {
                TimerKind::Jobs | TimerKind::CooldownOver => true,
                TimerKind::Poll
                | TimerKind::WatchRenewal
                | TimerKind::Labels
                | TimerKind::Drafts
                | TimerKind::Audit => false,
            })
            .map(|(_, at)| crate::duration_until(*at, now))
            .min()
            .filter(|wait| crate::fits_before_deadline(Instant::now(), *wait, deadline))
    }

    async fn run_inner(
        &self,
        account: &AccountId,
        budget: Duration,
        progress: Option<&(dyn Fn(&Progress) + Sync)>,
    ) -> Result<RunOutcome, RunError> {
        let started = Instant::now();
        let mut reported = started;
        let deadline = crate::checked_deadline(started, budget);
        let Some(mut engine) = self.claim_engine(account).await? else {
            return Ok(RunOutcome {
                report: SyncReport::default(),
                stop: StopReason::Superseded,
            });
        };
        let mut report = SyncReport {
            cursor_before: engine.status().cursor,
            ..SyncReport::default()
        };
        let mut queue: VecDeque<Command> = engine.start(self.clock.now()).into();
        let mut timers: BTreeMap<TimerKind, Timestamp> = BTreeMap::new();
        let mut in_flight = FuturesUnordered::new();
        loop {
            while let Some(command) = queue.pop_front() {
                if let Some(stop) = stopped(&engine) {
                    drop(in_flight);
                    queue.push_front(command);
                    return self
                        .finish_stopped(&mut queue, &mut report, &engine, stop)
                        .await;
                }
                // Complete the durable effects of responses already received.
                if Instant::now() >= deadline
                    && !matches!(
                        command.kind,
                        CommandKind::Commit(_) | CommandKind::AdvanceAudit(_)
                    )
                {
                    continue;
                }
                maybe_report_progress(progress, &mut reported, &report, started);
                let id = command.id;
                match command.kind {
                    CommandKind::Schedule { timer, at } => {
                        timers.insert(timer, at);
                    }
                    CommandKind::ReportStatus(status) => report.status = Some(status),
                    CommandKind::Gmail(call) => {
                        in_flight.push(self.execute_async(id, AsyncCommand::Gmail(call)));
                    }
                    CommandKind::DeleteBlob { account, message } => {
                        in_flight.push(
                            self.execute_async(id, AsyncCommand::DeleteBlob { account, message }),
                        );
                    }
                    kind @ (CommandKind::Commit(_)
                    | CommandKind::AdvanceAudit(_)
                    | CommandKind::ClaimJobs { .. }
                    | CommandKind::RunSubmissions { .. }) => {
                        if let Some(event) =
                            self.execute_sync(id, kind, &mut report, deadline).await?
                        {
                            feed_event(&mut engine, &mut queue, self.clock.now(), event);
                        }
                    }
                }
            }
            if let Some(stop) = stopped(&engine) {
                drop(in_flight);
                return Ok(finish(report, &engine, stop));
            }
            if !in_flight.is_empty() {
                if let Some(result) =
                    next_in_flight(&mut in_flight, progress, &mut reported, &report, started).await
                {
                    let (event, metrics) = result?;
                    report.merge(metrics);
                    if let Some(event) = event {
                        feed_event(&mut engine, &mut queue, self.clock.now(), event);
                    }
                }
                continue;
            }
            if Instant::now() >= deadline {
                return Ok(finish(report, &engine, StopReason::BudgetExhausted));
            }
            let clock = self.clock.now();
            if !fire_due_timers(&mut timers, &mut engine, &mut queue, clock) {
                if let Some(wait) = self.due_soon(&timers, clock, deadline) {
                    pause(wait, progress, &report, started).await;
                    reported = Instant::now();
                    continue;
                }
                let stop = idle_stop(&engine, timers.values().copied().min(), clock);
                return Ok(finish(report, &engine, stop));
            }
        }
    }

    async fn finish_stopped(
        &self,
        queue: &mut VecDeque<Command>,
        report: &mut SyncReport,
        engine: &Engine,
        stop: StopReason,
    ) -> Result<RunOutcome, RunError> {
        let refused = self.flush_commits(queue, report).await?;
        let stop = match (stop, refused) {
            (StopReason::Blocked(_), Some(_)) => StopReason::Superseded,
            (stop, _) => stop,
        };
        Ok(finish(std::mem::take(report), engine, stop))
    }

    /// Apply the queued commits of a stopped engine; drop everything else.
    async fn flush_commits(
        &self,
        queue: &mut VecDeque<Command>,
        report: &mut SyncReport,
    ) -> Result<Option<Rejection>, RunError> {
        let mut refused = None;
        while let Some(command) = queue.pop_front() {
            if matches!(command.kind, CommandKind::Commit(_))
                && let Some(EventKind::CommitRejected { reason, .. }) = self
                    .execute_sync(command.id, command.kind, report, Instant::now())
                    .await?
            {
                refused = Some(reason);
            }
        }
        Ok(refused)
    }

    /// Execute one concurrently-runnable command (`Gmail` or `DeleteBlob`).
    async fn execute_async(
        &self,
        id: CommandId,
        kind: AsyncCommand,
    ) -> Result<(Option<EventKind>, CommandMetrics), RunError> {
        let mut metrics = CommandMetrics::default();
        match kind {
            AsyncCommand::Gmail(call) => {
                let event = self.gmail(id, call, &mut metrics).await?;
                Ok((Some(event), metrics))
            }
            AsyncCommand::DeleteBlob { account, message } => {
                match self.blobs.delete(&blob_key(&account, &message)).await {
                    Ok(()) => Ok((Some(EventKind::BlobDeleted { command: id }), metrics)),
                    Err(BlobError::Misconfigured(detail)) => Err(RunError::Blobs(detail)),
                    Err(error) => {
                        // Report the failure so Engine::on_failed frees the
                        // running_jobs slot and retries the cleanup job with
                        // backoff. No error text: it can carry the object path.
                        tracing::warn!("blob delete failed; it is retried");
                        metrics.failed_requests += 1;
                        metrics.last_failure = Some("blob_store");
                        Ok((
                            Some(EventKind::RequestFailed {
                                command: id,
                                failure: blob_failure(error)?,
                            }),
                            metrics,
                        ))
                    }
                }
            }
        }
    }

    /// Perform one serialized command (`Commit`, `AdvanceAudit`, `ClaimJobs`,
    /// `RunSubmissions`); `None` if it produces no event.
    async fn execute_sync(
        &self,
        id: CommandId,
        kind: CommandKind,
        report: &mut SyncReport,
        deadline: Instant,
    ) -> Result<Option<EventKind>, RunError> {
        match kind {
            CommandKind::AdvanceAudit(request) => self
                .store
                .advance_audit(&request)
                .await
                .map(|outcome| {
                    Some(EventKind::AuditAdvanced {
                        command: id,
                        outcome,
                    })
                })
                .map_err(RunError::Store),
            CommandKind::Commit(commit) => {
                // Gmail's push-back is shared: publish the engine's cooldowns
                // (account or project-wide) to the gate every account uses.
                for op in &commit.account_ops {
                    if let AccountOp::SetCooldown(cooldown) = op {
                        self.quota
                            .cool_down(cooldown.clone())
                            .await
                            .map_err(|e| RunError::Quota(e.0))?;
                    }
                }
                self.apply_commit(&commit, report).await
            }
            CommandKind::ClaimJobs {
                account,
                epoch,
                account_generation,
                limit,
                now,
                attempt,
                floor,
            } => match self
                .store
                .claim_jobs(
                    &account,
                    (epoch, account_generation),
                    limit,
                    now,
                    attempt,
                    floor,
                )
                .await
            {
                Ok(ClaimOutcome::Claimed { jobs, next_due }) => Ok(Some(EventKind::JobsClaimed {
                    command: id,
                    jobs,
                    next_due,
                })),
                Ok(ClaimOutcome::Rejected(reason)) => Ok(Some(EventKind::JobsClaimRejected {
                    command: id,
                    reason,
                })),
                Err(error) => Err(RunError::Store(error)),
            },
            CommandKind::RunSubmissions {
                account,
                generation,
                attempt,
            } => {
                let refresh = self
                    .run_submission_work(&account, generation, attempt, deadline, report)
                    .await?;
                Ok(Some(EventKind::SubmissionsProcessed {
                    command: id,
                    refresh,
                }))
            }
            CommandKind::Gmail(_)
            | CommandKind::DeleteBlob { .. }
            | CommandKind::Schedule { .. }
            | CommandKind::ReportStatus(_) => Ok(None),
        }
    }

    async fn apply_commit(
        &self,
        commit: &mailtide::commit::Commit,
        report: &mut SyncReport,
    ) -> Result<Option<EventKind>, RunError> {
        match self.store.apply(commit).await {
            Ok(CommitOutcome::Applied { .. }) => {
                report.commits += 1;
                Ok(Some(EventKind::CommitApplied { commit: commit.id }))
            }
            Ok(CommitOutcome::Rejected(reason)) => {
                tracing::warn!(reason = ?reason, "commit refused by the store");
                Ok(Some(EventKind::CommitRejected {
                    commit: commit.id,
                    reason,
                }))
            }
            Err(error) => Err(RunError::Store(error)),
        }
    }

    async fn gmail(
        &self,
        command: CommandId,
        call: GmailCall,
        metrics: &mut CommandMetrics,
    ) -> Result<EventKind, RunError> {
        if matches!(call.request, GmailRequest::MessagesSend { .. }) {
            return Err(RunError::Invariant(
                "messages.send requires a fenced direct call",
            ));
        }
        if changes_mailbox(&call.request) && self.config.access == Access::ReadOnly {
            // Never sent: the intents block (shown as blocked), the job ends.
            return Ok(EventKind::RequestFailed {
                command,
                failure: Failure::Blocking(BlockingFailure {
                    class: Blocking::Permanent,
                    detail: "read-only runner: action not sent".into(),
                }),
            });
        }
        let outcome = match self.attempt(command, &call, metrics, None).await? {
            Attempt::Deferred(until) => return Ok(EventKind::RequestDeferred { command, until }),
            Attempt::Done {
                cleanup: Some(error),
                ..
            } => return Err(error),
            Attempt::Done {
                outcome,
                cleanup: None,
            } => outcome,
        };
        match outcome {
            Outcome::Event(event) => Ok(event),
            Outcome::Failed(failure, _) | Outcome::NotSent(failure) => {
                Ok(EventKind::RequestFailed { command, failure })
            }
            Outcome::DispatchExpired => Err(RunError::Invariant("engine dispatch expired")),
            // Retried after backoff, as any transient failure.
            Outcome::Unanswered(detail) => Ok(EventKind::RequestFailed {
                command,
                failure: transient(detail),
            }),
            Outcome::StoreFailed(error) => Ok(EventKind::RequestFailed {
                command,
                failure: blob_failure(error)?,
            }),
        }
    }

    /// The stored catalogue and its generation before sending a listing.
    /// A local write racing either read makes the eventual listing stale.
    async fn label_listing_context(
        &self,
        call: &GmailCall,
    ) -> Result<(u64, Vec<LabelId>), RunError> {
        if call.request != GmailRequest::ListLabels {
            return Ok((0, Vec::new()));
        }
        let generation = self
            .store
            .label_generation(&call.account)
            .await
            .map_err(RunError::Store)?;
        let users = self
            .store
            .user_labels_oldest_first(&call.account)
            .await
            .map_err(RunError::Store)?;
        Ok((generation, users))
    }

    /// Admit `call` through the quota gate and, if granted, send it; the
    /// lease is released (or given back if this future is dropped). Shared
    /// by the engine's commands and direct calls.
    async fn attempt(
        &self,
        command: CommandId,
        call: &GmailCall,
        metrics: &mut CommandMetrics,
        send_before: Option<DispatchDeadline>,
    ) -> Result<Attempt, RunError> {
        let topic = match (&call.request, &self.config.watch) {
            (GmailRequest::Watch, WatchMode::Disabled) => {
                return Err(RunError::Invariant(
                    "the engine asked for a watch with watches off",
                ));
            }
            (_, WatchMode::Topic(topic)) => topic.clone(),
            (_, WatchMode::Disabled) => String::new(),
        };
        let label_context = self.label_listing_context(call).await?;
        let budget = send_before.map(|deadline| deadline.budget);
        let Some(admission) = before_budget(
            budget,
            self.quota
                .admit(&call.account, call.cost, call.priority, self.clock.now()),
        )
        .await
        else {
            return Ok(Attempt::Done {
                outcome: Outcome::DispatchExpired,
                cleanup: None,
            });
        };
        let lease = match admission.map_err(|e| RunError::Quota(e.0))? {
            Admission::Granted(lease) => lease,
            Admission::Deferred { until } => {
                tracing::debug!(
                    request = request_kind(&call.request),
                    until = until.0,
                    "deferred by the quota gate"
                );
                return Ok(Attempt::Deferred(until));
            }
        };
        // If this future is dropped mid-request (cancellation), the guard
        // gives the lease back.
        let mut held = LeaseGuard {
            gate: &self.quota,
            lease: Some(lease),
        };
        let sent = Instant::now();
        let outcome = self
            .perform(call, command, &topic, label_context, metrics, send_before)
            .await;
        let duration_ms = u64::try_from(sent.elapsed().as_millis()).unwrap_or(u64::MAX);
        record_attempt_outcome(metrics, &call.request, &outcome, duration_ms);
        let bytes = match &outcome {
            Outcome::Event(EventKind::MessageImported { message, .. }) => message.size,
            _ => 0,
        };
        // After a possible send, preserve the disposition even past the
        // budget. Otherwise an expired budget can abandon the unused lease.
        let send_request = matches!(
            call.request,
            GmailRequest::MessagesSend { .. } | GmailRequest::SendDraft { .. }
        );
        let release_budget = if send_request {
            Some(crate::deadline_from_now(self.config.writes.request_timeout))
        } else {
            budget.filter(|_| matches!(&outcome, Outcome::DispatchExpired | Outcome::NotSent(_)))
        };
        let cleanup = held.release(bytes, self.clock.now(), release_budget).await;
        let cleanup = cleanup.or_else(|| {
            (send_request && held.lease.is_some())
                .then(|| RunError::Quota("send lease release exceeded the request timeout".into()))
        });
        Ok(Attempt::Done { outcome, cleanup })
    }

    async fn perform(
        &self,
        call: &GmailCall,
        command: CommandId,
        topic: &str,
        label_context: (u64, Vec<LabelId>),
        metrics: &mut CommandMetrics,
        send_before: Option<DispatchDeadline>,
    ) -> Outcome {
        let account = &call.account;
        let gmail_request = &call.request;
        if send_before.is_some_and(DispatchDeadline::expired) {
            return Outcome::DispatchExpired;
        }
        let budget = send_before.map(|deadline| deadline.budget);
        let token = match before_budget(budget, self.tokens.token(account)).await {
            Some(Ok(token)) => token,
            Some(Err(error)) => return Outcome::NotSent(error.into_failure()),
            None => return Outcome::DispatchExpired,
        };
        let config = RequestConfig {
            watch_topic: topic.to_owned(),
        };
        let requests = request::build(gmail_request, &config);
        let total_requests = requests.len();
        let multi_modify = total_requests > 1 && matches!(gmail_request, GmailRequest::Modify(_));
        let mut last = None;
        let mut any_sent = false;
        let mut not_found = 0_usize;
        for http in requests {
            if !any_sent && send_before.is_some_and(DispatchDeadline::expired) {
                return Outcome::DispatchExpired;
            }
            metrics.gmail_requests += 1;
            let transport = self.transport.send(http, &token);
            let reply = if matches!(
                gmail_request,
                GmailRequest::MessagesSend { .. } | GmailRequest::SendDraft { .. }
            ) {
                tokio::time::timeout(self.config.writes.request_timeout, transport)
                    .await
                    .unwrap_or_else(|_| {
                        Err(TransportError::OutcomeUnknown(format!(
                            "{} timed out",
                            request_kind(gmail_request)
                        )))
                    })
            } else {
                transport.await
            };
            let response = match reply {
                Ok(response) => response,
                Err(TransportError::NotSent(detail)) if !any_sent => {
                    return Outcome::NotSent(transient(detail));
                }
                Err(TransportError::NotSent(detail)) => {
                    return Outcome::Failed(transient(detail), None);
                }
                Err(TransportError::OutcomeUnknown(detail)) => return Outcome::Unanswered(detail),
            };
            any_sent = true;
            if response.status == 401 {
                // The token was rejected: the next call mints a fresh one.
                self.tokens.invalidate(account);
            }
            if !response.is_success() {
                if multi_modify && response.status == 404 {
                    not_found += 1;
                    continue;
                }
                return refused(&response, gmail_request, command);
            }
            last = Some(response);
        }
        if multi_modify && not_found > 0 {
            if not_found == total_requests {
                return Outcome::Failed(Failure::NotFound, None);
            }
            return Outcome::Failed(
                Failure::Blocking(BlockingFailure {
                    class: Blocking::Permanent,
                    detail: format!(
                        "404 notFound {not_found} of {total_requests} messages not found"
                    ),
                }),
                None,
            );
        }
        let Some(response) = last else {
            return Outcome::Failed(transient("no request built".into()), None);
        };
        self.decode_response(call, command, response, label_context, metrics)
            .await
    }

    async fn decode_response(
        &self,
        call: &GmailCall,
        command: CommandId,
        response: mailtide_gmail::http::HttpResponse,
        label_context: (u64, Vec<LabelId>),
        metrics: &mut CommandMetrics,
    ) -> Outcome {
        let account = &call.account;
        let gmail_request = &call.request;
        if let GmailRequest::ImportMessage { id } = gmail_request {
            return self
                .decode_import(account, command, id, response.body, metrics)
                .await;
        }
        let body = response.body.as_slice();
        let decoded = match gmail_request {
            GmailRequest::GetProfile => {
                decode::profile(body).map(|history_id| EventKind::ProfileFetched {
                    command,
                    history_id,
                })
            }
            GmailRequest::ListHistory { .. } => {
                decode::history(body).map(|page| EventKind::HistoryFetched { command, page })
            }
            GmailRequest::ListMessages { .. } => {
                decode::list(body).map(|page| EventKind::MessagesListed { command, page })
            }
            GmailRequest::AuditMessages { .. } => decode::audit_page(body)
                .map(|(ids, next)| EventKind::AuditListed { command, ids, next }),
            GmailRequest::GetMessage { id } => match decode::message_minimal(body) {
                Ok(message) if message.id == *id => {
                    Ok(EventKind::MessageFetched { command, message })
                }
                Ok(message) => return Outcome::Failed(mismatch(id, &message.id), None),
                Err(error) => Err(error),
            },
            GmailRequest::ImportMessage { .. } => unreachable!("handled above"),
            GmailRequest::ListLabels => {
                decode::labels_list(body).map(|labels| EventKind::LabelsListed {
                    command,
                    labels,
                    generation: label_context.0,
                    stored_user_labels: label_context.1,
                })
            }
            GmailRequest::Watch => decode::watch(body).map(|expiration| EventKind::WatchRenewed {
                command,
                expiration,
            }),
            GmailRequest::Modify(_) => Ok(EventKind::LabelsModified { command }),
            GmailRequest::Search(search) => decode::search(search.scope, body)
                .map(|listing| EventKind::Searched { command, listing }),
            GmailRequest::GetLabel { .. } if response.status == 200 => Ok(decode::label_get(body)
                .map_or(EventKind::LabelExists { command }, |label| {
                    EventKind::LabelFetched { command, label }
                })),
            GmailRequest::GetLabel { .. } => {
                return Outcome::Failed(transient("unexpected labels.get status".into()), None);
            }
            GmailRequest::CreateLabel(_) | GmailRequest::PatchLabel { .. } => {
                mailtide_gmail::labels::label(body)
                    .map(|label| EventKind::LabelSaved { command, label })
            }
            GmailRequest::DeleteLabel { .. } => Ok(EventKind::LabelDeleted { command }),
            GmailRequest::MessagesSend { .. } => return decode_send(command, body),
            GmailRequest::DeleteMessage { .. } | GmailRequest::BatchDeleteMessages { .. } => {
                Ok(EventKind::MessagesDeleted {
                    command,
                    ids: mailtide::purge::request_ids(gmail_request),
                })
            }
            GmailRequest::ListDrafts { .. }
            | GmailRequest::GetDraft { .. }
            | GmailRequest::CreateDraft { .. }
            | GmailRequest::UpdateDraft { .. }
            | GmailRequest::DeleteDraft { .. }
            | GmailRequest::SendDraft { .. } => match decode_draft(command, gmail_request, body) {
                Ok(decoded) => decoded,
                Err(failure) => return Outcome::Failed(failure, None),
            },
        };
        match decoded {
            Ok(event) => Outcome::Event(event),
            Err(_) if matches!(gmail_request, GmailRequest::AuditMessages { .. }) => {
                Outcome::Event(EventKind::AuditPageMalformed { command })
            }
            // An unusable catalogue can heal on the next listing.
            Err(error) if matches!(gmail_request, GmailRequest::ListLabels) => Outcome::Failed(
                transient(format!("unusable label listing: {error:?}")),
                None,
            ),
            // A success whose answer does not decode may still have changed
            // the mailbox: never report it as refused.
            Err(error) if changes_mailbox(gmail_request) => {
                Outcome::Unanswered(format!("undecodable answer to a write: {error:?}"))
            }
            // A malformed body won't heal by waiting: refuse it for good
            // (a job blocks; a sync request blocks the account for an
            // operator) instead of re-fetching forever.
            Err(error) => Outcome::Failed(
                Failure::Blocking(BlockingFailure {
                    class: Blocking::Permanent,
                    detail: format!("undecodable response: {error:?}"),
                }),
                None,
            ),
        }
    }

    /// Decode a raw message response off the async executor, verify its id,
    /// and store it.
    async fn decode_import(
        &self,
        account: &AccountId,
        command: CommandId,
        id: &MessageId,
        body: Vec<u8>,
        metrics: &mut CommandMetrics,
    ) -> Outcome {
        let decoded = tokio::task::spawn_blocking(move || decode::message_raw(&body))
            .await
            .map_err(|_| {
                decode::DecodeError::InvalidJson("raw message decode task panicked".into())
            });
        let error = match decoded {
            Ok(Ok(raw)) if raw.observation.id == *id => {
                return self.import(account, command, raw, metrics).await;
            }
            Ok(Ok(raw)) => return Outcome::Failed(mismatch(id, &raw.observation.id), None),
            Ok(Err(error)) | Err(error) => error,
        };
        Outcome::Failed(
            Failure::Blocking(BlockingFailure {
                class: Blocking::Permanent,
                detail: format!("undecodable response: {error:?}"),
            }),
            None,
        )
    }

    /// Store the raw content durably, then report it (review C2).
    async fn import(
        &self,
        account: &AccountId,
        command: CommandId,
        raw: decode::RawMessage,
        metrics: &mut CommandMetrics,
    ) -> Outcome {
        let key = blob_key(account, &raw.observation.id);
        let bytes = Bytes::from(raw.rfc822);
        if let Err(error) = self.blobs.put_bytes(&key, bytes.clone()).await {
            return Outcome::StoreFailed(error);
        }
        metrics.imported += 1;
        let headers = headers::facts(&bytes, raw.snippet.as_deref());
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let facts = self.extract_facts(bytes).await;
        Outcome::Event(EventKind::MessageImported {
            command,
            message: Box::new(ImportedMessage {
                headers,
                blob: key,
                size,
                internal_date: raw.internal_date,
                observation: raw.observation,
                facts,
            }),
        })
    }

    /// The facts of the bytes just stored, parsed off the async workers. An
    /// import never fails because of a message's shape: if the extractor
    /// gives up, the message is imported without facts.
    async fn extract_facts(&self, stored: Bytes) -> Option<Box<MessageFacts>> {
        let extract = self.extract;
        let extracted = tokio::task::spawn_blocking(move || extract(&stored)).await;
        if extracted.is_err() {
            tracing::warn!("facts extraction failed; the message is imported without them");
        }
        extracted.ok().map(Box::new)
    }
}

fn decode_send(command: CommandId, body: &[u8]) -> Outcome {
    match mailtide_gmail::send::receipt(body) {
        Ok((message_id, thread_id)) => Outcome::Event(EventKind::MessageSent {
            command,
            message_id,
            thread_id,
        }),
        Err(_) => Outcome::Unanswered("messages.send answered without a usable receipt".into()),
    }
}

/// A draft request's answer, decoded; `Err` for an answer naming another
/// draft than the one asked for (retried, never taken).
fn decode_draft(
    command: CommandId,
    request: &GmailRequest,
    body: &[u8],
) -> Result<Result<EventKind, decode::DecodeError>, Failure> {
    Ok(match request {
        GmailRequest::ListDrafts { .. } => mailtide_gmail::drafts::list_page(body)
            .map(|page| EventKind::DraftsListed { command, page }),
        GmailRequest::GetDraft { id, .. } => match mailtide_gmail::drafts::fetched(body) {
            // Asked for one draft, answered with another: never take it.
            Ok(Some(draft)) if draft.draft.id != *id => {
                return Err(transient(format!(
                    "response for draft {} answered request for {}",
                    draft.draft.id.0, id.0
                )));
            }
            Ok(Some(draft)) => Ok(EventKind::DraftFetched { command, draft }),
            // Not a draft (drafts-id-namespace): as Gmail's own 404.
            Ok(None) => Ok(EventKind::DraftNotFound {
                command,
                id: id.clone(),
            }),
            Err(error) => Err(error),
        },
        GmailRequest::CreateDraft { .. } | GmailRequest::UpdateDraft { .. } => {
            mailtide_gmail::drafts::written(body)
                .map(|draft| EventKind::DraftSaved { command, draft })
        }
        GmailRequest::DeleteDraft { .. } => Ok(EventKind::DraftDeleted { command }),
        GmailRequest::SendDraft { .. } => {
            mailtide_gmail::drafts::sent(body).map(|(message, thread_id)| EventKind::DraftSent {
                command,
                message,
                thread_id,
            })
        }
        GmailRequest::GetProfile
        | GmailRequest::ListHistory { .. }
        | GmailRequest::ListMessages { .. }
        | GmailRequest::AuditMessages { .. }
        | GmailRequest::GetMessage { .. }
        | GmailRequest::ImportMessage { .. }
        | GmailRequest::ListLabels
        | GmailRequest::Watch
        | GmailRequest::Modify(_)
        | GmailRequest::Search(_)
        | GmailRequest::GetLabel { .. }
        | GmailRequest::CreateLabel(_)
        | GmailRequest::PatchLabel { .. }
        | GmailRequest::DeleteLabel { .. }
        | GmailRequest::DeleteMessage { .. }
        | GmailRequest::MessagesSend { .. }
        | GmailRequest::BatchDeleteMessages { .. } => Err(decode::DecodeError::InvalidJson(
            "not a draft request".into(),
        )),
    })
}

/// Gives a quota lease back if the request holding it is abandoned.
struct LeaseGuard<'a, Q: QuotaGate> {
    gate: &'a Q,
    lease: Option<mailtide::quota::Lease>,
}

impl<Q: QuotaGate> LeaseGuard<'_, Q> {
    async fn release(
        &mut self,
        bytes: u64,
        now: Timestamp,
        budget: Option<Instant>,
    ) -> Option<RunError> {
        let lease = self.lease?;
        let released = before_budget(budget, self.gate.release(lease, bytes, now)).await?;
        self.lease = None;
        released.err().map(|error| RunError::Quota(error.0))
    }
}

impl<Q: QuotaGate> Drop for LeaseGuard<'_, Q> {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            self.gate.abandon(lease);
        }
    }
}

/// What Gmail's refusal of `request` means: an event for the answers that
/// are facts (an expired cursor, a missing message, a taken label name),
/// otherwise the classified failure.
fn refused(
    response: &mailtide_gmail::http::HttpResponse,
    request: &GmailRequest,
    command: CommandId,
) -> Outcome {
    if matches!(request, GmailRequest::MessagesSend { .. }) {
        return match errors::classify_send_detailed(response) {
            Some(classified) => Outcome::Failed(classified.failure.clone(), Some(classified)),
            None => Outcome::Unanswered(format!("messages.send returned HTTP {}", response.status)),
        };
    }
    let classified = errors::classify_detailed(response);
    match (&classified.failure, request) {
        (Failure::NotFound, GmailRequest::ListHistory { .. }) => {
            Outcome::Event(EventKind::HistoryExpired { command })
        }
        (
            Failure::NotFound,
            GmailRequest::GetMessage { id } | GmailRequest::ImportMessage { id },
        ) => Outcome::Event(EventKind::MessageNotFound {
            command,
            message_id: id.clone(),
        }),
        (
            Failure::NotFound,
            GmailRequest::GetDraft { id, .. }
            | GmailRequest::UpdateDraft { id, .. }
            | GmailRequest::DeleteDraft { id }
            | GmailRequest::SendDraft { id },
        ) => Outcome::Event(EventKind::DraftNotFound {
            command,
            id: id.clone(),
        }),
        // `Label name exists or conflicts`: the caller's to resolve, with
        // the label that holds the name.
        (Failure::Blocking(_), GmailRequest::CreateLabel(_) | GmailRequest::PatchLabel { .. })
            if response.status == 409 =>
        {
            Outcome::Event(EventKind::LabelNameTaken { command })
        }
        _ => Outcome::Failed(classified.failure.clone(), Some(classified)),
    }
}

/// Gmail answered for a different message than requested: retry (never
/// store it under the requested id).
fn mismatch(requested: &MessageId, answered: &MessageId) -> Failure {
    transient(format!(
        "response for message {} answered request for {}",
        answered.0, requested.0
    ))
}

fn transient(detail: String) -> Failure {
    Failure::Retryable(RetryableFailure {
        class: Retryable::Transient,
        retry_after: None,
        detail,
    })
}

/// A blob write that failed after Gmail answered. A store that can't work
/// as configured fails the run: retrying each import can't fix it, and the
/// host must hear about it. Otherwise the request is retried after backoff
/// (a write can't miss an object or a range: those count as unavailable).
fn blob_failure(error: BlobError) -> Result<Failure, RunError> {
    match error {
        BlobError::Misconfigured(detail) => Err(RunError::Blobs(detail)),
        BlobError::Unavailable(detail) => Ok(transient(format!("blob write failed: {detail}"))),
        BlobError::NotFound | BlobError::OutOfRange { .. } => {
            Ok(transient("blob write failed: not found".to_owned()))
        }
    }
}

/// Count and log a failed request (its class only: Gmail's error text can
/// quote data).
fn request_failed(
    metrics: &mut CommandMetrics,
    request: &GmailRequest,
    failure: &'static str,
    duration_ms: u64,
) {
    metrics.failed_requests += 1;
    metrics.last_failure = Some(failure);
    tracing::warn!(
        request = request_kind(request),
        failure,
        duration_ms,
        "gmail request failed"
    );
}

fn record_attempt_outcome(
    metrics: &mut CommandMetrics,
    request: &GmailRequest,
    outcome: &Outcome,
    duration_ms: u64,
) {
    match outcome {
        Outcome::Event(EventKind::AuditPageMalformed { .. }) => {
            request_failed(metrics, request, "malformed_page", duration_ms);
        }
        Outcome::Event(_) => tracing::debug!(
            request = request_kind(request),
            cost = mailtide::quota::cost(request).0,
            duration_ms,
            "gmail request"
        ),
        Outcome::Failed(Failure::NotFound, _)
            if matches!(request, GmailRequest::GetLabel { .. }) => {}
        Outcome::Failed(failure, _) | Outcome::NotSent(failure) => {
            request_failed(metrics, request, failure_kind(failure), duration_ms);
        }
        // For retrying, an unanswered request is a transient failure.
        Outcome::Unanswered(_) => {
            request_failed(metrics, request, "transient", duration_ms);
        }
        // No error text: it can carry the object path.
        Outcome::StoreFailed(error) => {
            metrics.failed_requests += 1;
            metrics.last_failure = Some("blob_store");
            tracing::warn!(
                request = request_kind(request),
                error = if matches!(error, BlobError::Misconfigured(_)) {
                    "misconfigured"
                } else {
                    "unavailable"
                },
                "blob write failed"
            );
        }
        Outcome::DispatchExpired => {}
    }
}

async fn next_in_flight<F, T>(
    in_flight: &mut FuturesUnordered<F>,
    progress: Option<&(dyn Fn(&Progress) + Sync)>,
    reported: &mut Instant,
    report: &SyncReport,
    started: Instant,
) -> Option<T>
where
    F: Future<Output = T>,
{
    if let Some(progress_cb) = progress {
        loop {
            let next_tick = crate::checked_deadline(*reported, PROGRESS_EVERY);
            tokio::select! {
                biased;
                item = in_flight.next() => return item,
                () = tokio::time::sleep_until(next_tick.into()) => {
                    *reported = Instant::now();
                    progress_cb(&Progress {
                        commits: report.commits,
                        imported: report.imported,
                        gmail_requests: report.gmail_requests,
                        elapsed: started.elapsed(),
                    });
                }
            }
        }
    }
    in_flight.next().await
}

fn fire_due_timers(
    timers: &mut BTreeMap<TimerKind, Timestamp>,
    engine: &mut Engine,
    queue: &mut VecDeque<Command>,
    now: Timestamp,
) -> bool {
    let due: Vec<TimerKind> = timers
        .iter()
        .filter(|(_, at)| **at <= now)
        .map(|(timer, _)| *timer)
        .collect();
    if due.is_empty() {
        return false;
    }
    for timer in due {
        timers.remove(&timer);
        queue.extend(engine.handle(Event {
            now,
            kind: EventKind::TimerFired { timer },
        }));
    }
    true
}

fn maybe_report_progress(
    progress: Option<&(dyn Fn(&Progress) + Sync)>,
    reported: &mut Instant,
    report: &SyncReport,
    started: Instant,
) {
    if let Some(progress) = progress
        && reported.elapsed() >= PROGRESS_EVERY
    {
        *reported = Instant::now();
        progress(&Progress {
            commits: report.commits,
            imported: report.imported,
            gmail_requests: report.gmail_requests,
            elapsed: started.elapsed(),
        });
    }
}

/// Whether `request` changes the mailbox. Read-only mode refuses these
/// before any credential or quota is spent. Every request kind says which
/// it is: a new kind must choose.
fn changes_mailbox(request: &GmailRequest) -> bool {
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

fn feed_event(engine: &mut Engine, queue: &mut VecDeque<Command>, now: Timestamp, kind: EventKind) {
    enqueue_followups(queue, engine.handle(Event { now, kind }));
}

fn enqueue_followups(queue: &mut VecDeque<Command>, commands: Vec<Command>) {
    for command in commands {
        if matches!(&command.kind, CommandKind::Commit(commit)
            if commit.account_ops.iter().any(|op| matches!(op, AccountOp::SetCooldown(_))))
        {
            queue.push_front(command);
        } else {
            queue.push_back(command);
        }
    }
}

fn idle_stop(engine: &Engine, timer: Option<Timestamp>, now: Timestamp) -> StopReason {
    if let Some(cooldown) = engine
        .status()
        .cooldown
        .filter(|cooldown| cooldown.until > now)
    {
        StopReason::CoolingDown {
            until: cooldown.until,
        }
    } else {
        StopReason::Idle {
            next: timer.into_iter().chain(engine.audit_next_run()).min(),
        }
    }
}

fn stopped(engine: &Engine) -> Option<StopReason> {
    engine.stopped().map(|stopped| match stopped {
        Stopped::Superseded(_) => StopReason::Superseded,
        Stopped::Blocked(reason) => StopReason::Blocked(reason.clone()),
    })
}

/// Sleep `wait`, reporting progress every second (heartbeats continue).
async fn pause(
    wait: Duration,
    progress: Option<&(dyn Fn(&Progress) + Sync)>,
    report: &SyncReport,
    started: Instant,
) {
    let until = crate::deadline_from_now(wait);
    while Instant::now() < until {
        let step = PROGRESS_EVERY.min(until.saturating_duration_since(Instant::now()));
        tokio::time::sleep(step).await;
        if let Some(progress) = progress {
            progress(&Progress {
                commits: report.commits,
                imported: report.imported,
                gmail_requests: report.gmail_requests,
                elapsed: started.elapsed(),
            });
        }
    }
}

fn finish(mut report: SyncReport, engine: &Engine, stop: StopReason) -> RunOutcome {
    let status = engine.status();
    report.failed_requests += status.label_listing_failures;
    if status.label_listing_failures > 0 && report.last_failure.is_none() {
        report.last_failure = Some("transient");
    }
    report.cursor_after = status.cursor;
    report.status = Some(status);
    RunOutcome { report, stop }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{AccessToken, StaticTokens};
    use crate::blobs::ObjectBlobs;
    use crate::quota_gate::LocalGate;
    use mailtide::ids::LabelId;
    use mailtide::outbox::ModifyGroup;
    use mailtide::quota::Budget;
    use mailtide_gmail::http::{HttpRequest, HttpResponse};
    use mailtide_store::memory::MemoryStore;

    /// A transport no test here may reach.
    struct Unreachable;

    impl GmailTransport for Unreachable {
        async fn send(
            &self,
            request: HttpRequest,
            _token: &AccessToken,
        ) -> Result<HttpResponse, TransportError> {
            panic!("{} {} was sent", request.method.as_str(), request.path)
        }
    }

    fn account() -> AccountId {
        AccountId("alice@example.com".into())
    }

    fn runner(
        access: Access,
    ) -> Runner<MemoryStore, ObjectBlobs, Unreachable, LocalGate, StaticTokens> {
        Runner::new(
            MemoryStore::tracking(&[account()]),
            ObjectBlobs::memory(),
            Unreachable,
            LocalGate::new(Budget::GMAIL_DEFAULT),
            StaticTokens::default(),
            RunnerConfig {
                access,
                engine: EngineConfig::default(),
                watch: WatchMode::Disabled,
                log_accounts: LogAccounts::default(),
                writes: crate::runner::WriteSettings::default(),
            },
        )
    }

    fn writes() -> Vec<GmailRequest> {
        let m = MessageId("m1".into());
        vec![
            GmailRequest::Modify(ModifyGroup {
                messages: vec![m.clone()],
                add: Vec::new(),
                remove: vec![LabelId("INBOX".into())],
                versions: Vec::new(),
            }),
            GmailRequest::DeleteMessage { id: m.clone() },
            GmailRequest::BatchDeleteMessages { ids: vec![m] },
        ]
    }

    #[tokio::test]
    async fn read_only_mode_refuses_a_direct_write_before_any_token_or_quota() {
        let runner = runner(Access::ReadOnly);
        for request in writes() {
            let answer = runner
                .direct_call(&account(), request, Priority::Foreground, Instant::now())
                .await;
            assert_eq!(answer, Err(CallError::ReadOnly));
        }
    }

    struct FailingDeleteBlobs {
        mode: BlobError,
        delete_calls: std::sync::atomic::AtomicU32,
    }

    impl BlobStore for FailingDeleteBlobs {
        async fn put(
            &self,
            _key: &mailtide::ids::BlobRef,
            _bytes: Vec<u8>,
        ) -> Result<(), BlobError> {
            Ok(())
        }
        async fn get(&self, _key: &mailtide::ids::BlobRef) -> Result<Vec<u8>, BlobError> {
            Err(BlobError::NotFound)
        }
        async fn delete(&self, _key: &mailtide::ids::BlobRef) -> Result<(), BlobError> {
            self.delete_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(self.mode.clone())
        }
        async fn delete_account(&self, _account: &AccountId) -> Result<u64, BlobError> {
            Ok(0)
        }
    }

    struct EmptyHistory;

    impl GmailTransport for EmptyHistory {
        async fn send(
            &self,
            request: HttpRequest,
            _token: &AccessToken,
        ) -> Result<HttpResponse, TransportError> {
            let body = if request.path.ends_with("/history") {
                r#"{"historyId":"10"}"#
            } else if request.path.ends_with("/labels") {
                r#"{"labels":[{"id":"INBOX","name":"INBOX","type":"system"},{"id":"SENT","name":"SENT","type":"system"},{"id":"TRASH","name":"TRASH","type":"system"},{"id":"SPAM","name":"SPAM","type":"system"},{"id":"DRAFT","name":"DRAFT","type":"system"}]}"#
            } else if request.path.ends_with("/drafts") {
                r#"{"drafts":[]}"#
            } else {
                r#"{"historyId":"10"}"#
            };
            Ok(HttpResponse {
                status: 200,
                headers: Vec::new(),
                body: body.as_bytes().to_vec(),
            })
        }
    }

    async fn store_with_blob_cleanups() -> MemoryStore {
        use mailtide::commit::{Commit, CursorMove, DeletionEvidence, JobPlan, MessageOp};
        use mailtide::ids::CommitId;
        use mailtide_store::Store as _;

        let at = Timestamp(1_000);
        let plan = JobPlan {
            priority: Priority::Live,
            import_due_at: at,
            draft_import_due_at: at,
            verify_due_at: at,
            cleanup_due_at: at,
            deliver_due_at: at,
            confirm_due_at: at,
            draft_refresh_due_at: at,
        };
        let store = MemoryStore::tracking(&[account()]);
        let snap = store
            .claim(&account(), ENGINE_VERSION)
            .await
            .expect("claim");
        let ids = ["m1", "m2", "m3", "m4", "m5", "m6"];
        let seed = Commit {
            id: CommitId {
                epoch: snap.epoch,
                seq: 1,
            },
            account: account(),
            epoch: snap.epoch,
            account_generation: snap.account_generation,
            engine_version: ENGINE_VERSION,
            cursor: Some(CursorMove {
                expected: None,
                to: HistoryId(10),
            }),
            claim: None,
            sync: Some(mailtide::state::SyncState::Live),
            messages: ids
                .iter()
                .map(|id| MessageOp::MarkImported {
                    observation: mailtide::gmail::MessageObservation {
                        id: MessageId((*id).into()),
                        thread_id: ThreadId(format!("t-{id}")),
                        labels: mailtide::labels::set(["INBOX"]),
                        checkpoint: HistoryId(10),
                    },
                    blob: blob_key(&account(), &MessageId((*id).into())),
                    size: 10,
                    internal_date: at,
                    headers: Box::default(),
                    facts: None,
                })
                .collect(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: plan,
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        };
        store.apply(&seed).await.expect("seed");
        let del = Commit {
            id: CommitId {
                epoch: snap.epoch,
                seq: 2,
            },
            account: account(),
            epoch: snap.epoch,
            account_generation: snap.account_generation,
            engine_version: ENGINE_VERSION,
            cursor: None,
            claim: None,
            sync: None,
            messages: ids
                .iter()
                .map(|id| MessageOp::Tombstone {
                    id: MessageId((*id).into()),
                    evidence: DeletionEvidence::History { at: HistoryId(11) },
                })
                .collect(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: plan,
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        };
        store.apply(&del).await.expect("tombstone");
        store
    }

    struct SeqTransport {
        statuses: std::sync::Mutex<VecDeque<u16>>,
        paths: std::sync::Mutex<Vec<String>>,
    }

    impl GmailTransport for SeqTransport {
        async fn send(
            &self,
            request: HttpRequest,
            _token: &AccessToken,
        ) -> Result<HttpResponse, TransportError> {
            self.paths.lock().expect("lock").push(request.path);
            let status = self
                .statuses
                .lock()
                .expect("lock")
                .pop_front()
                .expect("status");
            Ok(HttpResponse {
                status,
                headers: Vec::new(),
                body: if status == 200 {
                    b"{}".to_vec()
                } else {
                    br#"{"error":{"code":404,"message":"Not found","errors":[{"reason":"notFound"}]}}"#.to_vec()
                },
            })
        }
    }

    fn static_tokens() -> StaticTokens {
        StaticTokens(BTreeMap::from([(
            account(),
            AccessToken {
                secret: "tok".into(),
                expires_at: Timestamp(i64::MAX),
            },
        )]))
    }

    fn seq_runner(
        statuses: &[u16],
    ) -> Runner<MemoryStore, ObjectBlobs, SeqTransport, LocalGate, StaticTokens> {
        Runner::new(
            MemoryStore::tracking(&[account()]),
            ObjectBlobs::memory(),
            SeqTransport {
                statuses: std::sync::Mutex::new(statuses.iter().copied().collect()),
                paths: std::sync::Mutex::new(Vec::new()),
            },
            LocalGate::new(Budget::GMAIL_DEFAULT),
            static_tokens(),
            RunnerConfig {
                access: Access::ReadWrite,
                engine: EngineConfig::default(),
                watch: WatchMode::Disabled,
                log_accounts: LogAccounts::default(),
                writes: WriteSettings::default(),
            },
        )
    }

    #[tokio::test]
    async fn delete_blob_transient_failure_frees_slot_and_misconfigured_fails_run() {
        use std::sync::atomic::{AtomicU32, Ordering};

        let config = RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        };

        // 1. Transient failure: frees slots so all 6 (> JOB_CONCURRENCY=4) cleanup jobs run.
        let transient_runner = Runner::new(
            store_with_blob_cleanups().await,
            FailingDeleteBlobs {
                mode: BlobError::Unavailable("s3 timeout".into()),
                delete_calls: AtomicU32::new(0),
            },
            EmptyHistory,
            LocalGate::new(Budget::GMAIL_DEFAULT),
            static_tokens(),
            config.clone(),
        )
        .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
        let outcome = transient_runner
            .run(&account(), Duration::from_secs(5))
            .await
            .expect("transient delete failure does not abort run");
        assert!(matches!(outcome.stop, StopReason::Idle { next: Some(_) }));
        assert_eq!(
            transient_runner.blobs().delete_calls.load(Ordering::SeqCst),
            6,
            "all 6 cleanup jobs ran (> JOB_CONCURRENCY=4), proving no leaked slots"
        );

        // 2. Misconfigured blob store: fails the run immediately with RunError::Blobs.
        let misconfigured_runner = Runner::new(
            store_with_blob_cleanups().await,
            FailingDeleteBlobs {
                mode: BlobError::Misconfigured("bad bucket".into()),
                delete_calls: AtomicU32::new(0),
            },
            EmptyHistory,
            LocalGate::new(Budget::GMAIL_DEFAULT),
            static_tokens(),
            config,
        )
        .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
        let err = misconfigured_runner
            .run(&account(), Duration::from_secs(5))
            .await
            .expect_err("misconfigured blob store aborts run");
        assert_eq!(err, RunError::Blobs("bad bucket".into()));
    }

    #[tokio::test]
    async fn multi_request_modify_group_handles_partial_and_total_404_safely() {
        let group = ModifyGroup {
            messages: vec![MessageId("m1".into()), MessageId("m2".into())],
            add: Vec::new(),
            remove: vec![LabelId("INBOX".into())],
            versions: Vec::new(),
        };

        // Partial 404 (m1=200, m2=404): must NOT return NotFound (would tombstone m1).
        let r1 = seq_runner(&[200, 404]);
        let res1 = r1
            .direct_call(
                &account(),
                GmailRequest::Modify(group.clone()),
                Priority::Foreground,
                crate::deadline_from_now(Duration::from_secs(5)),
            )
            .await;
        assert!(matches!(res1, Err(CallError::Refused(_))), "{res1:?}");
        assert_eq!(r1.transport().paths.lock().expect("lock").len(), 2);

        // Partial 404 first (m1=404, m2=200): m2 still gets modified (partial progress preserved).
        let r2 = seq_runner(&[404, 200]);
        let res2 = r2
            .direct_call(
                &account(),
                GmailRequest::Modify(group.clone()),
                Priority::Foreground,
                crate::deadline_from_now(Duration::from_secs(5)),
            )
            .await;
        assert!(matches!(res2, Err(CallError::Refused(_))), "{res2:?}");
        assert_eq!(r2.transport().paths.lock().expect("lock").len(), 2);

        // All 404 (m1=404, m2=404): returns CallError::NotFound.
        let r3 = seq_runner(&[404, 404]);
        let res3 = r3
            .direct_call(
                &account(),
                GmailRequest::Modify(group),
                Priority::Foreground,
                crate::deadline_from_now(Duration::from_secs(5)),
            )
            .await;
        assert_eq!(res3, Err(CallError::NotFound));
    }

    #[test]
    fn checked_deadline_and_timestamp_helpers_never_overflow() {
        let now = Instant::now();
        let far = crate::checked_deadline(now, Duration::MAX);
        assert!(far > now);
        assert!(!crate::fits_before_deadline(now, Duration::MAX, far));
        assert!(crate::fits_before_deadline(
            now,
            Duration::from_secs(1),
            far
        ));
        assert_eq!(
            crate::duration_until(Timestamp(i64::MAX), Timestamp(i64::MIN)),
            Duration::from_millis(u64::try_from(i64::MAX).expect("i64::MAX fits in u64"))
        );
        assert_eq!(
            crate::duration_until(Timestamp(10), Timestamp(20)),
            Duration::ZERO
        );
    }
}

#[cfg(test)]
#[path = "write_call_tests.rs"]
mod write_call_tests;
