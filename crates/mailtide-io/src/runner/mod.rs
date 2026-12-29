//! The loop: build an engine from the store, feed it events, perform its
//! commands, until the account is caught up or the budget runs out. Hosts call
//! it from their scheduler (a cron job, a queue worker, a durable workflow). Each run
//! claims the account (a new epoch), so overlapping runs fence each other.

mod direct;
mod gmail;
#[cfg(test)]
mod tests;
mod types;
#[cfg(test)]
#[path = "../write_call_tests.rs"]
mod write_call_tests;

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::time::{Duration, Instant};

use futures_util::stream::{FuturesUnordered, StreamExt as _};
use tracing::Instrument as _;

use mailtide::command::{Command, CommandKind, GmailCall, GmailRequest};
use mailtide::commit::{AccountOp, CommitOutcome, Rejection};
use mailtide::engine::Stopped;
use mailtide::event::{Event, EventKind};
use mailtide::gmail::{Label, MessageFacts};
use mailtide::ids::{
    AccountId, CommandId, ENGINE_VERSION, HistoryId, MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{ClaimOutcome, PRIORITISE_MAX_IDS, Prioritised};
use mailtide::outbox::ActionRequest;
use mailtide::purge::PurgePolicy;
use mailtide::quota::Priority;
use mailtide::revision::{AckOutcome, ConsumerList, ConsumerName, FeedPosition, Retention};
use mailtide::schedule::TimerKind;
use mailtide::status::{AccountHead, AccountStatus, ResumeOutcome, TrackOutcome};
use mailtide::thread::ThreadView;
use mailtide::{Engine, EngineConfig};
use mailtide_store::{Store, StoreError};

use crate::auth::TokenSource;
use crate::blobs::{BlobError, BlobStore, blob_key};
use crate::quota_gate::QuotaGate;
use crate::transport::GmailTransport;

use self::gmail::{LabelListingContext, blob_failure};
use self::types::CommandMetrics;

pub(crate) use self::direct::DirectCallResponse;
pub use self::direct::QuotaDeferred;
pub use self::types::{
    Access, CallError, Checked, Forgotten, LogAccounts, Notified, Progress, RunError, RunOutcome,
    RunnerConfig, StopReason, SyncReport, WatchMode, WriteSettings,
};

/// Progress reports go out at most this often.
const PROGRESS_EVERY: Duration = Duration::from_secs(1);

/// Everything the runner needs.
#[derive(Debug)]
pub struct Runner<S, B, T, Q, A> {
    pub(super) store: S,
    pub(super) blobs: B,
    pub(super) transport: T,
    pub(super) quota: Q,
    pub(super) tokens: A,
    pub(crate) config: RunnerConfig,
    pub(crate) clock: crate::Clock,
    pub(super) extract: fn(&[u8]) -> MessageFacts,
    pub(super) purge: PurgePolicy,
}

/// Commands that can execute concurrently in the engine loop.
///
/// None of these touch `self.store`; any pre-flight store data (like
/// [`LabelListingContext`]) is fetched synchronously before spawning.
enum AsyncCommand {
    Gmail {
        call: GmailCall,
        label_context: LabelListingContext,
    },
    DeleteBlob {
        account: AccountId,
        message: MessageId,
    },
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

    /// Lightweight per-account head state, read without claiming it or counting rows.
    pub async fn head(&self, account: &AccountId) -> Result<Option<AccountHead>, RunError> {
        self.store
            .account_head(account)
            .await
            .map_err(RunError::Store)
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
            let head = self.head(account).await?;
            if head.is_none_or(|h| h.generation != through.generation) {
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
        let head = self
            .store
            .account_head(account)
            .await
            .map_err(RunError::Store)?;
        match head {
            None => Ok(Notified::UnknownAccount),
            Some(head) if head.cursor.is_some_and(|cursor| cursor >= history_id) => {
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
        let started = crate::monotonic_now();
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
                    duration_ms = u64::try_from(
                        crate::monotonic_now()
                            .saturating_duration_since(started)
                            .as_millis()
                    )
                    .unwrap_or(u64::MAX),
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
            .filter(|wait| crate::fits_before_deadline(crate::monotonic_now(), *wait, deadline))
    }

    async fn run_inner(
        &self,
        account: &AccountId,
        budget: Duration,
        progress: Option<&(dyn Fn(&Progress) + Sync)>,
    ) -> Result<RunOutcome, RunError> {
        let mut tracker = ProgressTracker::new(progress);
        let deadline = crate::checked_deadline(tracker.started, budget);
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
                if crate::monotonic_now() >= deadline && !is_durable_command(&command.kind) {
                    continue;
                }
                tracker.maybe_report(&report);
                let id = command.id;
                match command.kind {
                    CommandKind::Schedule { timer, at } => {
                        timers.insert(timer, at);
                    }
                    CommandKind::ReportStatus(status) => report.status = Some(status),
                    CommandKind::Gmail(call) => {
                        // Pre-fetch any store state synchronously before pushing into
                        // `in_flight` so concurrent futures never hold DB connections.
                        let label_context = self.label_listing_context(&call).await?;
                        let cmd = AsyncCommand::Gmail {
                            call,
                            label_context,
                        };
                        in_flight.push(self.execute_async(id, cmd, deadline));
                    }
                    CommandKind::DeleteBlob { account, message } => {
                        let cmd = AsyncCommand::DeleteBlob { account, message };
                        in_flight.push(self.execute_async(id, cmd, deadline));
                    }
                    kind => {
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
                match next_in_flight(&mut in_flight, deadline, &mut tracker, &report).await {
                    InFlight::Ready(Some(result)) => {
                        let (event, metrics) = result?;
                        report.merge(metrics);
                        if let Some(event) = event {
                            feed_event(&mut engine, &mut queue, self.clock.now(), event);
                        }
                    }
                    InFlight::Ready(None) => {}
                    InFlight::BudgetExpired => {
                        drop(in_flight);
                        debug_assert!(queue.is_empty());
                        return Ok(finish(report, &engine, StopReason::BudgetExhausted));
                    }
                }
                continue;
            }
            if crate::monotonic_now() >= deadline {
                return Ok(finish(report, &engine, StopReason::BudgetExhausted));
            }
            let clock = self.clock.now();
            if !fire_due_timers(&mut timers, &mut engine, &mut queue, clock) {
                if let Some(wait) = self.due_soon(&timers, clock, deadline) {
                    tracker.pause(wait, &report).await;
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
                    .execute_sync(command.id, command.kind, report, crate::monotonic_now())
                    .await?
            {
                refused = Some(reason);
            }
        }
        Ok(refused)
    }

    /// Execute one concurrently-runnable command (`Gmail` or `DeleteBlob`).
    /// Never accesses `self.store`.
    async fn execute_async(
        &self,
        id: CommandId,
        kind: AsyncCommand,
        deadline: Instant,
    ) -> Result<(Option<EventKind>, CommandMetrics), RunError> {
        let mut metrics = CommandMetrics::default();
        match kind {
            AsyncCommand::Gmail {
                call,
                label_context,
            } => {
                let event = self
                    .gmail(id, call, label_context, &mut metrics, deadline)
                    .await?;
                Ok((event, metrics))
            }
            AsyncCommand::DeleteBlob { account, message } => {
                let delete_deadline = crate::deadline_from_now(self.config.writes.request_timeout);
                let deleted = match tokio::time::timeout_at(
                    delete_deadline.into(),
                    self.blobs.delete(&blob_key(&account, &message)),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err(BlobError::Unavailable("blob delete timed out".into())),
                };
                match deleted {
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
            Ok(CommitOutcome::Applied { skipped, .. }) => {
                report.commits += 1;
                Ok(Some(EventKind::CommitApplied {
                    commit: commit.id,
                    skipped,
                }))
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
}

struct ProgressTracker<'a> {
    callback: Option<&'a (dyn Fn(&Progress) + Sync)>,
    started: Instant,
    reported: Instant,
}

impl<'a> ProgressTracker<'a> {
    fn new(callback: Option<&'a (dyn Fn(&Progress) + Sync)>) -> Self {
        let started = crate::monotonic_now();
        Self {
            callback,
            started,
            reported: started,
        }
    }

    fn report(&mut self, report: &SyncReport) {
        let now = crate::monotonic_now();
        self.reported = now;
        if let Some(progress) = self.callback {
            progress(&Progress {
                commits: report.commits,
                imported: report.imported,
                gmail_requests: report.gmail_requests,
                elapsed: now.saturating_duration_since(self.started),
            });
        }
    }

    fn maybe_report(&mut self, report: &SyncReport) {
        if self.callback.is_some()
            && crate::monotonic_now().saturating_duration_since(self.reported) >= PROGRESS_EVERY
        {
            self.report(report);
        }
    }

    /// Sleep `wait`, reporting progress every second (heartbeats continue).
    async fn pause(&mut self, wait: Duration, report: &SyncReport) {
        let until = crate::deadline_from_now(wait);
        while crate::monotonic_now() < until {
            let step = PROGRESS_EVERY.min(until.saturating_duration_since(crate::monotonic_now()));
            tokio::time::sleep(step).await;
            self.report(report);
        }
    }
}

fn is_durable_command(kind: &CommandKind) -> bool {
    matches!(kind, CommandKind::Commit(_) | CommandKind::AdvanceAudit(_))
}

enum InFlight<T> {
    Ready(Option<T>),
    BudgetExpired,
}

async fn next_in_flight<F, T>(
    in_flight: &mut FuturesUnordered<F>,
    deadline: Instant,
    tracker: &mut ProgressTracker<'_>,
    report: &SyncReport,
) -> InFlight<T>
where
    F: Future<Output = T>,
{
    let budget_sleep = tokio::time::sleep_until(deadline.into());
    tokio::pin!(budget_sleep);
    if tracker.callback.is_some() {
        loop {
            let next_tick = crate::checked_deadline(tracker.reported, PROGRESS_EVERY);
            tokio::select! {
                biased;
                item = in_flight.next() => return InFlight::Ready(item),
                () = &mut budget_sleep => return InFlight::BudgetExpired,
                () = tokio::time::sleep_until(next_tick.into()) => tracker.report(report),
            }
        }
    }
    tokio::select! {
        biased;
        item = in_flight.next() => InFlight::Ready(item),
        () = &mut budget_sleep => InFlight::BudgetExpired,
    }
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
