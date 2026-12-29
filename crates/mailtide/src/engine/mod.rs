//! The per-account sync state machine (SPEC §3, §10).
//!
//! Zero counterpart: the `ZeroDriver` Durable Object in `routes/agent/index.ts`,
//! minus its I/O. One engine per account; the host serializes its events.
//!
//! The engine holds account-level state and what it is waiting for. Every
//! durable fact goes through a [`Commit`]; the engine adopts a commit's effect
//! (cursor, lifecycle) only once the store reports it applied. Results for
//! commands of another epoch, or for commands it isn't waiting on, are
//! ignored.

mod audit;
mod drafts;
mod errors;
mod history;
mod jobs;
mod labels;
mod reconcile;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use crate::audit::{AuditAbandonment, AuditReport};
use crate::command::{Command, CommandKind, GmailCall, GmailRequest};
use crate::commit::{AccountOp, Commit, JobPlan, Rejection};
use crate::drafts::ListedDraft;
use crate::event::{Event, EventKind};
use crate::gmail::Label;
use crate::ids::{
    CommandId, CommitId, ENGINE_VERSION, HistoryId, LabelId, MessageId, PageToken, Timestamp,
};
use crate::jobs::{AttemptId, ClaimedJob};
use crate::labels::LabelSet;
use crate::quota::{self, Priority};
use crate::reconcile::ReconcileStep;
use crate::retry::{Backoff, BlockingFailure, QuotaTarget};
use crate::schedule::{self, TimerKind};
use crate::state::{StoreSnapshot, SyncState, ValidSnapshot};
use crate::status::{ImportProgress, Status};

/// Tunables, set by the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// Poll interval while the account is active (SPEC §6.2).
    pub poll_active: Duration,
    /// Poll interval while the account is idle.
    pub poll_idle: Duration,
    /// How long without user activity counts as idle.
    pub idle_after: Duration,
    /// Whether this engine keeps a `users.watch` alive.
    pub watch: WatchPolicy,
    /// Renew the watch this long before it expires.
    pub watch_renew_margin: Duration,
    /// Delay before importing a draft's body, since drafts churn on save.
    pub draft_settle: Duration,
    /// After delivering an action, confirm it with a `get` this much later;
    /// until then it overlays (SPEC §7).
    pub confirm_timeout: Duration,
    /// List the label definitions again once they are this old (SPEC §6.6).
    pub label_refresh: Duration,
    /// How long after a draft change seen in history the drafts are listed
    /// (SPEC §7a); changes within it share one listing.
    pub draft_refresh_delay: Duration,
    /// List the drafts at least this often while live, the safety net
    /// under history and listing consistency.
    pub draft_refresh_every: Duration,
    /// How long a send whose answer was lost waits for its sent message
    /// before it ends as unconfirmed.
    pub draft_send_grace: Duration,
    /// Time between mailbox completeness audits (SPEC §6.3).
    pub audit_interval: Duration,
}

/// Whether the engine keeps a Gmail push watch alive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchPolicy {
    /// Call `users.watch` on start and renew it before it expires.
    Renew,
    /// Never call it: changes are found by polling (or the host's own
    /// pushes). No renewal timer exists.
    Off,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            poll_active: Duration::from_mins(1),
            poll_idle: Duration::from_mins(15),
            idle_after: Duration::from_hours(1),
            watch: WatchPolicy::Renew,
            watch_renew_margin: Duration::from_hours(1),
            draft_settle: Duration::from_mins(2),
            confirm_timeout: Duration::from_mins(1),
            label_refresh: Duration::from_mins(15),
            draft_refresh_delay: Duration::from_secs(10),
            draft_refresh_every: Duration::from_mins(15),
            draft_send_grace: Duration::from_hours(1),
            audit_interval: Duration::from_hours(24),
        }
    }
}

/// How many jobs run at once per account. Stays under Gmail's per-user
/// concurrency limit together with history and listing calls.
pub const JOB_CONCURRENCY: u32 = 4;

/// How long a tombstoned message's raw content is kept before cleanup.
pub const BLOB_GRACE: Duration = Duration::from_hours(24);

/// How long Gmail's bandwidth cap pauses an account.
pub const BANDWIDTH_COOLDOWN: Duration = Duration::from_hours(1);

/// What a command was for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Waiting {
    /// A history page of the current pass.
    History,
    /// `labels.list` for reconciliation.
    Labels,
    /// `labels.list` to refresh the definitions (SPEC §6.6).
    LabelRefresh,
    /// A point lookup to decide whether an omitted label was deleted.
    LabelProof(LabelId),
    /// An audit's Gmail page.
    AuditPage,
    /// The store applying an audit step.
    AuditStore,
    /// `getProfile` for the reconciliation baseline.
    Baseline,
    /// A `messages.list` page of the current reconciliation.
    Listing,
    /// `users.watch`.
    Watch,
    /// The job claim.
    Claim,
    /// A claimed job's work.
    Job(ClaimedJob),
}

/// What to adopt once a commit applies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum AfterCommit {
    /// A history page: adopt the cursor, then fetch the next page or finish.
    HistoryPage {
        cursor: Option<HistoryId>,
        next_page: Option<PageToken>,
    },
    /// A lifecycle change during reconciliation: continue it.
    Reconcile,
    /// Reconciliation finished: adopt the cursor and follow history.
    ReconcileDone(HistoryId),
    /// A job finished or was rescheduled: run more.
    Job,
    /// A draft listing commit: adopt the refresh time and schedule the next
    /// periodic listing once confirmed, then claim more jobs.
    DraftsListed(Timestamp),
    /// Bookkeeping (watch, cooldown, blocking): nothing to continue.
    Bookkeeping,
    /// A label listing: adopt its labels and refresh time if applied, then
    /// release the deliveries waiting for it (or re-list if fenced out).
    Listing {
        listed: LabelSet,
        listed_at: Timestamp,
        reconcile_labels: Option<Vec<LabelId>>,
        unproved: LabelSet,
    },
    /// A user action was admitted: deliver it.
    Action,
}

/// An in-progress history pass.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HistoryPass {
    /// The cursor the pass started from (Gmail pages share it).
    start: HistoryId,
    /// When the pass's first `history.list` request was sent (causal lower
    /// bound on what Gmail had committed when answering).
    started_at: Timestamp,
    /// The last page token, to detect empty-page loops.
    last_token: Option<PageToken>,
}

/// When to list the label definitions again (SPEC §6.6). Kept in memory but
/// seeded from the persisted `labels_refreshed_at` on start, so whether a
/// refresh is due never depends on how long this engine has run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct LabelRefresh {
    /// When the next refresh is due; `None` while one is in flight.
    due: Option<Timestamp>,
    /// No refresh before this (backoff after a failure); cleared by a listing.
    not_before: Option<Timestamp>,
    /// Refreshes that failed in a row.
    failures: u32,
    /// When the latest request was sent, to throttle rechecks after a refusal.
    last_sent: Option<Timestamp>,
    /// In-flight proof work for one held listing.
    proof: Option<LabelProof>,
    /// Ids the definitions lack, seen since the last listing was sent.
    unknown: LabelSet,
    /// Unknown ids the listing in flight was sent for.
    asking: LabelSet,
    /// Unknown ids a listing sent after they were seen did not return. They
    /// ask for no further refresh (the periodic one still runs), so an id
    /// Gmail never lists can't make the engine list labels over and over.
    unlisted: LabelSet,
}

#[derive(Debug, Default)]
struct Audit {
    due: bool,
    attempted: bool,
    next_run: Option<Timestamp>,
    report: AuditReport,
}

/// A core-complete listing and its bounded, serial point lookups.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LabelProof {
    labels: Vec<Label>,
    generation: u64,
    reconciling: bool,
    retained: LabelSet,
    remaining: VecDeque<LabelId>,
    removed: LabelSet,
    unproved: LabelSet,
    not_before: Option<Timestamp>,
}

/// Most point lookups one listing can request.
pub const LABEL_PROOF_LIMIT: usize = 50;

/// Why the engine stopped accepting events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stopped {
    /// Another engine instance or version took over the account, or the
    /// store's cursor moved under this engine.
    Superseded(Rejection),
    /// A permanent failure blocked the account.
    Blocked(BlockingFailure),
}

/// The sync state machine for one Gmail account.
#[derive(Debug)]
pub struct Engine {
    state: StoreSnapshot,
    config: EngineConfig,
    backoff: Backoff,
    next_command: u64,
    next_commit: u64,
    next_attempt: u64,
    waiting: BTreeMap<CommandId, Waiting>,
    after: BTreeMap<CommitId, AfterCommit>,
    pass: Option<HistoryPass>,
    /// Labels Gmail listed, to enumerate once the baseline is captured.
    label_ids: Vec<LabelId>,
    /// The label-refresh schedule.
    labels: LabelRefresh,
    audit: Audit,
    /// Deliveries Gmail refused once while adding a label it may no longer
    /// have, held (their claim kept) until a label listing sent after the
    /// refusal has been applied; `true` once that listing is sent.
    parked: Vec<(ClaimedJob, bool)>,
    /// Intent versions whose refused delivery was given a listing. A new
    /// intent on the same message can wait for a listing of its own.
    relisted: BTreeMap<MessageId, Vec<crate::outbox::Delivery>>,
    label_listing_failures: u32,
    /// When the periodic draft listing is due; `None` until known.
    drafts_due: Option<Timestamp>,
    /// The pages of the draft listing in flight, by its claim.
    drafts_listing: Option<(AttemptId, Vec<ListedDraft>)>,
    /// The highest history id a push or page reported.
    notified: Option<HistoryId>,
    /// Another pass is needed once the current one ends.
    follow_up: bool,
    /// Jobs claimed and not yet finished.
    running_jobs: u32,
    /// Priority classes the quota gate is holding back, until when. Claims
    /// skip them meanwhile: otherwise every claim picks up held-back jobs
    /// only to defer (and commit) each again, once per freed quota slot.
    held_back: BTreeMap<Priority, Timestamp>,
    /// A claim is outstanding.
    claiming: bool,
    /// When the scheduled `Jobs` timer fires, if one is set (a host keeps
    /// one timer per kind, so a later schedule must not replace a sooner one).
    jobs_due: Option<Timestamp>,
    /// History or listing attempts that failed in a row.
    sync_failures: u32,
    /// History expiries in a row, without a successful page in between.
    expiries_in_row: u32,
    /// Don't send sync requests before this time (backoff, quota deferral, or
    /// repeated history expiries).
    sync_not_before: Option<Timestamp>,
    /// Last published project-wide cooldown deadline, tracked independently of
    /// `state.cooldown` so a longer account cooldown never suppresses a
    /// concurrent project cooldown from reaching the shared quota gate.
    project_cooldown: Option<Timestamp>,
    cursor_advanced_at: Option<Timestamp>,
    /// Start time of the last completed live `history.list` pass, used to
    /// settle unconfirmed draft sends on quiet mailboxes whose cursor did not
    /// advance.
    history_synced_at: Option<Timestamp>,
    discovered: u64,
    imported: u64,
    stopped: Option<Stopped>,
}

impl Engine {
    /// An engine resuming from a validated store snapshot.
    #[must_use]
    pub fn new(snapshot: ValidSnapshot, config: EngineConfig) -> Self {
        let state = snapshot.into_inner();
        let project_cooldown = state
            .cooldown
            .as_ref()
            .filter(|c| c.target == QuotaTarget::Project)
            .map(|c| c.until);
        Self {
            state,
            config,
            backoff: Backoff::DEFAULT,
            next_command: 0,
            next_commit: 0,
            next_attempt: 0,
            waiting: BTreeMap::new(),
            after: BTreeMap::new(),
            pass: None,
            label_ids: Vec::new(),
            labels: LabelRefresh::default(),
            audit: Audit::default(),
            parked: Vec::new(),
            relisted: BTreeMap::new(),
            label_listing_failures: 0,
            drafts_due: None,
            drafts_listing: None,
            notified: None,
            follow_up: false,
            running_jobs: 0,
            held_back: BTreeMap::new(),
            claiming: false,
            jobs_due: None,
            sync_failures: 0,
            expiries_in_row: 0,
            sync_not_before: None,
            project_cooldown,
            cursor_advanced_at: None,
            history_synced_at: None,
            discovered: 0,
            imported: 0,
            stopped: None,
        }
    }

    /// Why the engine stopped, if it did.
    #[must_use]
    pub fn stopped(&self) -> Option<&Stopped> {
        self.stopped.as_ref()
    }

    /// The epoch this engine claimed.
    #[must_use]
    pub fn epoch(&self) -> crate::ids::Epoch {
        self.state.epoch
    }

    /// When another claim should resume the audit, if this one used its step.
    #[must_use]
    pub fn audit_next_run(&self) -> Option<Timestamp> {
        self.audit.next_run
    }

    /// The first commands after start: schedule timers, resume any
    /// reconciliation, catch up on history.
    #[must_use]
    pub fn start(&mut self, now: Timestamp) -> Vec<Command> {
        if let SyncState::Blocked { reason, .. } = &self.state.sync {
            self.stopped = Some(Stopped::Blocked(reason.clone()));
            return vec![self.status_command()];
        }
        let poll = self.next_poll(now);
        let mut out = vec![self.schedule(TimerKind::Poll, poll)];
        match self.config.watch {
            WatchPolicy::Renew => {
                let renewal = schedule::next_watch_renewal(
                    self.state.watch_expiration,
                    now,
                    self.config.watch_renew_margin,
                );
                out.push(self.schedule(TimerKind::WatchRenewal, renewal));
            }
            WatchPolicy::Off => {}
        }
        out.push(self.schedule_jobs(now));
        out.extend(self.resume_sync(now));
        // On start: the definitions are due if they were listed `label_refresh`
        // ago or never (a reconciliation that lists them anyway counts).
        self.labels.due = Some(schedule::label_refresh_due(
            self.state.labels_refreshed_at,
            now,
            self.config.label_refresh,
        ));
        out.extend(self.pump_labels(now));
        self.drafts_due = Some(schedule::draft_refresh_due(
            self.state.drafts_refreshed_at,
            now,
            self.config.draft_refresh_every,
        ));
        out.extend(self.pump_drafts(now));
        out.extend(self.schedule_audit(now));
        out.push(self.status_command());
        out
    }

    /// Consume one event and return the commands it calls for.
    #[must_use]
    pub fn handle(&mut self, event: Event) -> Vec<Command> {
        if self.stopped.is_some() {
            return Vec::new();
        }
        let now = event.now;
        match event.kind {
            EventKind::PushReceived { history_id } => self.on_push(history_id, now),
            EventKind::TimerFired { timer } => self.on_timer(timer, now),
            EventKind::ProfileFetched {
                command,
                history_id,
            } => self.on_profile(command, history_id, now),
            EventKind::HistoryFetched { command, page } => self.on_history(command, &page, now),
            EventKind::HistoryExpired { command } => {
                if self.waiting.remove(&command) != Some(Waiting::History) {
                    return Vec::new();
                }
                self.pass = None;
                self.history_expired(now)
            }
            EventKind::MessagesListed { command, page } => self.on_listed(command, page, now),
            EventKind::AuditListed { command, ids, next } => {
                self.on_audit_page(command, ids, next, now)
            }
            EventKind::AuditPageMalformed { command } => {
                if self.waiting.remove(&command) == Some(Waiting::AuditPage) {
                    self.abandon_audit(AuditAbandonment::MalformedPage, now)
                } else {
                    Vec::new()
                }
            }
            EventKind::AuditAdvanced { command, outcome } => {
                self.on_audit_advanced(command, outcome, now)
            }
            EventKind::MessageFetched { command, message } => {
                self.on_fetched(command, message, now)
            }
            EventKind::MessageImported { command, message } => {
                self.on_imported(command, *message, now)
            }
            EventKind::MessageNotFound {
                command,
                message_id,
            } => self.on_not_found(command, message_id, now),
            EventKind::LabelsListed {
                command,
                labels,
                generation,
                stored_user_labels,
            } => match self.waiting.remove(&command) {
                Some(waiting @ (Waiting::Labels | Waiting::LabelRefresh)) => {
                    self.on_labels_listed(waiting, labels, generation, stored_user_labels, now)
                }
                Some(_) | None => Vec::new(),
            },
            EventKind::LabelFetched { command, .. } | EventKind::LabelExists { command } => {
                self.on_label_fetched(command, now)
            }
            EventKind::WatchRenewed {
                command,
                expiration,
            } => self.on_watch(command, expiration, now),
            EventKind::CommitApplied { commit, skipped } => self.on_applied(commit, skipped, now),
            EventKind::CommitRejected { commit, reason } => self.on_rejected(commit, reason, now),
            EventKind::JobsClaimed {
                command,
                jobs,
                next_due,
            } => self.on_claimed(command, jobs, next_due, now),
            EventKind::JobsClaimRejected { command, reason } => {
                if self.waiting.remove(&command) != Some(Waiting::Claim) {
                    return Vec::new();
                }
                // Another engine holds the account: stop.
                self.claiming = false;
                self.stopped = Some(Stopped::Superseded(reason));
                vec![self.status_command()]
            }
            EventKind::BlobDeleted { command } => self.on_blob_deleted(command, now),
            EventKind::RequestFailed { command, failure } => self.on_failed(command, &failure, now),
            EventKind::RequestDeferred { command, until } => self.on_deferred(command, until, now),
            EventKind::ActionRequested { action } => self.on_action(action, now),
            EventKind::LabelsModified { command } => self.on_modified(command, now),
            EventKind::DraftsListed { command, page } => self.on_drafts_listed(command, page, now),
            // Search, label writes, and draft methods are direct driver calls.
            EventKind::SubmissionsProcessed { command, refresh } => {
                self.on_submissions_processed(command, refresh, now)
            }
            EventKind::Searched { .. }
            | EventKind::LabelSaved { .. }
            | EventKind::LabelNameTaken { .. }
            | EventKind::LabelDeleted { .. }
            | EventKind::MessagesDeleted { .. }
            | EventKind::DraftFetched { .. }
            | EventKind::DraftSaved { .. }
            | EventKind::DraftDeleted { .. }
            | EventKind::DraftSent { .. }
            | EventKind::DraftNotFound { .. }
            | EventKind::MessageSent { .. } => Vec::new(),
        }
    }

    /// The account's current sync status.
    #[must_use]
    pub fn status(&self) -> Status {
        let phase = self.state.sync.phase();
        Status {
            account: self.state.account.clone(),
            phase,
            blocked: match &self.state.sync {
                SyncState::Blocked { reason, .. } => Some(reason.clone()),
                SyncState::Bootstrapping(_) | SyncState::Live | SyncState::Reconciling(_) => None,
            },
            cursor: self.state.cursor,
            cursor_advanced_at: self.cursor_advanced_at,
            cooldown: self.state.cooldown.clone(),
            label_listing_failures: self.label_listing_failures,
            audit: self.audit.report,
            import: self.state.sync.reconcile().map(|progress| ImportProgress {
                discovered: self.discovered,
                imported: self.imported,
                discovery_complete: matches!(progress.step, ReconcileStep::Verifying { .. }),
            }),
        }
    }

    // ------------------------------------------------------------ triggers

    fn on_push(&mut self, history_id: HistoryId, now: Timestamp) -> Vec<Command> {
        self.notified = Some(self.notified.map_or(history_id, |n| n.max(history_id)));
        match self.state.cursor {
            Some(cursor) if history_id > cursor => self.resume_sync(now),
            // Duplicate or stale push, or no cursor yet: nothing to do.
            Some(_) | None => Vec::new(),
        }
    }

    fn on_timer(&mut self, timer: TimerKind, now: Timestamp) -> Vec<Command> {
        match timer {
            TimerKind::Poll => {
                if let Some(not_before) = self.sync_not_before {
                    if now < not_before {
                        return vec![self.schedule(TimerKind::Poll, not_before)];
                    }
                    self.sync_not_before = None;
                }
                let poll = self.next_poll(now);
                let mut out = vec![self.schedule(TimerKind::Poll, poll)];
                if !self.cooling_down(now) {
                    out.extend(self.resume_sync(now));
                }
                out
            }
            TimerKind::WatchRenewal => match self.config.watch {
                WatchPolicy::Renew => {
                    vec![self.gmail(GmailRequest::Watch, Priority::Live, Waiting::Watch)]
                }
                WatchPolicy::Off => Vec::new(),
            },
            TimerKind::Jobs => {
                if self.jobs_due.is_some_and(|due| due <= now) {
                    self.jobs_due = None;
                }
                self.claim_jobs(now)
            }
            TimerKind::CooldownOver => {
                if self.cooling_down(now) || self.state.cooldown.is_none() {
                    return Vec::new();
                }
                self.state.cooldown = None;
                if self.project_cooldown.is_some_and(|until| until <= now) {
                    self.project_cooldown = None;
                }
                let mut out = vec![self.commit_bookkeeping(now, vec![AccountOp::ClearCooldown])];
                out.extend(self.resume_sync(now));
                out.extend(self.claim_jobs(now));
                out.extend(self.pump_labels(now));
                out.extend(self.pump_audit(now));
                out
            }
            TimerKind::Labels => self.pump_labels(now),
            TimerKind::Drafts => self.pump_drafts(now),
            TimerKind::Audit => {
                let due = self.audit_due(now);
                if due > now {
                    return self.schedule_audit(now).into_iter().collect();
                }
                self.audit.due = true;
                self.pump_audit(now)
            }
        }
    }

    /// Continue whatever sync work is due: reconciliation, or a history pass.
    fn resume_sync(&mut self, now: Timestamp) -> Vec<Command> {
        // Gmail asked us to slow down: no sync until the cooldown is over,
        // however many pushes arrive (the CooldownOver timer resumes).
        if let Some(cooldown) = self.state.cooldown.as_ref().filter(|c| c.until > now) {
            let until = cooldown.until;
            return vec![self.schedule(TimerKind::CooldownOver, until)];
        }
        if let Some(not_before) = self.sync_not_before {
            if now < not_before {
                return vec![self.schedule(TimerKind::Poll, not_before)];
            }
            self.sync_not_before = None;
        }
        if self.busy_syncing() {
            self.follow_up = true;
            return Vec::new();
        }
        match self.state.sync.clone() {
            SyncState::Bootstrapping(progress) | SyncState::Reconciling(progress) => {
                self.continue_reconcile(&progress, now)
            }
            SyncState::Live => self.request_pass(now),
            SyncState::Blocked { .. } => Vec::new(),
        }
    }

    fn busy_syncing(&self) -> bool {
        self.pass.is_some()
            || self
                .labels
                .proof
                .as_ref()
                .is_some_and(|proof| proof.reconciling)
            || self.waiting.values().any(|w| match w {
                Waiting::History | Waiting::Labels | Waiting::Baseline | Waiting::Listing => true,
                // A label refresh never holds history back.
                Waiting::LabelRefresh
                | Waiting::LabelProof(_)
                | Waiting::AuditPage
                | Waiting::AuditStore
                | Waiting::Watch
                | Waiting::Claim
                | Waiting::Job(_) => false,
            })
            || self.after.values().any(|a| match a {
                AfterCommit::HistoryPage { .. }
                | AfterCommit::Reconcile
                | AfterCommit::ReconcileDone(_) => true,
                AfterCommit::Listing {
                    reconcile_labels, ..
                } => reconcile_labels.is_some(),
                AfterCommit::Job
                | AfterCommit::DraftsListed(_)
                | AfterCommit::Bookkeeping
                | AfterCommit::Action => false,
            })
    }

    // ------------------------------------------------------------ building blocks

    fn cooling_down(&self, now: Timestamp) -> bool {
        self.state.cooldown.as_ref().is_some_and(|c| c.until > now)
    }

    pub(super) fn delay_sync_until(&mut self, at: Timestamp) -> Timestamp {
        let at = self.sync_not_before.map_or(at, |existing| existing.max(at));
        self.sync_not_before = Some(at);
        at
    }

    fn next_poll(&self, now: Timestamp) -> Timestamp {
        let poll = schedule::next_poll(
            &self.state.account,
            now,
            self.state.last_activity,
            self.config.poll_active,
            self.config.poll_idle,
            self.config.idle_after,
        );
        self.sync_not_before
            .map_or(poll, |not_before| poll.max(not_before))
    }

    fn jitter_seed(&self) -> u64 {
        self.state.rng_seed ^ self.next_command
    }

    fn command_id(&mut self) -> CommandId {
        let id = CommandId {
            epoch: self.state.epoch,
            seq: self.next_command,
        };
        self.next_command += 1;
        id
    }

    fn attempt(&mut self) -> AttemptId {
        let id = AttemptId((self.state.epoch.0 << 32) | (self.next_attempt & 0xFFFF_FFFF));
        self.next_attempt = self.next_attempt.wrapping_add(1);
        id
    }

    fn gmail(&mut self, request: GmailRequest, priority: Priority, waiting: Waiting) -> Command {
        let id = self.command_id();
        self.waiting.insert(id, waiting);
        Command {
            id,
            kind: CommandKind::Gmail(GmailCall {
                account: self.state.account.clone(),
                cost: quota::cost(&request),
                request,
                priority,
            }),
        }
    }

    /// Schedule the `Jobs` timer at `at` unless it already fires sooner. A
    /// redundant schedule re-sends the current time, so it is harmless.
    fn schedule_jobs(&mut self, at: Timestamp) -> Command {
        let at = match self.jobs_due {
            Some(due) if due <= at => due,
            Some(_) | None => at,
        };
        self.jobs_due = Some(at);
        self.schedule(TimerKind::Jobs, at)
    }

    fn schedule(&mut self, timer: TimerKind, at: Timestamp) -> Command {
        Command {
            id: self.command_id(),
            kind: CommandKind::Schedule { timer, at },
        }
    }

    fn status_command(&mut self) -> Command {
        Command {
            id: self.command_id(),
            kind: CommandKind::ReportStatus(self.status()),
        }
    }

    fn commit(&mut self, now: Timestamp, priority: Priority) -> Commit {
        let id = CommitId {
            epoch: self.state.epoch,
            seq: self.next_commit,
        };
        self.next_commit += 1;
        Commit {
            id,
            account: self.state.account.clone(),
            epoch: self.state.epoch,
            account_generation: self.state.account_generation,
            engine_version: ENGINE_VERSION,
            cursor: None,
            claim: None,
            sync: None,
            messages: Vec::new(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: JobPlan {
                priority,
                import_due_at: now,
                draft_import_due_at: now.plus(self.config.draft_settle),
                verify_due_at: now,
                cleanup_due_at: now.plus(BLOB_GRACE),
                deliver_due_at: now,
                confirm_due_at: now.plus(self.config.confirm_timeout),
                draft_refresh_due_at: now.plus(self.config.draft_refresh_delay),
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        }
    }

    fn commit_bookkeeping(&mut self, now: Timestamp, ops: Vec<AccountOp>) -> Command {
        let mut commit = self.commit(now, Priority::Live);
        commit.account_ops = ops;
        self.send_commit(commit, AfterCommit::Bookkeeping)
    }

    fn send_commit(&mut self, commit: Commit, after: AfterCommit) -> Command {
        self.after.insert(commit.id, after);
        Command {
            id: self.command_id(),
            kind: CommandKind::Commit(Box::new(commit)),
        }
    }
}
