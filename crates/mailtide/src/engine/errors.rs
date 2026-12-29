//! Commit outcomes, deferrals, retries, cooldowns, and account blocking on [`Engine`].

use crate::command::Command;
use crate::commit::{AccountOp, Rejection};
use crate::ids::{CommandId, CommitId, Timestamp};
use crate::jobs::{ClaimedJob, JobKind, JobOutcome};
use crate::labels::LabelSet;
use crate::outbox::IntentOp;
use crate::quota::Priority;
use crate::retry::{Blocking, BlockingFailure, Failure, QuotaTarget, Retryable, RetryableFailure};
use crate::schedule::{self, TimerKind};
use crate::state::SyncState;

use super::{AfterCommit, Engine, Stopped, Waiting};

impl Engine {
    // ------------------------------------------------------------ outcomes

    pub(super) fn on_applied(
        &mut self,
        commit: CommitId,
        skipped: u32,
        now: Timestamp,
    ) -> Vec<Command> {
        let Some(after) = self.after.remove(&commit) else {
            return Vec::new();
        };
        match after {
            AfterCommit::HistoryPage { cursor, next_page } => {
                self.after_history_page(cursor, next_page, now)
            }
            AfterCommit::Reconcile => {
                let mut out = match self.state.sync.reconcile().cloned() {
                    Some(progress) => self.continue_reconcile(&progress, now),
                    None => Vec::new(),
                };
                out.push(self.schedule_jobs(now));
                if !self.parked.is_empty() {
                    out.extend(self.pump_labels(now));
                }
                out
            }
            AfterCommit::ReconcileDone(cursor) => {
                self.state.sync = SyncState::Live;
                self.adopt_cursor(cursor, now);
                self.abandon_active_audit(now);
                let mut out = vec![self.status_command(), self.schedule_jobs(now)];
                out.extend(self.request_pass(now));
                // The reconciliation enqueued a listing of its own (the
                // store's rule); the periodic one follows from it.
                out.extend(self.pump_drafts(now));
                out.extend(self.schedule_audit(now));
                out
            }
            AfterCommit::Job => {
                self.running_jobs = self.running_jobs.saturating_sub(1);
                self.claim_jobs(now)
            }
            AfterCommit::DraftsListed(listed_at) => {
                self.running_jobs = self.running_jobs.saturating_sub(1);
                self.state.drafts_refreshed_at = Some(
                    self.state
                        .drafts_refreshed_at
                        .map_or(listed_at, |at| at.max(listed_at)),
                );
                let at = listed_at.plus(self.config.draft_refresh_every);
                self.drafts_due = Some(at);
                let mut out = vec![self.schedule(TimerKind::Drafts, at)];
                out.extend(self.claim_jobs(now));
                out
            }
            AfterCommit::Action => self.claim_jobs(now),
            AfterCommit::Bookkeeping => Vec::new(),
            AfterCommit::Listing {
                listed,
                listed_at,
                reconcile_labels,
                unproved,
            } => {
                if skipped > 0 {
                    self.listing_fenced(reconcile_labels.is_some(), now)
                } else {
                    self.listing_applied(listed, listed_at, reconcile_labels, &unproved, now)
                }
            }
        }
    }

    pub(super) fn on_rejected(
        &mut self,
        commit: CommitId,
        reason: Rejection,
        now: Timestamp,
    ) -> Vec<Command> {
        // A rejection of a commit this engine didn't send (an earlier engine's,
        // delivered late) says nothing about this engine.
        let Some(after) = self.after.remove(&commit) else {
            return Vec::new();
        };
        let after = Some(after);
        match reason {
            // Another attempt took the job over: drop this result.
            Rejection::StaleClaim => match after {
                Some(AfterCommit::Job | AfterCommit::DraftsListed(_)) => {
                    self.running_jobs = self.running_jobs.saturating_sub(1);
                    self.claim_jobs(now)
                }
                Some(_) | None => Vec::new(),
            },
            // This engine's view is stale (another engine, a newer version,
            // a moved cursor), or it built a commit the store refused as
            // contradictory: continuing would repeat it. Stop; the reason
            // reaches the host, which builds a new engine from the store.
            Rejection::StaleEpoch
            | Rejection::StaleVersion
            | Rejection::CursorMismatch
            | Rejection::InvalidTransition => {
                self.stopped = Some(Stopped::Superseded(reason));
                vec![self.status_command()]
            }
        }
    }

    pub(super) fn on_watch(
        &mut self,
        command: CommandId,
        expiration: Timestamp,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::Watch) {
            return Vec::new();
        }
        self.state.watch_expiration = Some(expiration);
        let renewal =
            schedule::next_watch_renewal(Some(expiration), now, self.config.watch_renew_margin);
        vec![
            self.commit_bookkeeping(now, vec![AccountOp::SetWatchExpiration(expiration)]),
            self.schedule(TimerKind::WatchRenewal, renewal),
        ]
    }

    pub(super) fn on_deferred(
        &mut self,
        command: CommandId,
        until: Timestamp,
        now: Timestamp,
    ) -> Vec<Command> {
        match self.waiting.remove(&command) {
            Some(Waiting::Job(job)) => {
                // This class and every lower one wait until the gate reopens.
                for priority in [Priority::Backfill, Priority::Live, Priority::Foreground] {
                    if priority <= job.priority {
                        let held = self.held_back.entry(priority).or_insert(until);
                        *held = (*held).max(until);
                    }
                }
                vec![
                    self.finish_job(
                        &job,
                        JobOutcome::Defer {
                            due_at: until,
                            at: now,
                            priority: job.priority,
                        },
                        Vec::new(),
                        now,
                    ),
                    self.schedule_jobs(until),
                ]
            }
            Some(Waiting::Claim) => {
                self.claiming = false;
                vec![self.schedule_jobs(until)]
            }
            Some(
                waiting @ (Waiting::History
                | Waiting::Labels
                | Waiting::Baseline
                | Waiting::Listing),
            ) => {
                self.pass = None;
                let at = self.delay_sync_until(until);
                let mut out = vec![self.schedule(TimerKind::Poll, at)];
                if waiting == Waiting::Labels {
                    self.label_listing_failed();
                    out.extend(self.listing_ended(now));
                }
                out
            }
            Some(Waiting::LabelRefresh) => {
                self.label_listing_failed();
                let mut out = vec![self.retry_labels_at(until)];
                out.extend(self.listing_ended(now));
                out
            }
            Some(Waiting::LabelProof(id)) => {
                if let Some(proof) = self.labels.proof.as_mut() {
                    proof.remaining.push_front(id);
                    let at = proof.not_before.map_or(until, |t| t.max(until));
                    proof.not_before = Some(at);
                    vec![self.schedule(TimerKind::Labels, at)]
                } else {
                    Vec::new()
                }
            }
            Some(Waiting::AuditPage) => self.defer_audit(until, now),
            Some(Waiting::Watch) => vec![self.schedule(TimerKind::WatchRenewal, until)],
            Some(Waiting::AuditStore) | None => Vec::new(),
        }
    }

    pub(super) fn on_failed(
        &mut self,
        command: CommandId,
        failure: &Failure,
        now: Timestamp,
    ) -> Vec<Command> {
        let Some(waiting) = self.waiting.remove(&command) else {
            return Vec::new();
        };
        if let Waiting::LabelProof(id) = waiting {
            return self.on_label_proof_failed(id, failure, now);
        }
        if waiting == Waiting::AuditPage {
            return self.audit_failed(failure, now);
        }
        let listing = matches!(waiting, Waiting::Labels | Waiting::LabelRefresh);
        let mut out = match failure {
            Failure::Retryable(retryable) => {
                let mut out = self.cool_down(retryable, now);
                out.extend(self.retry(waiting, retryable, now));
                out
            }
            Failure::Blocking(blocking) => self.on_refused(command, waiting, blocking, now),
            Failure::NotFound => self.on_missing(command, waiting, now),
        };
        // No listing came of it: deliveries waiting for one go again.
        if listing {
            out.extend(self.listing_ended(now));
        }
        out
    }

    /// Gmail refused a request for good.
    pub(super) fn on_refused(
        &mut self,
        command: CommandId,
        waiting: Waiting,
        blocking: &BlockingFailure,
        now: Timestamp,
    ) -> Vec<Command> {
        match (&blocking.class, waiting) {
            // Drafts are not mail: a refused listing, even for a scope the
            // token lacks, never blocks the account; the next periodic
            // listing tries again (the account's own requests still tell).
            (_, Waiting::Job(job)) if job.kind() == JobKind::RefreshDrafts => {
                self.drafts_refused(&job, now)
            }
            // The account itself is unusable: everything stops.
            (Blocking::Account(_), _) => self.block(blocking.clone(), now),
            (Blocking::Permanent, Waiting::Job(job)) => match job.kind() {
                // This change can't be applied. Gmail refuses a whole modify
                // for one add naming a label it does not have (a deleted
                // one), without saying which. So the first time a group
                // adding labels that may be gone is refused, nothing is
                // blocked: the labels are listed at once, and the delivery
                // waits for that listing, which drops the intents on a
                // deleted label, then goes again. Refused again, the adds
                // that may be gone are blocked (all of it if nothing else
                // is left), and the rest, still pending, goes on its own.
                JobKind::Deliver(message) => {
                    let doubtful = job.group().map_or_default(doubtful_adds);
                    let (adds, rest): (Vec<_>, Vec<_>) = job
                        .delivery_versions()
                        .into_iter()
                        .partition(|delivery| doubtful.contains(&delivery.label));
                    if !adds.is_empty()
                        && self.relisted.get(&message).is_none_or(|previous| {
                            adds.iter().all(|version| !previous.contains(version))
                        })
                    {
                        self.relisted.insert(message, adds);
                        self.parked.push((job, false));
                        return self.recheck_labels(doubtful, now);
                    }
                    let versions = if adds.is_empty() || rest.is_empty() {
                        self.relisted.remove(&message);
                        adds.into_iter().chain(rest).collect()
                    } else {
                        adds
                    };
                    let intents = vec![IntentOp::Block {
                        versions,
                        failure: blocking.clone(),
                    }];
                    let mut out = vec![self.finish_job_with(
                        &job,
                        JobOutcome::Done,
                        Vec::new(),
                        intents,
                        now,
                    )];
                    out.extend(self.recheck_labels(doubtful, now));
                    out
                }
                JobKind::Import(_) | JobKind::Verify(_) | JobKind::BlobCleanup(_) => {
                    vec![self.finish_job(
                        &job,
                        JobOutcome::Block(blocking.clone()),
                        Vec::new(),
                        now,
                    )]
                }
                // Drafts are not mail: never park or block over them; the
                // next periodic listing tries again.
                JobKind::RefreshDrafts => self.drafts_refused(&job, now),
                JobKind::SendSubmissions => self.retry_submissions(&job, &blocking.detail, now),
            },
            // A sync request mailtide built itself, refused for good, will be
            // refused next time too: stop for an operator instead of looping.
            (
                Blocking::Permanent,
                Waiting::History | Waiting::Labels | Waiting::Baseline | Waiting::Listing,
            ) => {
                self.pass = None;
                self.block(blocking.clone(), now)
            }
            // Definitions are not mail: never block the account over them.
            (Blocking::Permanent, Waiting::LabelRefresh) => self.label_refresh_refused(now),
            (Blocking::Permanent, Waiting::Claim) => {
                // Claims go to the store, which doesn't answer with Gmail
                // failures; free the slot regardless.
                let _ = command;
                self.claiming = false;
                Vec::new()
            }
            // The watch can't be renewed: polling still finds changes; the
            // next engine tries again.
            (
                Blocking::Permanent,
                Waiting::Watch | Waiting::LabelProof(_) | Waiting::AuditPage | Waiting::AuditStore,
            ) => Vec::new(),
        }
    }

    /// Gmail answered 404.
    pub(super) fn on_missing(
        &mut self,
        command: CommandId,
        waiting: Waiting,
        now: Timestamp,
    ) -> Vec<Command> {
        match waiting {
            Waiting::Job(job) => match job.kind() {
                JobKind::Import(id) | JobKind::Verify(id) | JobKind::Deliver(id) => {
                    let id = id.clone();
                    self.waiting.insert(command, Waiting::Job(job));
                    self.on_not_found(command, id, now)
                }
                // Already gone: release the job slot.
                JobKind::BlobCleanup(_) => {
                    vec![self.finish_job(&job, JobOutcome::Done, Vec::new(), now)]
                }
                // Runner failed with 404: release the slot and retry so any
                // remaining queued submissions are not stranded.
                JobKind::SendSubmissions => self.retry_submissions(&job, "404", now),
                JobKind::RefreshDrafts => self.drafts_refused(&job, now),
            },
            // The cursor is too old: reconcile.
            Waiting::History => {
                self.pass = None;
                self.history_expired(now)
            }
            // These endpoints don't 404 for a working account: treat it as a
            // refusal rather than loop.
            Waiting::Labels | Waiting::Baseline | Waiting::Listing => {
                self.pass = None;
                self.block(
                    BlockingFailure {
                        class: Blocking::Permanent,
                        detail: "unexpected 404 on a sync request".into(),
                    },
                    now,
                )
            }
            Waiting::LabelRefresh => self.label_refresh_refused(now),
            Waiting::Claim => {
                self.claiming = false;
                Vec::new()
            }
            Waiting::Watch | Waiting::LabelProof(_) | Waiting::AuditPage | Waiting::AuditStore => {
                Vec::new()
            }
        }
    }

    /// Reschedule the work behind a failed command.
    pub(super) fn retry(
        &mut self,
        waiting: Waiting,
        failure: &RetryableFailure,
        now: Timestamp,
    ) -> Vec<Command> {
        let seed = self.jitter_seed();
        match waiting {
            Waiting::Job(job) => {
                let due_at = self.backoff.next(job.failed_attempts, failure, now, seed);
                let outcome = JobOutcome::Retry { due_at };
                vec![
                    self.finish_job(&job, outcome, Vec::new(), now),
                    self.schedule_jobs(due_at),
                ]
            }
            Waiting::Claim => {
                self.claiming = false;
                let at = self.backoff.next(0, failure, now, seed);
                vec![self.schedule_jobs(at)]
            }
            Waiting::History | Waiting::Labels | Waiting::Baseline | Waiting::Listing => {
                self.pass = None;
                self.sync_failures += 1;
                let at = self.backoff.next(self.sync_failures, failure, now, seed);
                let at = self.delay_sync_until(at);
                if waiting == Waiting::Labels {
                    self.label_listing_failed();
                }
                vec![self.schedule(TimerKind::Poll, at)]
            }
            Waiting::LabelRefresh => {
                self.label_listing_failed();
                self.labels.failures += 1;
                let at = self.backoff.next(self.labels.failures, failure, now, seed);
                vec![self.retry_labels_at(at)]
            }
            Waiting::Watch => {
                let at = self.backoff.next(0, failure, now, seed);
                vec![self.schedule(TimerKind::WatchRenewal, at)]
            }
            Waiting::LabelProof(_) | Waiting::AuditPage | Waiting::AuditStore => Vec::new(),
        }
    }

    /// Release a failed `SendSubmissions` claim back to ready with backoff so
    /// the job slot is freed without deleting remaining queued submissions.
    pub(super) fn retry_submissions(
        &mut self,
        job: &ClaimedJob,
        detail: &str,
        now: Timestamp,
    ) -> Vec<Command> {
        let seed = self.jitter_seed();
        let failure = RetryableFailure {
            class: Retryable::Transient,
            retry_after: None,
            detail: detail.into(),
        };
        let due_at = self.backoff.next(job.failed_attempts, &failure, now, seed);
        vec![
            self.finish_job(job, JobOutcome::Retry { due_at }, Vec::new(), now),
            self.schedule_jobs(due_at),
        ]
    }

    /// A cooldown for rate limits that apply beyond one request.
    pub(super) fn cool_down(&mut self, failure: &RetryableFailure, now: Timestamp) -> Vec<Command> {
        let seed = self.jitter_seed();
        let Some(cooldown) = self
            .backoff
            .cooldown(failure, &self.state.account, now, seed)
        else {
            return Vec::new();
        };
        let extends_account = self
            .state
            .cooldown
            .as_ref()
            .is_none_or(|current| current.until < cooldown.until);
        let extends_project = cooldown.target == QuotaTarget::Project
            && self
                .project_cooldown
                .is_none_or(|until| until < cooldown.until);
        if !extends_account && !extends_project {
            return Vec::new();
        }
        if extends_project {
            self.project_cooldown = Some(cooldown.until);
        }
        let mut out =
            vec![self.commit_bookkeeping(now, vec![AccountOp::SetCooldown(cooldown.clone())])];
        if extends_account {
            let until = cooldown.until;
            self.state.cooldown = Some(cooldown);
            out.push(self.schedule(TimerKind::CooldownOver, until));
        }
        out
    }

    /// Stop on an account problem; it resumes where it was once unblocked.
    pub(super) fn block(&mut self, reason: BlockingFailure, now: Timestamp) -> Vec<Command> {
        let resume = match self.state.sync.clone() {
            SyncState::Blocked { resume, .. } => resume,
            current => Box::new(current),
        };
        self.state.sync = SyncState::Blocked {
            reason: reason.clone(),
            resume,
        };
        self.stopped = Some(Stopped::Blocked(reason.clone()));
        let mut commit = self.commit(now, Priority::Live);
        commit.account_ops = vec![AccountOp::Block(reason)];
        vec![
            self.send_commit(commit, AfterCommit::Bookkeeping),
            self.status_command(),
        ]
    }
}

/// The labels a modify group adds that Gmail may refuse it for as unknown:
/// every add but a fixed system label's.
fn doubtful_adds(group: &crate::outbox::ModifyGroup) -> LabelSet {
    group
        .add
        .iter()
        .filter(|label| !crate::labels::system::is_system(&label.0))
        .cloned()
        .collect()
}
