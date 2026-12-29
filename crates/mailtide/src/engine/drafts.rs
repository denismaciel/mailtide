//! Draft listing and periodic refresh scheduling on [`Engine`] (SPEC §7a).

use crate::command::{Command, GmailRequest};
use crate::commit::AccountOp;
use crate::drafts::{DraftOp, DraftPage, DraftReconcile};
use crate::ids::{CommandId, Timestamp};
use crate::jobs::{ClaimedJob, ClaimedWork, JobKind, JobOp, JobOutcome, NewJob};
use crate::quota::Priority;
use crate::schedule::TimerKind;
use crate::state::SyncState;

use super::{AfterCommit, Engine, Waiting};

impl Engine {
    // ------------------------------------------------------------ drafts (SPEC §7a)

    /// A `drafts.list` page of the refresh job: ask for the next, or commit
    /// the whole listing. The store applies it only if the draft index is
    /// still at the generation the claim read; otherwise it lists again.
    pub(super) fn on_drafts_listed(
        &mut self,
        command: CommandId,
        page: DraftPage,
        now: Timestamp,
    ) -> Vec<Command> {
        let Some(job) = self.take_job(command, |kind| *kind == JobKind::RefreshDrafts) else {
            return Vec::new();
        };
        let ClaimedWork::RefreshDrafts {
            generation,
            claimed_at,
        } = job.work
        else {
            return Vec::new();
        };
        let mut listed = match self.drafts_listing.take() {
            Some((attempt, listed)) if attempt == job.attempt => listed,
            Some(_) | None => Vec::new(),
        };
        listed.extend(page.drafts);
        if let Some(token) = page.next_page_token {
            self.drafts_listing = Some((job.attempt, listed));
            let request = GmailRequest::ListDrafts {
                page_token: Some(token),
            };
            let priority = job.priority;
            return vec![self.gmail(request, priority, Waiting::Job(job))];
        }
        let mut commit = self.commit(now, job.priority);
        commit.claim = Some(job.claim());
        commit.jobs = vec![JobOp::Finish {
            claim: job.claim(),
            outcome: JobOutcome::Done,
        }];
        commit.drafts = vec![DraftOp::Reconcile(DraftReconcile {
            listed,
            generation,
            claimed_at,
            grace: self.config.draft_send_grace,
            every: self.config.draft_refresh_every,
            history_synced_at: self.history_synced_at,
        })];
        commit.account_ops = vec![AccountOp::SetDraftsRefreshedAt(now)];
        vec![self.send_commit(commit, AfterCommit::DraftsListed(now))]
    }

    /// Gmail refused the listing for good (or 404): drop the job; the next
    /// periodic listing tries again.
    pub(super) fn drafts_refused(&mut self, job: &ClaimedJob, now: Timestamp) -> Vec<Command> {
        self.drafts_listing = None;
        let at = now.plus(self.config.draft_refresh_every);
        self.drafts_due = Some(at);
        vec![
            self.finish_job(job, JobOutcome::Done, Vec::new(), now),
            self.schedule(TimerKind::Drafts, at),
        ]
    }

    /// Enqueue the periodic draft listing if it is due and the account is
    /// live; otherwise wake when it will be. Bootstrapping and reconciling
    /// end with a listing of their own; a blocked engine has stopped.
    pub(super) fn pump_drafts(&mut self, now: Timestamp) -> Vec<Command> {
        let Some(due) = self.drafts_due else {
            return Vec::new();
        };
        if self.state.sync != SyncState::Live {
            return Vec::new();
        }
        if due > now {
            return vec![self.schedule(TimerKind::Drafts, due)];
        }
        self.drafts_due = None;
        let mut commit = self.commit(now, Priority::Live);
        commit.jobs = vec![JobOp::Enqueue(NewJob {
            kind: JobKind::RefreshDrafts,
            priority: Priority::Live,
            due_at: now,
        })];
        // The job runs with the others when the jobs timer fires.
        vec![
            self.send_commit(commit, AfterCommit::Bookkeeping),
            self.schedule_jobs(now),
        ]
    }
}
