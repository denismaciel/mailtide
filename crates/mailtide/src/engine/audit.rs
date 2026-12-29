//! Periodic mailbox audit scheduling and step progression on [`Engine`].

use crate::audit::{self, AuditAbandonment, AuditOutcome, AuditProgress, AuditRequest, AuditStep};
use crate::command::{Command, CommandKind, GmailRequest};
use crate::commit::Rejection;
use crate::ids::{CommandId, MessageId, PageToken, Timestamp};
use crate::quota::Priority;
use crate::retry::{Blocking, Failure};
use crate::schedule::{self, TimerKind};
use crate::state::SyncState;

use super::{Engine, Stopped, Waiting};

impl Engine {
    // ------------------------------------------------------------ mailbox audit

    pub(super) fn audit_due(&self, now: Timestamp) -> Timestamp {
        let due = if self.state.audit_progress.is_some() {
            now
        } else {
            schedule::label_refresh_due(self.state.audited_at, now, self.config.audit_interval)
        };
        audit::retry_at(
            self.state.audit_progress.as_ref(),
            self.state.audit_schedule,
        )
        .map_or(due, |retry| due.max(retry))
    }

    pub(super) fn schedule_audit(&mut self, now: Timestamp) -> Option<Command> {
        (self.state.sync == SyncState::Live && !self.audit.attempted)
            .then(|| self.schedule(TimerKind::Audit, self.audit_due(now)))
    }

    /// Wait until the history pass and job claim have drained. Each account
    /// claim can perform one audit step and leaves the next to a future run.
    pub(super) fn pump_audit(&mut self, now: Timestamp) -> Vec<Command> {
        if !self.audit.due
            || self.audit.attempted
            || self.state.sync != SyncState::Live
            || self.busy_syncing()
            || self.claiming
            || self.running_jobs != 0
            || self.cooling_down(now)
        {
            return Vec::new();
        }
        self.audit.attempted = true;
        match &self.state.audit_progress {
            None | Some(AuditProgress::Listing(_)) => {
                let page_token = match &self.state.audit_progress {
                    Some(AuditProgress::Listing(token)) => Some(token.clone()),
                    _ => None,
                };
                vec![self.gmail(
                    GmailRequest::AuditMessages { page_token },
                    Priority::Backfill,
                    Waiting::AuditPage,
                )]
            }
            Some(AuditProgress::Sweep(_) | AuditProgress::Cleanup { .. }) => {
                vec![self.advance_audit(AuditStep::Continue, now)]
            }
        }
    }

    pub(super) fn advance_audit(&mut self, step: AuditStep, now: Timestamp) -> Command {
        let id = self.command_id();
        self.waiting.insert(id, Waiting::AuditStore);
        Command {
            id,
            kind: CommandKind::AdvanceAudit(AuditRequest {
                account: self.state.account.clone(),
                epoch: self.state.epoch,
                account_generation: self.state.account_generation,
                expected: self.state.audit_progress.clone(),
                step,
                now,
                interval: self.config.audit_interval,
            }),
        }
    }

    pub(super) fn on_audit_page(
        &mut self,
        command: CommandId,
        ids: Vec<MessageId>,
        next: Option<PageToken>,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::AuditPage)
            || self.state.sync != SyncState::Live
        {
            return Vec::new();
        }
        if !audit::valid_page(&ids, next.as_ref()) {
            return self.abandon_audit(AuditAbandonment::MalformedPage, now);
        }
        vec![self.advance_audit(AuditStep::Page { ids, next }, now)]
    }

    pub(super) fn on_audit_advanced(
        &mut self,
        command: CommandId,
        outcome: AuditOutcome,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::AuditStore) {
            return Vec::new();
        }
        match outcome {
            AuditOutcome::Applied {
                completed_at,
                report,
                retry_at,
            } => {
                self.audit.report = report;
                self.audit.next_run = Some(
                    retry_at
                        .or_else(|| completed_at.map(|at| at.plus(self.config.audit_interval)))
                        .unwrap_or(now),
                );
                if report.found_missing > 0 || report.found_unlisted > 0 {
                    vec![self.schedule_jobs(now)]
                } else {
                    Vec::new()
                }
            }
            AuditOutcome::Rejected(reason @ (Rejection::StaleEpoch | Rejection::StaleVersion)) => {
                self.stopped = Some(Stopped::Superseded(reason));
                vec![self.status_command()]
            }
            AuditOutcome::Rejected(_) => {
                if matches!(
                    self.state.audit_progress,
                    Some(AuditProgress::Cleanup { .. })
                ) && self.audit.next_run.is_none()
                {
                    self.audit.next_run = Some(now);
                }
                Vec::new()
            }
        }
    }

    pub(super) fn abandon_audit(
        &mut self,
        reason: AuditAbandonment,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.state.sync == SyncState::Live {
            vec![self.advance_audit(AuditStep::Abandon(reason), now)]
        } else {
            Vec::new()
        }
    }

    pub(super) fn defer_audit(&mut self, until: Timestamp, now: Timestamp) -> Vec<Command> {
        if self.state.sync == SyncState::Live {
            vec![self.advance_audit(AuditStep::Defer(until), now)]
        } else {
            Vec::new()
        }
    }

    pub(super) fn audit_failed(&mut self, failure: &Failure, now: Timestamp) -> Vec<Command> {
        match failure {
            Failure::Retryable(retryable) => {
                let mut out = self.cool_down(retryable, now);
                let retry = self.backoff.next(
                    self.state.audit_schedule.failures(),
                    retryable,
                    now,
                    self.jitter_seed(),
                );
                let until = self
                    .state
                    .cooldown
                    .as_ref()
                    .map_or(retry, |cooldown| retry.max(cooldown.until));
                if self.state.sync == SyncState::Live {
                    out.push(self.advance_audit(AuditStep::Retry(until), now));
                }
                out
            }
            Failure::Blocking(failure) if matches!(failure.class, Blocking::Account(_)) => {
                self.block(failure.clone(), now)
            }
            Failure::Blocking(_) | Failure::NotFound => {
                self.abandon_audit(AuditAbandonment::Rejected, now)
            }
        }
    }
}
