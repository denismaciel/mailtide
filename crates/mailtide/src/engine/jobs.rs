//! Job claiming, execution dispatch, actions, and message job completions on [`Engine`].

use crate::command::{Command, CommandKind, GmailRequest};
use crate::commit::{AccountOp, DeletionEvidence, MessageOp};
use crate::gmail::{ImportedMessage, MessageObservation};
use crate::ids::{CommandId, HistoryId, MessageId, Timestamp};
use crate::jobs::{ClaimedJob, ClaimedWork, Delivery, JobKind, JobOp, JobOutcome};
use crate::outbox::{ActionRequest, IntentOp};
use crate::quota::Priority;

use super::{AfterCommit, Engine, JOB_CONCURRENCY, Waiting};

impl Engine {
    // ------------------------------------------------------------ jobs

    pub(super) fn claim_jobs(&mut self, now: Timestamp) -> Vec<Command> {
        if self.claiming || self.running_jobs >= JOB_CONCURRENCY || self.cooling_down(now) {
            return Vec::new();
        }
        self.held_back.retain(|_, until| *until > now);
        // Wake when the first held-back class reopens: claims skip it until
        // then, so nothing else would bring its jobs back.
        let mut out: Vec<Command> = self
            .held_back
            .values()
            .min()
            .copied()
            .map(|reopen| self.schedule_jobs(reopen))
            .into_iter()
            .collect();
        let floor = [Priority::Backfill, Priority::Live, Priority::Foreground]
            .into_iter()
            .find(|priority| !self.held_back.contains_key(priority));
        let Some(floor) = floor else {
            return out;
        };
        self.claiming = true;
        let attempt = self.attempt();
        let id = self.command_id();
        self.waiting.insert(id, Waiting::Claim);
        out.push(Command {
            id,
            kind: CommandKind::ClaimJobs {
                account: self.state.account.clone(),
                epoch: self.state.epoch,
                account_generation: self.state.account_generation,
                limit: JOB_CONCURRENCY - self.running_jobs,
                now,
                attempt,
                floor,
            },
        });
        out
    }

    pub(super) fn on_claimed(
        &mut self,
        command: CommandId,
        jobs: Vec<ClaimedJob>,
        next_due: Option<Timestamp>,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::Claim) {
            return Vec::new();
        }
        self.claiming = false;
        // A listing can drop every intent from a held delivery. Once the
        // store has no more work for us, any remaining retry versions are
        // obsolete even if no settled delivery was claimed to clear them.
        if jobs.is_empty() && next_due.is_none() && self.running_jobs == 0 {
            self.relisted.clear();
        }
        let mut out = Vec::new();
        for job in jobs {
            self.running_jobs += 1;
            let priority = job.priority;
            match &job.work {
                ClaimedWork::Import(id) => {
                    let request = GmailRequest::ImportMessage { id: id.clone() };
                    out.push(self.gmail(request, priority, Waiting::Job(job)));
                }
                ClaimedWork::Verify(id) => {
                    let request = GmailRequest::GetMessage { id: id.clone() };
                    out.push(self.gmail(request, priority, Waiting::Job(job)));
                }
                ClaimedWork::Deliver(_, Delivery::Send(group)) => {
                    let request = GmailRequest::Modify(group.clone());
                    out.push(self.gmail(request, priority, Waiting::Job(job)));
                }
                ClaimedWork::Deliver(message, Delivery::Settled) => {
                    self.relisted.remove(message);
                    out.push(self.finish_job(&job, JobOutcome::Done, Vec::new(), now));
                }
                ClaimedWork::RefreshDrafts { .. } => {
                    self.drafts_listing = Some((job.attempt, Vec::new()));
                    let request = GmailRequest::ListDrafts { page_token: None };
                    out.push(self.gmail(request, priority, Waiting::Job(job)));
                }
                ClaimedWork::SendSubmissions => {
                    let id = self.command_id();
                    let attempt = job.attempt;
                    self.waiting.insert(id, Waiting::Job(job));
                    out.push(Command {
                        id,
                        kind: CommandKind::RunSubmissions {
                            account: self.state.account.clone(),
                            generation: self.state.account_generation,
                            attempt,
                        },
                    });
                }
                ClaimedWork::BlobCleanup(message) => {
                    let message = message.clone();
                    let id = self.command_id();
                    self.waiting.insert(id, Waiting::Job(job));
                    out.push(Command {
                        id,
                        kind: CommandKind::DeleteBlob {
                            account: self.state.account.clone(),
                            message,
                        },
                    });
                }
            }
        }
        // Wake for queued future work this engine has no timer for (queued
        // with a delay, or before a restart). Work already due but left by
        // the claim limit is picked up as running jobs finish.
        if let Some(due) = next_due.filter(|due| *due > now) {
            out.push(self.schedule_jobs(due));
        }
        out.extend(self.pump_audit(now));
        if out.is_empty() {
            return vec![self.status_command()];
        }
        out
    }

    pub(super) fn on_submissions_processed(
        &mut self,
        command: CommandId,
        refresh: bool,
        now: Timestamp,
    ) -> Vec<Command> {
        if self
            .take_job(command, |kind| *kind == JobKind::SendSubmissions)
            .is_none()
        {
            return Vec::new();
        }
        self.running_jobs = self.running_jobs.saturating_sub(1);
        let mut out = if refresh {
            self.resume_sync(now)
        } else {
            Vec::new()
        };
        out.extend(self.claim_jobs(now));
        out
    }

    /// The job `command` was issued for, if `answers` says this result is
    /// one for it (right kind, right message). A result that doesn't fit
    /// leaves the job waiting for its real answer.
    pub(super) fn take_job(
        &mut self,
        command: CommandId,
        answers: impl FnOnce(&JobKind) -> bool,
    ) -> Option<ClaimedJob> {
        match self.waiting.remove(&command) {
            Some(Waiting::Job(job)) if answers(&job.kind()) => Some(job),
            Some(other) => {
                self.waiting.insert(command, other);
                None
            }
            None => None,
        }
    }

    /// A commit that finishes `job` with `outcome`, guarded by its claim.
    pub(super) fn finish_job(
        &mut self,
        job: &ClaimedJob,
        outcome: JobOutcome,
        messages: Vec<MessageOp>,
        now: Timestamp,
    ) -> Command {
        self.finish_job_with(job, outcome, messages, Vec::new(), now)
    }

    /// [`Self::finish_job`] with intent changes.
    pub(super) fn finish_job_with(
        &mut self,
        job: &ClaimedJob,
        outcome: JobOutcome,
        messages: Vec<MessageOp>,
        intents: Vec<IntentOp>,
        now: Timestamp,
    ) -> Command {
        let mut commit = self.commit(now, job.priority);
        commit.claim = Some(job.claim());
        commit.messages = messages;
        commit.intents = intents;
        commit.jobs = vec![JobOp::Finish {
            claim: job.claim(),
            outcome,
        }];
        self.send_commit(commit, AfterCommit::Job)
    }

    // ------------------------------------------------------------ actions (SPEC §7)

    /// Admit a user action; the store expands it into intents and enqueues
    /// their delivery, which runs as a job.
    pub(super) fn on_action(&mut self, action: ActionRequest, now: Timestamp) -> Vec<Command> {
        let mut commit = self.commit(now, Priority::Foreground);
        commit.intents = vec![IntentOp::Request(action)];
        commit.account_ops = vec![AccountOp::SetLastActivity(now)];
        let mut out = vec![self.send_commit(commit, AfterCommit::Action)];
        out.extend(self.note_activity(now));
        out
    }

    pub(super) fn on_modified(&mut self, command: CommandId, now: Timestamp) -> Vec<Command> {
        let Some(job) = self.take_job(command, |kind| matches!(kind, JobKind::Deliver(_))) else {
            return Vec::new();
        };
        if let Some(message) = job.kind().message() {
            self.relisted.remove(message);
        }
        let versions = job.delivery_versions();
        let intents = vec![IntentOp::Delivered {
            versions,
            at: now,
            by: job.attempt,
        }];
        vec![self.finish_job_with(&job, JobOutcome::Done, Vec::new(), intents, now)]
    }

    pub(super) fn on_imported(
        &mut self,
        command: CommandId,
        message: ImportedMessage,
        now: Timestamp,
    ) -> Vec<Command> {
        let expected = JobKind::Import(message.observation.id.clone());
        let Some(job) = self.take_job(command, |kind| *kind == expected) else {
            return Vec::new();
        };
        self.imported += 1;
        let refresh = self.note_label_ids(&message.observation.labels, now);
        let ops = vec![MessageOp::MarkImported {
            observation: message.observation,
            blob: message.blob,
            size: message.size,
            internal_date: message.internal_date,
            headers: Box::new(message.headers),
            facts: message.facts,
        }];
        let mut out = vec![self.finish_job(&job, JobOutcome::Done, ops, now)];
        out.extend(refresh);
        out
    }

    pub(super) fn on_fetched(
        &mut self,
        command: CommandId,
        message: MessageObservation,
        now: Timestamp,
    ) -> Vec<Command> {
        let expected = JobKind::Verify(message.id.clone());
        let Some(job) = self.take_job(command, |kind| *kind == expected) else {
            return Vec::new();
        };
        let refresh = self.note_label_ids(&message.labels, now);
        let mut out = vec![self.finish_job(
            &job,
            JobOutcome::Done,
            vec![MessageOp::Observe(message)],
            now,
        )];
        out.extend(refresh);
        out
    }

    pub(super) fn on_not_found(
        &mut self,
        command: CommandId,
        id: MessageId,
        now: Timestamp,
    ) -> Vec<Command> {
        let answers = |kind: &JobKind| match kind {
            JobKind::Import(m) | JobKind::Verify(m) | JobKind::Deliver(m) => *m == id,
            JobKind::BlobCleanup(_) | JobKind::RefreshDrafts | JobKind::SendSubmissions => false,
        };
        let Some(job) = self.take_job(command, answers) else {
            return Vec::new();
        };
        self.relisted.remove(&id);
        let ops = vec![MessageOp::Tombstone {
            id,
            evidence: DeletionEvidence::VerifiedMissing {
                no_later_than: self.state.cursor.unwrap_or(HistoryId(0)),
            },
        }];
        vec![self.finish_job(&job, JobOutcome::Done, ops, now)]
    }

    pub(super) fn on_blob_deleted(&mut self, command: CommandId, now: Timestamp) -> Vec<Command> {
        let Some(job) = self.take_job(command, |kind| matches!(kind, JobKind::BlobCleanup(_)))
        else {
            return Vec::new();
        };
        vec![self.finish_job(&job, JobOutcome::Done, Vec::new(), now)]
    }
}
