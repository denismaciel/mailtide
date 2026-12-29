//! History-expiry reconciliation and baseline capture on [`Engine`].

use crate::audit::{self, AuditProgress};
use crate::command::{Command, GmailRequest};
use crate::commit::{CursorMove, MessageOp};
use crate::gmail::ListPage;
use crate::ids::{CommandId, HistoryId, Timestamp};
use crate::quota::Priority;
use crate::reconcile::{ListScope, ReconcileProgress, ReconcileReason, ReconcileStep};
use crate::retry::{Retryable, RetryableFailure};
use crate::schedule::TimerKind;
use crate::state::SyncState;

use super::{AfterCommit, Engine, Waiting};

impl Engine {
    // ------------------------------------------------------------ reconciliation

    /// History is gone: reconcile, backing off if it keeps happening, so a
    /// baseline that expires at once can't make reconciliation spin.
    pub(super) fn history_expired(&mut self, now: Timestamp) -> Vec<Command> {
        self.expiries_in_row += 1;
        if self.expiries_in_row > 1 {
            let failure = RetryableFailure {
                class: Retryable::Transient,
                retry_after: None,
                detail: "history expired again".into(),
            };
            let seed = self.jitter_seed();
            let at = self.backoff.next(self.expiries_in_row, &failure, now, seed);
            self.delay_sync_until(at);
        }
        self.begin_reconcile(ReconcileReason::HistoryExpired, now)
    }

    pub(super) fn begin_reconcile(
        &mut self,
        reason: ReconcileReason,
        now: Timestamp,
    ) -> Vec<Command> {
        self.cancel_label_proofs();
        let progress = ReconcileProgress::begin(reason);
        let sync = match (reason, self.state.cursor) {
            (ReconcileReason::Bootstrap, None) => SyncState::Bootstrapping(progress),
            (ReconcileReason::Bootstrap, Some(_))
            | (ReconcileReason::HistoryExpired | ReconcileReason::Requested, _) => {
                SyncState::Reconciling(progress)
            }
        };
        self.change_sync(sync, now)
    }

    /// Commit a lifecycle change; continue reconciling once it applies.
    pub(super) fn change_sync(&mut self, sync: SyncState, now: Timestamp) -> Vec<Command> {
        if matches!(
            sync,
            SyncState::Reconciling(_) | SyncState::Bootstrapping(_)
        ) {
            self.abandon_active_audit(now);
        }
        self.state.sync = sync.clone();
        let mut commit = self.commit(now, Priority::Backfill);
        commit.sync = Some(sync);
        vec![self.send_commit(commit, AfterCommit::Reconcile)]
    }

    /// Abandon an active audit (`Listing` or `Sweep`) across reconciliation so
    /// stale page tokens and `mailtide_audit_seen` rows are cleaned up instead
    /// of resumed against the rebuilt mirror.
    pub(super) fn abandon_active_audit(&mut self, now: Timestamp) {
        let dropped_page = self.waiting.values().any(|w| *w == Waiting::AuditPage);
        self.waiting.retain(|_, w| *w != Waiting::AuditPage);
        let abandoned = matches!(
            self.state.audit_progress,
            Some(AuditProgress::Listing(_) | AuditProgress::Sweep(_))
        );
        if abandoned {
            self.state.audit_progress = Some(audit::cleanup(false));
            self.state.audit_schedule.pages_left = None;
        }
        if dropped_page || abandoned {
            let store_in_flight = self.waiting.values().any(|w| *w == Waiting::AuditStore);
            if self.audit.attempted && self.audit.next_run.is_none() && !store_in_flight {
                self.audit.attempted = false;
            } else if abandoned && self.audit.attempted {
                self.audit.next_run = Some(self.audit.next_run.map_or(now, |at| at.min(now)));
            }
        }
    }

    /// The same lifecycle with reconciliation moved to `progress`.
    pub(super) fn with_progress(&self, progress: ReconcileProgress) -> SyncState {
        match &self.state.sync {
            SyncState::Bootstrapping(_) => SyncState::Bootstrapping(progress),
            SyncState::Reconciling(_) | SyncState::Live | SyncState::Blocked { .. } => {
                SyncState::Reconciling(progress)
            }
        }
    }

    pub(super) fn continue_reconcile(
        &mut self,
        progress: &ReconcileProgress,
        now: Timestamp,
    ) -> Vec<Command> {
        if let Some(not_before) = self.sync_not_before {
            if now < not_before {
                return vec![self.schedule(TimerKind::Poll, not_before)];
            }
            self.sync_not_before = None;
        }
        match &progress.step {
            ReconcileStep::CaptureBaseline => {
                vec![self.list_labels(Priority::Backfill, Waiting::Labels, now)]
            }
            ReconcileStep::Enumerating { .. } => match progress.listing() {
                Some((scope, page_token)) => {
                    let request = GmailRequest::ListMessages {
                        scope: scope.clone(),
                        page_token: page_token.cloned(),
                    };
                    vec![self.gmail(request, Priority::Backfill, Waiting::Listing)]
                }
                None => self.finish_reconcile(progress, now),
            },
            ReconcileStep::Verifying { .. } => self.finish_reconcile(progress, now),
        }
    }

    pub(super) fn capturing_baseline(&self) -> bool {
        self.state
            .sync
            .reconcile()
            .is_some_and(|progress| progress.step == ReconcileStep::CaptureBaseline)
    }

    pub(super) fn on_profile(
        &mut self,
        command: CommandId,
        history_id: HistoryId,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::Baseline) {
            return Vec::new();
        }
        let Some(progress) = self.state.sync.reconcile().cloned() else {
            return Vec::new();
        };
        let progress = progress.with_baseline(history_id, std::mem::take(&mut self.label_ids));
        let sync = self.with_progress(progress);
        self.change_sync(sync, now)
    }

    pub(super) fn on_listed(
        &mut self,
        command: CommandId,
        page: ListPage,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::Listing) {
            return Vec::new();
        }
        self.sync_failures = 0;
        let Some(progress) = self.state.sync.reconcile().cloned() else {
            return Vec::new();
        };
        let (Some(baseline), Some((scope, _))) = (progress.baseline(), progress.listing()) else {
            return Vec::new();
        };
        let scope = scope.clone();
        if scope == ListScope::All {
            self.discovered += u64::try_from(page.messages.len()).unwrap_or(0);
        }
        let messages = page
            .messages
            .into_iter()
            .map(|(id, thread_id)| MessageOp::Listed {
                id,
                thread_id,
                scope: scope.clone(),
                baseline,
            })
            .collect();
        let sync = self.with_progress(progress.after_page(page.next_page_token));
        self.state.sync = sync.clone();
        let mut commit = self.commit(now, Priority::Backfill);
        commit.messages = messages;
        commit.sync = Some(sync);
        vec![self.send_commit(commit, AfterCommit::Reconcile)]
    }

    pub(super) fn finish_reconcile(
        &mut self,
        progress: &ReconcileProgress,
        now: Timestamp,
    ) -> Vec<Command> {
        let Some(baseline) = progress.baseline() else {
            return vec![self.list_labels(Priority::Backfill, Waiting::Labels, now)];
        };
        let to = self
            .state
            .cursor
            .map_or(baseline, |cursor| cursor.max(baseline));
        let mut commit = self.commit(now, Priority::Backfill);
        commit.messages = vec![MessageOp::FinishReconcile { baseline }];
        commit.cursor = Some(CursorMove {
            expected: self.state.cursor,
            to,
        });
        commit.sync = Some(SyncState::Live);
        vec![self.send_commit(commit, AfterCommit::ReconcileDone(to))]
    }
}
