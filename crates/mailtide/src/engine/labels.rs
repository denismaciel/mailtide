//! Label definition refresh, verification proofs, and recheck scheduling on [`Engine`].

use crate::command::{Command, GmailRequest};
use crate::commit::{AccountOp, LabelOp};
use crate::gmail::Label;
use crate::ids::{CommandId, LabelId, Timestamp};
use crate::jobs::JobOutcome;
use crate::labels::LabelSet;
use crate::quota::Priority;
use crate::retry::{Blocking, Failure, Retryable, RetryableFailure};
use crate::schedule::{self, TimerKind};

use super::{AfterCommit, Engine, LABEL_PROOF_LIMIT, LabelProof, Waiting};

impl Engine {
    pub(super) fn on_labels_listed(
        &mut self,
        waiting: Waiting,
        labels: Vec<Label>,
        generation: u64,
        stored_user_labels: Vec<LabelId>,
        now: Timestamp,
    ) -> Vec<Command> {
        if !crate::mirror::complete_listing(&labels) {
            return self.invalid_label_listing(waiting, now);
        }
        let listed: LabelSet = labels.iter().map(|label| label.id.clone()).collect();
        let omitted: Vec<_> = stored_user_labels
            .into_iter()
            .filter(|id| !listed.contains(id))
            .collect();
        self.labels.proof = Some(LabelProof {
            labels,
            generation,
            reconciling: waiting == Waiting::Labels,
            remaining: omitted.iter().take(LABEL_PROOF_LIMIT).cloned().collect(),
            retained: omitted.into_iter().collect(),
            removed: LabelSet::new(),
            unproved: LabelSet::new(),
            not_before: None,
        });
        self.continue_label_proofs(now)
    }

    pub(super) fn continue_label_proofs(&mut self, now: Timestamp) -> Vec<Command> {
        let Some(mut proof) = self.labels.proof.take() else {
            return Vec::new();
        };
        let priority = if proof.reconciling {
            Priority::Backfill
        } else {
            Priority::Live
        };
        if let Some(id) = proof.remaining.pop_front() {
            self.labels.proof = Some(proof);
            return vec![self.gmail(
                GmailRequest::GetLabel { id: id.clone() },
                priority,
                Waiting::LabelProof(id),
            )];
        }

        let mut listed = proof.retained;
        listed.extend(proof.labels.iter().map(|label| label.id.clone()));
        let reconcile_labels = proof
            .reconciling
            .then(|| proof.labels.iter().map(|label| label.id.clone()).collect());
        let mut commit = self.commit(now, priority);
        commit.labels = vec![LabelOp::ReplaceAll {
            labels: proof.labels,
            generation: proof.generation,
            at: now,
            removed: proof.removed,
        }];
        commit.account_ops = vec![AccountOp::SetLabelsRefreshedAt(now)];
        vec![self.send_commit(
            commit,
            AfterCommit::Listing {
                listed,
                listed_at: now,
                reconcile_labels,
                unproved: proof.unproved,
            },
        )]
    }

    pub(super) fn on_label_fetched(&mut self, command: CommandId, now: Timestamp) -> Vec<Command> {
        if !matches!(self.waiting.get(&command), Some(Waiting::LabelProof(_))) {
            return Vec::new();
        }
        let waiting = if self
            .labels
            .proof
            .as_ref()
            .is_some_and(|proof| proof.reconciling)
        {
            Waiting::Labels
        } else {
            Waiting::LabelRefresh
        };
        // One live label disproves the whole listing, including earlier proofs.
        self.invalid_label_listing(waiting, now)
    }

    pub(super) fn on_label_proof_failed(
        &mut self,
        id: LabelId,
        failure: &Failure,
        now: Timestamp,
    ) -> Vec<Command> {
        match failure {
            Failure::NotFound => {
                if let Some(proof) = self.labels.proof.as_mut() {
                    proof.retained.remove(&id);
                    proof.removed.insert(id);
                }
                self.continue_label_proofs(now)
            }
            Failure::Retryable(failure) => {
                let mut out = self.cool_down(failure, now);
                if self.cooling_down(now) {
                    if let Some(proof) = self.labels.proof.as_mut() {
                        proof.remaining.push_front(id);
                    }
                    return out;
                }
                if let Some(proof) = self.labels.proof.as_mut() {
                    proof.unproved.insert(id);
                }
                out.extend(self.continue_label_proofs(now));
                out
            }
            Failure::Blocking(failure) if matches!(failure.class, Blocking::Account(_)) => {
                self.cancel_label_proofs();
                self.block(failure.clone(), now)
            }
            Failure::Blocking(_) => self.continue_label_proofs(now),
        }
    }

    pub(super) fn cancel_label_proofs(&mut self) {
        self.labels.proof = None;
        self.waiting
            .retain(|_, waiting| !matches!(waiting, Waiting::LabelProof(_)));
    }

    pub(super) fn invalid_label_listing(
        &mut self,
        waiting: Waiting,
        now: Timestamp,
    ) -> Vec<Command> {
        self.label_listing_failures += 1;
        let failure = RetryableFailure {
            class: Retryable::Transient,
            retry_after: None,
            detail: "incomplete label listing".into(),
        };
        let mut out = self.retry(waiting, &failure, now);
        out.extend(self.listing_ended(now));
        out
    }

    /// Gmail listed the label definitions (for a refresh or a
    /// reconciliation) and the store applied them: adopt them and plan the
    /// next refresh.
    pub(super) fn labels_listed(
        &mut self,
        listed: LabelSet,
        listed_at: Timestamp,
        now: Timestamp,
    ) -> Vec<Command> {
        self.state.labels_refreshed_at = Some(
            self.state
                .labels_refreshed_at
                .map_or(listed_at, |at| at.max(listed_at)),
        );
        let refresh = &mut self.labels;
        refresh.failures = 0;
        refresh.not_before = None;
        let asked = std::mem::take(&mut refresh.asking);
        refresh
            .unlisted
            .extend(asked.into_iter().filter(|id| !listed.contains(id)));
        refresh.unlisted.retain(|id| !listed.contains(id));
        refresh.unknown.retain(|id| !listed.contains(id));
        let interval = self.config.label_refresh;
        let mut due = schedule::label_refresh_due(Some(listed_at), now, interval);
        // Ids seen while this listing was in flight may postdate it: ask
        // once more for those it lacks.
        if !refresh.unknown.is_empty() {
            due = due.min(schedule::unknown_label_refresh(
                Some(listed_at),
                now,
                interval,
            ));
        }
        refresh.due = Some(due);
        self.state.label_ids = listed;
        vec![self.schedule(TimerKind::Labels, due)]
    }

    /// A label listing commit was fenced out by a local label write: keep
    /// parked deliveries held without consuming `relisted`, restore asked
    /// unknown ids, and promptly schedule a replacement listing.
    pub(super) fn listing_fenced(&mut self, reconciling: bool, now: Timestamp) -> Vec<Command> {
        let asked = std::mem::take(&mut self.labels.asking);
        self.labels.unknown.extend(asked);
        for (_, sent) in &mut self.parked {
            *sent = false;
        }
        if reconciling && self.capturing_baseline() {
            return self.resume_sync(now);
        }
        self.labels.due = Some(now);
        self.pump_labels(now)
    }

    /// A label listing commit applied: adopt its definitions, clear
    /// `relisted` for any parked delivery whose doubtful add failed proof
    /// transiently without a cooldown, advance reconciliation if applicable,
    /// and release parked deliveries.
    pub(super) fn listing_applied(
        &mut self,
        listed: LabelSet,
        listed_at: Timestamp,
        reconcile_labels: Option<Vec<LabelId>>,
        unproved: &LabelSet,
        now: Timestamp,
    ) -> Vec<Command> {
        let mut out = self.labels_listed(listed, listed_at, now);
        if !unproved.is_empty() {
            for (job, sent) in &self.parked {
                if !*sent {
                    continue;
                }
                if let crate::jobs::JobKind::Deliver(message) = job.kind()
                    && self.relisted.get(&message).is_some_and(|versions| {
                        versions.iter().any(|v| unproved.contains(&v.label))
                    })
                {
                    self.relisted.remove(&message);
                }
            }
        }
        if let Some(ids) = reconcile_labels
            && self.capturing_baseline()
        {
            self.label_ids = ids;
            out.push(self.gmail(
                GmailRequest::GetProfile,
                Priority::Backfill,
                Waiting::Baseline,
            ));
        }
        out.extend(self.listing_ended(now));
        out
    }

    /// Label ids the stored definitions lack ask for a refresh soon: one
    /// per batch, at most once per [`schedule::UNKNOWN_LABEL_GAP`].
    pub(super) fn note_label_ids<'a>(
        &mut self,
        ids: impl IntoIterator<Item = &'a LabelId>,
        now: Timestamp,
    ) -> Vec<Command> {
        let mut fresh = false;
        for id in ids {
            let refresh = &mut self.labels;
            if !self.state.label_ids.contains(id)
                && !refresh.asking.contains(id)
                && !refresh.unlisted.contains(id)
            {
                fresh |= refresh.unknown.insert(id.clone());
            }
        }
        if !fresh {
            return Vec::new();
        }
        let at = schedule::unknown_label_refresh(
            self.state.labels_refreshed_at,
            now,
            self.config.label_refresh,
        );
        let at = self
            .labels
            .not_before
            .map_or(at, |not_before| at.max(not_before));
        self.labels.due = Some(self.labels.due.map_or(at, |due| due.min(at)));
        self.pump_labels(now)
    }

    /// Labels a delivery was refused for, which may be deleted. A held job
    /// needs a prompt answer. Other rechecks share the unknown-label gap.
    pub(super) fn recheck_labels(&mut self, ids: LabelSet, now: Timestamp) -> Vec<Command> {
        if ids.is_empty() {
            return Vec::new();
        }
        self.labels.unlisted.retain(|id| !ids.contains(id));
        self.labels.unknown.extend(ids);
        let parked = !self.parked.is_empty();
        let requested = if parked {
            now
        } else {
            schedule::label_refresh_due(self.labels.last_sent, now, schedule::UNKNOWN_LABEL_GAP)
        };
        let at = self
            .labels
            .not_before
            .map_or(requested, |not_before| requested.max(not_before));
        self.labels.due = Some(self.labels.due.map_or(at, |due| due.min(at)));
        self.pump_labels(now)
    }

    /// Send the refresh if it is due; otherwise wake when it is.
    pub(super) fn pump_labels(&mut self, now: Timestamp) -> Vec<Command> {
        if self.labels.proof.is_some() {
            let proving = self
                .waiting
                .values()
                .any(|w| matches!(w, Waiting::LabelProof(_)));
            if proving || self.cooling_down(now) {
                return Vec::new();
            }
            if let Some(not_before) = self.labels.proof.as_ref().and_then(|p| p.not_before) {
                if not_before > now {
                    return vec![self.schedule(TimerKind::Labels, not_before)];
                }
                if let Some(proof) = self.labels.proof.as_mut() {
                    proof.not_before = None;
                }
            }
            return self.continue_label_proofs(now);
        }
        let listing = self
            .waiting
            .values()
            .any(|w| matches!(w, Waiting::Labels | Waiting::LabelRefresh))
            || self
                .after
                .values()
                .any(|a| matches!(a, AfterCommit::Listing { .. }));
        // A listing in flight plans the next one when it returns.
        if listing || self.capturing_baseline() {
            return Vec::new();
        }
        let Some(due) = self.labels.due else {
            return Vec::new();
        };
        let due = self.labels.not_before.map_or(due, |at| due.max(at));
        if due > now {
            return vec![self.schedule(TimerKind::Labels, due)];
        }
        // Gmail asked us to slow down: `CooldownOver` comes back here.
        if self.cooling_down(now) {
            return Vec::new();
        }
        self.labels.due = None;
        vec![self.list_labels(Priority::Live, Waiting::LabelRefresh, now)]
    }

    /// `labels.list`, remembering which unknown ids it is sent for.
    pub(super) fn list_labels(
        &mut self,
        priority: Priority,
        waiting: Waiting,
        now: Timestamp,
    ) -> Command {
        self.labels.last_sent = Some(now);
        let unknown = std::mem::take(&mut self.labels.unknown);
        self.labels.asking.extend(unknown);
        // Reconciliation's listing replaces a refresh in flight: two
        // listings answered out of order could apply the older last.
        if waiting == Waiting::Labels {
            self.cancel_label_proofs();
            self.waiting.retain(|_, w| *w != Waiting::LabelRefresh);
        }
        for (_, sent) in &mut self.parked {
            *sent = true;
        }
        self.gmail(GmailRequest::ListLabels, priority, waiting)
    }

    /// A label listing ended (applied, failed or refused): the deliveries
    /// held for it go again (finishing their job lets the store enqueue
    /// their pending changes, minus those on a label the listing removed).
    /// Those held since it was sent wait for the next listing, sent now.
    pub(super) fn listing_ended(&mut self, now: Timestamp) -> Vec<Command> {
        if self.stopped.is_some() {
            return Vec::new();
        }
        let (released, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.parked)
            .into_iter()
            .partition(|(_, sent)| *sent);
        self.parked = held;
        let mut out: Vec<Command> = released
            .into_iter()
            .map(|(job, _)| self.finish_job(&job, JobOutcome::Done, Vec::new(), now))
            .collect();
        if !self.parked.is_empty() {
            self.labels.due = Some(now);
            out.extend(self.pump_labels(now));
        }
        out
    }

    /// A listing didn't happen: the ids it was sent for are unknown again.
    pub(super) fn label_listing_failed(&mut self) {
        self.cancel_label_proofs();
        let asked = std::mem::take(&mut self.labels.asking);
        self.labels.unknown.extend(asked);
    }

    /// Retry a refresh no sooner than `at`, without blocking anything else.
    pub(super) fn retry_labels_at(&mut self, at: Timestamp) -> Command {
        self.labels.not_before = Some(at);
        self.labels.due = Some(at);
        self.schedule(TimerKind::Labels, at)
    }

    /// Gmail refused a refresh for good: mail sync goes on, and the next
    /// periodic refresh tries again. The ids it was sent for ask no more.
    pub(super) fn label_refresh_refused(&mut self, now: Timestamp) -> Vec<Command> {
        self.cancel_label_proofs();
        let asked = std::mem::take(&mut self.labels.asking);
        self.labels.unlisted.extend(asked);
        vec![self.retry_labels_at(now.plus(self.config.label_refresh))]
    }
}
