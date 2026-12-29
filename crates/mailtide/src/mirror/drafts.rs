//! Draft index rules and queries on [`AccountMirror`] (SPEC §7a).

use std::collections::BTreeSet;

use crate::commit::{Commit, JobPlan, MessageOp};
use crate::drafts::{
    self, DraftEffects, DraftOp, DraftRecorded, DraftView, DraftWrite, Reconciled, SendEnd,
};
use crate::gmail::MessageObservation;
use crate::ids::{DraftId, MessageId, ThreadId, Timestamp};
use crate::jobs::{Job, JobKind, JobState, NewJob};
use crate::quota::Priority;
use crate::revision::StateSeq;

use super::{AccountMirror, Content, MessageRecord};

impl AccountMirror {
    // ------------------------------------------------------------ drafts (SPEC §7a)

    /// What the draft rules make of one message operation, applied just
    /// before: `existed` says whether its row was there before; `now` is
    /// when a listing that needs no delay is due.
    pub(super) fn draft_rules(
        &mut self,
        op: &MessageOp,
        existed: bool,
        was_imported: bool,
        now: Timestamp,
    ) -> DraftEffects {
        match op {
            MessageOp::Observe(MessageObservation { id, .. })
            | MessageOp::PatchLabels { id, .. } => match self.messages.get(id) {
                Some(record) if !existed => {
                    drafts::on_new_message(&self.drafts, id, &record.labels)
                }
                Some(_) | None => DraftEffects::default(),
            },
            MessageOp::MarkImported {
                observation, facts, ..
            } => {
                let mut effects = if existed {
                    DraftEffects::default()
                } else {
                    drafts::on_new_message(&self.drafts, &observation.id, &observation.labels)
                };
                // Only a first import: an older message imported again
                // must not settle a later send.
                if was_imported {
                    return effects;
                }
                let settled = drafts::on_import(
                    &mut self.drafts,
                    &observation.id,
                    &observation.thread_id,
                    &observation.labels,
                    // The import's facts carry the X-Mailtide-Id; an import
                    // whose extractor gave up has none, and its send ends
                    // unconfirmed after the grace period (never resent).
                    facts.as_ref().map(|f| f.tracking_id.as_deref()),
                );
                effects.changes.extend(settled.changes);
                effects.changed |= settled.changed;
                effects
            }
            MessageOp::Tombstone { id, .. } => drafts::on_tombstone(&mut self.drafts, id),
            // History was lost: draft changes in that window left no
            // record. Listed at once (no saves to coalesce), so a first run
            // does not wait out the delay for its drafts.
            MessageOp::FinishReconcile { .. } => {
                self.enqueue_draft_refresh(now);
                DraftEffects {
                    changed: true,
                    ..DraftEffects::default()
                }
            }
            MessageOp::Listed { .. } => DraftEffects::default(),
        }
    }

    /// Log a draft rule's entries at `seq`, bump the draft generation if
    /// the index changed, and enqueue a listing due at `due` if asked.
    pub(super) fn draft_effects(&mut self, effects: DraftEffects, due: Timestamp, seq: StateSeq) {
        for change in effects.changes {
            self.log.push((seq, change));
        }
        if effects.changed {
            self.record.drafts_generation += 1;
        }
        if effects.refresh {
            self.enqueue_draft_refresh(due);
        }
        if let Some(at) = effects.refresh_at {
            self.enqueue_draft_refresh(at);
        }
    }

    /// Stale listings in a row before this commit's listing, read before
    /// its job finishes.
    pub(super) fn refresh_attempts(&self, commit: &Commit) -> u32 {
        commit
            .claim
            .as_ref()
            .filter(|claim| claim.kind == JobKind::RefreshDrafts)
            .and_then(|claim| self.jobs.get(&claim.kind))
            .map_or(0, |job| job.failed_attempts)
    }

    /// A row without a token whose current message is already imported
    /// takes the token Gmail's copy carries (a listing re-pointed it at a
    /// message imported before the listing, so no import will tell it).
    pub(super) fn tokens_from_imports(&mut self) {
        for record in self.drafts.values_mut().filter(|r| r.tracking_id.is_none()) {
            if let Some(MessageRecord {
                content: Content::Imported(stored),
                ..
            }) = self.messages.get(&record.message)
            {
                record.tracking_id = stored.facts.as_ref().and_then(|f| f.tracking_id.clone());
            }
        }
    }

    /// Ask for a listing due at `due`. A waiting listing due earlier keeps
    /// its time; one due later is brought forward (a send whose request
    /// has certainly ended must not wait for a backed-off listing). A
    /// running one is left alone: its listing re-asks for any send still
    /// unsettled (`DraftEffects::refresh_at`).
    pub(super) fn enqueue_draft_refresh(&mut self, due: Timestamp) {
        if let Some(Job {
            state: JobState::Ready { due_at },
            ..
        }) = self.jobs.get_mut(&JobKind::RefreshDrafts)
        {
            *due_at = (*due_at).min(due);
            return;
        }
        self.enqueue(&NewJob {
            kind: JobKind::RefreshDrafts,
            priority: Priority::Live,
            due_at: due,
        });
    }

    /// Apply one draft operation; `false` if the listing was not applied
    /// (another follows at the plan's `draft_refresh_due_at`). A listed
    /// draft whose message the mirror has never seen gets a verification,
    /// as an unknown message in history does: listings are not snapshots,
    /// and the draft list is one more place to learn of a message.
    pub(super) fn apply_draft(
        &mut self,
        op: &DraftOp,
        plan: &JobPlan,
        attempts: u32,
        seq: StateSeq,
    ) -> bool {
        let retry_at = plan.draft_refresh_due_at;
        match op {
            DraftOp::Reconcile(listing) => {
                let unknown: Vec<MessageId> = listing
                    .listed
                    .iter()
                    .map(|draft| &draft.message)
                    .filter(|m| {
                        !self.messages.contains_key(*m) && !self.tombstones.contains_key(*m)
                    })
                    .cloned()
                    .collect();
                let tombstones = &self.tombstones;
                match drafts::reconcile(
                    &mut self.drafts,
                    listing,
                    self.record.drafts_generation,
                    |message| tombstones.contains_key(message),
                    self.record.cursor,
                ) {
                    Reconciled::Applied(effects) => {
                        self.draft_effects(effects, retry_at, seq);
                        self.tokens_from_imports();
                        for message in unknown {
                            self.enqueue(&NewJob {
                                kind: JobKind::Verify(message),
                                priority: Priority::Live,
                                due_at: plan.verify_due_at,
                            });
                        }
                        true
                    }
                    // Listed again soon, then at the periodic interval once
                    // a few listings in a row were stale.
                    Reconciled::Stale => {
                        let attempts = attempts.saturating_add(1);
                        let due_at = if attempts >= drafts::STALE_LISTINGS {
                            listing.claimed_at.plus(listing.every)
                        } else {
                            retry_at
                        };
                        self.jobs.entry(JobKind::RefreshDrafts).or_insert(Job {
                            kind: JobKind::RefreshDrafts,
                            priority: Priority::Live,
                            failed_attempts: attempts,
                            state: JobState::Ready { due_at },
                        });
                        false
                    }
                }
            }
        }
    }

    /// Record what mailtide's own draft call learned, outside any engine
    /// (like [`Self::admit_action`]): a draft save must survive a sync
    /// superseding another. The index changes, its feed entries and any
    /// listing it asks for land together.
    pub fn record_draft(&mut self, write: &DraftWrite, now: Timestamp) -> DraftRecorded {
        use crate::submission::TokenOwner;
        let reservation = match write {
            DraftWrite::BeginSend { draft, .. } => self
                .drafts
                .get(draft)
                .and_then(|record| record.tracking_id.as_ref())
                .map(|token| (token.clone(), TokenOwner::Draft(draft.clone()))),
            _ => None,
        };
        if let Some((token, owner)) = &reservation
            && self
                .send_tokens
                .get(token)
                .is_some_and(|existing| existing != owner)
        {
            return DraftRecorded::TokenConflict;
        }
        let (outcome, effects) = drafts::record(&mut self.drafts, write, now, self.record.cursor);
        if matches!(
            write,
            DraftWrite::EndSend {
                end: SendEnd::Changed { .. },
                ..
            }
        ) && outcome == DraftRecorded::Done
        {
            self.tokens_from_imports();
        }
        if matches!(outcome, DraftRecorded::Started { .. })
            && let Some((token, owner)) = reservation
        {
            self.send_tokens.insert(token, owner);
        }
        let due = match write {
            DraftWrite::Stale { refresh_at, .. } => *refresh_at,
            DraftWrite::Refresh { at } => *at,
            DraftWrite::Saved { .. }
            | DraftWrite::Removed { .. }
            | DraftWrite::BeginSend { .. }
            | DraftWrite::EndSend { .. } => now,
        };
        if !effects.changes.is_empty() {
            self.seq = StateSeq(self.seq.0 + 1);
        }
        let seq = self.seq;
        self.draft_effects(effects, due, seq);
        // The message mailtide just sent exists: fetch it if the mirror
        // has not seen it, rather than rely on history alone (a window of
        // it may have expired) or a listing (not a snapshot).
        if let DraftWrite::EndSend {
            end: SendEnd::Sent { message, .. },
            ..
        } = write
            && !self.messages.contains_key(message)
            && !self.tombstones.contains_key(message)
        {
            self.enqueue(&NewJob {
                kind: JobKind::Verify(message.clone()),
                priority: Priority::Live,
                due_at: now,
            });
        }
        outcome
    }

    /// How hosts see a draft.
    #[must_use]
    pub fn draft_view(&self, id: &DraftId) -> Option<DraftView> {
        self.drafts
            .get(id)
            .map(|record| record.view(self.rfc822_message_id(&record.message)))
    }

    /// Up to `limit` drafts after `after`, in draft id order.
    #[must_use]
    pub fn draft_views(&self, after: Option<&DraftId>, limit: u32) -> Vec<DraftView> {
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        self.drafts
            .values()
            .filter(|record| after.is_none_or(|after| &record.id > after))
            .take(limit)
            .map(|record| record.view(self.rfc822_message_id(&record.message)))
            .collect()
    }

    /// Drafts belonging to any of `thread_ids`, in draft id order.
    #[must_use]
    pub fn draft_views_for_threads(&self, thread_ids: &[ThreadId]) -> Vec<DraftView> {
        if thread_ids.is_empty() {
            return Vec::new();
        }
        let wanted: BTreeSet<&ThreadId> = thread_ids.iter().collect();
        self.drafts
            .values()
            .filter(|record| wanted.contains(&record.thread_id))
            .map(|record| record.view(self.rfc822_message_id(&record.message)))
            .collect()
    }

    /// The Message-ID Gmail's stored copy of `message` carries, once
    /// imported.
    fn rfc822_message_id(&self, message: &MessageId) -> Option<String> {
        match &self.messages.get(message)?.content {
            Content::Imported(stored) => stored.headers.rfc822_message_id.clone(),
            Content::Pending | Content::ImportedUnloaded => None,
        }
    }
}
