//! The invariants of SPEC §9 as executable checks with structured evidence
//! (review #19), shared by unit tests, the simulator and store conformance.
//!
//! Checks run over [`AccountMirror`] snapshots taken before and after a
//! commit. Convergence (I9) is checked by the simulator against its own
//! ground truth.

use std::collections::BTreeMap;

use crate::commit::{Commit, CommitOutcome, LabelOp, MessageOp};
use crate::ids::{DraftId, HistoryId, LabelId, MessageId};
use crate::jobs::{AttemptId, JobKind, JobOp, JobState};
use crate::mirror::{AccountMirror, Content};
use crate::outbox::{ActionRequest, IntentOp, IntentState, IntentVersion};
use crate::quota::Priority;
use crate::revision::{FeedCursor, Retention, StateSeq};
use crate::submission::SubmissionKey;

/// An invariant that doesn't hold, with its evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    /// I1: the cursor moved in a commit that didn't move it, or was rejected.
    CursorMovedWithoutCommit {
        /// Before.
        before: Option<HistoryId>,
        /// After.
        after: Option<HistoryId>,
    },
    /// I2: the cursor went backwards.
    CursorRegressed {
        /// Before.
        before: HistoryId,
        /// After.
        after: HistoryId,
    },
    /// I3: a message's checkpoint went backwards.
    CheckpointRegressed {
        /// The message.
        message: MessageId,
        /// Before.
        before: HistoryId,
        /// After.
        after: HistoryId,
    },
    /// I3: a trusted (non-unverified) row's labels disagree with Gmail at its
    /// checkpoint or committed cursor (checked by the simulator).
    TrustedLabelsDiverged {
        /// The message.
        message: MessageId,
        /// The row's checkpoint, if any.
        checkpoint: Option<HistoryId>,
        /// What differed.
        difference: String,
    },
    /// I5: a tombstoned message exists again.
    Resurrected {
        /// The message.
        message: MessageId,
    },
    /// I5, as a purge needs it: a message is tombstoned while Gmail still
    /// has it. Only Gmail's evidence (a `messagesDeleted` record, a 404)
    /// may make a tombstone, so this never holds.
    TombstoneOfLiveMessage {
        /// The message.
        message: MessageId,
    },
    /// A purge deleted a message that was not in trash or spam (or the bin
    /// being emptied) in Gmail at the moment of the delete
    /// (`docs/features/purge.md`).
    PurgedOutsideTrashOrSpam {
        /// The message.
        message: MessageId,
    },
    /// I6: a message without content has no import job.
    MissingImportJob {
        /// The message.
        message: MessageId,
    },
    /// I6: an unverified message has no live verification (or pending import) job.
    MissingVerifyJob {
        /// The message.
        message: MessageId,
    },
    /// I6: a delivered intent has no live verification job to confirm it.
    MissingConfirmationJob {
        /// The message.
        message: MessageId,
        /// The label.
        label: LabelId,
    },
    /// I7: a delivered intent settled or changed without a tombstone,
    /// `forget_label`, higher-version `Request`, or post-delivery `Verify`
    /// `Observe` (`claim.attempt > intent.attempt`).
    PrematureIntentSettlement {
        /// The message.
        message: MessageId,
        /// The label.
        label: LabelId,
        /// The delivery's attempt id.
        attempt: AttemptId,
    },
    /// I8: an intent's version went backwards.
    IntentVersionRegressed {
        /// The message.
        message: MessageId,
        /// The label.
        label: LabelId,
        /// Before.
        before: IntentVersion,
        /// After.
        after: IntentVersion,
    },
    /// I8: an intent was mutated without a matching version in `Delivered`/`Block`
    /// or a `Request` admission (e.g. an older delivery/block mutated a higher version).
    StaleIntentMutation {
        /// The message.
        message: MessageId,
        /// The label.
        label: LabelId,
        /// The intent's version before or after the illegal mutation.
        version: IntentVersion,
    },
    /// Outside a claim's finish, a job's class went down (a user's raise,
    /// SPEC §6.4, was lost).
    PriorityLowered {
        /// The job.
        job: JobKind,
        /// Before.
        before: Priority,
        /// After.
        after: Priority,
    },
    /// I9: the mirror differs from Gmail after faults healed.
    NotConverged {
        /// A message whose state differs.
        message: MessageId,
        /// What differs.
        difference: String,
    },
    /// The change feed read in pages of random limits differs from the log
    /// it pages through, or a page held more than its limit.
    FeedPagesDiverged {
        /// How many entries the reader had read.
        read: u64,
        /// What differs.
        difference: String,
    },
    /// A compaction cut off a consumer that was live: it removed entries
    /// the consumer had not acknowledged.
    ConsumerCutOff {
        /// The consumer.
        consumer: String,
        /// Its position.
        at: FeedCursor,
        /// The floor after the compaction.
        floor: StateSeq,
    },
    /// After a compaction, the log still holds a commit every live
    /// consumer (and the explicit bound, if any) had passed.
    AcknowledgedEntriesKept {
        /// The last commit every live consumer had passed.
        acknowledged: StateSeq,
        /// A commit at or before it still in the log.
        kept: StateSeq,
    },
    /// A label listing took a label off a row whose message still has it
    /// in Gmail (the simulator checks it: an empty or truncated listing is
    /// no proof of a deletion).
    LiveLabelStripped {
        /// The message.
        message: MessageId,
        /// The label.
        label: LabelId,
    },
    /// Two label definitions share an id.
    DuplicateLabel {
        /// The id.
        label: LabelId,
    },
    /// A message row carries a label remembered as deleted (SPEC §6.6).
    DeletedLabelOnMessage {
        /// The message.
        message: MessageId,
        /// The label.
        label: LabelId,
    },
    /// An intent names a label remembered as deleted.
    DeletedLabelInIntent {
        /// The intent's message.
        message: MessageId,
        /// The label.
        label: LabelId,
    },
    /// Two draft rows name the same message (a message belongs to at
    /// most one draft).
    MessageInTwoDrafts {
        /// The message.
        message: MessageId,
        /// The drafts naming it.
        drafts: Vec<DraftId>,
    },
    /// A draft row's key and its id differ.
    DraftKeyMismatch {
        /// The key.
        draft: DraftId,
    },
    /// A send of a draft was issued while an earlier send of it had been,
    /// or could still be, applied (checked by the simulator, which does not
    /// rely on Gmail refusing a second send).
    DraftSentTwice {
        /// The draft.
        draft: DraftId,
    },
    /// A raw submission was dispatched on the wire more than once after an
    /// earlier dispatch was applied or had an unknown outcome (checked by the
    /// simulator).
    SubmissionSentTwice {
        /// The submission key.
        key: SubmissionKey,
    },
    /// A draft entry of the feed is not true of Gmail: a `DraftSent` naming
    /// a message not sent from that draft, or a `DraftRemoved` for a draft
    /// Gmail still has (checked by the simulator).
    DraftFeedUntrue {
        /// The entry.
        entry: String,
    },
    /// A rejected commit changed something.
    RejectedCommitChangedState,
    /// A facts refresh changed more than a message's facts and raw size, or
    /// added or removed a message (SPEC §10.3).
    RefreshChangedMore {
        /// The message, if one row changed beyond its facts.
        message: Option<MessageId>,
    },
    /// The stored lifecycle and cursor no longer form a valid snapshot.
    InvalidState(crate::state::InvalidSnapshot),
}

/// Check what a single commit may break.
#[must_use]
pub fn check_commit(
    before: &AccountMirror,
    after: &AccountMirror,
    commit: &Commit,
    outcome: &CommitOutcome,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    match outcome {
        CommitOutcome::Rejected(_) => {
            if before != after {
                violations.push(Violation::RejectedCommitChangedState);
            }
            return violations;
        }
        CommitOutcome::Applied { .. } => {}
    }
    if let Err(invalid) = after.snapshot().validate() {
        violations.push(Violation::InvalidState(invalid));
    }
    if commit.cursor.is_none() && before.record.cursor != after.record.cursor {
        violations.push(Violation::CursorMovedWithoutCommit {
            before: before.record.cursor,
            after: after.record.cursor,
        });
    }
    if let (Some(b), Some(a)) = (before.record.cursor, after.record.cursor)
        && a < b
    {
        violations.push(Violation::CursorRegressed {
            before: b,
            after: a,
        });
    }
    let finished: Vec<&JobKind> = commit
        .claim
        .iter()
        .map(|claim| &claim.kind)
        .chain(commit.jobs.iter().filter_map(|op| match op {
            JobOp::Finish { claim, .. } => Some(&claim.kind),
            JobOp::Enqueue(_) => None,
        }))
        .collect();
    violations.extend(lowered(before, after, &finished));
    for (id, record) in &after.messages {
        if let (Some(old), Some(new)) = (
            before.messages.get(id).and_then(|r| r.checkpoint),
            record.checkpoint,
        ) && new < old
        {
            violations.push(Violation::CheckpointRegressed {
                message: id.clone(),
                before: old,
                after: new,
            });
        }
    }
    violations.extend(check_intent_transitions(before, after, commit));
    violations.extend(check_state(after));
    violations
}

/// Check I7 and I8 across an applied commit:
/// - I7: `Delivered` intents settle only via `Tombstone`, `forget_label`,
///   higher-version `Request`, or `Verify` `Observe` with
///   `claim.attempt > intent.attempt`.
/// - I8: intent versions never regress, and older `Delivered`/`Block` ops
///   never mutate higher-version intents (nor fabricate missing intents).
fn check_intent_transitions(
    before: &AccountMirror,
    after: &AccountMirror,
    commit: &Commit,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    for ((message, label), old) in &before.intents {
        match after.intents.get(&(message.clone(), label.clone())) {
            None => {
                if let IntentState::Delivered { attempt, .. } = old.state
                    && !delivered_settlement_allowed(after, commit, message, label, attempt)
                {
                    violations.push(Violation::PrematureIntentSettlement {
                        message: message.clone(),
                        label: label.clone(),
                        attempt,
                    });
                }
            }
            Some(new) => {
                if let Some(violation) =
                    check_intent_update(before, after, old, new, message, label, commit)
                {
                    violations.push(violation);
                }
            }
        }
    }
    for ((message, label), new) in &after.intents {
        if before
            .intents
            .contains_key(&(message.clone(), label.clone()))
        {
            continue;
        }
        if !request_targets(before, after, commit, message, label)
            || !matching_state_for_version(new, message, label, commit)
        {
            violations.push(Violation::StaleIntentMutation {
                message: message.clone(),
                label: label.clone(),
                version: new.version,
            });
        }
    }
    violations
}

fn request_targets(
    before: &AccountMirror,
    after: &AccountMirror,
    commit: &Commit,
    message: &MessageId,
    label: &LabelId,
) -> bool {
    let thread_id = before
        .messages
        .get(message)
        .or_else(|| after.messages.get(message))
        .map(|r| &r.thread_id);
    commit.intents.iter().any(|op| {
        let IntentOp::Request(request) = op else {
            return false;
        };
        let (targets_message, action) = match request {
            ActionRequest::Messages { ids, action } => (ids.contains(message), action),
            ActionRequest::Thread { id, action } => {
                (!id.0.is_empty() && thread_id == Some(id), action)
            }
        };
        targets_message
            && crate::outbox::expand(message, action, &crate::labels::LabelSet::new())
                .is_ok_and(|changes| changes.iter().any(|(l, _)| l == label))
    })
}

fn delivered_settlement_allowed(
    after: &AccountMirror,
    commit: &Commit,
    message: &MessageId,
    label: &LabelId,
    delivered_attempt: AttemptId,
) -> bool {
    let tombstoned = after.tombstones.contains_key(message)
        && commit
            .messages
            .iter()
            .any(|op| matches!(op, MessageOp::Tombstone { id, .. } if id == message));
    let label_forgotten = after.record.deleted_labels.contains_key(label)
        && commit.labels.iter().any(|op| match op {
            LabelOp::Remove { id, .. } => id == label,
            LabelOp::ReplaceAll { removed, .. } => removed.contains(label),
            LabelOp::Upsert(_) => false,
        });
    let verified_after = commit.claim.as_ref().is_some_and(|claim| {
        claim.kind == JobKind::Verify(message.clone())
            && claim.attempt > delivered_attempt
            && commit
                .messages
                .iter()
                .any(|op| matches!(op, MessageOp::Observe(obs) if &obs.id == message))
    });
    tombstoned || label_forgotten || verified_after
}

fn check_intent_update(
    before: &AccountMirror,
    after: &AccountMirror,
    old: &crate::outbox::Intent,
    new: &crate::outbox::Intent,
    message: &MessageId,
    label: &LabelId,
    commit: &Commit,
) -> Option<Violation> {
    if new.version < old.version {
        return Some(Violation::IntentVersionRegressed {
            message: message.clone(),
            label: label.clone(),
            before: old.version,
            after: new.version,
        });
    }
    if new == old {
        return None;
    }
    if new.version > old.version {
        if request_targets(before, after, commit, message, label)
            && matching_state_for_version(new, message, label, commit)
        {
            return None;
        }
        return Some(match old.state {
            IntentState::Delivered { attempt, .. } => Violation::PrematureIntentSettlement {
                message: message.clone(),
                label: label.clone(),
                attempt,
            },
            IntentState::Pending | IntentState::Blocked(_) => Violation::StaleIntentMutation {
                message: message.clone(),
                label: label.clone(),
                version: new.version,
            },
        });
    }
    if let IntentState::Delivered { attempt, .. } = old.state {
        return Some(Violation::PrematureIntentSettlement {
            message: message.clone(),
            label: label.clone(),
            attempt,
        });
    }
    let valid_same_version = old.state == IntentState::Pending
        && old.change == new.change
        && old.base_checkpoint == new.base_checkpoint
        && new.state != IntentState::Pending
        && matching_state_for_version(new, message, label, commit);
    if !valid_same_version {
        return Some(Violation::StaleIntentMutation {
            message: message.clone(),
            label: label.clone(),
            version: old.version,
        });
    }
    None
}

fn matching_state_for_version(
    new: &crate::outbox::Intent,
    message: &MessageId,
    label: &LabelId,
    commit: &Commit,
) -> bool {
    match &new.state {
        IntentState::Pending => true,
        IntentState::Delivered { at, attempt } => commit.intents.iter().any(|op| match op {
            IntentOp::Delivered {
                versions,
                at: op_at,
                by,
            } => {
                op_at == at
                    && by == attempt
                    && versions.iter().any(|d| {
                        &d.message == message && &d.label == label && d.version == new.version
                    })
            }
            IntentOp::Request(_) | IntentOp::Block { .. } => false,
        }),
        IntentState::Blocked(failure) => commit.intents.iter().any(|op| match op {
            IntentOp::Block {
                versions,
                failure: op_failure,
            } => {
                op_failure == failure
                    && versions.iter().any(|d| {
                        &d.message == message && &d.label == label && d.version == new.version
                    })
            }
            IntentOp::Request(_) | IntentOp::Delivered { .. } => false,
        }),
    }
}

/// Check an unfenced raise of opened messages' imports
/// ([`AccountMirror::prioritise`]): no class goes down, and every state
/// invariant still holds.
#[must_use]
pub fn check_prioritise(before: &AccountMirror, after: &AccountMirror) -> Vec<Violation> {
    let mut violations = lowered(before, after, &[]);
    violations.extend(check_state(after));
    violations
}

/// Check a compaction under `retention` ([`AccountMirror::compact`]): no
/// consumer live before it is cut off, and no commit every live consumer
/// (and the bound, if given) had passed is left in the log. Liveness is
/// judged after the compaction saw the cursors at the head, against the
/// floor before it.
#[must_use]
pub fn check_compaction(
    before: &AccountMirror,
    after: &AccountMirror,
    retention: &Retention,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    let mut acknowledged = retention.through;
    let mut any_live = false;
    for cursor in after.consumers.values() {
        if !cursor.is_live(before.record.log_floor, retention) {
            continue;
        }
        any_live = true;
        if cursor.is_lost(after.record.log_floor) {
            violations.push(Violation::ConsumerCutOff {
                consumer: cursor.name.as_str().to_owned(),
                at: cursor.at,
                floor: after.record.log_floor,
            });
        }
        let passed = cursor.at.compactable();
        acknowledged = Some(acknowledged.map_or(passed, |a| a.min(passed)));
    }
    if let (true, Some(acknowledged)) = (any_live, acknowledged)
        && let Some((kept, _)) = after.log.iter().find(|(seq, _)| *seq <= acknowledged)
    {
        violations.push(Violation::AcknowledgedEntriesKept {
            acknowledged,
            kept: *kept,
        });
    }
    violations
}

/// Check what a facts refresh may change: only the facts and raw size of
/// rows it applied to, and the change log. Every row keeps its labels,
/// checkpoint, verification floor, thread, blob and header facts; no row
/// appears or goes; tombstones, jobs, intents and the account row stay.
#[must_use]
pub fn check_refresh(before: &AccountMirror, after: &AccountMirror) -> Vec<Violation> {
    let mut violations = Vec::new();
    if before.messages.len() != after.messages.len()
        || before.tombstones != after.tombstones
        || before.jobs != after.jobs
        || before.intents != after.intents
        || before.record != after.record
    {
        violations.push(Violation::RefreshChangedMore { message: None });
    }
    for (id, new) in &after.messages {
        let Some(old) = before.messages.get(id) else {
            violations.push(Violation::RefreshChangedMore {
                message: Some(id.clone()),
            });
            continue;
        };
        let same_content = match (&old.content, &new.content) {
            (Content::Pending, Content::Pending)
            | (Content::ImportedUnloaded, Content::ImportedUnloaded) => true,
            (Content::Imported(old), Content::Imported(new)) => {
                old.blob == new.blob
                    && old.internal_date == new.internal_date
                    && old.headers == new.headers
            }
            (Content::Pending | Content::Imported(_) | Content::ImportedUnloaded, _) => false,
        };
        let same_row = old.thread_id == new.thread_id
            && old.labels == new.labels
            && old.checkpoint == new.checkpoint
            && old.unverified == new.unverified;
        if !(same_content && same_row) {
            violations.push(Violation::RefreshChangedMore {
                message: Some(id.clone()),
            });
        }
    }
    violations.extend(check_state(after));
    violations
}

/// Jobs present before and after whose class went down, except `finished`
/// (a finish may remove a job that a later op re-creates afresh).
fn lowered(before: &AccountMirror, after: &AccountMirror, finished: &[&JobKind]) -> Vec<Violation> {
    after
        .jobs
        .iter()
        .filter(|(kind, _)| !finished.contains(kind))
        .filter_map(|(kind, job)| {
            let old = before.jobs.get(kind)?;
            (job.priority < old.priority).then(|| Violation::PriorityLowered {
                job: kind.clone(),
                before: old.priority,
                after: job.priority,
            })
        })
        .collect()
}

/// Check that every tombstone is for a message Gmail no longer has
/// (`gmail_has` answers for Gmail's ground truth, which only a simulator
/// knows).
#[must_use]
pub fn check_tombstones(
    mirror: &AccountMirror,
    gmail_has: impl Fn(&MessageId) -> bool,
) -> Vec<Violation> {
    mirror
        .tombstones
        .keys()
        .filter(|id| gmail_has(id))
        .map(|id| Violation::TombstoneOfLiveMessage {
            message: id.clone(),
        })
        .collect()
}

fn has_live_job(mirror: &AccountMirror, kind: &JobKind) -> bool {
    mirror.jobs.get(kind).is_some_and(|job| {
        matches!(
            job.state,
            JobState::Ready { .. } | JobState::Deferred { .. } | JobState::Running(_)
        )
    })
}

fn has_recorded_job(mirror: &AccountMirror, kind: &JobKind) -> bool {
    has_live_job(mirror, kind)
        || mirror
            .jobs
            .get(kind)
            .is_some_and(|job| matches!(job.state, JobState::Blocked(_)))
}

/// Check what must hold in every state.
#[must_use]
pub fn check_state(mirror: &AccountMirror) -> Vec<Violation> {
    let mut violations = check_labels(mirror);
    for id in mirror.messages.keys() {
        if mirror.tombstones.contains_key(id) {
            violations.push(Violation::Resurrected {
                message: id.clone(),
            });
        }
    }
    violations.extend(check_drafts(mirror));
    for (id, record) in &mirror.messages {
        let has_recorded_import = has_recorded_job(mirror, &JobKind::Import(id.clone()));
        let has_live_import = has_live_job(mirror, &JobKind::Import(id.clone()));
        let has_live_verify = has_live_job(mirror, &JobKind::Verify(id.clone()));
        if record.content == Content::Pending && !has_recorded_import {
            violations.push(Violation::MissingImportJob {
                message: id.clone(),
            });
        }
        if record.unverified.is_some()
            && !(has_live_verify || (record.content.is_pending() && has_live_import))
        {
            violations.push(Violation::MissingVerifyJob {
                message: id.clone(),
            });
        }
    }
    for ((message, label), intent) in &mirror.intents {
        if matches!(intent.state, IntentState::Delivered { .. })
            && !has_live_job(mirror, &JobKind::Verify(message.clone()))
        {
            violations.push(Violation::MissingConfirmationJob {
                message: message.clone(),
                label: label.clone(),
            });
        }
    }
    violations
}

/// The label invariants (SPEC §6.6): definition ids are unique, and no row
/// and no intent names a label remembered as deleted.
fn check_labels(mirror: &AccountMirror) -> Vec<Violation> {
    let mut violations = Vec::new();
    let mut defined = std::collections::BTreeSet::new();
    for label in &mirror.labels {
        if !defined.insert(&label.id) {
            violations.push(Violation::DuplicateLabel {
                label: label.id.clone(),
            });
        }
    }
    let deleted = &mirror.record.deleted_labels;
    for (id, record) in &mirror.messages {
        for label in record.labels.iter().filter(|l| deleted.contains_key(*l)) {
            violations.push(Violation::DeletedLabelOnMessage {
                message: id.clone(),
                label: label.clone(),
            });
        }
    }
    for (message, label) in mirror.intents.keys() {
        if deleted.contains_key(label) {
            violations.push(Violation::DeletedLabelInIntent {
                message: message.clone(),
                label: label.clone(),
            });
        }
    }
    violations
}

/// The draft index's own invariants: one row per draft id, and no message
/// named by two drafts.
#[must_use]
pub fn check_drafts(mirror: &AccountMirror) -> Vec<Violation> {
    let mut violations = Vec::new();
    let mut by_message: BTreeMap<&MessageId, Vec<DraftId>> = BTreeMap::new();
    for (key, record) in &mirror.drafts {
        if key != &record.id {
            violations.push(Violation::DraftKeyMismatch { draft: key.clone() });
        }
        by_message
            .entry(&record.message)
            .or_default()
            .push(record.id.clone());
    }
    for (message, drafts) in by_message {
        if drafts.len() > 1 {
            violations.push(Violation::MessageInTwoDrafts {
                message: message.clone(),
                drafts,
            });
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drafts::{DraftRecord, DraftState};
    use crate::gmail::{HeaderFacts, Label, LabelKind};
    use crate::ids::{AccountId, BlobRef, ThreadId, Timestamp};
    use crate::labels::set;
    use crate::mirror::{MessageRecord, StoredContent};
    use crate::outbox::{Intent, IntentState, IntentVersion, LabelChange};

    #[test]
    fn no_row_or_intent_names_a_deleted_label() {
        let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
        let gone = LabelId("Label_1".into());
        let message = MessageId("m".into());
        mirror.messages.insert(
            message.clone(),
            MessageRecord {
                id: message.clone(),
                thread_id: ThreadId("t".into()),
                labels: set(["INBOX", "Label_1"]),
                checkpoint: Some(HistoryId(1)),
                unverified: None,
                content: Content::Imported(Box::new(StoredContent {
                    blob: BlobRef("k".into()),
                    size: 1,
                    internal_date: Timestamp(0),
                    headers: HeaderFacts::default(),
                    facts: None,
                })),
            },
        );
        mirror.intents.insert(
            (message.clone(), gone.clone()),
            Intent {
                message: message.clone(),
                label: gone.clone(),
                change: LabelChange::Remove,
                version: IntentVersion(1),
                base_checkpoint: None,
                state: IntentState::Pending,
            },
        );
        let inbox = Label::plain(LabelId("INBOX".into()), "INBOX", LabelKind::System);
        mirror.labels = vec![inbox.clone(), inbox];
        assert_eq!(
            check_state(&mirror),
            vec![Violation::DuplicateLabel {
                label: LabelId("INBOX".into())
            }],
            "a label in use is not deleted"
        );
        mirror.labels.pop();
        mirror
            .record
            .deleted_labels
            .insert(gone.clone(), Timestamp(0));
        assert_eq!(
            check_state(&mirror),
            vec![
                Violation::DeletedLabelOnMessage {
                    message: message.clone(),
                    label: gone.clone(),
                },
                Violation::DeletedLabelInIntent {
                    message: message.clone(),
                    label: gone.clone(),
                },
            ]
        );
        mirror.intents.clear();
        if let Some(record) = mirror.messages.get_mut(&message) {
            record.labels.remove(&gone);
        }
        assert!(check_state(&mirror).is_empty());
    }

    fn row(id: &str, message: &str) -> DraftRecord {
        DraftRecord {
            id: DraftId(id.into()),
            message: MessageId(message.into()),
            thread_id: ThreadId("t".into()),
            tracking_id: None,
            state: DraftState::Saved,
            since: Timestamp(0),
        }
    }

    #[test]
    fn one_message_belongs_to_at_most_one_draft() {
        let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
        for record in [row("r1", "m1"), row("r2", "m2")] {
            mirror.drafts.insert(record.id.clone(), record);
        }
        assert_eq!(check_drafts(&mirror), Vec::new());
        mirror.drafts.insert(DraftId("r3".into()), row("r3", "m1"));
        assert_eq!(
            check_drafts(&mirror),
            vec![Violation::MessageInTwoDrafts {
                message: MessageId("m1".into()),
                drafts: vec![DraftId("r1".into()), DraftId("r3".into())],
            }]
        );
        assert!(
            check_state(&mirror).contains(&Violation::MessageInTwoDrafts {
                message: MessageId("m1".into()),
                drafts: vec![DraftId("r1".into()), DraftId("r3".into())],
            })
        );
        mirror.drafts.insert(DraftId("r4".into()), row("r5", "m5"));
        assert!(
            check_drafts(&mirror).contains(&Violation::DraftKeyMismatch {
                draft: DraftId("r4".into())
            })
        );
    }

    fn imported_row(id: &str, unverified: Option<HistoryId>) -> MessageRecord {
        MessageRecord {
            id: MessageId(id.into()),
            thread_id: ThreadId("t".into()),
            labels: set(["INBOX"]),
            checkpoint: Some(HistoryId(10)),
            unverified,
            content: Content::Imported(Box::new(StoredContent {
                blob: BlobRef("k".into()),
                size: 1,
                internal_date: Timestamp(0),
                headers: HeaderFacts::default(),
                facts: None,
            })),
        }
    }

    fn pending_row(id: &str, unverified: Option<HistoryId>) -> MessageRecord {
        MessageRecord {
            id: MessageId(id.into()),
            thread_id: ThreadId("t".into()),
            labels: set(["INBOX"]),
            checkpoint: None,
            unverified,
            content: Content::Pending,
        }
    }

    fn ready_job(kind: JobKind) -> crate::jobs::Job {
        crate::jobs::Job {
            kind,
            priority: Priority::Live,
            failed_attempts: 0,
            state: JobState::Ready {
                due_at: Timestamp(0),
            },
        }
    }

    fn empty_commit(mirror: &AccountMirror) -> Commit {
        Commit {
            id: crate::ids::CommitId {
                epoch: mirror.record.epoch,
                seq: 1,
            },
            account: mirror.account.clone(),
            epoch: mirror.record.epoch,
            account_generation: mirror.record.generation,
            engine_version: mirror.record.engine_version,
            cursor: None,
            claim: None,
            sync: None,
            messages: Vec::new(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: crate::commit::JobPlan {
                priority: Priority::Live,
                import_due_at: Timestamp(0),
                draft_import_due_at: Timestamp(0),
                verify_due_at: Timestamp(0),
                cleanup_due_at: Timestamp(0),
                deliver_due_at: Timestamp(0),
                confirm_due_at: Timestamp(0),
                draft_refresh_due_at: Timestamp(0),
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        }
    }

    fn applied() -> CommitOutcome {
        CommitOutcome::Applied {
            state: StateSeq(1),
            skipped: 0,
        }
    }

    #[test]
    fn i6_catches_unverified_rows_and_delivered_intents_without_jobs() {
        let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
        let m1 = MessageId("m1".into());
        let m2 = MessageId("m2".into());
        let label = LabelId("STARRED".into());

        // Imported unverified row without Verify fails I6.
        mirror
            .messages
            .insert(m1.clone(), imported_row("m1", Some(HistoryId(10))));
        assert!(check_state(&mirror).contains(&Violation::MissingVerifyJob {
            message: m1.clone()
        }));
        // Adding Verify satisfies I6.
        mirror.jobs.insert(
            JobKind::Verify(m1.clone()),
            ready_job(JobKind::Verify(m1.clone())),
        );
        assert!(check_state(&mirror).is_empty());

        // Pending unverified row with Import satisfies I6 (both MissingImportJob and MissingVerifyJob).
        mirror
            .messages
            .insert(m2.clone(), pending_row("m2", Some(HistoryId(0))));
        let v = check_state(&mirror);
        assert!(v.contains(&Violation::MissingImportJob {
            message: m2.clone()
        }));
        assert!(v.contains(&Violation::MissingVerifyJob {
            message: m2.clone()
        }));
        mirror.jobs.insert(
            JobKind::Import(m2.clone()),
            ready_job(JobKind::Import(m2.clone())),
        );
        assert!(check_state(&mirror).is_empty());

        // Delivered intent on imported row without Verify fails I6.
        mirror.messages.get_mut(&m1).unwrap().unverified = None;
        mirror.jobs.remove(&JobKind::Verify(m1.clone()));
        mirror.intents.insert(
            (m1.clone(), label.clone()),
            Intent {
                message: m1.clone(),
                label: label.clone(),
                change: LabelChange::Add,
                version: IntentVersion(1),
                base_checkpoint: Some(HistoryId(10)),
                state: IntentState::Delivered {
                    at: Timestamp(1),
                    attempt: AttemptId(5),
                },
            },
        );
        assert!(
            check_state(&mirror).contains(&Violation::MissingConfirmationJob {
                message: m1.clone(),
                label: label.clone(),
            })
        );
        mirror.jobs.insert(
            JobKind::Verify(m1.clone()),
            ready_job(JobKind::Verify(m1.clone())),
        );
        assert!(check_state(&mirror).is_empty());
    }

    #[test]
    fn i6_rejects_blocked_verify_and_pending_delivered_without_verify() {
        let m1 = MessageId("m1".into());
        let m2 = MessageId("m2".into());
        let label = LabelId("STARRED".into());
        let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
        mirror
            .messages
            .insert(m1.clone(), imported_row("m1", Some(HistoryId(10))));
        mirror.intents.insert(
            (m1.clone(), label.clone()),
            Intent {
                message: m1.clone(),
                label: label.clone(),
                change: LabelChange::Add,
                version: IntentVersion(1),
                base_checkpoint: Some(HistoryId(10)),
                state: IntentState::Delivered {
                    at: Timestamp(1),
                    attempt: AttemptId(5),
                },
            },
        );
        mirror.jobs.insert(
            JobKind::Verify(m1.clone()),
            crate::jobs::Job {
                kind: JobKind::Verify(m1.clone()),
                priority: Priority::Live,
                failed_attempts: 1,
                state: JobState::Blocked(crate::retry::BlockingFailure {
                    class: crate::retry::Blocking::Permanent,
                    detail: "blocked".into(),
                }),
            },
        );
        let blocked_v = check_state(&mirror);
        assert!(blocked_v.contains(&Violation::MissingVerifyJob {
            message: m1.clone(),
        }));
        assert!(blocked_v.contains(&Violation::MissingConfirmationJob {
            message: m1,
            label: label.clone(),
        }));

        // Delivered intent on Content::Pending row with ONLY Import still fails I6.
        mirror
            .messages
            .insert(m2.clone(), pending_row("m2", Some(HistoryId(0))));
        mirror.jobs.insert(
            JobKind::Import(m2.clone()),
            ready_job(JobKind::Import(m2.clone())),
        );
        mirror.intents.insert(
            (m2.clone(), label.clone()),
            Intent {
                message: m2.clone(),
                label: label.clone(),
                change: LabelChange::Add,
                version: IntentVersion(1),
                base_checkpoint: None,
                state: IntentState::Delivered {
                    at: Timestamp(1),
                    attempt: AttemptId(7),
                },
            },
        );
        assert!(
            check_state(&mirror).contains(&Violation::MissingConfirmationJob {
                message: m2.clone(),
                label: label.clone(),
            })
        );
        mirror.jobs.insert(
            JobKind::Verify(m2.clone()),
            ready_job(JobKind::Verify(m2.clone())),
        );
        assert!(
            !check_state(&mirror)
                .contains(&Violation::MissingConfirmationJob { message: m2, label })
        );
    }

    fn mirror_with_intent(
        label_id: &str,
        version: u64,
        state: IntentState,
    ) -> (AccountMirror, MessageId, LabelId) {
        let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
        let m1 = MessageId("m1".into());
        let label = LabelId(label_id.into());
        mirror.messages.insert(m1.clone(), imported_row("m1", None));
        mirror.jobs.insert(
            JobKind::Verify(m1.clone()),
            ready_job(JobKind::Verify(m1.clone())),
        );
        mirror.intents.insert(
            (m1.clone(), label.clone()),
            Intent {
                message: m1.clone(),
                label: label.clone(),
                change: LabelChange::Add,
                version: IntentVersion(version),
                base_checkpoint: Some(HistoryId(10)),
                state,
            },
        );
        (mirror, m1, label)
    }

    #[test]
    fn i7_catches_premature_delivered_intent_settlement_and_allows_valid_paths() {
        use crate::commit::DeletionEvidence;
        use crate::gmail::MessageObservation;
        use crate::jobs::JobClaim;
        use crate::outbox::{Action, ActionRequest, StarState};

        let (before, m1, label) = mirror_with_intent(
            "Label_1",
            2,
            IntentState::Delivered {
                at: Timestamp(10),
                attempt: AttemptId(5),
            },
        );
        let premature = Violation::PrematureIntentSettlement {
            message: m1.clone(),
            label: label.clone(),
            attempt: AttemptId(5),
        };

        // 1. Dropped by history Observe (no Verify claim) or Verify with attempt <= 5 -> caught.
        let mut after = before.clone();
        after.intents.clear();
        let mut commit = empty_commit(&before);
        commit.messages.push(MessageOp::Observe(MessageObservation {
            id: m1.clone(),
            thread_id: ThreadId("t".into()),
            labels: set(["INBOX", "Label_1"]),
            checkpoint: HistoryId(11),
        }));
        assert!(check_commit(&before, &after, &commit, &applied()).contains(&premature));
        commit.claim = Some(JobClaim {
            kind: JobKind::Verify(m1.clone()),
            attempt: AttemptId(5),
        });
        assert!(check_commit(&before, &after, &commit, &applied()).contains(&premature));

        // 2. Verify Observe with claim.attempt > 5 -> allowed.
        commit.claim = Some(JobClaim {
            kind: JobKind::Verify(m1.clone()),
            attempt: AttemptId(6),
        });
        assert!(check_commit(&before, &after, &commit, &applied()).is_empty());

        // 3. Tombstone -> allowed.
        let mut after_tomb = before.clone();
        after_tomb.messages.remove(&m1);
        after_tomb.jobs.remove(&JobKind::Verify(m1.clone()));
        after_tomb.intents.clear();
        after_tomb.tombstones.insert(m1.clone(), HistoryId(12));
        let mut commit_tomb = empty_commit(&before);
        commit_tomb.messages.push(MessageOp::Tombstone {
            id: m1.clone(),
            evidence: DeletionEvidence::History { at: HistoryId(12) },
        });
        assert!(check_commit(&before, &after_tomb, &commit_tomb, &applied()).is_empty());

        // 4. forget_label (LabelOp::Remove) -> allowed.
        let mut after_forget = before.clone();
        after_forget.intents.clear();
        after_forget
            .record
            .deleted_labels
            .insert(label.clone(), Timestamp(20));
        let mut commit_forget = empty_commit(&before);
        commit_forget.labels.push(LabelOp::Remove {
            id: label.clone(),
            at: Timestamp(20),
        });
        assert!(check_commit(&before, &after_forget, &commit_forget, &applied()).is_empty());

        // 5. Higher-version Request requires matching target and resulting state.
        let mut after_req = before.clone();
        let intent = after_req
            .intents
            .get_mut(&(m1.clone(), label.clone()))
            .unwrap();
        intent.version = IntentVersion(3);
        intent.state = IntentState::Pending;
        assert!(
            check_commit(&before, &after_req, &empty_commit(&before), &applied())
                .contains(&premature)
        );
        let mut unrelated_req = empty_commit(&before);
        unrelated_req
            .intents
            .push(IntentOp::Request(ActionRequest::Messages {
                ids: vec![m1.clone()],
                action: Action::SetStar(StarState::Unstarred),
            }));
        assert!(check_commit(&before, &after_req, &unrelated_req, &applied()).contains(&premature));
        let mut matching_req = empty_commit(&before);
        matching_req
            .intents
            .push(IntentOp::Request(ActionRequest::Messages {
                ids: vec![m1.clone()],
                action: Action::ChangeLabels(
                    crate::outbox::LabelDelta::new(Vec::new(), vec![label.clone()]).unwrap(),
                ),
            }));
        assert!(check_commit(&before, &after_req, &matching_req, &applied()).is_empty());
        after_req.intents.get_mut(&(m1, label)).unwrap().state =
            IntentState::Blocked(crate::retry::BlockingFailure {
                class: crate::retry::Blocking::Permanent,
                detail: "bogus".into(),
            });
        assert!(check_commit(&before, &after_req, &matching_req, &applied()).contains(&premature));
    }

    #[test]
    fn i8_catches_version_regression_and_stale_delivered_or_block_mutation() {
        use crate::outbox::Delivery;
        use crate::retry::{Blocking, BlockingFailure};

        let (before, m1, label) = mirror_with_intent("STARRED", 3, IntentState::Pending);
        let key = (m1.clone(), label.clone());
        let stale = Violation::StaleIntentMutation {
            message: m1.clone(),
            label: label.clone(),
            version: IntentVersion(3),
        };
        let delivery = |v: u64| Delivery {
            message: m1.clone(),
            label: label.clone(),
            version: IntentVersion(v),
        };

        // 1. Version regression (3 -> 2) -> caught.
        let mut after_regressed = before.clone();
        after_regressed.intents.get_mut(&key).unwrap().version = IntentVersion(2);
        assert!(
            check_commit(
                &before,
                &after_regressed,
                &empty_commit(&before),
                &applied()
            )
            .contains(&Violation::IntentVersionRegressed {
                message: m1.clone(),
                label: label.clone(),
                before: IntentVersion(3),
                after: IntentVersion(2),
            })
        );

        // 2. Older Delivered(v2) mutates Pending(v3) -> caught; leaving unchanged -> allowed.
        let mut after_deliv = before.clone();
        after_deliv.intents.get_mut(&key).unwrap().state = IntentState::Delivered {
            at: Timestamp(50),
            attempt: AttemptId(9),
        };
        let mut commit_deliv = empty_commit(&before);
        commit_deliv.intents.push(IntentOp::Delivered {
            versions: vec![delivery(2)],
            at: Timestamp(50),
            by: AttemptId(9),
        });
        assert!(check_commit(&before, &after_deliv, &commit_deliv, &applied()).contains(&stale));
        assert!(check_commit(&before, &before, &commit_deliv, &applied()).is_empty());

        // 3. Older Block(v2) mutates Pending(v3) -> caught; matching Block(v3) -> allowed.
        let failure = BlockingFailure {
            class: Blocking::Permanent,
            detail: "400".into(),
        };
        let mut after_block = before.clone();
        after_block.intents.get_mut(&key).unwrap().state = IntentState::Blocked(failure.clone());
        let mut commit_stale_block = empty_commit(&before);
        commit_stale_block.intents.push(IntentOp::Block {
            versions: vec![delivery(2)],
            failure: failure.clone(),
        });
        assert!(
            check_commit(&before, &after_block, &commit_stale_block, &applied()).contains(&stale)
        );
        let mut commit_match_block = empty_commit(&before);
        commit_match_block.intents.push(IntentOp::Block {
            versions: vec![delivery(3)],
            failure,
        });
        assert!(check_commit(&before, &after_block, &commit_match_block, &applied()).is_empty());
    }
}
