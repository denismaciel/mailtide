//! Pure commit guards and message/job/intent transition decisions.

use std::collections::{BTreeMap, BTreeSet};

use crate::commit::{Commit, DeletionEvidence, JobPlan, MessageOp, Rejection};
use crate::gmail::{MessageFacts, MessageObservation};
use crate::ids::{BlobRef, HistoryId, LabelId, MessageId, ThreadId, Timestamp};
use crate::jobs::{AttemptId, Job, JobClaim, JobKind, JobOutcome, JobState, NewJob};
use crate::labels::{self, LabelSet};
use crate::outbox::{self, Intent, IntentState, IntentVersion};
use crate::reconcile::ListScope;
use crate::revision::Change;

use super::{AccountRecord, Content, MessageRecord, StoredContent};

// ------------------------------------------------------------ guards

/// Check a commit's guards against the account row and the job it finishes.
pub fn check_guards(
    account: &AccountRecord,
    commit: &Commit,
    claimed: Option<&Job>,
) -> Result<(), Rejection> {
    if commit.epoch != account.epoch || commit.account_generation != account.generation {
        return Err(Rejection::StaleEpoch);
    }
    if commit.engine_version < account.engine_version {
        return Err(Rejection::StaleVersion);
    }
    if let Some(cursor) = &commit.cursor
        && (cursor.expected != account.cursor || Some(cursor.to) < cursor.expected)
    {
        return Err(Rejection::CursorMismatch);
    }
    if let Some(claim) = &commit.claim
        && !claim_holds(claimed, claim)
    {
        return Err(Rejection::StaleClaim);
    }
    Ok(())
}

pub(super) fn claim_holds(job: Option<&Job>, claim: &JobClaim) -> bool {
    job.is_some_and(|job| job.kind == claim.kind && job.state == JobState::Running(claim.attempt))
}

/// The message one message operation is about (none for finishing a
/// reconciliation).
#[must_use]
pub fn message_op_id(op: &MessageOp) -> Option<&MessageId> {
    match op {
        MessageOp::Observe(MessageObservation { id, .. })
        | MessageOp::MarkImported {
            observation: MessageObservation { id, .. },
            ..
        }
        | MessageOp::PatchLabels { id, .. }
        | MessageOp::Tombstone { id, .. }
        | MessageOp::Listed { id, .. } => Some(id),
        MessageOp::FinishReconcile { .. } => None,
    }
}

// ------------------------------------------------------------ message decisions

/// What one message operation does to the stored row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageEffect {
    /// Nothing: the condition didn't hold.
    Skip,
    /// Write this row.
    Put(MessageRecord),
    /// Delete the row and keep a tombstone at this checkpoint.
    Delete {
        /// The message.
        id: MessageId,
        /// The tombstone's checkpoint.
        checkpoint: HistoryId,
    },
    /// Leave the row; only the jobs and seen-set effects apply.
    Keep,
}

/// The full effect of one message operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    /// The row change.
    pub row: MessageEffect,
    /// Jobs to enqueue.
    pub enqueue: Vec<NewJob>,
    /// Jobs to cancel.
    pub cancel: Vec<JobKind>,
    /// Running jobs to release back to ready (fencing stale in-flight claims).
    pub release: Vec<(JobKind, Timestamp)>,
}

impl Decision {
    fn skip() -> Self {
        Self {
            row: MessageEffect::Skip,
            enqueue: Vec::new(),
            cancel: Vec::new(),
            release: Vec::new(),
        }
    }

    fn row(row: MessageEffect) -> Self {
        Self {
            row,
            enqueue: Vec::new(),
            cancel: Vec::new(),
            release: Vec::new(),
        }
    }

    fn with_job(mut self, job: NewJob) -> Self {
        self.enqueue.push(job);
        self
    }

    fn with_release(mut self, kind: JobKind, due_at: Timestamp) -> Self {
        self.release.push((kind, due_at));
        self
    }
}

fn import_job(id: &MessageId, labels: &LabelSet, plan: &JobPlan) -> NewJob {
    NewJob {
        kind: JobKind::Import(id.clone()),
        priority: plan.priority,
        due_at: if labels::is_draft(labels) {
            plan.draft_import_due_at
        } else {
            plan.import_due_at
        },
    }
}

/// Whether a full observation at `incoming` may replace a row's labels.
fn settles_labels(record: &MessageRecord, incoming: HistoryId) -> bool {
    labels::accepts(record.checkpoint, incoming)
        && record.unverified.is_none_or(|floor| incoming >= floor)
}

/// [`MessageOp::Observe`].
#[must_use]
pub fn observe(
    current: Option<&MessageRecord>,
    tombstone: Option<HistoryId>,
    observation: &MessageObservation,
    plan: &JobPlan,
) -> Decision {
    if tombstone.is_some() {
        return Decision::skip();
    }
    match current {
        None => Decision::row(MessageEffect::Put(MessageRecord {
            id: observation.id.clone(),
            thread_id: observation.thread_id.clone(),
            labels: observation.labels.clone(),
            checkpoint: Some(observation.checkpoint),
            unverified: None,
            content: Content::Pending,
        }))
        .with_job(import_job(&observation.id, &observation.labels, plan)),
        Some(record) if settles_labels(record, observation.checkpoint) => {
            Decision::row(MessageEffect::Put(MessageRecord {
                thread_id: observation.thread_id.clone(),
                labels: observation.labels.clone(),
                checkpoint: Some(observation.checkpoint),
                unverified: None,
                ..record.clone()
            }))
        }
        Some(_) => Decision::skip(),
    }
}

/// [`MessageOp::PatchLabels`]. On a trusted row a newer delta applies and
/// advances the checkpoint. On an unverified row it applies for display only:
/// the base may be wrong, so the checkpoint stays and the row waits for a
/// full observation at or after this delta.
#[must_use]
pub fn patch_labels(
    current: Option<&MessageRecord>,
    tombstone: Option<HistoryId>,
    id: &MessageId,
    add: &LabelSet,
    remove: &LabelSet,
    checkpoint: HistoryId,
    plan: &JobPlan,
) -> Decision {
    if tombstone.is_some() {
        return Decision::skip();
    }
    let verify = NewJob {
        kind: JobKind::Verify(id.clone()),
        priority: plan.priority,
        due_at: plan.verify_due_at,
    };
    let Some(record) = current else {
        return Decision::row(MessageEffect::Keep).with_job(verify);
    };
    if !labels::accepts(record.checkpoint, checkpoint) {
        return Decision::skip();
    }
    let labels = record
        .labels
        .union(add)
        .filter(|label| !remove.contains(*label))
        .cloned()
        .collect();
    match record.unverified {
        None => Decision::row(MessageEffect::Put(MessageRecord {
            labels,
            checkpoint: Some(checkpoint),
            ..record.clone()
        })),
        Some(floor) => Decision::row(MessageEffect::Put(MessageRecord {
            labels,
            unverified: Some(floor.max(checkpoint)),
            ..record.clone()
        }))
        .with_job(verify),
    }
}

/// [`MessageOp::MarkImported`]. A message deleted while its content was being
/// fetched gets a cleanup job for the content just written (I12). The content
/// always lands; the labels only when the observation settles them.
#[must_use]
pub fn mark_imported(
    current: Option<&MessageRecord>,
    tombstone: Option<HistoryId>,
    observation: &MessageObservation,
    content: StoredContent,
    plan: &JobPlan,
) -> Decision {
    if tombstone.is_some() {
        return Decision::row(MessageEffect::Keep).with_job(NewJob {
            kind: JobKind::BlobCleanup(observation.id.clone()),
            priority: plan.priority,
            due_at: plan.cleanup_due_at,
        });
    }
    let base = current.cloned().unwrap_or_else(|| MessageRecord {
        id: observation.id.clone(),
        thread_id: observation.thread_id.clone(),
        labels: observation.labels.clone(),
        checkpoint: None,
        unverified: None,
        content: Content::Pending,
    });
    let content = Content::Imported(Box::new(content));
    if settles_labels(&base, observation.checkpoint) {
        Decision::row(MessageEffect::Put(MessageRecord {
            thread_id: observation.thread_id.clone(),
            labels: observation.labels.clone(),
            checkpoint: Some(observation.checkpoint),
            unverified: None,
            content,
            ..base
        }))
    } else {
        Decision::row(MessageEffect::Put(MessageRecord { content, ..base }))
    }
}

/// [`MessageOp::Tombstone`]. Content that is stored, or may be being written
/// by a running import, gets a cleanup job. A message already tombstoned
/// (no row, a tombstone) is skipped: deletion is final, and the sync that
/// later reads the deletion a purge recorded logs no second
/// `MessageDeleted`.
#[must_use]
pub fn tombstone(
    current: Option<&MessageRecord>,
    existing: Option<HistoryId>,
    id: &MessageId,
    evidence: DeletionEvidence,
    import_running: bool,
    plan: &JobPlan,
) -> Decision {
    if current.is_none() && existing.is_some() {
        return Decision::skip();
    }
    let checkpoint = existing.map_or(evidence.checkpoint(), |t| t.max(evidence.checkpoint()));
    let has_content = matches!(current.map(|r| &r.content), Some(Content::Imported(_)));
    let mut decision = Decision::row(MessageEffect::Delete {
        id: id.clone(),
        checkpoint,
    });
    decision.cancel = vec![
        JobKind::Import(id.clone()),
        JobKind::Verify(id.clone()),
        JobKind::Deliver(id.clone()),
    ];
    // Content may exist even when the row says otherwise: an import can
    // write its blob and crash before committing. Deleting a missing blob is
    // a no-op, so every deleted message that had a row gets a delayed
    // cleanup; then no crash window can leak content.
    let _ = (has_content, import_running);
    if current.is_some() {
        decision.enqueue.push(NewJob {
            kind: JobKind::BlobCleanup(id.clone()),
            priority: plan.priority,
            due_at: plan.cleanup_due_at,
        });
    }
    decision
}

/// [`MessageOp::Listed`]: the row effect; the caller also records the scope.
#[must_use]
pub fn listed(
    current: Option<&MessageRecord>,
    tombstone: Option<HistoryId>,
    id: &MessageId,
    thread_id: &ThreadId,
    plan: &JobPlan,
) -> Decision {
    match (current, tombstone) {
        (_, Some(_)) => Decision::skip(),
        (Some(_), None) => Decision::row(MessageEffect::Keep),
        (None, None) => Decision::row(MessageEffect::Put(MessageRecord {
            id: id.clone(),
            thread_id: thread_id.clone(),
            labels: LabelSet::new(),
            checkpoint: None,
            unverified: Some(HistoryId(0)),
            content: Content::Pending,
        }))
        .with_job(import_job(id, &LabelSet::new(), plan)),
    }
}

/// [`MessageOp::FinishReconcile`] for one row.
///
/// Listings can't prove an older message's labels: Gmail's pagination is not
/// a consistent snapshot, so a concurrent change can make a listing skip a
/// message, and the changes that happened while history was unavailable are
/// otherwise lost. So every message older than the baseline gets an exact
/// verification fetch, and a message the listing created gets provisional
/// labels with no checkpoint (its import's exact fetch wins). Any in-flight
/// `Import` or `Verify` claim on a row older than the baseline (including one
/// without a checkpoint) is released back to ready so a pre-reconciliation
/// fetch cannot settle stale labels after the cursor advances. A first
/// bootstrap pays nothing extra: every message is new and imported anyway.
#[must_use]
pub fn finish_reconcile(
    record: &MessageRecord,
    scopes: Option<&BTreeSet<ListScope>>,
    baseline: HistoryId,
    plan: &JobPlan,
) -> Decision {
    let verify = NewJob {
        kind: JobKind::Verify(record.id.clone()),
        priority: plan.priority,
        due_at: plan.verify_due_at,
    };
    match (record.checkpoint, scopes) {
        (Some(checkpoint), _) if checkpoint >= baseline => Decision::row(MessageEffect::Keep),
        (None, Some(scopes)) => Decision::row(MessageEffect::Put(MessageRecord {
            labels: scopes
                .iter()
                .filter_map(|scope| match scope {
                    ListScope::All => None,
                    ListScope::Label(label) => Some(label.clone()),
                })
                .collect(),
            ..record.clone()
        }))
        .with_release(JobKind::Import(record.id.clone()), plan.import_due_at)
        .with_release(JobKind::Verify(record.id.clone()), plan.verify_due_at),
        // History was lost: the labels are unverified until a full
        // observation at or after the last one we had.
        (checkpoint, _) => Decision::row(MessageEffect::Put(MessageRecord {
            unverified: Some(
                record
                    .unverified
                    .unwrap_or(HistoryId(0))
                    .max(checkpoint.unwrap_or(HistoryId(0))),
            ),
            ..record.clone()
        }))
        .with_release(JobKind::Import(record.id.clone()), plan.import_due_at)
        .with_release(JobKind::Verify(record.id.clone()), plan.verify_due_at)
        .with_job(verify),
    }
}

// ------------------------------------------------------------ job decisions

/// Release a running job back to ready, clearing its claim so an in-flight
/// fetch from before reconciliation is rejected with [`Rejection::StaleClaim`].
/// Non-running jobs are left untouched.
#[must_use]
pub fn release_running(job: &Job, due_at: Timestamp) -> Job {
    match job.state {
        JobState::Running(_) => Job {
            state: JobState::Ready { due_at },
            ..job.clone()
        },
        JobState::Ready { .. } | JobState::Deferred { .. } | JobState::Blocked(_) => job.clone(),
    }
}

/// Enqueue a job: insert if new, otherwise only raise its priority.
#[must_use]
pub fn enqueue(existing: Option<&Job>, new: &NewJob) -> Job {
    match existing {
        None => Job {
            kind: new.kind.clone(),
            priority: new.priority,
            failed_attempts: 0,
            state: JobState::Ready { due_at: new.due_at },
        },
        Some(job)
            if new.priority > job.priority && matches!(job.state, JobState::Deferred { .. }) =>
        {
            Job {
                priority: new.priority,
                state: JobState::Ready { due_at: new.due_at },
                ..job.clone()
            }
        }
        Some(job) => Job {
            priority: job.priority.max(new.priority),
            ..job.clone()
        },
    }
}

/// Finish a claimed job. `None` removes it.
#[must_use]
pub fn finish(job: &Job, outcome: &JobOutcome) -> Option<Job> {
    match outcome {
        JobOutcome::Done => None,
        JobOutcome::Retry { due_at } => Some(Job {
            failed_attempts: job.failed_attempts.saturating_add(1),
            state: JobState::Ready { due_at: *due_at },
            ..job.clone()
        }),
        JobOutcome::Defer { at, priority, .. } if *priority < job.priority => Some(Job {
            state: JobState::Ready { due_at: *at },
            ..job.clone()
        }),
        JobOutcome::Defer { due_at, .. } => Some(Job {
            state: JobState::Deferred { due_at: *due_at },
            ..job.clone()
        }),
        JobOutcome::Block(failure) => Some(Job {
            state: JobState::Blocked(failure.clone()),
            ..job.clone()
        }),
    }
}

/// What writing `record` over `previous` changes, for the feed (pure).
#[must_use]
pub fn row_changes(previous: Option<&MessageRecord>, record: &MessageRecord) -> Vec<Change> {
    let mut changes = Vec::new();
    match previous {
        None => changes.push(Change::MessageDiscovered {
            id: record.id.clone(),
            thread_id: record.thread_id.clone(),
            labels: record.labels.clone(),
        }),
        Some(previous) if previous.labels != record.labels => {
            changes.push(Change::LabelsChanged {
                id: record.id.clone(),
                thread_id: record.thread_id.clone(),
                added: record
                    .labels
                    .difference(&previous.labels)
                    .cloned()
                    .collect(),
                removed: previous
                    .labels
                    .difference(&record.labels)
                    .cloned()
                    .collect(),
            });
        }
        Some(_) => {}
    }
    let newly_imported = matches!(record.content, Content::Imported(_))
        && !matches!(previous.map(|p| &p.content), Some(Content::Imported(_)));
    if let (true, Content::Imported(stored)) = (newly_imported, &record.content) {
        changes.push(Change::MessageImported {
            id: record.id.clone(),
            thread_id: record.thread_id.clone(),
            labels: record.labels.clone(),
            internal_date: stored.internal_date,
            blob: stored.blob.clone(),
            size: stored.size,
        });
    }
    changes
}

// ------------------------------------------------------------ facts refresh

/// Facts extracted again from a message's stored raw content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactsUpdate {
    /// The message.
    pub id: MessageId,
    /// The blob the facts were extracted from.
    pub blob: BlobRef,
    /// The raw size the row held when the refresher read it.
    pub read_size: u64,
    /// The length of the blob the facts were extracted from.
    pub size: u64,
    /// The facts.
    pub facts: MessageFacts,
}

/// Whether a facts refresh applies to `record` (pure): only while the row is
/// still the one the refresher read (imported, same blob, same size) and the
/// update improves it (its facts are missing or older, or the blob's length
/// differs from the size the row holds). A message deleted, re-imported or
/// refreshed meanwhile is left alone.
#[must_use]
pub fn refresh_applies(record: &MessageRecord, update: &FactsUpdate) -> bool {
    let Content::Imported(stored) = &record.content else {
        return false;
    };
    let older = stored
        .facts
        .as_ref()
        .is_none_or(|facts| facts.version < update.facts.version);
    stored.blob == update.blob
        && stored.size == update.read_size
        && (older || stored.size != update.size)
}

// ------------------------------------------------------------ intent decisions

/// The intents admitting `action` on a message adds, given its labels and
/// current intents. An identical change already pending or delivered is not
/// admitted again (it would only be resent); a blocked one is retried with a
/// new version. Empty when admission fails (drafts) or nothing is new.
#[must_use]
pub fn admit(record: &MessageRecord, current: &[Intent], action: &outbox::Action) -> Vec<Intent> {
    let effective = labels::effective(&record.labels, current);
    let Ok(changes) = outbox::expand(&record.id, action, &effective) else {
        return Vec::new();
    };
    changes
        .into_iter()
        .filter(|(label, change)| {
            !current.iter().any(|intent| {
                &intent.label == label
                    && intent.change == *change
                    && !matches!(intent.state, IntentState::Blocked(_))
            })
        })
        .map(|(label, change)| {
            let previous = current
                .iter()
                .filter(|intent| intent.label == label)
                .map(|intent| intent.version)
                .max()
                .unwrap_or(IntentVersion(0));
            Intent {
                message: record.id.clone(),
                label,
                change,
                version: IntentVersion(previous.0 + 1),
                base_checkpoint: record.checkpoint,
                state: IntentState::Pending,
            }
        })
        .collect()
}

/// Whether a confirmation fetch settles an intent (I7). Pending intents are
/// always delivered. A delivered one settles only on a `get` claimed after
/// its delivery (`confirmation` is that fetch's claim): whatever it shows is
/// Gmail's state, so the overlay goes. History can't settle it: a record
/// fetched after delivery may still predate it.
#[must_use]
pub fn settles(intent: &Intent, confirmation: AttemptId) -> bool {
    match intent.state {
        IntentState::Pending | IntentState::Blocked(_) => false,
        IntentState::Delivered { attempt, .. } => confirmation > attempt,
    }
}

/// `op` with the labels remembered as deleted taken out of what it would
/// store: a fetch, an import or a history record from before a deletion
/// must not put the id back on a row.
pub(super) fn without_deleted(op: &MessageOp, deleted: &BTreeMap<LabelId, Timestamp>) -> MessageOp {
    let keep = |labels: &LabelSet| -> LabelSet {
        labels
            .iter()
            .filter(|label| !deleted.contains_key(*label))
            .cloned()
            .collect()
    };
    match op {
        MessageOp::Observe(observation) => MessageOp::Observe(MessageObservation {
            labels: keep(&observation.labels),
            ..observation.clone()
        }),
        MessageOp::PatchLabels {
            id,
            add,
            remove,
            checkpoint,
        } => MessageOp::PatchLabels {
            id: id.clone(),
            add: keep(add),
            remove: remove.clone(),
            checkpoint: *checkpoint,
        },
        MessageOp::MarkImported {
            observation,
            blob,
            size,
            internal_date,
            headers,
            facts,
        } => MessageOp::MarkImported {
            observation: MessageObservation {
                labels: keep(&observation.labels),
                ..observation.clone()
            },
            blob: blob.clone(),
            size: *size,
            internal_date: *internal_date,
            headers: headers.clone(),
            facts: facts.clone(),
        },
        MessageOp::Tombstone { .. }
        | MessageOp::Listed { .. }
        | MessageOp::FinishReconcile { .. } => op.clone(),
    }
}
