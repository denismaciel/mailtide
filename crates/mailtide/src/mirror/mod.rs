//! How a store applies commits: the pure transition rules every store shares
//! (SPEC §10.3, review #1).
//!
//! Each message operation is decided by a pure function over the stored row
//! and tombstone; [`AccountMirror`] applies whole commits in memory with the
//! same rules. The memory store and the simulator use `AccountMirror`
//! directly; SQL stores load the rows a commit touches, call the same
//! decision functions inside their transaction, and write the results.

mod audit;
mod decisions;
mod drafts;
mod feed;
mod labels;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use crate::commit::{
    AccountOp, Commit, CommitOutcome, DeletionEvidence, JobPlan, MessageOp, Rejection,
};
use crate::drafts::DraftIndex;
use crate::gmail::{HeaderFacts, Label, MessageFacts};
use crate::ids::{
    AccountId, BlobRef, EngineVersion, Epoch, HistoryId, LabelId, MessageId, ThreadId, Timestamp,
    stable_hash,
};
use crate::jobs::{
    AttemptId, ClaimContext, ClaimedJob, ClaimedWork, FOREGROUND_IMPORT_CAP, Job, JobClaim,
    JobKind, JobOp, JobState, NewJob, Prioritised,
};
use crate::labels::LabelSet;
use crate::outbox::{self, ActionRequest, Delivery, Intent, IntentOp, IntentState};
use crate::quota::Priority;
use crate::reconcile::{ListScope, ReconcileProgress, ReconcileReason};
use crate::retry::Cooldown;
use crate::revision::{Change, ConsumerCursor, ConsumerName, StateSeq};
use crate::state::{StoreSnapshot, SyncState};

pub use decisions::{
    Decision, FactsUpdate, MessageEffect, admit, check_guards, enqueue, finish, finish_reconcile,
    listed, mark_imported, message_op_id, observe, patch_labels, refresh_applies, release_running,
    row_changes, settles, tombstone,
};
use decisions::{claim_holds, without_deleted};
pub use labels::{complete_listing, is_system_label, removed_labels, same_labels, sort_labels};

/// A message as a store holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageRecord {
    /// The message.
    pub id: MessageId,
    /// Its thread.
    pub thread_id: ThreadId,
    /// Observed labels (Gmail's state at `checkpoint`).
    pub labels: LabelSet,
    /// Where the labels were last observed in full; `None` until then.
    pub checkpoint: Option<HistoryId>,
    /// `Some(floor)` while the labels can't be trusted: history was lost
    /// (reconciliation) or the row came from a listing, and deltas since then
    /// were applied on an unverified base. Only a full observation at or after
    /// `floor` settles them; until then a verification fetch stays queued.
    pub unverified: Option<HistoryId>,
    /// Whether the raw content is stored.
    pub content: Content,
}

/// A message's raw content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Content {
    /// Not yet imported; an import job is recorded.
    Pending,
    /// Stored and loaded into memory.
    Imported(Box<StoredContent>),
    /// Stored in the backing store, omitted from a metadata-only partial load.
    ///
    /// Distinct from [`Self::Pending`]: the row is already imported, does not
    /// count as a pending import, must not emit a duplicate `MessageImported`
    /// entry, and its persisted `content` column must be left untouched.
    ImportedUnloaded,
}

impl Content {
    /// Whether raw content has been imported (loaded or omitted from a partial load).
    #[must_use]
    pub fn is_imported(&self) -> bool {
        matches!(self, Self::Imported(_) | Self::ImportedUnloaded)
    }

    /// Whether raw content is still pending import.
    #[must_use]
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Pending)
    }
}

/// Where and what the raw content is.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredContent {
    /// Where the raw content is.
    pub blob: BlobRef,
    /// Raw size in bytes.
    pub size: u64,
    /// Gmail's `internalDate`.
    pub internal_date: Timestamp,
    /// Header facts.
    pub headers: HeaderFacts,
    /// The facts extracted from the raw content (SPEC §4); `None` in rows
    /// written before they existed, or when the extractor gave up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facts: Option<MessageFacts>,
}

/// A message as hosts read it: labels with pending actions applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageView {
    /// The message.
    pub id: MessageId,
    /// Its thread.
    pub thread_id: ThreadId,
    /// What users should see: observed labels with pending actions applied.
    pub labels: LabelSet,
    /// What Gmail last showed.
    pub observed_labels: LabelSet,
    /// Bin labels that an unsettled local action removes, including a
    /// removal of a label absent from the observed row.
    pub bin_removals: LabelSet,
    /// Where the labels were last observed in full.
    pub checkpoint: Option<HistoryId>,
    /// Whether the labels await verification.
    pub unverified: bool,
    /// The raw content, once imported.
    pub content: Option<StoredContent>,
    /// Actions not yet confirmed by Gmail.
    pub pending_actions: u32,
    /// Actions Gmail refused for good.
    pub blocked_actions: u32,
}

impl MessageRecord {
    /// The view of this row given its intents.
    #[must_use]
    pub fn view(&self, intents: &[Intent]) -> MessageView {
        let count = |blocked: bool| {
            u32::try_from(
                intents
                    .iter()
                    .filter(|intent| matches!(intent.state, IntentState::Blocked(_)) == blocked)
                    .count(),
            )
            .unwrap_or(u32::MAX)
        };
        MessageView {
            id: self.id.clone(),
            thread_id: self.thread_id.clone(),
            labels: crate::labels::effective(&self.labels, intents),
            observed_labels: self.labels.clone(),
            bin_removals: intents
                .iter()
                .filter(|intent| {
                    intent.overlays()
                        && intent.change == outbox::LabelChange::Remove
                        && matches!(
                            intent.label.0.as_str(),
                            crate::labels::system::TRASH | crate::labels::system::SPAM
                        )
                })
                .map(|intent| intent.label.clone())
                .collect(),
            checkpoint: self.checkpoint,
            unverified: self.unverified.is_some(),
            content: match &self.content {
                Content::Pending | Content::ImportedUnloaded => None,
                Content::Imported(stored) => Some((**stored).clone()),
            },
            pending_actions: count(false),
            blocked_actions: count(true),
        }
    }
}

/// What the mirror holds for a message id (see [`AccountMirror::locate`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Located {
    /// A row; `imported` once its content is stored.
    Row {
        /// Whether the content is stored.
        imported: bool,
    },
    /// The message was deleted (I5: for good).
    Tombstone,
    /// Neither: never discovered here.
    Absent,
}

/// The account row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRecord {
    /// The current writer's epoch.
    pub epoch: Epoch,
    /// The newest engine version that wrote.
    pub engine_version: EngineVersion,
    /// The committed cursor.
    pub cursor: Option<HistoryId>,
    /// The lifecycle.
    pub sync: SyncState,
    /// When the watch expires.
    pub watch_expiration: Option<Timestamp>,
    /// Last user activity.
    pub last_activity: Option<Timestamp>,
    /// Active cooldown.
    pub cooldown: Option<Cooldown>,
    /// Seed for deterministic jitter.
    pub rng_seed: u64,
    /// When the label definitions were last listed.
    pub labels_refreshed_at: Option<Timestamp>,
    /// When the last mailbox completeness audit finished.
    pub audited_at: Option<Timestamp>,
    /// The next page of an unfinished audit.
    pub audit_progress: Option<crate::audit::AuditProgress>,
    /// Persisted audit retry time and page budget.
    pub audit_schedule: crate::audit::AuditSchedule,
    /// Change-feed entries at or before this state were compacted away.
    pub log_floor: StateSeq,
    /// Which incarnation of the account this is: set when it is tracked, so
    /// feed positions from before a forget are recognisably stale.
    pub generation: u64,
    /// Bumped by every local label write ([`AccountMirror::record_label`]):
    /// a listing sent under an older value is stale and not applied.
    pub label_generation: u64,
    /// Labels known to be deleted, with when: no observation may put them
    /// back on a row. Kept for [`DELETED_LABEL_MEMORY`]; a listing that
    /// names one again restores it.
    pub deleted_labels: BTreeMap<LabelId, Timestamp>,
    /// Bumped by every change to the draft index outside a listing and by
    /// every draft change history shows: a listing claimed at an older
    /// value is not applied (SPEC §7a).
    pub drafts_generation: u64,
    /// When the drafts were last listed.
    pub drafts_refreshed_at: Option<Timestamp>,
}

/// How long to filter a deleted label from late observations and replayed
/// history. Older history can still replay the matching removal (SPEC §6.6).
pub const DELETED_LABEL_MEMORY: std::time::Duration = std::time::Duration::from_hours(30 * 24);

impl AccountRecord {
    /// A freshly tracked account: no cursor, bootstrapping.
    #[must_use]
    pub fn new(account: &AccountId, generation: u64) -> Self {
        Self {
            epoch: Epoch(0),
            engine_version: EngineVersion(0),
            cursor: None,
            sync: SyncState::Bootstrapping(ReconcileProgress::begin(ReconcileReason::Bootstrap)),
            watch_expiration: None,
            last_activity: None,
            cooldown: None,
            rng_seed: stable_hash(account.as_str().as_bytes()),
            labels_refreshed_at: None,
            audited_at: None,
            audit_progress: None,
            audit_schedule: crate::audit::AuditSchedule::default(),
            log_floor: StateSeq(0),
            generation,
            label_generation: 0,
            deleted_labels: BTreeMap::new(),
            drafts_generation: 0,
            drafts_refreshed_at: None,
        }
    }
}

// ------------------------------------------------------------ the in-memory mirror

/// One account's complete mirror, applying commits with the shared rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountMirror {
    /// The account.
    pub account: AccountId,
    /// The account row.
    pub record: AccountRecord,
    /// Messages by id.
    pub messages: BTreeMap<MessageId, MessageRecord>,
    /// Tombstones by id.
    pub tombstones: BTreeMap<MessageId, HistoryId>,
    /// Jobs by kind.
    pub jobs: BTreeMap<JobKind, Job>,
    /// Reconciliation: scopes each message was listed in.
    pub seen: BTreeMap<MessageId, BTreeSet<ListScope>>,
    /// Ids collected by the current mailbox audit.
    pub audit_seen: BTreeSet<String>,
    /// Label definitions.
    pub labels: Vec<Label>,
    /// Sequence at which each current definition first appeared.
    pub label_defined: BTreeMap<LabelId, StateSeq>,
    /// Pending user actions, one per (message, label).
    pub intents: BTreeMap<(MessageId, crate::ids::LabelId), Intent>,
    /// The draft index.
    pub drafts: DraftIndex,
    /// Raw submissions keyed by the host's key.
    pub submissions: BTreeMap<crate::submission::SubmissionKey, crate::submission::SubmissionRow>,
    /// Reserved outgoing tokens.
    pub send_tokens: BTreeMap<String, crate::submission::TokenOwner>,
    /// The change log.
    pub log: Vec<(StateSeq, Change)>,
    /// The latest change-log position.
    pub seq: StateSeq,
    /// The registered feed consumers, by name. Commits never touch them.
    pub consumers: BTreeMap<ConsumerName, ConsumerCursor>,
}

impl AccountMirror {
    /// An empty mirror for a freshly tracked `account`.
    #[must_use]
    pub fn new(account: AccountId, generation: u64) -> Self {
        Self {
            record: AccountRecord::new(&account, generation),
            account,
            messages: BTreeMap::new(),
            tombstones: BTreeMap::new(),
            jobs: BTreeMap::new(),
            seen: BTreeMap::new(),
            audit_seen: BTreeSet::new(),
            labels: Vec::new(),
            label_defined: BTreeMap::new(),
            intents: BTreeMap::new(),
            drafts: DraftIndex::new(),
            submissions: BTreeMap::new(),
            send_tokens: BTreeMap::new(),
            log: Vec::new(),
            seq: StateSeq(0),
            consumers: BTreeMap::new(),
        }
    }

    /// A message's intents.
    #[must_use]
    pub fn intents_of(&self, id: &MessageId) -> Vec<Intent> {
        self.intents
            .values()
            .filter(|intent| &intent.message == id)
            .cloned()
            .collect()
    }

    /// How hosts see a message.
    #[must_use]
    pub fn view(&self, id: &MessageId) -> Option<MessageView> {
        Some(self.messages.get(id)?.view(&self.intents_of(id)))
    }

    /// The rows of thread `id`, drafts included, in id order. The empty id
    /// is never a thread: rows a record without a thread id created are not
    /// grouped together (SPEC §4).
    pub fn thread_members<'a>(
        &'a self,
        id: &'a ThreadId,
    ) -> impl Iterator<Item = &'a MessageRecord> + 'a {
        self.messages
            .values()
            .filter(move |record| !id.0.is_empty() && &record.thread_id == id)
    }

    /// How hosts see a thread; `None` if the mirror has no message in it.
    #[must_use]
    pub fn thread(&self, id: &ThreadId) -> Option<crate::thread::ThreadView> {
        let members = self
            .thread_members(id)
            .map(|record| record.view(&self.intents_of(&record.id)))
            .collect();
        crate::thread::view(id, members)
    }

    /// What the mirror holds for each of `ids`, in the order given: a row
    /// (with or without its content), a tombstone, or nothing. A read: it
    /// changes nothing.
    #[must_use]
    pub fn locate(&self, ids: &[MessageId]) -> Vec<(MessageId, Located)> {
        ids.iter()
            .map(|id| {
                let located = match (self.messages.get(id), self.tombstones.contains_key(id)) {
                    (_, true) => Located::Tombstone,
                    (Some(record), false) => Located::Row {
                        imported: record.content.is_imported(),
                    },
                    (None, false) => Located::Absent,
                };
                (id.clone(), located)
            })
            .collect()
    }

    /// The label definitions as last synced, in id order.
    #[must_use]
    pub fn label_definitions(&self) -> Vec<Label> {
        let mut labels = self.labels.clone();
        sort_labels(&mut labels);
        labels
    }

    /// Hand the account to a new engine: bump the epoch, record the version,
    /// release claims held by earlier engines.
    pub fn claim(&mut self, version: EngineVersion) -> Result<StoreSnapshot, Rejection> {
        if version < self.record.engine_version {
            return Err(Rejection::StaleVersion);
        }
        let next_epoch = self
            .record
            .epoch
            .0
            .checked_add(1)
            .ok_or(Rejection::InvalidTransition)?;
        self.record.epoch = Epoch(next_epoch);
        self.record.engine_version = version;
        for job in self.jobs.values_mut() {
            if let JobState::Running(_) = job.state {
                job.state = JobState::Ready {
                    due_at: Timestamp(i64::MIN),
                };
            }
        }
        Ok(self.snapshot())
    }

    /// The snapshot a new engine is built from.
    #[must_use]
    pub fn snapshot(&self) -> StoreSnapshot {
        StoreSnapshot {
            account: self.account.clone(),
            epoch: self.record.epoch,
            engine_version: self.record.engine_version,
            cursor: self.record.cursor,
            sync: self.record.sync.clone(),
            watch_expiration: self.record.watch_expiration,
            last_activity: self.record.last_activity,
            cooldown: self.record.cooldown.clone(),
            rng_seed: self.record.rng_seed,
            labels_refreshed_at: self.record.labels_refreshed_at,
            audited_at: self.record.audited_at,
            audit_progress: self.record.audit_progress.clone(),
            audit_schedule: self.record.audit_schedule,
            account_generation: self.record.generation,
            label_ids: self.labels.iter().map(|label| label.id.clone()).collect(),
            drafts_refreshed_at: self.record.drafts_refreshed_at,
        }
    }

    /// Apply a commit atomically: all of it, or (on a rejected guard) none.
    pub fn apply(&mut self, commit: &Commit) -> CommitOutcome {
        let claimed = commit
            .claim
            .as_ref()
            .and_then(|claim| self.jobs.get(&claim.kind));
        if let Err(rejection) = check_guards(&self.record, commit, claimed) {
            return CommitOutcome::Rejected(rejection);
        }
        // Never persist a lifecycle and cursor that contradict each other
        // (e.g. Live without a cursor): the next engine couldn't start.
        // Validate the resulting (sync, cursor) before mutating in place so
        // an invalid transition rejects atomically without cloning the mirror.
        let mut next_sync = commit
            .sync
            .clone()
            .unwrap_or_else(|| self.record.sync.clone());
        for op in &commit.account_ops {
            if let AccountOp::Block(reason) = op {
                let resume = match next_sync {
                    SyncState::Blocked { resume, .. } => resume,
                    current => Box::new(current),
                };
                next_sync = SyncState::Blocked {
                    reason: reason.clone(),
                    resume,
                };
            }
        }
        let next_cursor = commit
            .cursor
            .as_ref()
            .map(|cursor| cursor.to)
            .or(self.record.cursor);
        if crate::state::check_sync_cursor(&next_sync, next_cursor).is_err() {
            return CommitOutcome::Rejected(Rejection::InvalidTransition);
        }
        let skipped = self.apply_unguarded(commit);
        CommitOutcome::Applied {
            state: self.seq,
            skipped,
        }
    }

    fn apply_account_op(&mut self, op: &AccountOp) {
        match op {
            AccountOp::SetWatchExpiration(at) => self.record.watch_expiration = Some(*at),
            AccountOp::SetCooldown(cooldown) => {
                if self
                    .record
                    .cooldown
                    .as_ref()
                    .is_none_or(|current| current.until < cooldown.until)
                {
                    self.record.cooldown = Some(cooldown.clone());
                }
            }
            AccountOp::ClearCooldown => self.record.cooldown = None,
            AccountOp::SetLastActivity(at) => {
                self.record.last_activity =
                    Some(self.record.last_activity.map_or(*at, |t| t.max(*at)));
            }
            AccountOp::SetLabelsRefreshedAt(at) => {
                self.record.labels_refreshed_at =
                    Some(self.record.labels_refreshed_at.map_or(*at, |t| t.max(*at)));
            }
            AccountOp::SetDraftsRefreshedAt(at) => {
                self.record.drafts_refreshed_at =
                    Some(self.record.drafts_refreshed_at.map_or(*at, |t| t.max(*at)));
            }
            AccountOp::Block(reason) => {
                let resume = match std::mem::replace(&mut self.record.sync, SyncState::Live) {
                    SyncState::Blocked { resume, .. } => resume,
                    current => Box::new(current),
                };
                self.record.sync = SyncState::Blocked {
                    reason: reason.clone(),
                    resume,
                };
            }
        }
    }

    fn apply_labels_and_account_ops(&mut self, commit: &Commit, seq: StateSeq) -> u32 {
        let mut skipped = 0;
        let mut labels_applied = false;
        let mut replace_all_skipped = false;
        for op in &commit.labels {
            if self.apply_label(op, seq) {
                labels_applied = true;
            } else {
                skipped += 1;
                if matches!(op, crate::commit::LabelOp::ReplaceAll { .. }) {
                    replace_all_skipped = true;
                }
            }
        }
        for op in &commit.account_ops {
            if matches!(op, AccountOp::SetDraftsRefreshedAt(_)) && !commit.drafts.is_empty() {
                continue;
            }
            if matches!(op, AccountOp::SetLabelsRefreshedAt(_))
                && (replace_all_skipped || (!commit.labels.is_empty() && !labels_applied))
            {
                continue;
            }
            self.apply_account_op(op);
        }
        skipped
    }

    fn apply_unguarded(&mut self, commit: &Commit) -> u32 {
        self.seq = StateSeq(self.seq.0 + 1);
        let seq = self.seq;
        if let Some(sync) = &commit.sync {
            if matches!(
                sync,
                SyncState::Reconciling(_) | SyncState::Bootstrapping(_)
            ) {
                self.abandon_active_audit();
            }
            self.record.sync = sync.clone();
        }
        if let Some(cursor) = &commit.cursor {
            self.record.cursor = Some(cursor.to);
        }
        let mut skipped = self.apply_labels_and_account_ops(commit, seq);
        for op in &commit.messages {
            let before = message_op_id(op).and_then(|id| self.messages.get(id));
            let existed = before.is_some();
            let was_imported = before.is_some_and(|r| r.content.is_imported());
            if matches!(op, MessageOp::FinishReconcile { .. }) {
                self.abandon_active_audit();
            }
            let applied = self.apply_message(op, &commit.job_plan, seq);
            if !applied {
                skipped += 1;
            }
            self.settle(op, commit.claim.as_ref(), seq);
            let raw_owner = applied
                && !was_imported
                && self.confirm_submission(op, commit.job_plan.verify_due_at, seq);
            let effects = self.draft_rules(
                op,
                existed,
                was_imported || raw_owner || !applied,
                commit.job_plan.verify_due_at,
            );
            self.draft_effects(effects, commit.job_plan.draft_refresh_due_at, seq);
        }
        for op in &commit.intents {
            if !self.apply_intent(op, &commit.job_plan, seq) {
                skipped += 1;
            }
        }
        let refresh_attempts = self.refresh_attempts(commit);
        for op in &commit.jobs {
            match op {
                JobOp::Enqueue(new) => self.enqueue(new),
                JobOp::Finish { claim, outcome } => {
                    if claim_holds(self.jobs.get(&claim.kind), claim) {
                        match self
                            .jobs
                            .get(&claim.kind)
                            .and_then(|job| finish(job, outcome))
                        {
                            Some(job) => {
                                self.jobs.insert(claim.kind.clone(), job);
                            }
                            None => {
                                self.jobs.remove(&claim.kind);
                            }
                        }
                    } else {
                        skipped += 1;
                    }
                }
            }
        }
        // After the jobs: a listing that may not apply lists again, after
        // its own job finished.
        let mut drafts_applied = false;
        for op in &commit.drafts {
            if self.apply_draft(op, &commit.job_plan, refresh_attempts, seq) {
                drafts_applied = true;
            } else {
                skipped += 1;
            }
        }
        if drafts_applied {
            for op in &commit.account_ops {
                if matches!(op, AccountOp::SetDraftsRefreshedAt(_)) {
                    self.apply_account_op(op);
                }
            }
        }
        self.keep_verifying(commit);
        self.requeue_finished_jobs(commit);
        skipped
    }

    /// Changes admitted while a delivery was in flight go out next, and
    /// queued submissions are never stranded if `SendSubmissions` finishes.
    fn requeue_finished_jobs(&mut self, commit: &Commit) {
        for op in &commit.jobs {
            if let JobOp::Finish { claim, .. } = op {
                match &claim.kind {
                    JobKind::Deliver(id) => self.enqueue_delivery(id, &commit.job_plan),
                    JobKind::SendSubmissions
                        if !self.jobs.contains_key(&JobKind::SendSubmissions) =>
                    {
                        if let Some((at, _)) = self.next_submission() {
                            self.enqueue_submission(at);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// An unverified row keeps a verification queued until one settles it
    /// (a fetch from before the latest delta doesn't).
    fn keep_verifying(&mut self, commit: &Commit) {
        let touched: BTreeSet<MessageId> = commit
            .messages
            .iter()
            .filter_map(|op| match op {
                MessageOp::Observe(o) | MessageOp::MarkImported { observation: o, .. } => {
                    Some(o.id.clone())
                }
                MessageOp::PatchLabels { id, .. } => Some(id.clone()),
                MessageOp::Tombstone { .. }
                | MessageOp::Listed { .. }
                | MessageOp::FinishReconcile { .. } => None,
            })
            .chain(
                commit
                    .claim
                    .iter()
                    .filter_map(|claim| claim.kind.message().cloned()),
            )
            .collect();
        let touched: BTreeSet<MessageId> = touched
            .into_iter()
            .chain(commit.intents.iter().flat_map(|op| {
                match op {
                    IntentOp::Delivered { versions, .. } | IntentOp::Block { versions, .. } => {
                        versions
                            .iter()
                            .map(|d| d.message.clone())
                            .collect::<Vec<_>>()
                    }
                    IntentOp::Request(_) => Vec::new(),
                }
            }))
            .collect();
        for id in touched {
            let unverified = self
                .messages
                .get(&id)
                .is_some_and(|r| r.unverified.is_some());
            // A delivered action waits for a fetch claimed after it.
            let awaiting = self.messages.contains_key(&id)
                && self.intents.values().any(|intent| {
                    intent.message == id && matches!(intent.state, IntentState::Delivered { .. })
                });
            let verify_queued = self.jobs.contains_key(&JobKind::Verify(id.clone()));
            let import_queued = self.jobs.contains_key(&JobKind::Import(id.clone()));
            if awaiting {
                self.enqueue(&NewJob {
                    kind: JobKind::Verify(id),
                    priority: Priority::Live,
                    due_at: commit.job_plan.confirm_due_at,
                });
            } else if unverified && (verify_queued || !import_queued) {
                self.enqueue(&NewJob {
                    kind: JobKind::Verify(id),
                    priority: commit.job_plan.priority,
                    due_at: commit.job_plan.verify_due_at,
                });
            }
        }
    }

    /// Enqueue delivery for a message with pending intents (no-op otherwise).
    fn enqueue_delivery(&mut self, id: &MessageId, plan: &JobPlan) {
        let pending = self
            .intents
            .values()
            .any(|intent| &intent.message == id && intent.state == IntentState::Pending);
        if pending && self.messages.contains_key(id) {
            self.enqueue(&NewJob {
                kind: JobKind::Deliver(id.clone()),
                priority: Priority::Foreground,
                due_at: plan.deliver_due_at,
            });
        }
    }

    /// Drop the intents of deleted messages; clear delivered intents a
    /// confirmation fetch settles.
    fn settle(&mut self, op: &MessageOp, claim: Option<&JobClaim>, seq: StateSeq) {
        let id = match (op, claim) {
            (MessageOp::Tombstone { id, .. }, _) => {
                // The deletion itself is the change consumers see.
                self.intents.retain(|(message, _), _| message != id);
                return;
            }
            (MessageOp::Observe(observation), Some(claim))
                if claim.kind == JobKind::Verify(observation.id.clone()) =>
            {
                (&observation.id, claim.attempt)
            }
            // Only a verification fetch can confirm a delivery: an
            // observation from history or an import may predate it.
            (
                MessageOp::Observe(_)
                | MessageOp::PatchLabels { .. }
                | MessageOp::MarkImported { .. }
                | MessageOp::Listed { .. }
                | MessageOp::FinishReconcile { .. },
                _,
            ) => return,
        };
        let (id, attempt) = id;
        let before = self.intents.len();
        self.intents
            .retain(|(message, _), intent| message != id || !settles(intent, attempt));
        if self.intents.len() != before {
            self.log_overlay(id, seq);
        }
    }

    /// Record how a message should look now that its intents changed.
    fn log_overlay(&mut self, id: &MessageId, seq: StateSeq) {
        if let Some(record) = self.messages.get(id) {
            let labels = crate::labels::effective(&record.labels, &self.intents_of(id));
            let thread_id = record.thread_id.clone();
            self.log.push((
                seq,
                Change::OverlayChanged {
                    id: id.clone(),
                    thread_id,
                    labels,
                },
            ));
        }
    }

    /// Apply one intent operation; `false` if it changed nothing.
    fn apply_intent(&mut self, op: &IntentOp, plan: &JobPlan, seq: StateSeq) -> bool {
        match op {
            IntentOp::Request(request) => {
                let (targets, action): (Vec<MessageId>, _) = match request {
                    ActionRequest::Messages { ids, action } => (ids.clone(), action),
                    ActionRequest::Thread { id, action } => (
                        self.thread_members(id)
                            .filter(|record| !crate::labels::is_draft(&record.labels))
                            .map(|record| record.id.clone())
                            .collect(),
                        action,
                    ),
                };
                let mut admitted = false;
                for target in targets {
                    let Some(record) = self.messages.get(&target) else {
                        continue;
                    };
                    // A change to a label remembered as deleted is not
                    // admitted: Gmail would refuse to add it, and removing
                    // it changes nothing.
                    let new: Vec<Intent> = admit(record, &self.intents_of(&target), action)
                        .into_iter()
                        .filter(|intent| !self.record.deleted_labels.contains_key(&intent.label))
                        .collect();
                    if new.is_empty() {
                        continue;
                    }
                    for intent in new {
                        self.intents
                            .insert((intent.message.clone(), intent.label.clone()), intent);
                    }
                    self.log_overlay(&target, seq);
                    self.enqueue_delivery(&target, plan);
                    admitted = true;
                }
                admitted
            }
            IntentOp::Delivered { versions, at, by } => {
                let mut any = false;
                for delivery in versions {
                    if let Some(intent) = self.matching(delivery) {
                        intent.state = IntentState::Delivered {
                            at: *at,
                            attempt: *by,
                        };
                        any = true;
                    }
                }
                let messages: BTreeSet<MessageId> =
                    versions.iter().map(|d| d.message.clone()).collect();
                for message in messages {
                    if self.messages.contains_key(&message) {
                        self.enqueue(&NewJob {
                            kind: JobKind::Verify(message),
                            priority: Priority::Live,
                            due_at: plan.confirm_due_at,
                        });
                    }
                }
                any
            }
            IntentOp::Block { versions, failure } => {
                let mut any = false;
                for delivery in versions {
                    if let Some(intent) = self.matching(delivery) {
                        intent.state = IntentState::Blocked(failure.clone());
                        any = true;
                        let message = delivery.message.clone();
                        self.log_overlay(&message, seq);
                    }
                }
                any
            }
        }
    }

    /// The pending intent a delivery carried, if it is still that version.
    fn matching(&mut self, delivery: &Delivery) -> Option<&mut Intent> {
        self.intents
            .get_mut(&(delivery.message.clone(), delivery.label.clone()))
            .filter(|intent| {
                intent.version == delivery.version && intent.state == IntentState::Pending
            })
    }

    fn enqueue(&mut self, new: &NewJob) {
        let job = enqueue(self.jobs.get(&new.kind), new);
        self.jobs.insert(new.kind.clone(), job);
    }

    /// Apply one message operation; `false` if its condition didn't hold.
    fn apply_message(&mut self, op: &MessageOp, plan: &JobPlan, seq: StateSeq) -> bool {
        let filtered;
        let op = if self.record.deleted_labels.is_empty() {
            op
        } else {
            filtered = without_deleted(op, &self.record.deleted_labels);
            &filtered
        };
        let decision = match op {
            MessageOp::Observe(observation) => observe(
                self.messages.get(&observation.id),
                self.tombstones.get(&observation.id).copied(),
                observation,
                plan,
            ),
            MessageOp::PatchLabels {
                id,
                add,
                remove,
                checkpoint,
            } => patch_labels(
                self.messages.get(id),
                self.tombstones.get(id).copied(),
                id,
                add,
                remove,
                *checkpoint,
                plan,
            ),
            MessageOp::MarkImported {
                observation,
                blob,
                size,
                internal_date,
                headers,
                facts,
            } => mark_imported(
                self.messages.get(&observation.id),
                self.tombstones.get(&observation.id).copied(),
                observation,
                StoredContent {
                    blob: blob.clone(),
                    size: *size,
                    internal_date: *internal_date,
                    headers: (**headers).clone(),
                    facts: facts.as_deref().cloned(),
                },
                plan,
            ),
            MessageOp::Tombstone { id, evidence } => {
                let import_running = matches!(
                    self.jobs
                        .get(&JobKind::Import(id.clone()))
                        .map(|job| &job.state),
                    Some(JobState::Running(_))
                );
                self.seen.remove(id);
                tombstone(
                    self.messages.get(id),
                    self.tombstones.get(id).copied(),
                    id,
                    *evidence,
                    import_running,
                    plan,
                )
            }
            MessageOp::Listed {
                id,
                thread_id,
                scope,
                baseline: _,
            } => {
                let decision = listed(
                    self.messages.get(id),
                    self.tombstones.get(id).copied(),
                    id,
                    thread_id,
                    plan,
                );
                if decision.row != MessageEffect::Skip {
                    self.seen
                        .entry(id.clone())
                        .or_default()
                        .insert(scope.clone());
                }
                decision
            }
            MessageOp::FinishReconcile { baseline } => {
                self.finish_reconciliation(*baseline, plan, seq);
                return true;
            }
        };
        self.realize(decision, seq)
    }

    /// [`MessageOp::FinishReconcile`]: every row, with the scopes it was
    /// listed in. Mutates in place so large accounts never clone every
    /// `MessageRecord` (and its `StoredContent`).
    fn finish_reconciliation(&mut self, baseline: HistoryId, plan: &JobPlan, seq: StateSeq) {
        let mut seen = std::mem::take(&mut self.seen);
        // A label deleted since it was enumerated lists nothing.
        let deleted = &self.record.deleted_labels;
        for scopes in seen.values_mut() {
            scopes.retain(|scope| match scope {
                ListScope::All => true,
                ListScope::Label(label) => !deleted.contains_key(label),
            });
        }
        let jobs = &mut self.jobs;
        let log = &mut self.log;
        let release_job = |jobs: &mut BTreeMap<JobKind, Job>, kind: JobKind, due_at: Timestamp| {
            if let Some(job) = jobs.get_mut(&kind)
                && matches!(job.state, JobState::Running(_))
            {
                job.state = JobState::Ready { due_at };
            }
        };
        for record in self.messages.values_mut() {
            match (record.checkpoint, seen.get(&record.id)) {
                (Some(checkpoint), _) if checkpoint >= baseline => {}
                (None, Some(scopes)) => {
                    let new_labels: LabelSet = scopes
                        .iter()
                        .filter_map(|scope| match scope {
                            ListScope::All => None,
                            ListScope::Label(label) => Some(label.clone()),
                        })
                        .collect();
                    if record.labels != new_labels {
                        log.push((
                            seq,
                            Change::LabelsChanged {
                                id: record.id.clone(),
                                thread_id: record.thread_id.clone(),
                                added: new_labels.difference(&record.labels).cloned().collect(),
                                removed: record.labels.difference(&new_labels).cloned().collect(),
                            },
                        ));
                        record.labels = new_labels;
                    }
                    release_job(jobs, JobKind::Import(record.id.clone()), plan.import_due_at);
                    release_job(jobs, JobKind::Verify(record.id.clone()), plan.verify_due_at);
                }
                (checkpoint, _) => {
                    record.unverified = Some(
                        record
                            .unverified
                            .unwrap_or(HistoryId(0))
                            .max(checkpoint.unwrap_or(HistoryId(0))),
                    );
                    release_job(jobs, JobKind::Import(record.id.clone()), plan.import_due_at);
                    release_job(jobs, JobKind::Verify(record.id.clone()), plan.verify_due_at);
                    let new = NewJob {
                        kind: JobKind::Verify(record.id.clone()),
                        priority: plan.priority,
                        due_at: plan.verify_due_at,
                    };
                    let job = enqueue(jobs.get(&new.kind), &new);
                    jobs.insert(new.kind, job);
                }
            }
        }
    }

    /// Carry out a decision; `false` if it was a skip.
    fn realize(&mut self, decision: Decision, seq: StateSeq) -> bool {
        let applied = match decision.row {
            MessageEffect::Skip => false,
            MessageEffect::Keep => true,
            MessageEffect::Put(record) => {
                let previous = self.messages.get(&record.id);
                for change in row_changes(previous, &record) {
                    self.log.push((seq, change));
                }
                self.messages.insert(record.id.clone(), record);
                true
            }
            MessageEffect::Delete { id, checkpoint } => {
                let previous = self.messages.remove(&id);
                self.tombstones.insert(id.clone(), checkpoint);
                self.log.push((
                    seq,
                    Change::MessageDeleted {
                        id,
                        thread_id: previous.as_ref().map(|r| r.thread_id.clone()),
                        labels: previous.map(|r| r.labels),
                    },
                ));
                true
            }
        };
        for kind in &decision.cancel {
            self.jobs.remove(kind);
        }
        for (kind, due_at) in &decision.release {
            if let Some(job) = self.jobs.get(kind) {
                let released = release_running(job, *due_at);
                self.jobs.insert(kind.clone(), released);
            }
        }
        for job in &decision.enqueue {
            self.enqueue(job);
        }
        applied
    }

    /// Lightweight per-account head state (pure; no claim).
    #[must_use]
    pub fn head(&self) -> crate::status::AccountHead {
        crate::status::AccountHead {
            account: self.account.clone(),
            sync: self.record.sync.clone(),
            epoch: self.record.epoch,
            cursor: self.record.cursor,
            watch_expiration: self.record.watch_expiration,
            last_activity: self.record.last_activity,
            cooldown: self.record.cooldown.clone(),
            state: self.seq,
            generation: self.record.generation,
            has_pending_imports: self.messages.values().any(|r| r.content.is_pending()),
        }
    }

    /// What the store holds about the account (pure; no claim).
    #[must_use]
    pub fn status(&self) -> crate::status::AccountStatus {
        let mut jobs = crate::status::JobCounts::default();
        for job in self.jobs.values() {
            jobs.add(&job.state);
        }
        let mut actions = crate::status::ActionCounts::default();
        for intent in self.intents.values() {
            actions.add(&intent.state);
        }
        let count = |pred: &dyn Fn(&MessageRecord) -> bool| {
            self.messages.values().filter(|r| pred(r)).count() as u64
        };
        crate::status::AccountStatus {
            account: self.account.clone(),
            sync: self.record.sync.clone(),
            epoch: self.record.epoch,
            cursor: self.record.cursor,
            watch_expiration: self.record.watch_expiration,
            last_activity: self.record.last_activity,
            cooldown: self.record.cooldown.clone(),
            state: self.seq,
            generation: self.record.generation,
            messages: self.messages.len() as u64,
            pending_imports: count(&|r| r.content.is_pending()),
            unverified: count(&|r| r.unverified.is_some()),
            jobs,
            actions,
        }
    }

    /// Resume a blocked account after an operator fixed the cause: restore
    /// the phase it was blocked in and make jobs blocked by the account
    /// problem ready again (jobs Gmail refused for good stay blocked). The
    /// next engine to claim the account carries on.
    pub fn resume(&mut self, now: Timestamp) -> crate::status::ResumeOutcome {
        let resume = match &self.record.sync {
            SyncState::Blocked { resume, .. } => (**resume).clone(),
            SyncState::Bootstrapping(_) | SyncState::Live | SyncState::Reconciling(_) => {
                return crate::status::ResumeOutcome::NotBlocked;
            }
        };
        let phase = resume.phase();
        self.record.sync = resume;
        let mut jobs = 0;
        for job in self.jobs.values_mut() {
            if let JobState::Blocked(crate::retry::BlockingFailure {
                class: crate::retry::Blocking::Account(_),
                ..
            }) = job.state
            {
                job.state = JobState::Ready { due_at: now };
                jobs += 1;
            }
        }
        crate::status::ResumeOutcome::Resumed { phase, jobs }
    }

    /// Admit a user action directly, outside any engine: a user's intent is
    /// not fenced by whichever engine currently holds the account, so a sync
    /// that supersedes another can't lose it. Delivery is a durable job the
    /// current engine runs. Returns how many messages got new intents.
    pub fn admit_action(&mut self, request: &ActionRequest, now: Timestamp) -> u32 {
        let plan = JobPlan {
            priority: Priority::Foreground,
            import_due_at: now,
            draft_import_due_at: now,
            verify_due_at: now,
            cleanup_due_at: now,
            deliver_due_at: now,
            confirm_due_at: now,
            draft_refresh_due_at: now,
        };
        self.seq = StateSeq(self.seq.0 + 1);
        let seq = self.seq;
        self.apply_intent(&IntentOp::Request(request.clone()), &plan, seq);
        let admitted = self.log.iter().filter(|(s, _)| *s == seq).count();
        if admitted > 0 {
            self.record.last_activity = Some(self.record.last_activity.map_or(now, |t| t.max(now)));
        }
        u32::try_from(admitted).unwrap_or(u32::MAX)
    }

    /// Record deletions a purge proved with `messagesDeleted` history
    /// records, outside any engine: like
    /// [`Self::admit_action`] it is not fenced by an epoch. Each goes
    /// through the same tombstone rule as a sync's: the row goes, the
    /// tombstone stays, `MessageDeleted` is logged with the last thread and
    /// labels, the message's jobs and intents are cancelled and its content
    /// gets a cleanup after [`crate::engine::BLOB_GRACE`]. Applying a
    /// deletion ahead of the cursor is sound because deletion is final
    /// (I5): every later record about the id is skipped, and a repeated
    /// tombstone logs nothing. Returns how many messages it deleted.
    pub fn record_deleted(
        &mut self,
        deletions: &[(MessageId, DeletionEvidence)],
        now: Timestamp,
    ) -> u32 {
        let plan = JobPlan {
            priority: Priority::Live,
            import_due_at: now,
            draft_import_due_at: now,
            verify_due_at: now,
            cleanup_due_at: now.plus(crate::engine::BLOB_GRACE),
            deliver_due_at: now,
            confirm_due_at: now,
            // Purge refuses drafts: no draft row names a purged message.
            draft_refresh_due_at: now,
        };
        let seq = StateSeq(self.seq.0 + 1);
        let mut deleted = 0;
        for (id, evidence) in deletions {
            let op = MessageOp::Tombstone {
                id: id.clone(),
                evidence: *evidence,
            };
            if self.apply_message(&op, &plan, seq) {
                deleted += 1;
                self.settle(&op, None, seq);
            }
        }
        if deleted > 0 {
            self.seq = seq;
        }
        deleted
    }

    /// Up to `limit` ids of messages whose observed labels hold `label`,
    /// after `after`, in id order (what `empty` pages through).
    #[must_use]
    pub fn message_ids_labelled(
        &self,
        label: &crate::ids::LabelId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Vec<MessageId> {
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        self.messages
            .values()
            .filter(|record| after.is_none_or(|after| record.id > *after))
            .filter(|record| record.labels.contains(label))
            .take(limit)
            .map(|record| record.id.clone())
            .collect()
    }

    /// Import jobs in the Foreground class, ready or running (what
    /// [`FOREGROUND_IMPORT_CAP`] bounds).
    #[must_use]
    pub fn foreground_imports(&self) -> usize {
        self.jobs
            .values()
            .filter(|job| {
                matches!(job.kind, JobKind::Import(_))
                    && job.priority == Priority::Foreground
                    && matches!(
                        job.state,
                        JobState::Ready { .. } | JobState::Deferred { .. } | JobState::Running(_)
                    )
            })
            .count()
    }

    /// A user opened these messages: raise their queued imports to the
    /// Foreground class, outside any engine (like [`Self::admit_action`]).
    /// Safe without the epoch fence because it only ever raises a class and
    /// never creates or finishes a job; nothing else changes, so the feed
    /// and the account's state stay where they were. Each distinct id is
    /// reported in exactly one group of [`Prioritised`].
    pub fn prioritise(&mut self, ids: &[MessageId], now: Timestamp) -> Prioritised {
        let foreground = self.foreground_imports();
        self.prioritise_counted(ids, now, foreground)
    }

    /// [`Self::prioritise`] for a mirror holding only the rows and jobs of
    /// `ids` (a SQL store's partial load), with the account's Foreground
    /// imports counted by the store.
    pub fn prioritise_counted(
        &mut self,
        ids: &[MessageId],
        now: Timestamp,
        mut foreground: usize,
    ) -> Prioritised {
        let mut report = Prioritised::default();
        let mut seen = BTreeSet::new();
        for id in ids {
            if !seen.insert(id) {
                continue;
            }
            let kind = JobKind::Import(id.clone());
            let group = match (
                self.messages.get(id).map(|r| &r.content),
                self.jobs.get(&kind),
            ) {
                (Some(Content::Imported(_) | Content::ImportedUnloaded), _) => &mut report.imported,
                // No row (never discovered, or tombstoned); a pending row
                // always has its import (I6), so none is created here.
                (None, _) | (Some(Content::Pending), None) => &mut report.unknown,
                (Some(Content::Pending), Some(job)) => match job.state {
                    JobState::Blocked(_) => &mut report.blocked,
                    JobState::Ready { .. } | JobState::Deferred { .. } | JobState::Running(_)
                        if job.priority == Priority::Foreground =>
                    {
                        &mut report.queued
                    }
                    JobState::Ready { .. } | JobState::Deferred { .. } | JobState::Running(_)
                        if foreground >= FOREGROUND_IMPORT_CAP =>
                    {
                        &mut report.over_limit
                    }
                    JobState::Ready { .. } | JobState::Deferred { .. } | JobState::Running(_) => {
                        let raised = crate::jobs::prioritise(job, now);
                        self.jobs.insert(kind, raised);
                        foreground += 1;
                        &mut report.queued
                    }
                },
            };
            group.push(id.clone());
        }
        report
    }

    /// Bring stored facts up to date, outside any engine: like an admitted
    /// action, a refresh is not fenced by the engine holding the account and
    /// does not supersede it. Each update applies only by [`refresh_applies`];
    /// every applied one logs a `FactsRefreshed` entry, all under one new
    /// state (none when nothing applied). Returns how many applied.
    pub fn refresh_facts(&mut self, updates: &[FactsUpdate]) -> u32 {
        let seq = StateSeq(self.seq.0 + 1);
        let mut applied = 0;
        for update in updates {
            let Some(record) = self.messages.get_mut(&update.id) else {
                continue;
            };
            if !refresh_applies(record, update) {
                continue;
            }
            if let Content::Imported(stored) = &mut record.content {
                stored.facts = Some(update.facts.clone());
                stored.size = update.size;
            }
            self.log.push((
                seq,
                Change::FactsRefreshed {
                    id: record.id.clone(),
                    thread_id: record.thread_id.clone(),
                },
            ));
            applied += 1;
        }
        if applied > 0 {
            self.seq = seq;
        }
        applied
    }

    /// When the earliest ready job is due (see [`crate::jobs::next_due`]).
    #[must_use]
    pub fn next_due(&self) -> Option<Timestamp> {
        let jobs: Vec<Job> = self.jobs.values().cloned().collect();
        crate::jobs::next_due(&jobs)
    }

    /// Claim up to `limit` due jobs for `attempt`, for the engine of `epoch`.
    /// A claim from an older engine is refused, so its jobs can't be held by
    /// an engine that no longer exists.
    pub fn claim_jobs(
        &mut self,
        epoch: Epoch,
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
    ) -> Result<Vec<ClaimedJob>, Rejection> {
        self.claim_jobs_from(epoch, limit, now, attempt, crate::quota::Priority::Backfill)
    }

    /// [`Self::claim_jobs`] for jobs of at least `floor` priority.
    pub fn claim_jobs_from(
        &mut self,
        epoch: Epoch,
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
        floor: crate::quota::Priority,
    ) -> Result<Vec<ClaimedJob>, Rejection> {
        if epoch != self.record.epoch {
            return Err(Rejection::StaleEpoch);
        }
        let mut claimed = Vec::new();
        for _ in 0..limit {
            let jobs: Vec<Job> = self.jobs.values().cloned().collect();
            let Some(job) = crate::jobs::pick_next_from(&jobs, now, floor) else {
                break;
            };
            let kind = job.kind.clone();
            let context = ClaimContext {
                drafts_generation: self.record.drafts_generation,
                now,
            };
            let work = ClaimedWork::plan(kind.clone(), context, |id| {
                outbox::plan_delivery(&self.intents_of(id))
                    .into_iter()
                    .next()
            });
            claimed.push(ClaimedJob {
                work,
                priority: job.priority,
                failed_attempts: job.failed_attempts,
                attempt,
            });
            if let Some(job) = self.jobs.get_mut(&kind) {
                job.state = JobState::Running(attempt);
            }
        }
        Ok(claimed)
    }
}
