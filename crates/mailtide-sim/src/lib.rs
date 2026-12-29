//! A deterministic Gmail simulator with fault injection (SPEC §12).
//!
//! Drives the real [`mailtide::Engine`] against an in-memory Gmail and an
//! in-memory store ([`AccountMirror`], the same rules every store uses).
//! Everything is decided by one seeded generator, so a run replays exactly
//! from its seed. During the fault phase the simulator interleaves mailbox
//! activity, out-of-order results, transient failures, rate limits, history
//! expiry, dropped and duplicated pushes, lost commit acknowledgements and
//! crashes (the engine is rebuilt from the store; results meant for the dead
//! engine still arrive). Label definitions are created, renamed and deleted
//! while the account is live. Drafts are saved, edited, deleted and sent
//! elsewhere and through the host's draft calls (recorded outside the
//! engine, the record sometimes lost to a crash after Gmail acted). A host
//! draft call is not one step: Gmail may act up to the request timeout
//! later (a send applied late), and its answer may be recorded many steps
//! later, or never; a send's request may also be lost before Gmail.
//! Invariants are checked after every commit and every draft record,
//! including two of drafts: mailtide never issues a send of a draft while
//! an earlier one of it was or may still be applied, and every `DraftSent`
//! and `DraftRemoved` of the feed is true of Gmail. Two
//! named feed readers take one page of a random limit between steps and
//! acknowledge it, while the log is compacted at random steps: the steady
//! one must never be cut off and must end with the whole change log; the
//! other stalls, and once the simulated clock passes the idle limit it is
//! cut off. Then all faults heal and the mirror must converge to Gmail, its
//! label definitions within the refresh interval.
//!
//! Zero counterpart, by role: `lib/imap/testing/memory-server.ts`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use mailtide::EngineConfig;
use mailtide::command::{Command, CommandKind, GmailRequest};
use mailtide::commit::{Commit, CommitOutcome, DeletionEvidence, LabelOp};
use mailtide::drafts::{
    DraftPage, DraftRecord, DraftRecorded, DraftState, DraftWrite, ListedDraft, RemovedReason,
    SendEnd,
};
use mailtide::engine::Engine;
use mailtide::event::{Event, EventKind};
use mailtide::gmail::{
    FACTS_VERSION, HeaderFacts, HistoryPage, HistoryRecord, ImportedMessage, Label, LabelKind,
    ListPage, MessageFacts, MessageObservation, MessageRef,
};
use mailtide::ids::{
    AccountId, BlobRef, CommandId, DraftId, ENGINE_VERSION, HistoryId, LabelId, MessageId,
    PageToken, ThreadId, Timestamp, splitmix64, stable_hash,
};
use mailtide::invariants::{self, Violation};
use mailtide::jobs::{AttemptId, JobKind, JobState};
use mailtide::labels::{self, LabelSet};
use mailtide::mirror::{AccountMirror, Content, FactsUpdate};
use mailtide::outbox::{
    Action, ActionRequest, IntentState, LabelDelta, ModifyGroup, ReadState, RestoreDestination,
    StarState,
};
use mailtide::purge::{self, Bin, PurgeScan, Scope, Verdict};
use mailtide::reconcile::ListScope;
use mailtide::retry::{Blocking, BlockingFailure, Failure, Retryable, RetryableFailure};
use mailtide::revision::{
    AckOutcome, Change, ChangeFeed, ConsumerName, FeedCursor, FeedPosition, Retention, StateSeq,
};
use mailtide::schedule::TimerKind;
use mailtide::state::SyncState;
use mailtide::submission::{
    Disposition, Submission, SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite,
    SubmissionWritten,
};

// ------------------------------------------------------------ randomness

/// A probability: finite and within `[0, 1]` (review #20).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct Probability(f64);

/// A value that isn't a probability.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct InvalidProbability(pub f64);

impl Probability {
    /// Never.
    pub const NEVER: Self = Self(0.0);

    /// A probability, if `value` is one.
    ///
    /// # Errors
    ///
    /// When `value` is not finite or lies outside `[0, 1]`.
    pub fn new(value: f64) -> Result<Self, InvalidProbability> {
        if value.is_finite() && (0.0..=1.0).contains(&value) {
            Ok(Self(value))
        } else {
            Err(InvalidProbability(value))
        }
    }

    /// The value.
    #[must_use]
    pub fn get(self) -> f64 {
        self.0
    }
}

/// The simulator's only source of randomness.
#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        splitmix64(self.0)
    }

    fn below(&mut self, n: usize) -> usize {
        match u64::try_from(n) {
            Ok(0) | Err(_) => 0,
            Ok(n) => usize::try_from(self.next() % n).unwrap_or(0),
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn chance(&mut self, p: Probability) -> bool {
        p.0 > 0.0 && self.unit() < p.0
    }

    fn probability(&mut self, max: f64) -> Probability {
        Probability::new(self.unit() * max).unwrap_or(Probability::NEVER)
    }
}

// ------------------------------------------------------------ configuration

/// Fault probabilities for one run, per step.
#[derive(Debug, Clone, PartialEq)]
pub struct Faults {
    /// Mailbox activity happens this step.
    pub user_activity: Probability,
    /// All history so far expires (the next history read returns 404).
    pub history_expired: Probability,
    /// A push is dropped.
    pub push_dropped: Probability,
    /// A push is delivered twice.
    pub push_duplicated: Probability,
    /// A Gmail request fails transiently.
    pub transient: Probability,
    /// A Gmail request is rate limited (account, project, concurrency, or bandwidth).
    pub rate_limited: Probability,
    /// The quota gate defers a Gmail request (`RequestDeferred`).
    pub deferred: Probability,
    /// Gmail answers `history.list` with an empty page carrying a `nextPageToken`.
    pub empty_history_page: Probability,
    /// Gmail answers `AuditMessages` with a malformed/stalled/repeated-token page
    /// or races an active audit with history expiry.
    pub audit_fault: Probability,
    /// A commit applies but its acknowledgement is lost (the host rebuilds).
    pub lost_commit_ack: Probability,
    /// The host crashes and rebuilds the engine from the store.
    pub crash: Probability,
    /// The host runs a facts refresh this step (outside the engine).
    pub facts_refresh: Probability,
    /// Gmail answers a label listing without labels, or cut short.
    pub bad_listing: Probability,
    /// A host draft call reaches Gmail but the host crashes before it
    /// records the answer.
    pub draft_record_lost: Probability,
    /// A host draft call is not atomic: Gmail acts later (a send, within
    /// its request timeout) and the answer is recorded steps later.
    pub draft_late: Probability,
    /// Always omit the first user label, to check repeated partial listings.
    pub repeat_label_cut: bool,
    /// Use unsafe live offsets for message listings, for regression tests.
    pub offset_paging: bool,
}

impl Faults {
    /// No faults and no activity: used once faults heal.
    #[must_use]
    pub fn none() -> Self {
        Self {
            user_activity: Probability::NEVER,
            history_expired: Probability::NEVER,
            push_dropped: Probability::NEVER,
            push_duplicated: Probability::NEVER,
            transient: Probability::NEVER,
            rate_limited: Probability::NEVER,
            deferred: Probability::NEVER,
            empty_history_page: Probability::NEVER,
            audit_fault: Probability::NEVER,
            lost_commit_ack: Probability::NEVER,
            crash: Probability::NEVER,
            facts_refresh: Probability::NEVER,
            bad_listing: Probability::NEVER,
            draft_record_lost: Probability::NEVER,
            draft_late: Probability::NEVER,
            offset_paging: false,
            repeat_label_cut: false,
        }
    }

    /// Fault rates drawn per seed ("swarm testing"), so different seeds
    /// stress different combinations.
    fn swarm(rng: &mut Rng) -> Self {
        Self {
            user_activity: rng.probability(0.4),
            history_expired: rng.probability(0.004),
            push_dropped: rng.probability(0.5),
            push_duplicated: rng.probability(0.3),
            transient: rng.probability(0.1),
            rate_limited: rng.probability(0.03),
            deferred: rng.probability(0.08),
            empty_history_page: rng.probability(0.15),
            audit_fault: rng.probability(0.25),
            lost_commit_ack: rng.probability(0.02),
            crash: rng.probability(0.01),
            facts_refresh: rng.probability(0.05),
            bad_listing: rng.probability(0.2),
            draft_record_lost: rng.probability(0.3),
            draft_late: rng.probability(0.5),
            offset_paging: false,
            repeat_label_cut: false,
        }
    }
}

/// One concrete mailbox change. Targets are picked by index into the
/// current messages, so a script keeps its meaning when replayed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserOp {
    /// New mail arrives, in a new thread or an existing one.
    Receive {
        /// Reply in the n-th existing thread, if any.
        thread: Option<usize>,
    },
    /// A draft is created elsewhere (Gmail's UI, a phone).
    SaveDraft,
    /// The n-th draft is edited elsewhere: its message is replaced.
    EditDraft {
        /// Which draft.
        pick: usize,
    },
    /// The n-th draft is deleted elsewhere.
    DeleteDraft {
        /// Which draft.
        pick: usize,
    },
    /// The n-th draft is sent elsewhere.
    SendDraft {
        /// Which draft.
        pick: usize,
    },
    /// The host saves a draft through mailtide: a new one, or the n-th of
    /// the mirror's index.
    HostSaveDraft {
        /// Which draft of the index, if not a new one.
        pick: Option<usize>,
    },
    /// The host deletes the n-th draft of the mirror's index.
    HostDeleteDraft {
        /// Which draft.
        pick: usize,
    },
    /// The host sends the n-th draft of the mirror's index.
    HostSendDraft {
        /// Which draft.
        pick: usize,
    },
    /// A label is toggled on the n-th non-draft message.
    Relabel {
        /// Which message.
        pick: usize,
        /// Which label.
        label: LabelId,
    },
    /// The n-th message is deleted forever.
    Delete {
        /// Which message.
        pick: usize,
    },
    /// A user label is created (Gmail records no history for it).
    CreateLabel,
    /// The n-th user label is renamed (no history either).
    RenameLabel {
        /// Which label.
        pick: usize,
    },
    /// The n-th user label is deleted: Gmail removes it from its messages,
    /// with one `labelsRemoved` record each.
    DeleteLabel {
        /// Which label.
        pick: usize,
    },
    /// The n-th user label is deleted and its messages lose it without a
    /// history record (the other answer to `label-edit-delete-history`).
    /// Only for a label the mirror's definitions hold: Gmail records every
    /// deletion, and what a listing proves is about labels it defined.
    DeleteLabelQuietly {
        /// Which label.
        pick: usize,
    },
    /// The host creates a user label through the driver: Gmail creates it,
    /// and the driver records the answer, unless it crashes in between.
    HostCreateLabel,
    /// The host renames the n-th user label through the driver.
    HostRenameLabel {
        /// Which label.
        pick: usize,
    },
    /// The host deletes the n-th user label through the driver.
    HostDeleteLabel {
        /// Which label.
        pick: usize,
    },
    /// 31 days pass: past the deleted-label memory, and past Gmail's
    /// history (a cursor from before reads 404).
    MonthPasses,
    /// 31 days pass without expiring Gmail history.
    MonthPassesKeepHistory,
    /// The user acts in the host's UI on the n-th mirrored message (or
    /// its whole thread); the engine delivers it to Gmail.
    HostAction {
        /// Which message, among those the mirror shows.
        pick: usize,
        /// The action.
        action: Action,
        /// Act on the message's whole thread.
        whole_thread: bool,
    },
    /// The user opens the n-th mirrored message whose body isn't there yet
    /// (or, if every body is, any mirrored message): the host calls
    /// `prioritise`, a store write outside the engine.
    HostOpen {
        /// Which message, among those the mirror shows.
        pick: usize,
    },
    /// The user deletes the n-th mirrored message (or its whole thread)
    /// for good: the host's purge call, outside the engine, with faults
    /// (another client's change since the last sync, a quota deferral, a
    /// 5xx, a 404 for a live message, an unread confirmation, a crash
    /// before the record) drawn as it runs.
    HostPurge {
        /// Which message, among those the mirror shows.
        pick: usize,
        /// Purge the message's whole thread.
        whole_thread: bool,
    },
    /// The user empties the trash (or spam) for good: the host's `empty`.
    HostEmpty {
        /// Spam rather than trash.
        spam: bool,
    },
    /// The host admits a raw submission through `write_submission(Admit)`.
    HostSubmitRaw {
        /// Thread / replay selector.
        pick: usize,
        /// Schedule slightly in the future instead of immediately.
        delayed: bool,
        /// Attempt a key replay/conflict or duplicate tracking token.
        conflict: bool,
    },
    /// The host attempts to cancel an existing raw submission.
    HostCancelSubmission {
        /// Which submission in the mirror.
        pick: usize,
    },
}

/// Whether the mirror converged once faults healed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Convergence {
    /// Mirror = Gmail after this many steps of healing.
    Reached {
        /// Steps taken after healing.
        after_steps: u64,
    },
    /// Still different when the healing budget ran out.
    NotReached {
        /// What differs.
        difference: String,
        /// The last commands and events, oldest first.
        trace: Vec<String>,
    },
}

/// An invariant that broke, and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedViolation {
    /// The step.
    pub step: u64,
    /// What broke.
    pub violation: Violation,
}

/// Counts of what a run did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Stats {
    /// Commits applied.
    pub commits: u64,
    /// Commits rejected.
    pub rejections: u64,
    /// Engine rebuilds (crashes and lost acknowledgements).
    pub rebuilds: u64,
    /// Times history expired.
    pub expiries: u64,
    /// Messages in Gmail at the end.
    pub messages: u64,
    /// Threads in Gmail at the end.
    pub threads: u64,
    /// User operations applied.
    pub user_ops: u64,
    /// Label changes the engine delivered to Gmail (user actions in the host).
    pub deliveries: u64,
    /// Label definitions created, renamed or deleted in Gmail.
    pub label_edits: u64,
    /// Of those, the ones the host made through the driver and recorded.
    pub label_writes_recorded: u64,
    /// Of those, the ones whose record a crash lost.
    pub label_writes_lost: u64,
    /// Label deletions that left no history record.
    pub quiet_label_deletes: u64,
    /// Deliveries Gmail refused because an add named a label it lacks.
    pub refused_deliveries: u64,
    /// Label listings Gmail answered without labels or cut short.
    pub bad_listings: u64,
    /// Point lookups sent to check listing omissions.
    pub label_proofs: u64,
    /// Point lookups returning a 404.
    pub label_proof_missing: u64,
    /// Point lookups returning a 200.
    pub label_proof_live: u64,
    /// Listings not applied because a local label write made them stale.
    pub fenced_listings: u64,
    /// Deleted-label memory entries that expired.
    pub forgotten_deletions: u64,
    /// `labels.list` calls Gmail answered.
    pub label_listings: u64,
    /// Messages users opened in the host.
    pub opens: u64,
    /// Imports those opens raised to the Foreground class.
    pub raised: u64,
    /// Draft calls the host made that reached Gmail.
    pub draft_writes: u64,
    /// Drafts the host sent (Gmail sent them).
    pub drafts_sent: u64,
    /// Feed pages the reader took that ended inside a commit (one larger
    /// than the page's limit).
    pub feed_pages_split: u64,
    /// Compactions of the change log.
    pub compactions: u64,
    /// Log entries they removed.
    pub compacted: u64,
    /// Readers cut off for staying silent past the idle limit.
    pub consumers_cut_off: u64,
    /// Message facts a refresh brought up to date.
    pub facts_refreshed: u64,
    /// Purges and emptyings started on a live account.
    pub purges: u64,
    /// Messages they deleted in Gmail.
    pub purge_deletes: u64,
    /// Messages they recorded as deleted from Gmail's evidence.
    pub purged: u64,
    /// Purge batches dispatched.
    pub purge_batches: u64,
    /// Remaining targets that left their bin during a preceding single.
    pub purge_restores_between_requests: u64,
    /// Purge token failures before any send.
    pub purge_token_failures: u64,
    /// Purge releases that failed after a send.
    pub purge_release_failures: u64,
    /// Partially applied batch refusals.
    pub purge_partial_refusals: u64,
    /// Purge confirmations with withheld deletion records.
    pub purge_late_confirmations: u64,
    /// Raw submissions admitted.
    pub raw_submissions_admitted: u64,
    /// Raw submissions applied by fake Gmail (`messages.send`).
    pub raw_sends: u64,
    /// Raw submission pre-wire deferrals / `NotSent` outcomes.
    pub raw_not_sent: u64,
    /// Raw submission lost-answer outcomes (`applied: true/false`).
    pub raw_lost_answers: u64,
    /// Raw submission permanent refusals.
    pub raw_refusals: u64,
    /// Raw submission key or tracking-token conflicts caught at admission.
    pub raw_token_conflicts: u64,
    /// Raw submissions canceled while still pending.
    pub raw_submissions_canceled: u64,
    /// Expired terminal raw submissions whose staged blob was pruned.
    pub raw_pruned: u64,
    /// Expired terminal raw submissions whose prune was deferred on blob error.
    pub raw_prune_deferrals: u64,
    /// Requests deferred by the quota gate (`RequestDeferred`).
    pub request_deferrals: u64,
    /// `ProjectRateLimited` responses injected.
    pub project_rate_limits: u64,
    /// `AccountBandwidth` responses injected.
    pub bandwidth_limits: u64,
    /// Empty `history.list` pages carrying a `nextPageToken`.
    pub empty_history_pages: u64,
    /// History pages delivered containing multiple records with a shared `HistoryId`.
    pub shared_history_id_records: u64,
    /// Audit faults injected (malformed, repeated token, stalled, or reconcile race).
    pub audit_faults: u64,
    /// Malformed audit pages injected (`AuditAbandonment::MalformedPage`).
    pub audit_malformed_pages: u64,
    /// Active audits raced against history expiry / reconciliation.
    pub audit_reconcile_races: u64,
}

/// The outcome of one run.
#[derive(Debug, Clone, PartialEq)]
pub struct RunResult {
    /// The seed, for replay.
    pub seed: u64,
    /// The fault rates the seed chose.
    pub faults: Faults,
    /// Steps taken in the fault phase.
    pub steps: u64,
    /// Invariants that broke.
    pub violations: Vec<ObservedViolation>,
    /// Whether the mirror converged after healing.
    pub convergence: Convergence,
    /// What happened.
    pub stats: Stats,
}

impl RunResult {
    /// No violations, and converged.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.violations.is_empty() && matches!(self.convergence, Convergence::Reached { .. })
    }
}

/// Run one seeded simulation of `steps` fault-phase steps.
#[must_use]
pub fn run(seed: u64, steps: u64) -> RunResult {
    let mut rng = Rng(seed);
    let faults = Faults::swarm(&mut rng);
    Sim::new(rng, faults, None).run(seed, steps)
}

/// Run like [`run`], also returning every trace line that contains `grep`
/// (untruncated), to follow one message or command through a failing seed.
#[must_use]
pub fn debug_run(seed: u64, steps: u64, grep: &str) -> (RunResult, Vec<String>) {
    let mut rng = Rng(seed);
    let faults = Faults::swarm(&mut rng);
    let mut sim = Sim::new(rng, faults, None);
    sim.grep = Some(grep.to_owned());
    sim.run_inner(seed, steps)
}

/// Replay a fixed script of mailbox changes (for shrinking a failure).
#[must_use]
pub fn replay(seed: u64, script: &[UserOp]) -> RunResult {
    let mut rng = Rng(seed);
    let faults = Faults::swarm(&mut rng);
    let steps = u64::try_from(script.len())
        .unwrap_or(u64::MAX)
        .saturating_mul(4)
        .max(50);
    Sim::new(rng, faults, Some(script.to_vec())).run(seed, steps)
}

// ------------------------------------------------------------ fake Gmail

const LABELS: [&str; 6] = ["INBOX", "UNREAD", "STARRED", "IMPORTANT", "SPAM", "TRASH"];
const HISTORY_PAGE: usize = 3;
const LIST_PAGE: usize = 5;

#[derive(Debug, Clone)]
struct GmailMessage {
    thread: ThreadId,
    labels: LabelSet,
    modified: HistoryId,
    /// `internalDate`: two messages in a row share one, so ties occur.
    date: Timestamp,
}

/// What `messages.modify` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Modified {
    Done,
    /// A message doesn't exist (404).
    NotFound,
    /// An add names a label the mailbox lacks (400).
    UnknownLabel,
}

#[derive(Debug, Clone)]
struct Gmail {
    messages: BTreeMap<MessageId, GmailMessage>,
    history: Vec<HistoryRecord>,
    last_history: u64,
    expired_before: u64,
    next_message: u64,
    next_thread: u64,
    /// Drafts: draft id to its current message.
    drafts: BTreeMap<DraftId, MessageId>,
    next_draft: u64,
    /// The `X-Mailtide-Id` of messages mailtide saved, kept through a send.
    tracking: BTreeMap<MessageId, String>,
    /// The draft each sent message was sent from (by any client).
    sent_from: BTreeMap<MessageId, DraftId>,
    /// Raw submissions Gmail accepted: tracking token to sent message id.
    raw_sent: BTreeMap<String, MessageId>,
    /// User label definitions: id to name.
    user_labels: BTreeMap<LabelId, String>,
    next_label: u64,
    /// Label snapshots recorded at every `(MessageId, HistoryId)` for I3 checks.
    label_snapshots: BTreeMap<(MessageId, HistoryId), Vec<LabelSet>>,
    /// Labels deleted without history records (`DeleteLabelQuietly`).
    quietly_deleted: BTreeSet<LabelId>,
}

impl Default for Gmail {
    fn default() -> Self {
        Self {
            messages: BTreeMap::new(),
            history: Vec::new(),
            last_history: 0,
            expired_before: 0,
            next_message: 0,
            next_thread: 0,
            drafts: BTreeMap::new(),
            next_draft: 0,
            tracking: BTreeMap::new(),
            sent_from: BTreeMap::new(),
            raw_sent: BTreeMap::new(),
            user_labels: BTreeMap::from([(LabelId("Label_1".into()), "Label_1".into())]),
            next_label: 1,
            label_snapshots: BTreeMap::new(),
            quietly_deleted: BTreeSet::new(),
        }
    }
}

impl Gmail {
    fn current(&self) -> HistoryId {
        HistoryId(self.last_history)
    }

    fn next_id(&mut self) -> HistoryId {
        self.last_history += 1;
        HistoryId(self.last_history)
    }

    fn record_snapshot(&mut self, id: &MessageId, at: HistoryId, labels: &LabelSet) {
        self.label_snapshots
            .entry((id.clone(), at))
            .or_default()
            .push(labels.clone());
    }

    fn add(&mut self, thread: ThreadId, labels: LabelSet) -> MessageId {
        self.next_message += 1;
        let id = MessageId(format!("m{:06}", self.next_message));
        let at = self.next_id();
        self.history.push(HistoryRecord::MessageAdded {
            id: at,
            message: MessageRef {
                id: id.clone(),
                thread_id: thread.clone(),
                labels: labels.clone(),
            },
        });
        self.record_snapshot(&id, at, &labels);
        self.messages.insert(
            id.clone(),
            GmailMessage {
                thread,
                labels,
                modified: at,
                date: Timestamp(i64::try_from(self.next_message / 2).unwrap_or(i64::MAX)),
            },
        );
        id
    }

    /// `messages.modify`. Gmail refuses the whole request when an add names
    /// a label it does not have (400 `labelId not found`); removing one is
    /// accepted and changes nothing (`label-edit-modify-deleted-label`).
    /// All records produced by one modify call share a single `HistoryId`, as
    /// in Gmail's `history.list`.
    fn modify(&mut self, group: &ModifyGroup) -> Modified {
        if group
            .messages
            .iter()
            .any(|id| !self.messages.contains_key(id))
        {
            return Modified::NotFound;
        }
        if group.add.iter().any(|label| !self.defines(label)) {
            return Modified::UnknownLabel;
        }
        let mut shared_at: Option<HistoryId> = None;
        for id in &group.messages {
            let current = self.messages[id].labels.clone();
            let added: LabelSet = group
                .add
                .iter()
                .filter(|l| !current.contains(*l))
                .cloned()
                .collect();
            let removed: LabelSet = group
                .remove
                .iter()
                .filter(|l| current.contains(*l))
                .cloned()
                .collect();
            if added.is_empty() && removed.is_empty() {
                continue;
            }
            let at = *shared_at.get_or_insert_with(|| self.next_id());
            if !added.is_empty() {
                self.history.push(HistoryRecord::LabelsAdded {
                    id: at,
                    message_id: id.clone(),
                    labels: added.clone(),
                });
            }
            if !removed.is_empty() {
                self.history.push(HistoryRecord::LabelsRemoved {
                    id: at,
                    message_id: id.clone(),
                    labels: removed.clone(),
                });
            }
            let next_labels = if let Some(message) = self.messages.get_mut(id) {
                message.labels.extend(added);
                message.labels.retain(|l| !removed.contains(l));
                message.modified = at;
                Some(message.labels.clone())
            } else {
                None
            };
            if let Some(labels) = next_labels {
                self.record_snapshot(id, at, &labels);
            }
        }
        Modified::Done
    }

    /// `messages.send` for a raw submission. Returns `None` if `thread` names
    /// a thread absent from the mailbox (404 `notFound`).
    fn send_raw(
        &mut self,
        thread: Option<ThreadId>,
        tracking: String,
    ) -> Option<(MessageId, ThreadId)> {
        if let Some(ref target) = thread
            && !self.messages.values().any(|m| &m.thread == target)
        {
            return None;
        }
        let thread = thread.unwrap_or_else(|| self.new_thread());
        let id = self.add(thread.clone(), labels::set(["SENT"]));
        self.tracking.insert(id.clone(), tracking.clone());
        self.raw_sent.insert(tracking, id.clone());
        Some((id, thread))
    }

    /// Whether the mailbox has the label `id`.
    fn defines(&self, id: &LabelId) -> bool {
        LABELS.contains(&id.0.as_str()) || id.0 == "DRAFT" || self.user_labels.contains_key(id)
    }

    fn delete(&mut self, id: &MessageId) {
        // Deleting a draft's message deletes the draft.
        self.drafts.retain(|_, message| message != id);
        if self.messages.remove(id).is_some() {
            let at = self.next_id();
            self.history.push(HistoryRecord::MessageDeleted {
                id: at,
                message_id: id.clone(),
            });
        }
    }

    /// Save a draft: a new one (`draft` none), or replace an existing
    /// one's message. `None` if that draft no longer exists (404).
    fn save_draft(
        &mut self,
        draft: Option<&DraftId>,
        thread: Option<ThreadId>,
        tracking: Option<String>,
    ) -> Option<ListedDraft> {
        let (id, thread) = if let Some(id) = draft {
            let old = self.drafts.get(id)?.clone();
            let thread = thread.unwrap_or_else(|| self.messages[&old].thread.clone());
            self.delete(&old);
            (id.clone(), thread)
        } else {
            self.next_draft += 1;
            let thread = thread.unwrap_or_else(|| self.new_thread());
            (DraftId(format!("r{:06}", self.next_draft)), thread)
        };
        let message = self.add(thread.clone(), labels::set(["DRAFT"]));
        if let Some(tracking) = tracking {
            self.tracking.insert(message.clone(), tracking);
        }
        self.drafts.insert(id.clone(), message.clone());
        Some(ListedDraft {
            id,
            message,
            thread_id: thread,
        })
    }

    /// Send a draft: it goes, a new `SENT` message in its thread comes.
    fn send_draft(&mut self, draft: &DraftId) -> Option<(MessageId, ThreadId)> {
        let message = self.drafts.get(draft)?.clone();
        let thread = self.messages[&message].thread.clone();
        let tracking = self.tracking.get(&message).cloned();
        self.delete(&message);
        let sent = self.add(thread.clone(), labels::set(["SENT"]));
        if let Some(tracking) = tracking {
            self.tracking.insert(sent.clone(), tracking);
        }
        self.sent_from.insert(sent.clone(), draft.clone());
        Some((sent, thread))
    }

    fn draft_at(&self, pick: usize) -> Option<DraftId> {
        let ids: Vec<&DraftId> = self.drafts.keys().collect();
        (!ids.is_empty()).then(|| ids[pick % ids.len()].clone())
    }

    /// `drafts.list`, three to a page (the token is the offset).
    fn list_drafts(&self, token: Option<&PageToken>) -> DraftPage {
        let start: usize = token.and_then(|t| t.0.parse().ok()).unwrap_or(0);
        let drafts: Vec<ListedDraft> = self
            .drafts
            .iter()
            .skip(start)
            .take(3)
            .map(|(id, message)| ListedDraft {
                id: id.clone(),
                message: message.clone(),
                thread_id: self.messages[message].thread.clone(),
            })
            .collect();
        let next = start + drafts.len();
        DraftPage {
            next_page_token: (next < self.drafts.len()).then(|| PageToken(next.to_string())),
            drafts,
        }
    }

    fn new_thread(&mut self) -> ThreadId {
        self.next_thread += 1;
        ThreadId(format!("t{:06}", self.next_thread))
    }

    fn apply(&mut self, op: &UserOp) {
        match op {
            UserOp::Receive { thread } => {
                let threads: Vec<ThreadId> = self
                    .messages
                    .values()
                    .map(|m| m.thread.clone())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let thread = match thread {
                    Some(n) if !threads.is_empty() => threads[n % threads.len()].clone(),
                    Some(_) | None => self.new_thread(),
                };
                self.add(thread, labels::set(["INBOX", "UNREAD"]));
            }
            UserOp::SaveDraft => {
                self.save_draft(None, None, None);
            }
            UserOp::EditDraft { pick } => {
                if let Some(id) = self.draft_at(*pick) {
                    // Another client's bytes carry no tracking id of ours.
                    self.save_draft(Some(&id), None, None);
                }
            }
            UserOp::DeleteDraft { pick } => {
                if let Some(id) = self.draft_at(*pick)
                    && let Some(message) = self.drafts.get(&id).cloned()
                {
                    self.delete(&message);
                }
            }
            UserOp::SendDraft { pick } => {
                if let Some(id) = self.draft_at(*pick) {
                    self.send_draft(&id);
                }
            }
            UserOp::Relabel { pick, label } => self.relabel(*pick, label),
            // Goes through the engine or the host's draft/submission calls.
            UserOp::HostAction { .. }
            | UserOp::HostOpen { .. }
            | UserOp::HostPurge { .. }
            | UserOp::HostEmpty { .. }
            | UserOp::HostSubmitRaw { .. }
            | UserOp::HostCancelSubmission { .. }
            | UserOp::MonthPasses
            | UserOp::MonthPassesKeepHistory
            | UserOp::HostSaveDraft { .. }
            | UserOp::HostDeleteDraft { .. }
            | UserOp::HostSendDraft { .. } => {}
            UserOp::Delete { pick } => {
                let ids: Vec<MessageId> = self.messages.keys().cloned().collect();
                if ids.is_empty() {
                    return;
                }
                let id = ids[pick % ids.len()].clone();
                self.delete(&id);
            }
            UserOp::CreateLabel => {
                self.next_label += 1;
                let id = LabelId(format!("Label_{}", self.next_label));
                self.user_labels
                    .insert(id, format!("label {}", self.next_label));
            }
            UserOp::RenameLabel { pick } => {
                if let Some(name) = self
                    .user_label(*pick)
                    .and_then(|id| self.user_labels.get_mut(&id))
                {
                    name.push('+');
                }
            }
            UserOp::DeleteLabel { pick } | UserOp::HostDeleteLabel { pick } => {
                if let Some(id) = self.user_label(*pick) {
                    self.delete_label(&id, true);
                }
            }
            UserOp::DeleteLabelQuietly { pick } => {
                if let Some(id) = self.user_label(*pick) {
                    self.delete_label(&id, false);
                }
            }
            UserOp::HostCreateLabel => {
                self.next_label += 1;
                let id = LabelId(format!("Label_{}", self.next_label));
                self.user_labels
                    .insert(id, format!("host label {}", self.next_label));
            }
            UserOp::HostRenameLabel { pick } => {
                if let Some(name) = self
                    .user_label(*pick)
                    .and_then(|id| self.user_labels.get_mut(&id))
                {
                    name.push('*');
                }
            }
        }
    }

    /// The definition of user label `id`, as `labels.create` or
    /// `labels.patch` answers it.
    fn user_label_definition(&self, id: &LabelId) -> Option<Label> {
        self.user_labels
            .get(id)
            .map(|name| Label::plain(id.clone(), name.clone(), LabelKind::User))
    }

    fn user_label(&self, pick: usize) -> Option<LabelId> {
        let ids: Vec<&LabelId> = self.user_labels.keys().collect();
        (!ids.is_empty()).then(|| ids[pick % ids.len()].clone())
    }

    /// Delete a user label: it leaves every message carrying it, and those
    /// removals are recorded as history when `recorded`.
    fn delete_label(&mut self, label: &LabelId, recorded: bool) {
        self.user_labels.remove(label);
        if !recorded {
            self.quietly_deleted.insert(label.clone());
            for message in self.messages.values_mut() {
                message.labels.remove(label);
            }
            return;
        }
        let carrying: Vec<MessageId> = self
            .messages
            .iter()
            .filter(|(_, m)| m.labels.contains(label))
            .map(|(id, _)| id.clone())
            .collect();
        if carrying.is_empty() {
            return;
        }
        let at = self.next_id();
        for id in carrying {
            let next_labels = if let Some(message) = self.messages.get_mut(&id) {
                message.labels.remove(label);
                message.modified = at;
                Some(message.labels.clone())
            } else {
                None
            };
            if let Some(labels) = next_labels {
                self.record_snapshot(&id, at, &labels);
            }
            self.history.push(HistoryRecord::LabelsRemoved {
                id: at,
                message_id: id,
                labels: LabelSet::from([label.clone()]),
            });
        }
    }

    /// Labels a message may carry now: the system ones and the defined user
    /// ones.
    fn assignable(&self) -> Vec<LabelId> {
        LABELS
            .iter()
            .map(|id| LabelId((*id).to_owned()))
            .chain(self.user_labels.keys().cloned())
            .collect()
    }

    fn relabel(&mut self, pick: usize, label: &LabelId) {
        let candidates: Vec<MessageId> = self
            .messages
            .iter()
            .filter(|(_, m)| !labels::is_draft(&m.labels))
            .map(|(id, _)| id.clone())
            .collect();
        if candidates.is_empty() {
            return;
        }
        let id = candidates[pick % candidates.len()].clone();
        let undefined = label.0.starts_with("Label_") && !self.user_labels.contains_key(label);
        if undefined && !self.messages[&id].labels.contains(label) {
            // Gmail refuses to add a label that doesn't exist.
            return;
        }
        let at = self.next_id();
        let next_labels = {
            let Some(message) = self.messages.get_mut(&id) else {
                return;
            };
            let change = LabelSet::from([label.clone()]);
            if message.labels.contains(label) {
                message.labels.remove(label);
                self.history.push(HistoryRecord::LabelsRemoved {
                    id: at,
                    message_id: id.clone(),
                    labels: change,
                });
            } else {
                message.labels.insert(label.clone());
                self.history.push(HistoryRecord::LabelsAdded {
                    id: at,
                    message_id: id.clone(),
                    labels: change,
                });
            }
            message.modified = at;
            message.labels.clone()
        };
        self.record_snapshot(&id, at, &next_labels);
    }

    fn history_page(&self, start: HistoryId, token: Option<&PageToken>) -> Option<HistoryPage> {
        if start.0 < self.expired_before {
            return None;
        }
        let records: Vec<&HistoryRecord> = self
            .history
            .iter()
            .filter(|record| mailtide::history::record_id(record) > start)
            .collect();
        let offset = token
            .and_then(|t| {
                t.0.strip_prefix("empty-")
                    .unwrap_or(&t.0)
                    .parse::<usize>()
                    .ok()
            })
            .unwrap_or(0);
        // Never split records sharing a HistoryId across page boundaries,
        // matching Gmail's history.list entry grouping.
        let mut end = (offset + HISTORY_PAGE).min(records.len());
        if end > offset {
            let boundary_id = mailtide::history::record_id(records[end - 1]);
            while end < records.len() && mailtide::history::record_id(records[end]) == boundary_id {
                end += 1;
            }
        }
        let page: Vec<HistoryRecord> = records
            .get(offset..end)
            .unwrap_or(&[])
            .iter()
            .map(|record| (*record).clone())
            .collect();
        let more = end < records.len();
        Some(HistoryPage {
            records: page,
            history_id: self.current(),
            next_page_token: more.then(|| PageToken(end.to_string())),
        })
    }

    fn list(&self, scope: &ListScope, token: Option<&PageToken>, offset_paging: bool) -> ListPage {
        let offset = if offset_paging {
            token.and_then(|t| t.0.parse::<usize>().ok()).unwrap_or(0)
        } else {
            0
        };
        let mut ids: Vec<(MessageId, ThreadId)> = self
            .messages
            .iter()
            .rev()
            .filter(|(id, _)| offset_paging || token.is_none_or(|position| id.0 < position.0))
            .filter(|(_, m)| match scope {
                ListScope::All => true,
                ListScope::Label(label) => m.labels.contains(label),
            })
            .skip(offset)
            .take(LIST_PAGE + 1)
            .map(|(id, m)| (id.clone(), m.thread.clone()))
            .collect();
        let next_page_token = if ids.len() > LIST_PAGE {
            ids.pop();
            let continuation = if offset_paging {
                (offset + LIST_PAGE).to_string()
            } else {
                ids.last().expect("page has a last item").0.0.clone()
            };
            Some(PageToken(continuation))
        } else {
            None
        };
        ListPage {
            messages: ids,
            next_page_token,
        }
    }

    fn get(&self, id: &MessageId) -> Option<MessageObservation> {
        self.messages.get(id).map(|m| MessageObservation {
            id: id.clone(),
            thread_id: m.thread.clone(),
            labels: m.labels.clone(),
            checkpoint: m.modified,
        })
    }

    /// Messages by thread.
    fn threads(&self) -> BTreeMap<&ThreadId, Vec<(&MessageId, &GmailMessage)>> {
        let mut threads: BTreeMap<&ThreadId, Vec<(&MessageId, &GmailMessage)>> = BTreeMap::new();
        for (id, message) in &self.messages {
            threads
                .entry(&message.thread)
                .or_default()
                .push((id, message));
        }
        threads
    }

    /// `labels.list`, in id order.
    fn labels(&self) -> Vec<Label> {
        let mut labels: Vec<Label> = LABELS
            .iter()
            .chain(["DRAFT"].iter())
            .map(|id| Label::plain(LabelId((*id).to_owned()), *id, LabelKind::System))
            .chain(
                self.user_labels
                    .iter()
                    .map(|(id, name)| Label::plain(id.clone(), name.clone(), LabelKind::User)),
            )
            .collect();
        mailtide::mirror::sort_labels(&mut labels);
        labels
    }
}

// ------------------------------------------------------------ the feed readers

/// How long a reader may stay silent behind the head and still hold the log
/// (the simulated clock moves by timers: minutes to hours per run).
const MAX_IDLE: Duration = Duration::from_mins(30);

/// The chance that the log is compacted after a step.
const COMPACTION: f64 = 0.1;

/// A named consumer of the change feed: between steps it takes one page of
/// a random limit from where it stopped and acknowledges it, as a host's
/// pipeline would. The steady reader never stops, so compaction must never
/// cut it off, and at the end its entries must be the log's (the compacted
/// part included), entry for entry. The stalled reader stops after a random
/// step; at the end it is either cut off (its read is too old) or reads on
/// to the same log. Each draws from its own generator, so runs take the same
/// steps as without them.
struct FeedReader {
    name: ConsumerName,
    rng: Rng,
    at: FeedCursor,
    read: Vec<(StateSeq, u32, Change)>,
    /// The step after which it neither reads nor acknowledges.
    stalls_after: Option<u64>,
}

impl FeedReader {
    fn steady(rng: &Rng) -> Self {
        Self::new(
            "steady",
            Rng(splitmix64(rng.0 ^ 0x0fee_d0fe_ed00_f00d)),
            None,
        )
    }

    fn stalled(rng: &Rng) -> Self {
        let mut own = Rng(splitmix64(rng.0 ^ 0x5741_11ed_0000_0001));
        let stalls_after = u64::try_from(own.below(200)).unwrap_or(0) + 1;
        Self::new("stalled", own, Some(stalls_after))
    }

    fn new(name: &str, rng: Rng, stalls_after: Option<u64>) -> Self {
        Self {
            name: ConsumerName::parse(name).expect("a valid consumer name"),
            rng,
            at: StateSeq(0).into(),
            read: Vec::new(),
            stalls_after,
        }
    }

    /// Whether it has stopped by `step`.
    fn is_stalled(&self, step: u64) -> bool {
        self.stalls_after.is_some_and(|last| step > last)
    }

    /// Take one page and acknowledge it at `now`: whether more are waiting.
    /// A read that is too old is a cut-off; a page above its limit, or one
    /// that ends inside a commit it does not fill alone, is a divergence.
    fn take_page(
        &mut self,
        mirror: &mut AccountMirror,
        now: Timestamp,
        stats: &mut Stats,
    ) -> Result<bool, Violation> {
        let limit = u32::try_from(self.rng.below(8) + 1).unwrap_or(1);
        let page = match mirror.feed(self.at, limit) {
            ChangeFeed::Page(page) => page,
            ChangeFeed::TooOld { oldest, .. } => {
                return Err(Violation::ConsumerCutOff {
                    consumer: self.name.as_str().to_owned(),
                    at: self.at,
                    floor: oldest,
                });
            }
        };
        if page.changes.len() > usize::try_from(limit).unwrap_or(usize::MAX) {
            return Err(self.diverged(format!(
                "a page of {} entries above its limit {limit}",
                page.changes.len()
            )));
        }
        // A page ends inside a commit only when that commit alone fills it.
        if page.next.entry.is_some() {
            if page.changes.len() != usize::try_from(limit).unwrap_or(usize::MAX)
                || page
                    .changes
                    .iter()
                    .any(|entry| entry.state != page.next.seq)
            {
                return Err(self.diverged(format!(
                    "a page of {} entries with limit {limit} ends inside commit {:?} \
                     without being filled by it",
                    page.changes.len(),
                    page.next.seq
                )));
            }
            stats.feed_pages_split += 1;
        }
        self.read.extend(
            page.changes
                .into_iter()
                .map(|entry| (entry.state, entry.index, entry.change)),
        );
        self.at = page.next;
        let position = FeedPosition {
            generation: page.generation,
            at: page.next,
        };
        match mirror.ack(&self.name, position, now) {
            AckOutcome::Acked(_) => Ok(page.has_more),
            refused => Err(self.diverged(format!(
                "the ack of {:?} after reading it was refused: {refused:?}",
                page.next
            ))),
        }
    }

    /// At the end of a run: a reader the compactions cut off must find its
    /// read too old; any other reads to the end, and its entries must be
    /// `compacted` then the log, numbered within their commit.
    fn finish(
        &mut self,
        mirror: &mut AccountMirror,
        compacted: &[(StateSeq, Change)],
        now: Timestamp,
        stats: &mut Stats,
    ) -> Option<Violation> {
        let lost = mirror
            .consumers
            .get(&self.name)
            .is_some_and(|cursor| cursor.is_lost(mirror.record.log_floor));
        if lost {
            if !matches!(mirror.feed(self.at, 1), ChangeFeed::TooOld { .. }) {
                return Some(self.diverged("a lost reader read on".to_owned()));
            }
            stats.consumers_cut_off += 1;
            return None;
        }
        loop {
            match self.take_page(mirror, now, stats) {
                Ok(true) => {}
                Ok(false) => break,
                Err(violation) => return Some(violation),
            }
        }
        let mut logged = Vec::with_capacity(compacted.len() + mirror.log.len());
        let mut position: Option<(StateSeq, u32)> = None;
        for (seq, change) in compacted.iter().chain(&mirror.log) {
            let index = match position {
                Some((current, index)) if current == *seq => index + 1,
                Some(_) | None => 0,
            };
            position = Some((*seq, index));
            logged.push((*seq, index, change));
        }
        let read: Vec<_> = self
            .read
            .iter()
            .map(|(seq, index, change)| (*seq, *index, change))
            .collect();
        if read == logged {
            return None;
        }
        let at = read
            .iter()
            .zip(&logged)
            .position(|(a, b)| a != b)
            .unwrap_or(read.len().min(logged.len()));
        Some(self.diverged(format!(
            "{} read {} entries, the log holds {}; first difference at {at}: {:?} != {:?}",
            self.name.as_str(),
            read.len(),
            logged.len(),
            read.get(at),
            logged.get(at)
        )))
    }

    fn diverged(&self, difference: String) -> Violation {
        Violation::FeedPagesDiverged {
            read: u64::try_from(self.read.len()).unwrap_or(u64::MAX),
            difference,
        }
    }
}

// ------------------------------------------------------------ the simulated host

#[derive(Clone, Copy, PartialEq, Eq)]
enum PurgeFault {
    None,
    Deferred,
    Token,
    Release,
    Missing,
    Partial,
    Late,
    Server(bool),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PurgePoint {
    AfterCheck,
    DuringSingle,
}

struct Sim {
    rng: Rng,
    faults: Faults,
    script: Option<Vec<UserOp>>,
    account: AccountId,
    gmail: Gmail,
    mirror: AccountMirror,
    engine: Engine,
    now: Timestamp,
    pending: Vec<Command>,
    deliveries: Vec<Event>,
    timers: BTreeMap<TimerKind, Timestamp>,
    blobs: BTreeSet<MessageId>,
    violations: Vec<ObservedViolation>,
    stats: Stats,
    reader: FeedReader,
    stalled: FeedReader,
    /// Decides when the log is compacted, from its own generator.
    compactor: Rng,
    purge_rng: Rng,
    /// The entries compaction removed, in log order.
    compacted: Vec<(StateSeq, Change)>,
    step: u64,
    trace: std::collections::VecDeque<String>,
    /// Debugging: every line containing this text is kept in `matched`.
    grep: Option<String>,
    matched: Vec<String>,
    /// Host sends issued whose Gmail action is still to come.
    sends: Vec<InFlightSend>,
    /// Draft answers to record after this many more steps.
    records: Vec<(u64, DraftWrite)>,
    /// Drafts mailtide's own sends were applied to.
    sent_by_host: BTreeSet<DraftId>,
    /// The feed's draft entries are checked up to here.
    feed_checked: StateSeq,
    /// Staged raw-submission blobs currently held in the blob store.
    submission_blobs: BTreeSet<String>,
    /// Raw submissions whose wire dispatch already applied or entered an
    /// unknown-outcome state (must never be dispatched on the wire again).
    raw_applied_or_unknown: BTreeSet<SubmissionKey>,
    /// Counter for generating raw submission keys and tracking tokens.
    next_raw: u64,
}

/// A `drafts.send` the host issued, which Gmail applies at `act_at` (never
/// after the request timeout and the late-apply margin), or never.
#[derive(Debug, Clone)]
struct InFlightSend {
    draft: DraftId,
    started: Timestamp,
    retry: bool,
    act_at: Timestamp,
    /// The request was lost before Gmail: nothing happens, no answer.
    reaches_gmail: bool,
}

const TRACE: usize = 40;

/// The simulated Gmail's answer to a driver's direct call, which the
/// engine never makes: refused, so a bug would show as a blocked request.
fn direct_only(command: CommandId) -> EventKind {
    EventKind::RequestFailed {
        command,
        failure: Failure::Blocking(BlockingFailure {
            class: Blocking::Permanent,
            detail: "the engine issues no direct call".into(),
        }),
    }
}

/// A send's request timeout and late-apply margin, as the driver's
/// (`send-late-apply`: never applied later than this after it was issued).
const SEND_WINDOW: Duration = Duration::from_secs(65);

impl Sim {
    fn note(&mut self, line: &str) {
        if let Some(grep) = &self.grep
            && line.contains(grep.as_str())
        {
            self.matched.push(format!("step {}: {line}", self.step));
        }
        if self.trace.len() == TRACE {
            self.trace.pop_front();
        }
        self.trace.push_back(line.chars().take(240).collect());
    }

    fn new(rng: Rng, faults: Faults, script: Option<Vec<UserOp>>) -> Self {
        let account = AccountId("sim@example.com".into());
        let mut mirror = AccountMirror::new(account.clone(), 1);
        let engine = build_engine(&mut mirror);
        let mut gmail = Gmail::default();
        for n in 0..5 {
            gmail.apply(&UserOp::Receive {
                thread: (n % 2 == 0).then_some(0),
            });
        }
        let reader = FeedReader::steady(&rng);
        let stalled = FeedReader::stalled(&rng);
        let compactor = Rng(splitmix64(rng.0 ^ 0xc0_4ac7_0000_0002));
        let purge_rng = Rng(splitmix64(rng.0 ^ 0x0050_7572_6765));
        Self {
            rng,
            faults,
            script,
            account,
            gmail,
            mirror,
            engine,
            now: Timestamp(1_000_000),
            pending: Vec::new(),
            deliveries: Vec::new(),
            timers: BTreeMap::new(),
            blobs: BTreeSet::new(),
            violations: Vec::new(),
            stats: Stats::default(),
            reader,
            stalled,
            compactor,
            purge_rng,
            compacted: Vec::new(),
            step: 0,
            trace: std::collections::VecDeque::new(),
            grep: None,
            matched: Vec::new(),
            sends: Vec::new(),
            records: Vec::new(),
            sent_by_host: BTreeSet::new(),
            feed_checked: StateSeq(0),
            submission_blobs: BTreeSet::new(),
            raw_applied_or_unknown: BTreeSet::new(),
            next_raw: 0,
        }
    }

    fn run(self, seed: u64, steps: u64) -> RunResult {
        self.run_inner(seed, steps).0
    }

    fn run_inner(mut self, seed: u64, steps: u64) -> (RunResult, Vec<String>) {
        let start = self.engine.start(self.now);
        self.pending.extend(start);
        for _ in 0..steps {
            self.step += 1;
            self.fault_step();
        }
        let fault_steps = self.step;
        let faults = std::mem::replace(&mut self.faults, Faults::none());
        let convergence = self.heal();
        self.housekeeping();
        for reader in [&mut self.reader, &mut self.stalled] {
            if let Some(violation) =
                reader.finish(&mut self.mirror, &self.compacted, self.now, &mut self.stats)
            {
                self.violations.push(ObservedViolation {
                    step: self.step,
                    violation,
                });
            }
        }
        self.stats.messages = u64::try_from(self.gmail.messages.len()).unwrap_or(u64::MAX);
        self.stats.threads = u64::try_from(self.gmail.threads().len()).unwrap_or(u64::MAX);
        let result = RunResult {
            seed,
            faults,
            steps: fault_steps,
            violations: self.violations,
            convergence,
            stats: self.stats,
        };
        (result, self.matched)
    }

    fn fault_step(&mut self) {
        self.host_tick();
        if self.rng.chance(self.faults.user_activity) {
            self.user_op();
        }
        if self.rng.chance(self.faults.history_expired) {
            // Everything before the current position expires; Gmail never
            // rejects the history id it reports as current.
            self.gmail.expired_before = self.gmail.last_history;
            self.stats.expiries += 1;
        }
        if self.rng.chance(self.faults.crash) {
            self.rebuild();
        }
        if self.rng.chance(self.faults.facts_refresh) {
            self.refresh_facts();
        }
        // Expire any raw submissions whose confirmation deadline has passed.
        let generation = self.mirror.record.generation;
        self.mirror
            .write_submission(generation, &SubmissionWrite::Expire, self.now);
        self.advance();
        self.read_feed();
        self.compact();
    }

    /// The feed readers that have not stalled take their page for this step.
    fn read_feed(&mut self) {
        for reader in [&mut self.reader, &mut self.stalled] {
            if reader.is_stalled(self.step) {
                continue;
            }
            if let Err(violation) = reader.take_page(&mut self.mirror, self.now, &mut self.stats) {
                self.violations.push(ObservedViolation {
                    step: self.step,
                    violation,
                });
            }
        }
    }

    /// Now and then, compact the log as the host would: usually as far as
    /// the readers allow, sometimes with an explicit bound too.
    fn compact(&mut self) {
        if !self
            .compactor
            .chance(Probability::new(COMPACTION).unwrap_or(Probability::NEVER))
        {
            return;
        }
        let mut retention = Retention::new(self.now);
        retention.max_idle = MAX_IDLE;
        if self.compactor.below(3) == 0 {
            let head = usize::try_from(self.mirror.seq.0).unwrap_or(usize::MAX);
            let through = u64::try_from(self.compactor.below(head.saturating_add(1))).unwrap_or(0);
            retention = retention.through(StateSeq(through));
        }
        self.compact_with(retention);
    }

    /// The host's housekeeping after a quiet spell longer than the idle
    /// limit (a busy run's clock barely moves): the readers that still read
    /// take a page, then the log is compacted as far as they allow.
    fn housekeeping(&mut self) {
        self.now = self.now.plus(MAX_IDLE).plus(Duration::from_mins(1));
        self.read_feed();
        let mut retention = Retention::new(self.now);
        retention.max_idle = MAX_IDLE;
        self.compact_with(retention);
    }

    fn compact_with(&mut self, retention: Retention) {
        let before = self.mirror.clone();
        let removed = self.mirror.compact(&retention);
        let removed_entries = usize::try_from(removed).unwrap_or(usize::MAX);
        self.compacted
            .extend(before.log.iter().take(removed_entries).cloned());
        self.stats.compactions += 1;
        self.stats.compacted += removed;
        self.note(&format!("compact {retention:?}: {removed} removed"));
        for violation in invariants::check_compaction(&before, &self.mirror, &retention) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    /// A host's facts refresh, as `Store::refresh_facts` runs it: unfenced,
    /// between the engine's commits. It brings rows imported without current
    /// facts up to date, and also sends updates that must not apply (for a
    /// deleted message, another blob, a stale size).
    fn refresh_facts(&mut self) {
        let mut updates: Vec<FactsUpdate> = self
            .mirror
            .messages
            .values()
            .filter_map(|record| match &record.content {
                Content::Imported(stored)
                    if stored
                        .facts
                        .as_ref()
                        .is_none_or(|facts| facts.version < FACTS_VERSION) =>
                {
                    Some(FactsUpdate {
                        id: record.id.clone(),
                        blob: stored.blob.clone(),
                        read_size: stored.size,
                        size: stored.size,
                        facts: MessageFacts::empty(),
                    })
                }
                Content::Imported(_) | Content::ImportedUnloaded | Content::Pending => None,
            })
            .collect();
        let stale = self.mirror.tombstones.keys().take(2).map(|id| FactsUpdate {
            id: id.clone(),
            blob: BlobRef(format!("{}/{}", self.account.as_str(), id.0)),
            read_size: 1_000,
            size: 1_000,
            facts: MessageFacts::empty(),
        });
        let elsewhere = self.mirror.messages.keys().take(1).map(|id| FactsUpdate {
            id: id.clone(),
            blob: BlobRef("elsewhere".into()),
            read_size: 1_000,
            size: 1_000,
            facts: MessageFacts::empty(),
        });
        updates.extend(stale.chain(elsewhere).collect::<Vec<_>>());
        let before = self.mirror.clone();
        let applied = self.mirror.refresh_facts(&updates);
        self.note(&format!("facts refresh: {applied} of {}", updates.len()));
        self.stats.facts_refreshed += u64::from(applied);
        for violation in invariants::check_refresh(&before, &self.mirror) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    fn user_op(&mut self) {
        let op = match &mut self.script {
            Some(script) => {
                if script.is_empty() {
                    return;
                }
                script.remove(0)
            }
            None => self.random_op(),
        };
        self.stats.user_ops += 1;
        match op {
            UserOp::HostAction {
                pick,
                action,
                whole_thread,
            } => return self.host_action(pick, action, whole_thread),
            UserOp::HostOpen { pick } => return self.host_open(pick),
            UserOp::HostPurge { pick, whole_thread } => return self.host_purge(pick, whole_thread),
            UserOp::HostEmpty { spam } => return self.host_empty(spam),
            UserOp::HostSubmitRaw {
                pick,
                delayed,
                conflict,
            } => return self.host_submit_raw(pick, delayed, conflict),
            UserOp::HostCancelSubmission { pick } => return self.host_cancel_submission(pick),
            UserOp::MonthPasses | UserOp::MonthPassesKeepHistory => {
                self.now = self.now.plus(Duration::from_hours(31 * 24));
                if op == UserOp::MonthPasses {
                    self.gmail.expired_before = self.gmail.last_history;
                    self.stats.expiries += 1;
                }
                return;
            }
            _ => {}
        }
        let op = match op {
            // Only a label the mirror defined is deleted without a record.
            UserOp::DeleteLabelQuietly { pick } => match self.gmail.user_label(pick) {
                Some(id) if self.mirror.labels.iter().any(|label| label.id == id) => {
                    self.stats.quiet_label_deletes += 1;
                    op
                }
                Some(_) | None => UserOp::DeleteLabel { pick },
            },
            other => other,
        };
        if matches!(
            op,
            UserOp::HostSaveDraft { .. }
                | UserOp::HostDeleteDraft { .. }
                | UserOp::HostSendDraft { .. }
        ) {
            self.host_draft(&op);
            self.notify();
            return;
        }
        if matches!(
            op,
            UserOp::CreateLabel
                | UserOp::RenameLabel { .. }
                | UserOp::DeleteLabel { .. }
                | UserOp::DeleteLabelQuietly { .. }
                | UserOp::HostCreateLabel
                | UserOp::HostRenameLabel { .. }
                | UserOp::HostDeleteLabel { .. }
        ) {
            self.stats.label_edits += 1;
        }
        // The label a host write names, before Gmail applies it.
        let target = match &op {
            UserOp::HostCreateLabel => {
                Some(LabelId(format!("Label_{}", self.gmail.next_label + 1)))
            }
            UserOp::HostRenameLabel { pick } | UserOp::HostDeleteLabel { pick } => {
                self.gmail.user_label(*pick)
            }
            _ => None,
        };
        self.gmail.apply(&op);
        // What the driver records of Gmail's answer.
        let record = match (&op, target) {
            (UserOp::HostCreateLabel | UserOp::HostRenameLabel { .. }, Some(id)) => {
                self.gmail.user_label_definition(&id).map(LabelOp::Upsert)
            }
            (UserOp::HostDeleteLabel { .. }, Some(id)) => {
                Some(LabelOp::Remove { id, at: self.now })
            }
            _ => None,
        };
        if let Some(record) = record {
            self.record_label(&record);
        }
        self.notify();
    }

    /// Gmail pushes the mailbox's position, unless the push is dropped.
    fn notify(&mut self) {
        if !self.rng.chance(self.faults.push_dropped) {
            let push = Event {
                now: self.now,
                kind: EventKind::PushReceived {
                    history_id: self.gmail.current(),
                },
            };
            if self.rng.chance(self.faults.push_duplicated) {
                self.deliveries.push(push.clone());
            }
            self.deliveries.push(push);
        }
    }

    /// The driver records Gmail's answer to a label write, outside the
    /// engine, unless the host crashes between the answer and the record
    /// (the next listing then brings the change).
    fn record_label(&mut self, op: &LabelOp) {
        if self.rng.chance(self.faults.crash) {
            self.stats.label_writes_lost += 1;
            return;
        }
        self.stats.label_writes_recorded += 1;
        self.note(&format!("record {op:?}"));
        self.mirror.record_label(op);
        for violation in invariants::check_state(&self.mirror) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
        self.check_i3();
    }

    /// I3 per-step check: every trusted (non-unverified) row's labels must
    /// match Gmail's snapshot at its checkpoint (modulo deleted labels), and
    /// when Live at `cursor`, every trusted row whose Gmail message has not
    /// changed after `cursor` must match Gmail's live labels.
    fn check_i3(&mut self) {
        let mut found = Vec::new();
        let live_cursor = (self.mirror.record.sync == SyncState::Live)
            .then_some(self.mirror.record.cursor)
            .flatten();
        for (id, record) in &self.mirror.messages {
            if record.unverified.is_some() {
                continue;
            }
            let Some(cp) = record.checkpoint else {
                found.push(Violation::TrustedLabelsDiverged {
                    message: id.clone(),
                    checkpoint: None,
                    difference: "trusted (non-unverified) row has no checkpoint".into(),
                });
                continue;
            };
            let snapshots = self.gmail.label_snapshots.get(&(id.clone(), cp));
            let visible_row: LabelSet = record
                .labels
                .iter()
                .filter(|l| !self.gmail.quietly_deleted.contains(*l))
                .cloned()
                .collect();
            let matches_snapshot = snapshots.is_some_and(|snaps| {
                snaps.iter().any(|snap| {
                    let visible_snap: LabelSet = snap
                        .iter()
                        .filter(|l| !self.gmail.quietly_deleted.contains(*l))
                        .cloned()
                        .collect();
                    visible_row.is_subset(&visible_snap)
                        && visible_snap.difference(&visible_row).all(|missing| {
                            self.mirror.record.deleted_labels.contains_key(missing)
                                || !self.gmail.defines(missing)
                        })
                })
            });
            if !matches_snapshot {
                found.push(Violation::TrustedLabelsDiverged {
                    message: id.clone(),
                    checkpoint: Some(cp),
                    difference: format!(
                        "row labels {:?} disagree with Gmail snapshots {:?} at checkpoint {:?}",
                        record.labels, snapshots, cp
                    ),
                });
                continue;
            }
            if let Some(cursor) = live_cursor
                && let Some(gmail_msg) = self.gmail.messages.get(id)
                && gmail_msg.modified <= cursor
            {
                let live_row: LabelSet = record
                    .labels
                    .iter()
                    .filter(|l| self.gmail.defines(l))
                    .cloned()
                    .collect();
                let live_gmail: LabelSet = gmail_msg
                    .labels
                    .iter()
                    .filter(|l| self.gmail.defines(l))
                    .cloned()
                    .collect();
                if live_row != live_gmail {
                    found.push(Violation::TrustedLabelsDiverged {
                        message: id.clone(),
                        checkpoint: Some(cp),
                        difference: format!(
                            "live trusted row labels {live_row:?} != Gmail {live_gmail:?} \
                             at cursor {:?} (gmail.modified {:?})",
                            cursor, gmail_msg.modified
                        ),
                    });
                }
            }
        }
        for violation in found {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    fn pick_raw_identity(
        &self,
        seq: u64,
        pick: usize,
        conflict: bool,
    ) -> (SubmissionKey, String, String) {
        let mut key = SubmissionKey(format!("raw-{seq:06}"));
        let mut tracking_id = format!("raw-tracking-{seq:06}");
        let mut fingerprint = format!("fp-{seq:06}");
        if conflict {
            match pick % 3 {
                0 => {
                    let keys: Vec<SubmissionKey> =
                        self.mirror.submissions.keys().cloned().collect();
                    if !keys.is_empty() {
                        key = keys[pick % keys.len()].clone();
                        if pick.is_multiple_of(2) {
                            fingerprint.clone_from(&self.mirror.submissions[&key].fingerprint);
                            tracking_id.clone_from(&self.mirror.submissions[&key].view.tracking_id);
                        }
                    }
                }
                1 => {
                    let tokens: Vec<String> = self
                        .mirror
                        .submissions
                        .values()
                        .map(|r| r.view.tracking_id.clone())
                        .collect();
                    if !tokens.is_empty() {
                        tracking_id.clone_from(&tokens[pick % tokens.len()]);
                    }
                }
                _ => {
                    let tokens: Vec<String> = self.mirror.send_tokens.keys().cloned().collect();
                    if !tokens.is_empty() {
                        tracking_id.clone_from(&tokens[pick % tokens.len()]);
                    }
                }
            }
        }
        (key, tracking_id, fingerprint)
    }

    /// Admit a raw submission (or exercise replay, key conflict, or duplicate
    /// tracking-token refusal).
    fn host_submit_raw(&mut self, pick: usize, delayed: bool, conflict: bool) {
        let generation = self.mirror.record.generation;
        self.next_raw += 1;
        let seq = self.next_raw;
        let (key, tracking_id, fingerprint) = self.pick_raw_identity(seq, pick, conflict);
        let target_thread = match pick % 5 {
            0 => {
                let threads: Vec<ThreadId> = self
                    .mirror
                    .messages
                    .values()
                    .filter(|r| !labels::is_draft(&r.labels))
                    .map(|r| r.thread_id.clone())
                    .collect();
                (!threads.is_empty()).then(|| threads[pick % threads.len()].clone())
            }
            1 => Some(ThreadId("t-gone".into())),
            _ => None,
        };
        let send_at = if delayed {
            self.now.plus(Duration::from_secs(30))
        } else {
            self.now
        };
        let blob = BlobRef(format!("{}/outbox/{seq:06}.eml", self.account.as_str()));
        self.submission_blobs.insert(blob.0.clone());
        let row = SubmissionRow {
            view: Submission {
                key: key.clone(),
                tracking_id,
                state: SubmissionState::Pending,
                send_at,
                confirmation_deadline: None,
                message_id: None,
                thread_id: None,
                refusal: None,
                retry_at: None,
            },
            content_digest: format!("digest-{seq:06}"),
            fingerprint,
            target_thread,
            blob: Some(blob.clone()),
            due_at: Some(send_at),
            dispatch: None,
            terminal_at: None,
        };
        let written = self.mirror.write_submission(
            generation,
            &SubmissionWrite::Admit(Box::new(row)),
            self.now,
        );
        let kept = matches!(&written, SubmissionWritten::Row(r) if r.blob.as_ref() == Some(&blob));
        if !kept {
            self.submission_blobs.remove(&blob.0);
        }
        match written {
            SubmissionWritten::Row(_) if kept => self.stats.raw_submissions_admitted += 1,
            SubmissionWritten::KeyConflict | SubmissionWritten::DuplicateTrackingId => {
                self.stats.raw_token_conflicts += 1;
            }
            _ => {}
        }
        self.note(&format!("raw admit {} -> {written:?}", key.0));
        for violation in invariants::check_state(&self.mirror) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    /// Attempt to cancel an existing raw submission.
    fn host_cancel_submission(&mut self, pick: usize) {
        let keys: Vec<SubmissionKey> = self.mirror.submissions.keys().cloned().collect();
        if keys.is_empty() {
            return;
        }
        let key = keys[pick % keys.len()].clone();
        let was_pending = self.mirror.submissions[&key].view.state == SubmissionState::Pending;
        let generation = self.mirror.record.generation;
        let written = self.mirror.write_submission(
            generation,
            &SubmissionWrite::Cancel(key.clone()),
            self.now,
        );
        if was_pending
            && matches!(&written, SubmissionWritten::Row(r) if r.view.state == SubmissionState::Canceled)
        {
            self.stats.raw_submissions_canceled += 1;
        }
        self.note(&format!("raw cancel {} -> {written:?}", key.0));
    }

    /// Execute `CommandKind::RunSubmissions`, faithfully mirroring
    /// `mailtide_io::send::Runner::run_submission_work` with fault injection
    /// and at-most-once assertions.
    fn run_submissions(&mut self, command: CommandId, generation: u64, attempt: AttemptId) {
        let taken =
            self.mirror
                .write_submission(generation, &SubmissionWrite::Take(attempt), self.now);
        let mut refresh = false;
        match taken {
            SubmissionWritten::Stale => {
                self.deliver(EventKind::SubmissionsProcessed {
                    command,
                    refresh: false,
                });
                return;
            }
            SubmissionWritten::Row(row) => match row.view.state {
                SubmissionState::Claimed => {
                    let Some(should_refresh) =
                        self.dispatch_raw_submission(generation, attempt, &row)
                    else {
                        return;
                    };
                    refresh = should_refresh;
                }
                SubmissionState::Confirming => refresh = true,
                SubmissionState::Sent
                | SubmissionState::Unknown
                | SubmissionState::Refused
                | SubmissionState::Canceled
                    if row.due_at.is_some_and(|at| at <= self.now) =>
                {
                    self.prune_raw_submission(generation, attempt, &row);
                }
                _ => {}
            },
            _ => {}
        }
        self.mirror
            .write_submission(generation, &SubmissionWrite::Release(attempt), self.now);
        self.deliver(EventKind::SubmissionsProcessed { command, refresh });
    }

    /// Dispatch one claimed raw submission; returns `None` if a simulated crash
    /// rebuilt the engine mid-dispatch.
    fn dispatch_raw_submission(
        &mut self,
        generation: u64,
        attempt: AttemptId,
        row: &SubmissionRow,
    ) -> Option<bool> {
        let key = row.view.key.clone();
        if self.rng.chance(self.faults.deferred) {
            self.stats.raw_not_sent += 1;
            self.stats.request_deferrals += 1;
            let retry = self.now.plus(Duration::from_secs(5));
            self.mirror.write_submission(
                generation,
                &SubmissionWrite::Complete(attempt, key, Disposition::NotSent(retry)),
                self.now,
            );
            return Some(false);
        }
        if !matches!(
            self.mirror.write_submission(
                generation,
                &SubmissionWrite::Begin(attempt, key.clone()),
                self.now,
            ),
            SubmissionWritten::Row(_)
        ) {
            return Some(false);
        }
        // At-most-once assertion: never send a second wire request after a prior
        // dispatch applied or had an unknown outcome.
        if self.raw_applied_or_unknown.contains(&key) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation: Violation::SubmissionSentTwice { key: key.clone() },
            });
        }
        if self.rng.chance(self.faults.crash) {
            self.raw_applied_or_unknown.insert(key);
            if self.rng.below(2) == 0
                && self
                    .gmail
                    .send_raw(row.target_thread.clone(), row.view.tracking_id.clone())
                    .is_some()
            {
                self.stats.raw_sends += 1;
                self.notify();
            }
            self.rebuild();
            return None;
        }
        let (disposition, refresh) = self.simulate_raw_wire_send(&key, row);
        self.mirror.write_submission(
            generation,
            &SubmissionWrite::Complete(attempt, key, disposition),
            self.now,
        );
        Some(refresh)
    }

    fn simulate_raw_wire_send(
        &mut self,
        key: &SubmissionKey,
        row: &SubmissionRow,
    ) -> (Disposition, bool) {
        if self.rng.chance(self.faults.deferred) {
            self.stats.raw_not_sent += 1;
            self.stats.request_deferrals += 1;
            return (
                Disposition::NotSent(self.now.plus(Duration::from_secs(5))),
                false,
            );
        }
        if self.rng.chance(self.faults.transient) {
            self.raw_applied_or_unknown.insert(key.clone());
            self.stats.raw_lost_answers += 1;
            if self.rng.below(2) == 0
                && self
                    .gmail
                    .send_raw(row.target_thread.clone(), row.view.tracking_id.clone())
                    .is_some()
            {
                self.stats.raw_sends += 1;
                self.notify();
            }
            return (Disposition::Unanswered, true);
        }
        if self.rng.chance(self.faults.rate_limited) {
            if self.rng.below(2) == 0 {
                self.stats.raw_not_sent += 1;
                return (
                    Disposition::NotSent(self.now.plus(Duration::from_secs(5))),
                    false,
                );
            }
            self.raw_applied_or_unknown.insert(key.clone());
            self.stats.raw_refusals += 1;
            return (
                Disposition::Refused {
                    reason: "429 daily sending limit".into(),
                    retry_at: Some(self.now.plus(Duration::from_hours(3))),
                },
                false,
            );
        }
        if let Some((message_id, thread_id)) = self
            .gmail
            .send_raw(row.target_thread.clone(), row.view.tracking_id.clone())
        {
            self.raw_applied_or_unknown.insert(key.clone());
            self.stats.raw_sends += 1;
            self.notify();
            (Disposition::Accepted(message_id, thread_id), true)
        } else {
            self.raw_applied_or_unknown.insert(key.clone());
            self.stats.raw_refusals += 1;
            (
                Disposition::Refused {
                    reason: "404 notFound".into(),
                    retry_at: None,
                },
                false,
            )
        }
    }

    fn prune_raw_submission(&mut self, generation: u64, attempt: AttemptId, row: &SubmissionRow) {
        let Some(blob) = &row.blob else {
            return;
        };
        if self.rng.chance(self.faults.transient) {
            self.stats.raw_prune_deferrals += 1;
            let retry_at = self.now.plus(Duration::from_mins(1));
            self.mirror.write_submission(
                generation,
                &SubmissionWrite::DeferPrune(attempt, row.view.key.clone(), retry_at),
                self.now,
            );
        } else {
            self.submission_blobs.remove(&blob.0);
            self.mirror.write_submission(
                generation,
                &SubmissionWrite::Prune(attempt, row.view.key.clone()),
                self.now,
            );
            self.stats.raw_pruned += 1;
        }
    }

    /// After a commit carrying a label listing: no row lost a label its
    /// message still has in Gmail (an empty or truncated listing proves no
    /// deletion); count fenced listings and expired memory.
    fn check_listing(&mut self, before: &AccountMirror, commit: &Commit, outcome: &CommitOutcome) {
        let mut any = false;
        for op in &commit.labels {
            if let LabelOp::ReplaceAll { generation, .. } = op {
                any = true;
                if *generation != before.record.label_generation {
                    self.stats.fenced_listings += 1;
                }
            }
        }
        if !any || !matches!(outcome, CommitOutcome::Applied { .. }) {
            return;
        }
        let expired = before
            .record
            .deleted_labels
            .keys()
            .filter(|id| {
                !self.mirror.record.deleted_labels.contains_key(*id)
                    && !self.mirror.labels.iter().any(|label| &label.id == *id)
            })
            .count();
        self.stats.forgotten_deletions += u64::try_from(expired).unwrap_or(u64::MAX);
        let mut stripped = Vec::new();
        for (id, row) in &before.messages {
            let (Some(after), Some(gmail)) =
                (self.mirror.messages.get(id), self.gmail.messages.get(id))
            else {
                continue;
            };
            for label in row.labels.difference(&after.labels) {
                if gmail.labels.contains(label) {
                    stripped.push(Violation::LiveLabelStripped {
                        message: id.clone(),
                        label: label.clone(),
                    });
                }
            }
        }
        for violation in stripped {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    fn host_action(&mut self, pick: usize, action: Action, whole_thread: bool) {
        let visible: Vec<(&MessageId, &ThreadId)> = self
            .mirror
            .messages
            .values()
            .map(|record| (&record.id, &record.thread_id))
            .collect();
        if visible.is_empty() {
            return;
        }
        let (id, thread) = visible[pick % visible.len()];
        let request = if whole_thread {
            ActionRequest::Thread {
                id: thread.clone(),
                action,
            }
        } else {
            ActionRequest::Messages {
                ids: vec![id.clone()],
                action,
            }
        };
        self.deliver(EventKind::ActionRequested { action: request });
    }

    /// Every tombstone is for a message Gmail no longer has.
    fn check_tombstones(&mut self) {
        let gmail = &self.gmail.messages;
        for violation in invariants::check_tombstones(&self.mirror, |id| gmail.contains_key(id)) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    /// The host purges the n-th mirrored message (or its thread).
    fn host_purge(&mut self, pick: usize, whole_thread: bool) {
        let visible: Vec<(MessageId, ThreadId)> = self
            .mirror
            .messages
            .values()
            .map(|record| (record.id.clone(), record.thread_id.clone()))
            .collect();
        if visible.is_empty() {
            return;
        }
        let (id, thread) = visible[pick % visible.len()].clone();
        let targets = if whole_thread {
            match self.mirror.thread(&thread) {
                Some(view) => purge::thread_targets(&view.messages),
                None => return,
            }
        } else {
            vec![id]
        };
        if let Some(mut scan) = self.purge_check() {
            self.purge_round(&targets, Scope::TrashOrSpam, &mut scan);
        }
    }

    /// The host empties the trash or spam, as far as the mirror holds it:
    /// a few ids at a time, each chunk judged on the rolling history read,
    /// with another client acting between chunks.
    fn host_empty(&mut self, spam: bool) {
        const CHUNK: u32 = 8;
        let bin = if spam { Bin::Spam } else { Bin::Trash };
        let Some(mut scan) = self.purge_check() else {
            return;
        };
        let mut after: Option<MessageId> = None;
        loop {
            let page = self
                .mirror
                .message_ids_labelled(&bin.label(), after.as_ref(), CHUNK);
            let Some(last) = page.last() else {
                return;
            };
            if after.is_some() {
                self.elsewhere();
            }
            after = Some(last.clone());
            if !self.purge_round(&page, Scope::Bin(bin), &mut scan) {
                return;
            }
        }
    }

    /// Another client may change Gmail (the mirror has not seen it).
    fn elsewhere(&mut self) {
        if self.rng.chance(self.faults.user_activity) {
            let op = self.random_op();
            if !matches!(
                op,
                UserOp::HostAction { .. }
                    | UserOp::HostOpen { .. }
                    | UserOp::HostPurge { .. }
                    | UserOp::HostEmpty { .. }
            ) {
                self.gmail.apply(&op);
            }
        }
    }

    /// Set up a private history scan for a live account.
    fn purge_check(&mut self) -> Option<PurgeScan> {
        self.mirror.record.cursor?;
        if self.mirror.record.sync != mailtide::state::SyncState::Live {
            return None;
        }
        self.elsewhere();
        self.stats.purges += 1;
        Some(PurgeScan::new())
    }

    fn purge_round(&mut self, targets: &[MessageId], scope: Scope, scan: &mut PurgeScan) -> bool {
        self.purge_round_with(targets, scope, scan, None, |sim, point| {
            if point == PurgePoint::DuringSingle {
                sim.elsewhere();
            }
        })
    }

    /// A fresh pre-check and a confirmation per wire request. The hook
    /// lets tests put a mailbox change on either side of the last check.
    fn purge_round_with(
        &mut self,
        targets: &[MessageId],
        scope: Scope,
        scan: &mut PurgeScan,
        fixed_fault: Option<PurgeFault>,
        mut activity: impl FnMut(&mut Self, PurgePoint),
    ) -> bool {
        let mut pending = targets.to_vec();
        while !pending.is_empty() {
            let Some(head) = scan.head().or(self.mirror.record.cursor) else {
                return false;
            };
            if !self.read_history(head, scan, &[]) {
                return false;
            }
            let mut gone = Vec::new();
            pending.retain(
                |id| match scan.verdict(id, self.mirror.view(id).as_ref(), scope) {
                    Verdict::Eligible => true,
                    Verdict::Gone { .. } => {
                        gone.push(id.clone());
                        false
                    }
                    Verdict::Refused(_) => false,
                },
            );
            self.record_purge_evidence(&gone, scan);
            let Some(request) = purge::delete_requests(&pending).into_iter().next() else {
                break;
            };
            let ids = purge::request_ids(&request);
            pending.drain(..ids.len());
            let single = matches!(request, GmailRequest::DeleteMessage { .. });
            let fault = fixed_fault.unwrap_or_else(|| self.purge_fault(single));
            if fault == PurgeFault::Deferred {
                return false;
            }
            if fault == PurgeFault::Token {
                self.stats.purge_token_failures += 1;
                return false;
            }
            if !single {
                self.stats.purge_batches += 1;
            }
            activity(self, PurgePoint::AfterCheck);
            let applied = match fault {
                PurgeFault::Missing | PurgeFault::Server(false) => &[][..],
                PurgeFault::Partial => {
                    self.stats.purge_partial_refusals += 1;
                    &ids[..ids.len() / 2]
                }
                _ => ids.as_slice(),
            };
            for id in applied {
                self.delete_checked(id, scope);
            }
            if single && !pending.is_empty() {
                activity(self, PurgePoint::DuringSingle);
                let restored = pending
                    .iter()
                    .filter(|id| {
                        self.gmail
                            .messages
                            .get(*id)
                            .is_some_and(|message| !labels_in_scope(&message.labels, scope))
                    })
                    .count();
                self.stats.purge_restores_between_requests += u64::try_from(restored).unwrap_or(0);
            }
            if !self.purge_rng.chance(self.faults.push_dropped) {
                self.deliveries.push(Event {
                    now: self.now,
                    kind: EventKind::PushReceived {
                        history_id: self.gmail.current(),
                    },
                });
            }
            if fault == PurgeFault::Release {
                self.stats.purge_release_failures += 1;
            }
            if self.purge_rng.chance(self.faults.crash)
                || self.purge_rng.chance(self.faults.transient)
            {
                return false;
            }
            let hidden = if fault == PurgeFault::Late {
                self.stats.purge_late_confirmations += 1;
                applied
            } else {
                &[]
            };
            if !self.read_history(scan.head().unwrap_or(head), scan, hidden) {
                return false;
            }
            self.record_purge_evidence(&ids, scan);
            if matches!(fault, PurgeFault::Release | PurgeFault::Server(_)) {
                return false;
            }
        }
        true
    }

    fn purge_fault(&mut self, single: bool) -> PurgeFault {
        if self.purge_rng.chance(self.faults.rate_limited) {
            return PurgeFault::Deferred;
        }
        if !self.purge_rng.chance(self.faults.transient) {
            return PurgeFault::None;
        }
        match self.purge_rng.below(7) {
            0 => PurgeFault::Token,
            1 => PurgeFault::Release,
            2 => PurgeFault::Missing,
            3 if !single => PurgeFault::Partial,
            3 | 4 => PurgeFault::Late,
            5 => PurgeFault::Server(false),
            _ => PurgeFault::Server(true),
        }
    }

    fn record_purge_evidence(&mut self, checked: &[MessageId], scan: &PurgeScan) {
        let evidence: Vec<(MessageId, DeletionEvidence)> = checked
            .iter()
            .filter_map(|id| {
                scan.deleted(id)
                    .map(|at| (id.clone(), DeletionEvidence::History { at }))
            })
            .collect();
        if evidence.is_empty() {
            return;
        }
        let before = self.mirror.record.cursor;
        let recorded = self.mirror.record_deleted(&evidence, self.now);
        self.stats.purged += u64::from(recorded);
        self.note(&format!("purge recorded {evidence:?}"));
        for violation in invariants::check_state(&self.mirror) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
        if before != self.mirror.record.cursor {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation: Violation::CursorMovedWithoutCommit {
                    before,
                    after: self.mirror.record.cursor,
                },
            });
        }
        self.check_tombstones();
    }

    /// Gmail deletes `id`, which must be in the bin at that moment.
    fn delete_checked(&mut self, id: &MessageId, scope: Scope) {
        let Some(message) = self.gmail.messages.get(id) else {
            return;
        };
        if !labels_in_scope(&message.labels, scope) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation: Violation::PurgedOutsideTrashOrSpam {
                    message: id.clone(),
                },
            });
        }
        self.gmail.delete(id);
        self.stats.purge_deletes += 1;
    }

    /// Read every history page from `start` into `scan`, at most
    /// [`purge::PURGE_HISTORY_PAGES`]; `false` if history expired or is
    /// too long (the purge is refused as stale).
    fn read_history(&self, start: HistoryId, scan: &mut PurgeScan, hidden: &[MessageId]) -> bool {
        let mut token: Option<PageToken> = None;
        for _ in 0..purge::PURGE_HISTORY_PAGES {
            let Some(mut page) = self.gmail.history_page(start, token.as_ref()) else {
                return false;
            };
            page.records.retain(|record| {
                !matches!(
                    record,
                    HistoryRecord::MessageDeleted { message_id, .. } if hidden.contains(message_id)
                )
            });
            scan.read(&page);
            match page.next_page_token {
                None => return true,
                next => token = next,
            }
        }
        false
    }

    /// A host's draft call, as the driver makes it: Gmail first, then the
    /// answer recorded outside the engine (`record_draft`), unless the host
    /// crashes in between.
    fn host_draft(&mut self, op: &UserOp) {
        let rows: Vec<DraftRecord> = self.mirror.drafts.values().cloned().collect();
        let row = |pick: usize| (!rows.is_empty()).then(|| rows[pick % rows.len()].clone());
        let write = match op {
            UserOp::HostSaveDraft { pick } => {
                let row = pick.and_then(row);
                if row.as_ref().is_some_and(|r| r.state.attempt().is_some()) {
                    return; // The driver refuses a draft being sent.
                }
                let tracking = row
                    .as_ref()
                    .and_then(|r| r.tracking_id.clone())
                    .unwrap_or_else(|| format!("sim-tracking-{:010}", self.rng.below(1 << 30)));
                let saved = self.gmail.save_draft(
                    row.as_ref().map(|r| &r.id),
                    row.as_ref().map(|r| r.thread_id.clone()),
                    Some(tracking.clone()),
                );
                self.stats.draft_writes += 1;
                match (saved, row) {
                    (Some(draft), row) => Some(DraftWrite::Saved {
                        draft,
                        tracking_id: tracking,
                        created: row.is_none(),
                    }),
                    (None, Some(row)) => Some(DraftWrite::Removed {
                        draft: row.id,
                        reason: RemovedReason::Gone,
                    }),
                    (None, None) => None,
                }
            }
            UserOp::HostDeleteDraft { pick } => {
                let Some(row) = row(*pick).filter(|r| r.state.attempt().is_none()) else {
                    return;
                };
                if let Some(message) = self.gmail.drafts.get(&row.id).cloned() {
                    self.gmail.delete(&message);
                }
                self.stats.draft_writes += 1;
                Some(DraftWrite::Removed {
                    draft: row.id,
                    reason: RemovedReason::Deleted,
                })
            }
            UserOp::HostSendDraft { pick } => {
                if let Some(row) = row(*pick) {
                    self.host_send(&row);
                }
                None
            }
            _ => None,
        };
        if let Some(write) = write {
            self.answer(write);
        }
    }

    /// Record a host call's answer now, or (not atomic) some steps later;
    /// either way the host may crash first.
    fn answer(&mut self, write: DraftWrite) {
        if self.rng.chance(self.faults.draft_late) {
            let after = 1 + u64::try_from(self.rng.below(30)).unwrap_or(0);
            self.records.push((self.step + after, write));
        } else {
            self.record_draft(&write, true);
        }
    }

    /// What the host's draft calls in flight do this step: Gmail applies
    /// the sends due, then the answers due are recorded.
    fn host_tick(&mut self) {
        let now = self.now;
        let due: Vec<InFlightSend> = self
            .sends
            .extract_if(.., |send| send.act_at <= now)
            .collect();
        for send in due {
            self.apply_send(&send);
        }
        let step = self.step;
        let due: Vec<DraftWrite> = self
            .records
            .extract_if(.., |(at, _)| *at <= step)
            .map(|(_, write)| write)
            .collect();
        for write in due {
            self.record_draft(&write, true);
        }
    }

    /// Issue `drafts.send`: Gmail applies it now or, not atomic, later
    /// within the window; its request may also be lost on the way.
    fn issue_send(&mut self, draft: &DraftId, started: Timestamp, retry: bool) {
        // A draft is sent at most once by mailtide: never a second send
        // while an earlier one was applied or may still be (Gmail's own
        // 404 for a consumed draft is not relied on).
        if self.sent_by_host.contains(draft) || self.sends.iter().any(|s| &s.draft == draft) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation: Violation::DraftSentTwice {
                    draft: draft.clone(),
                },
            });
        }
        self.stats.draft_writes += 1;
        let late = self.rng.chance(self.faults.draft_late);
        let send = InFlightSend {
            draft: draft.clone(),
            started,
            retry,
            act_at: if late {
                let window = u64::try_from(SEND_WINDOW.as_millis()).unwrap_or(0);
                let delay = self.rng.below(usize::try_from(window).unwrap_or(1));
                self.now
                    .plus(Duration::from_millis(u64::try_from(delay).unwrap_or(0)))
            } else {
                self.now
            },
            reaches_gmail: !(late && self.rng.below(5) == 0),
        };
        if send.act_at <= self.now {
            self.apply_send(&send);
        } else {
            self.sends.push(send);
        }
    }

    /// Gmail acts on a send (if it reached Gmail) and the host learns the
    /// answer (unless it was lost: the sync settles it).
    fn apply_send(&mut self, send: &InFlightSend) {
        if !send.reaches_gmail {
            self.note(&format!("send of {} lost before Gmail", send.draft.0));
            return;
        }
        let end = |end: SendEnd| DraftWrite::EndSend {
            draft: send.draft.clone(),
            started: send.started,
            end,
        };
        let write = match self.gmail.send_draft(&send.draft) {
            Some((message, thread_id)) => {
                self.stats.drafts_sent += 1;
                self.sent_by_host.insert(send.draft.clone());
                end(SendEnd::Sent { message, thread_id })
            }
            None if send.retry => end(SendEnd::Unconfirmed),
            None => end(SendEnd::Gone),
        };
        self.answer(write);
    }

    /// Every draft entry of the feed since the last check is true of Gmail:
    /// `DraftSent` names a message sent from that draft, and `DraftRemoved`
    /// a draft Gmail no longer has (draft ids never come back).
    fn check_draft_feed(&mut self) {
        let from = self.feed_checked;
        let mut untrue = Vec::new();
        for (seq, change) in self.mirror.log.iter().filter(|(seq, _)| *seq > from) {
            let true_of_gmail = match change {
                Change::DraftSent {
                    draft_id,
                    message_id,
                    ..
                } => self.gmail.sent_from.get(message_id) == Some(draft_id),
                Change::DraftRemoved { draft_id, .. } => !self.gmail.drafts.contains_key(draft_id),
                _ => true,
            };
            if !true_of_gmail {
                untrue.push(format!("{seq:?} {change:?}"));
            }
        }
        self.feed_checked = self.mirror.seq;
        for entry in untrue {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation: Violation::DraftFeedUntrue { entry },
            });
        }
    }

    /// `send_draft`: mark the row, read the draft first on a retry, issue
    /// the send, record how it ended (unless the host crashes after Gmail
    /// sent, or the answer is lost).
    fn host_send(&mut self, row: &DraftRecord) {
        let begin = DraftWrite::BeginSend {
            draft: row.id.clone(),
            retry_at: self.now.plus(SEND_WINDOW),
        };
        let DraftRecorded::Started { draft, retry, .. } = self.record_draft(&begin, false) else {
            return;
        };
        let Some(started) = draft.state.attempt().map(|a| a.started) else {
            return;
        };
        let end = |end: SendEnd| DraftWrite::EndSend {
            draft: draft.id.clone(),
            started,
            end,
        };
        let current = self.gmail.drafts.get(&draft.id).cloned();
        let write = match (retry, current) {
            (true, None) => end(SendEnd::Unconfirmed),
            (true, Some(message)) if message != draft.message => {
                let thread_id = self.gmail.messages[&message].thread.clone();
                end(SendEnd::Changed { message, thread_id })
            }
            _ => {
                self.issue_send(&draft.id, started, retry);
                return;
            }
        };
        self.answer(write);
    }

    /// Record a draft call's answer outside the engine, checking every
    /// invariant after it; `may_lose` lets the host crash first.
    fn record_draft(&mut self, write: &DraftWrite, may_lose: bool) -> DraftRecorded {
        // The call's own process dies; the sync, elsewhere, goes on.
        if may_lose && self.rng.chance(self.faults.draft_record_lost) {
            self.note(&format!("draft record lost {write:?}"));
            return DraftRecorded::Done;
        }
        let outcome = self.mirror.record_draft(write, self.now);
        self.note(&format!("draft {write:?} -> {outcome:?}"));
        for violation in invariants::check_state(&self.mirror) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
        self.check_draft_feed();
        outcome
    }

    fn host_open(&mut self, pick: usize) {
        let pending: Vec<&MessageId> = self
            .mirror
            .messages
            .values()
            .filter(|record| record.content == Content::Pending)
            .map(|record| &record.id)
            .collect();
        let visible: Vec<&MessageId> = if pending.is_empty() {
            self.mirror.messages.keys().collect()
        } else {
            pending
        };
        if visible.is_empty() {
            return;
        }
        let id = visible[pick % visible.len()].clone();
        self.stats.opens += 1;
        let before = self.mirror.clone();
        let report = self.mirror.prioritise(&[id], self.now);
        let raised = self
            .mirror
            .foreground_imports()
            .saturating_sub(before.foreground_imports());
        self.stats.raised += u64::try_from(raised).unwrap_or(u64::MAX);
        self.note(&format!("open {report:?}"));
        for violation in invariants::check_prioritise(&before, &self.mirror) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
    }

    fn random_action(&mut self) -> Action {
        match self.rng.below(11) {
            0 => Action::SetRead(ReadState::Read),
            1 => Action::SetRead(ReadState::Unread),
            2 => Action::SetStar(StarState::Starred),
            3 => Action::SetStar(StarState::Unstarred),
            4 => Action::Archive,
            5 => Action::MoveToInbox,
            6 => Action::MoveToTrash,
            7 => Action::RestoreFromTrash(RestoreDestination::Inbox),
            8 => Action::MarkSpam,
            9 => Action::MarkNotSpam(RestoreDestination::Archive),
            _ => Action::ChangeLabels(
                LabelDelta::new(
                    vec![LabelId("Label_1".into())],
                    vec![LabelId("Label_2".into())],
                )
                .expect("a valid change"),
            ),
        }
    }

    fn random_op(&mut self) -> UserOp {
        let pick = self.rng.below(1_000);
        if self.rng.below(4) == 0 {
            match self.rng.below(20) {
                0..=3 => return UserOp::HostOpen { pick },
                4 => {
                    return UserOp::HostPurge {
                        pick,
                        whole_thread: self.rng.below(3) == 0,
                    };
                }
                5 => {
                    return UserOp::HostEmpty {
                        spam: self.rng.below(2) == 0,
                    };
                }
                6..=7 => {
                    return UserOp::HostSaveDraft {
                        pick: (self.rng.below(2) == 0).then_some(pick),
                    };
                }
                8 => return UserOp::HostSendDraft { pick },
                9 => return UserOp::HostDeleteDraft { pick },
                10..=11 => {
                    return UserOp::HostSubmitRaw {
                        pick,
                        delayed: self.rng.below(3) == 0,
                        conflict: self.rng.below(4) == 0,
                    };
                }
                12 => return UserOp::HostCancelSubmission { pick },
                _ => {}
            }
            let action = self.random_action();
            return UserOp::HostAction {
                pick,
                action,
                whole_thread: self.rng.below(3) == 0,
            };
        }
        match self.rng.below(11) {
            0..=3 => UserOp::Receive {
                thread: pick.is_multiple_of(2).then_some(pick),
            },
            4 => match self.rng.below(4) {
                0 => UserOp::SaveDraft,
                1 => UserOp::EditDraft { pick },
                2 => UserOp::DeleteDraft { pick },
                _ => UserOp::SendDraft { pick },
            },
            5..=7 => {
                let labels = self.gmail.assignable();
                UserOp::Relabel {
                    pick,
                    label: labels[self.rng.below(labels.len())].clone(),
                }
            }
            8 => UserOp::Delete { pick },
            _ => match self.rng.below(8) {
                0 => UserOp::CreateLabel,
                1 => UserOp::RenameLabel { pick },
                2 => UserOp::DeleteLabel { pick },
                3 => UserOp::DeleteLabelQuietly { pick },
                4 => UserOp::HostCreateLabel,
                5 => UserOp::HostRenameLabel { pick },
                6 => UserOp::HostDeleteLabel { pick },
                _ => UserOp::MonthPasses,
            },
        }
    }

    /// Do one thing: deliver a result, execute a command, or let time pass.
    fn advance(&mut self) {
        let total = self.pending.len() + self.deliveries.len();
        if total == 0 {
            self.fire_next_timer();
            return;
        }
        let pick = self.rng.below(total);
        if pick < self.deliveries.len() {
            let event = self.deliveries.remove(pick);
            self.note(&format!("event {:?}", event.kind));
            let commands = self.engine.handle(event);
            self.pending.extend(commands);
            if self.engine.stopped().is_some() {
                self.rebuild();
            }
        } else {
            let command = self.pending.remove(pick - self.deliveries.len());
            self.note(&format!("command {:?}", command.kind));
            self.execute(command);
        }
    }

    fn fire_next_timer(&mut self) {
        if let Some(at) = self
            .engine
            .audit_next_run()
            .filter(|at| self.timers.values().all(|timer| at < timer))
        {
            self.now = self.now.max(at);
            self.rebuild();
            return;
        }
        let Some((&timer, &at)) = self.timers.iter().min_by_key(|(_, at)| **at) else {
            // Nothing scheduled: poll, as a host's safety net would.
            self.now = self.now.plus(Duration::from_mins(1));
            self.deliveries.push(Event {
                now: self.now,
                kind: EventKind::TimerFired {
                    timer: TimerKind::Poll,
                },
            });
            return;
        };
        self.timers.remove(&timer);
        self.now = self.now.max(at);
        self.deliveries.push(Event {
            now: self.now,
            kind: EventKind::TimerFired { timer },
        });
    }

    fn rebuild(&mut self) {
        self.stats.rebuilds += 1;
        self.timers.clear();
        self.engine = build_engine(&mut self.mirror);
        let start = self.engine.start(self.now);
        self.pending.extend(start);
    }

    fn deliver(&mut self, kind: EventKind) {
        self.deliveries.push(Event {
            now: self.now,
            kind,
        });
    }

    fn execute_commit(&mut self, commit: &Commit) {
        let before = self.mirror.clone();
        let outcome = self.mirror.apply(commit);
        self.check_listing(&before, commit, &outcome);
        for violation in invariants::check_commit(&before, &self.mirror, commit, &outcome) {
            self.violations.push(ObservedViolation {
                step: self.step,
                violation,
            });
        }
        self.check_tombstones();
        self.check_draft_feed();
        self.check_i3();
        match &outcome {
            CommitOutcome::Applied { .. } => self.stats.commits += 1,
            CommitOutcome::Rejected(_) => self.stats.rejections += 1,
        }
        if self.rng.chance(self.faults.lost_commit_ack) {
            // The host can't tell whether the commit applied: rebuild.
            self.rebuild();
            return;
        }
        let kind = match outcome {
            CommitOutcome::Applied { skipped, .. } => EventKind::CommitApplied {
                commit: commit.id,
                skipped,
            },
            CommitOutcome::Rejected(reason) => EventKind::CommitRejected {
                commit: commit.id,
                reason,
            },
        };
        self.deliver(kind);
    }

    fn execute(&mut self, command: Command) {
        let id = command.id;
        match command.kind {
            CommandKind::Gmail(call) => {
                if matches!(call.request, GmailRequest::GetLabel { .. }) {
                    self.stats.label_proofs += 1;
                }
                if self.rng.chance(self.faults.deferred) {
                    self.stats.request_deferrals += 1;
                    let delay = 1 + u64::try_from(self.rng.below(15)).unwrap_or(0);
                    self.deliver(EventKind::RequestDeferred {
                        command: id,
                        until: self.now.plus(Duration::from_secs(delay)),
                    });
                    return;
                }
                let failure = if self.rng.chance(self.faults.transient) {
                    Some((Retryable::Transient, None))
                } else if self.rng.chance(self.faults.rate_limited) {
                    match self.rng.below(4) {
                        0 => Some((Retryable::AccountRateLimited, Some(Duration::from_secs(5)))),
                        1 => {
                            self.stats.project_rate_limits += 1;
                            Some((Retryable::ProjectRateLimited, Some(Duration::from_secs(5))))
                        }
                        2 => {
                            self.stats.bandwidth_limits += 1;
                            Some((Retryable::AccountBandwidth, None))
                        }
                        _ => Some((Retryable::AccountConcurrency, None)),
                    }
                } else {
                    None
                };
                let kind = match failure {
                    Some((class, retry_after)) => EventKind::RequestFailed {
                        command: id,
                        failure: Failure::Retryable(RetryableFailure {
                            class,
                            retry_after,
                            detail: "simulated".into(),
                        }),
                    },
                    None => self.gmail_result(id, &call.request),
                };
                self.deliver(kind);
            }
            CommandKind::Commit(commit) => self.execute_commit(&commit),
            CommandKind::Schedule { timer, at } => {
                self.timers.insert(timer, at);
            }
            CommandKind::ClaimJobs {
                epoch,
                limit,
                now,
                attempt,
                floor,
                ..
            } => {
                // A claim from an older engine is refused, and the engine is
                // told (it stops as superseded), exactly as the runner does.
                let kind = match self
                    .mirror
                    .claim_jobs_from(epoch, limit, now, attempt, floor)
                {
                    Ok(jobs) => EventKind::JobsClaimed {
                        command: id,
                        jobs,
                        next_due: self.mirror.next_due(),
                    },
                    Err(reason) => EventKind::JobsClaimRejected {
                        command: id,
                        reason,
                    },
                };
                self.deliver(kind);
            }
            CommandKind::RunSubmissions {
                generation,
                attempt,
                ..
            } => {
                self.run_submissions(id, generation, attempt);
            }
            CommandKind::DeleteBlob { message, .. } => {
                self.blobs.remove(&message);
                self.deliver(EventKind::BlobDeleted { command: id });
            }
            CommandKind::AdvanceAudit(request) => {
                let outcome = self.mirror.advance_audit(&request);
                self.deliver(EventKind::AuditAdvanced {
                    command: id,
                    outcome,
                });
            }
            CommandKind::ReportStatus(_) => {}
        }
    }

    /// `labels.list`, now and then answered without labels or cut short.
    fn list_labels(&mut self, command: CommandId) -> EventKind {
        self.stats.label_listings += 1;
        let mut labels = self.gmail.labels();
        if self.faults.repeat_label_cut {
            self.stats.bad_listings += 1;
            if let Some(index) = labels
                .iter()
                .position(|label| !mailtide::mirror::is_system_label(label))
            {
                labels.remove(index);
            }
        } else if self.rng.chance(self.faults.bad_listing) {
            self.stats.bad_listings += 1;
            if self.rng.chance(Probability(0.5)) {
                // No labels: the driver refuses to decode it and asks again
                // later.
                return EventKind::RequestFailed {
                    command,
                    failure: Failure::Retryable(RetryableFailure {
                        class: Retryable::Transient,
                        retry_after: None,
                        detail: "label listing without labels".into(),
                    }),
                };
            }
            // A cut can omit a live user label while keeping every system label.
            let users: Vec<_> = labels
                .iter()
                .enumerate()
                .filter(|(_, label)| !mailtide::mirror::is_system_label(label))
                .map(|(index, _)| index)
                .collect();
            if !users.is_empty() {
                labels.remove(users[self.rng.below(users.len())]);
            }
        }
        EventKind::LabelsListed {
            command,
            labels,
            generation: self.mirror.record.label_generation,
            stored_user_labels: self.mirror.user_labels_oldest_first(),
        }
    }

    /// A delete request: Gmail deletes the ids that exist and answers 2xx
    /// naming none (`purge-batch-delete-partial`, assumed); a single delete
    /// of a missing id is a 404 (`purge-delete-missing`, assumed). The
    /// engine never sends one.
    fn deleted(&mut self, command: CommandId, request: &GmailRequest) -> EventKind {
        if let GmailRequest::DeleteMessage { id } = request
            && !self.gmail.messages.contains_key(id)
        {
            return EventKind::MessageNotFound {
                command,
                message_id: id.clone(),
            };
        }
        let ids = mailtide::purge::request_ids(request);
        for id in &ids {
            self.gmail.delete(id);
        }
        EventKind::MessagesDeleted { command, ids }
    }

    fn audit_page(&mut self, command: CommandId, token: Option<&PageToken>) -> EventKind {
        if self.rng.chance(self.faults.audit_fault) {
            self.stats.audit_faults += 1;
            match self.rng.below(4) {
                0 => {
                    // Malformed page: empty message id or empty continuation token.
                    self.stats.audit_malformed_pages += 1;
                    let (ids, next) = if self.rng.below(2) == 0 {
                        (vec![MessageId(String::new())], None)
                    } else {
                        (Vec::new(), Some(PageToken(String::new())))
                    };
                    return EventKind::AuditListed { command, ids, next };
                }
                1 if token.is_some() => {
                    // Repeated token triggers AuditAbandonment::RepeatedToken.
                    let page = self
                        .gmail
                        .list(&ListScope::All, token, self.faults.offset_paging);
                    return EventKind::AuditListed {
                        command,
                        ids: page.messages.into_iter().map(|(id, _)| id).collect(),
                        next: token.cloned(),
                    };
                }
                2 => {
                    // Empty page with next token triggers AuditAbandonment::NoProgress.
                    return EventKind::AuditListed {
                        command,
                        ids: Vec::new(),
                        next: Some(PageToken(format!("stalled-{}", self.step))),
                    };
                }
                _ => {
                    // Audit-reconcile race: expire history and push so reconciliation
                    // races against the active audit page/store step.
                    self.stats.audit_reconcile_races += 1;
                    self.gmail.expired_before = self.gmail.last_history;
                    self.stats.expiries += 1;
                    self.deliver(EventKind::PushReceived {
                        history_id: self.gmail.current(),
                    });
                }
            }
        }
        let page = self
            .gmail
            .list(&ListScope::All, token, self.faults.offset_paging);
        EventKind::AuditListed {
            command,
            ids: page.messages.into_iter().map(|(id, _)| id).collect(),
            next: page.next_page_token,
        }
    }

    fn history_result(
        &mut self,
        command: CommandId,
        start: HistoryId,
        page_token: Option<&PageToken>,
    ) -> EventKind {
        let Some(page) = self.gmail.history_page(start, page_token) else {
            return EventKind::HistoryExpired { command };
        };
        if self.rng.chance(self.faults.empty_history_page) {
            self.stats.empty_history_pages += 1;
            let next = match page_token {
                Some(tok) if self.rng.below(4) == 0 => Some(tok.clone()),
                Some(tok) => {
                    let base = tok.0.strip_prefix("empty-").unwrap_or(&tok.0);
                    Some(PageToken(format!("empty-{base}")))
                }
                None => Some(PageToken("empty-0".into())),
            };
            return EventKind::HistoryFetched {
                command,
                page: HistoryPage {
                    records: Vec::new(),
                    history_id: page.history_id,
                    next_page_token: next,
                },
            };
        }
        if page
            .records
            .windows(2)
            .any(|w| mailtide::history::record_id(&w[0]) == mailtide::history::record_id(&w[1]))
        {
            self.stats.shared_history_id_records += 1;
        }
        EventKind::HistoryFetched { command, page }
    }

    fn gmail_result(&mut self, command: CommandId, request: &GmailRequest) -> EventKind {
        match request {
            GmailRequest::GetProfile => EventKind::ProfileFetched {
                command,
                history_id: self.gmail.current(),
            },
            GmailRequest::ListHistory { start, page_token } => {
                self.history_result(command, *start, page_token.as_ref())
            }
            GmailRequest::ListMessages { scope, page_token } => EventKind::MessagesListed {
                command,
                page: self
                    .gmail
                    .list(scope, page_token.as_ref(), self.faults.offset_paging),
            },
            GmailRequest::AuditMessages { page_token } => {
                self.audit_page(command, page_token.as_ref())
            }
            GmailRequest::GetMessage { id } => match self.gmail.get(id) {
                Some(message) => EventKind::MessageFetched { command, message },
                None => EventKind::MessageNotFound {
                    command,
                    message_id: id.clone(),
                },
            },
            GmailRequest::ImportMessage { id } => match self.gmail.get(id) {
                Some(observation) => {
                    // The host stores the content before reporting it.
                    self.blobs.insert(id.clone());
                    EventKind::MessageImported {
                        command,
                        message: Box::new(ImportedMessage {
                            blob: BlobRef(format!("{}/{}", self.account.as_str(), id.0)),
                            size: 1_000,
                            internal_date: self.gmail.messages.get(id).map_or(self.now, |m| m.date),
                            headers: HeaderFacts::default(),
                            // Some imports come from a build without facts,
                            // for the refresh to bring up to date. Messages
                            // mailtide wrote always carry their X-Mailtide-Id.
                            facts: (self.gmail.tracking.contains_key(id)
                                || stable_hash(id.0.as_bytes()).is_multiple_of(2))
                            .then(|| {
                                Box::new(MessageFacts {
                                    tracking_id: self.gmail.tracking.get(id).cloned(),
                                    ..MessageFacts::empty()
                                })
                            }),
                            observation,
                        }),
                    }
                }
                None => EventKind::MessageNotFound {
                    command,
                    message_id: id.clone(),
                },
            },
            GmailRequest::ListLabels => self.list_labels(command),
            GmailRequest::Watch => EventKind::WatchRenewed {
                command,
                expiration: self.now.plus(Duration::from_hours(168)),
            },
            GmailRequest::Modify(group) => self.modify_labels(command, group),
            GmailRequest::GetLabel { id } => self.get_label(command, id),
            // Searches and label writes are the
            // driver's direct calls; the engine never issues one, so the
            // simulated Gmail refuses them (a bug would show as a blocked
            // request).
            GmailRequest::Search(_)
            | GmailRequest::CreateLabel(_)
            | GmailRequest::PatchLabel { .. }
            | GmailRequest::DeleteLabel { .. }
            | GmailRequest::GetDraft { .. }
            | GmailRequest::CreateDraft { .. }
            | GmailRequest::UpdateDraft { .. }
            | GmailRequest::DeleteDraft { .. }
            | GmailRequest::SendDraft { .. }
            | GmailRequest::MessagesSend { .. } => direct_only(command),
            GmailRequest::DeleteMessage { .. } | GmailRequest::BatchDeleteMessages { .. } => {
                self.deleted(command, request)
            }
            GmailRequest::ListDrafts { page_token } => EventKind::DraftsListed {
                command,
                page: self.gmail.list_drafts(page_token.as_ref()),
            },
        }
    }

    fn modify_labels(&mut self, command: CommandId, group: &ModifyGroup) -> EventKind {
        match self.gmail.modify(group) {
            Modified::Done => {}
            Modified::NotFound => {
                return EventKind::MessageNotFound {
                    command,
                    message_id: group.messages[0].clone(),
                };
            }
            Modified::UnknownLabel => {
                self.stats.refused_deliveries += 1;
                return EventKind::RequestFailed {
                    command,
                    failure: Failure::Blocking(BlockingFailure {
                        class: Blocking::Permanent,
                        detail: "400 invalidArgument labelId not found".into(),
                    }),
                };
            }
        }
        self.stats.deliveries += 1;
        // Gmail notifies about our own changes too.
        if !self.rng.chance(self.faults.push_dropped) {
            self.deliver(EventKind::PushReceived {
                history_id: self.gmail.current(),
            });
        }
        EventKind::LabelsModified { command }
    }

    fn get_label(&mut self, command: CommandId, id: &LabelId) -> EventKind {
        let definition = self.gmail.user_label_definition(id).or_else(|| {
            (LABELS.contains(&id.0.as_str()) || id.0 == "DRAFT")
                .then(|| Label::plain(id.clone(), &id.0, LabelKind::System))
        });
        if let Some(label) = definition {
            self.stats.label_proof_live += 1;
            EventKind::LabelFetched { command, label }
        } else {
            self.stats.label_proof_missing += 1;
            EventKind::RequestFailed {
                command,
                failure: Failure::NotFound,
            }
        }
    }

    /// Heal all faults and run until the mirror matches Gmail. Label
    /// definitions must match within the refresh interval (plus the longest
    /// backoff a failure before healing can leave).
    fn heal(&mut self) -> Convergence {
        const BUDGET: u64 = 50_000;
        let mut cooldown_end = self
            .mirror
            .record
            .cooldown
            .as_ref()
            .map_or(self.now, |c| c.until.max(self.now));
        if self.deliveries.iter().any(|event| {
            matches!(
                event.kind,
                EventKind::RequestFailed {
                    failure: Failure::Retryable(RetryableFailure {
                        class: Retryable::AccountBandwidth,
                        ..
                    }),
                    ..
                }
            )
        }) {
            cooldown_end = cooldown_end.max(self.now.plus(mailtide::engine::BANDWIDTH_COOLDOWN));
        }
        let labels_by = cooldown_end
            .plus(EngineConfig::default().label_refresh)
            .plus(Duration::from_mins(5));
        let mut difference = String::from("never idle");
        for healing_step in 0..BUDGET {
            self.step += 1;
            if self.now > labels_by
                && let Some(stale) = self.label_difference()
            {
                return Convergence::NotReached {
                    difference: format!("{stale}, past the refresh interval"),
                    trace: self.trace.iter().cloned().collect(),
                };
            }
            self.host_tick();
            let generation = self.mirror.record.generation;
            self.mirror
                .write_submission(generation, &SubmissionWrite::Expire, self.now);
            if self.pending.is_empty()
                && self.deliveries.is_empty()
                && self.sends.is_empty()
                && self.records.is_empty()
            {
                match self.difference() {
                    None => {
                        return Convergence::Reached {
                            after_steps: healing_step,
                        };
                    }
                    Some(found) => difference = found,
                }
            }
            self.advance();
            self.read_feed();
            self.compact();
        }
        Convergence::NotReached {
            difference,
            trace: self.trace.iter().cloned().collect(),
        }
    }

    /// How the mirror's label definitions differ from Gmail's, if they do.
    fn label_difference(&self) -> Option<String> {
        let gmail = self.gmail.labels();
        let mirror = self.mirror.label_definitions();
        (gmail != mirror).then(|| format!("label definitions {mirror:?} != Gmail {gmail:?}"))
    }

    /// How the draft index differs from Gmail's drafts, if it does: once
    /// quiet, every draft has a saved row naming its current message, and
    /// nothing else has a row.
    fn draft_difference(&self) -> Option<String> {
        for (id, message) in &self.gmail.drafts {
            match self.mirror.drafts.get(id) {
                None => return Some(format!("draft {} not in the index", id.0)),
                Some(row) if &row.message != message || row.state != DraftState::Saved => {
                    return Some(format!("draft {row:?} != Gmail's {}", message.0));
                }
                Some(_) => {}
            }
        }
        self.mirror
            .drafts
            .keys()
            .find(|id| !self.gmail.drafts.contains_key(*id))
            .map(|id| format!("draft {} indexed but not in Gmail", id.0))
    }

    /// How a thread's view differs from the same rule restated over Gmail's
    /// messages (SPEC §4), once every message is imported and every action
    /// settled: members by date then id, the union of the non-draft members'
    /// labels, unread, the newest non-draft member, the counts.
    fn thread_difference(&self) -> Option<String> {
        for (thread, mut members) in self.gmail.threads() {
            members.sort_by_key(|(id, message)| (message.date, *id));
            let non_draft: Vec<&(&MessageId, &GmailMessage)> = members
                .iter()
                .filter(|(_, message)| !labels::is_draft(&message.labels))
                .collect();
            let union: LabelSet = non_draft
                .iter()
                .flat_map(|(_, message)| message.labels.iter().cloned())
                .collect();
            let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
            let expected = (
                members
                    .iter()
                    .map(|(id, _)| (*id).clone())
                    .collect::<Vec<_>>(),
                labels::has(&union, labels::system::UNREAD),
                union,
                non_draft.last().map(|(id, _)| (*id).clone()),
                count(non_draft.len()),
                count(members.len() - non_draft.len()),
                0,
            );
            let Some(view) = self.mirror.thread(thread) else {
                return Some(format!("thread {} has no view", thread.0));
            };
            let found = (
                view.messages
                    .iter()
                    .map(|m| m.id.clone())
                    .collect::<Vec<_>>(),
                view.unread,
                view.labels,
                view.latest,
                view.message_count,
                view.draft_count,
                view.awaiting_import,
            );
            if found != expected {
                return Some(format!(
                    "thread {} view {found:?} != Gmail {expected:?}",
                    thread.0
                ));
            }
        }
        None
    }

    /// How the mirror differs from Gmail, if it does.
    fn difference(&self) -> Option<String> {
        if let Some(labels) = self.label_difference() {
            return Some(labels);
        }
        let gmail: BTreeSet<&MessageId> = self.gmail.messages.keys().collect();
        let mirror: BTreeSet<&MessageId> = self.mirror.messages.keys().collect();
        if let Some(missing) = gmail.difference(&mirror).next() {
            return Some(format!("{} is in Gmail but not mirrored", missing.0));
        }
        if let Some(extra) = mirror.difference(&gmail).next() {
            return Some(format!("{} is mirrored but not in Gmail", extra.0));
        }
        // Raw content of deleted messages must be scheduled for cleanup,
        // including content written by an import that crashed before its
        // commit.
        if let Some(orphan) = self.blobs.iter().find(|id| {
            !self.gmail.messages.contains_key(*id)
                && !self
                    .mirror
                    .jobs
                    .contains_key(&JobKind::BlobCleanup((*id).clone()))
        }) {
            return Some(format!(
                "{} has content but no cleanup after deletion",
                orphan.0
            ));
        }
        for (id, message) in &self.gmail.messages {
            let record = &self.mirror.messages[id];
            if record.labels != message.labels {
                return Some(format!(
                    "{} labels {:?} != Gmail {:?}",
                    id.0, record.labels, message.labels
                ));
            }
            if record.thread_id != message.thread {
                return Some(format!(
                    "{} thread {} != Gmail {}",
                    id.0, record.thread_id.0, message.thread.0
                ));
            }
            if !matches!(record.content, Content::Imported(_)) || !self.blobs.contains(id) {
                return Some(format!("{} content not imported", id.0));
            }
        }
        if let Some(thread) = self.thread_difference() {
            return Some(thread);
        }
        if let Some(draft) = self.draft_difference() {
            return Some(draft);
        }
        if let Some(sub_diff) = self.submission_difference() {
            return Some(sub_diff);
        }
        if let Some(intent) = self.mirror.intents.values().find(|intent| {
            !matches!(intent.state, IntentState::Blocked(_))
                || self.gmail.defines(&intent.label)
                || intent.change != mailtide::outbox::LabelChange::Add
        }) {
            return Some(format!("intent {intent:?} unsettled or spuriously blocked"));
        }
        let all_submissions_terminal = self
            .mirror
            .submissions
            .values()
            .all(|row| row.terminal_at.is_some());
        if let Some((kind, job)) = self.mirror.jobs.iter().find(|(kind, job)| {
            if matches!(job.state, JobState::Blocked(_)) {
                return true;
            }
            match kind {
                JobKind::BlobCleanup(_) => false,
                JobKind::SendSubmissions => {
                    !(all_submissions_terminal
                        && matches!(job.state, JobState::Ready { due_at } if due_at > self.now))
                }
                _ => true,
            }
        }) {
            return Some(format!("job {kind:?} still present: {:?}", job.state));
        }
        None
    }

    /// How raw submissions differ from terminal convergence and Gmail ground truth.
    fn submission_difference(&self) -> Option<String> {
        for (key, row) in &self.mirror.submissions {
            if !matches!(
                row.view.state,
                SubmissionState::Sent
                    | SubmissionState::Unknown
                    | SubmissionState::Refused
                    | SubmissionState::Canceled
            ) {
                return Some(format!(
                    "submission {} still non-terminal: {:?}",
                    key.0, row.view.state
                ));
            }
            if row.view.state == SubmissionState::Sent {
                let expected = self.gmail.raw_sent.get(&row.view.tracking_id);
                if expected != row.view.message_id.as_ref() {
                    return Some(format!(
                        "submission {} Sent message {:?} != Gmail {:?}",
                        key.0, row.view.message_id, expected
                    ));
                }
            } else if let Some(sent_id) = self.gmail.raw_sent.get(&row.view.tracking_id)
                && self.gmail.messages.contains_key(sent_id)
            {
                return Some(format!(
                    "submission {} was sent as {} in Gmail but ended {:?}",
                    key.0, sent_id.0, row.view.state
                ));
            }
            if let Some(blob) = &row.blob
                && !self.submission_blobs.contains(&blob.0)
            {
                return Some(format!(
                    "submission {} references missing blob {}",
                    key.0, blob.0
                ));
            }
        }
        None
    }
}

fn labels_in_scope(labels: &LabelSet, scope: Scope) -> bool {
    match scope {
        Scope::Bin(bin) => labels.contains(&bin.label()),
        Scope::TrashOrSpam => {
            labels::has(labels, labels::system::TRASH) || labels::has(labels, labels::system::SPAM)
        }
        Scope::Anywhere => true,
    }
}

fn build_engine(mirror: &mut AccountMirror) -> Engine {
    let snapshot = mirror
        .claim(ENGINE_VERSION)
        .expect("the simulator's engine version is current");
    let snapshot = snapshot
        .validate()
        .expect("the store only holds valid snapshots");
    Engine::new(snapshot, EngineConfig::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mailtide::engine::JOB_CONCURRENCY;
    use mailtide::quota::Priority;
    use mailtide::state::SyncState;

    #[test]
    fn probabilities_must_be_valid() {
        assert!(Probability::new(0.5).is_ok());
        assert!(Probability::new(-0.1).is_err());
        assert!(Probability::new(1.5).is_err());
        assert!(Probability::new(f64::NAN).is_err());
    }

    #[test]
    fn runs_are_reproducible_from_their_seed() {
        assert_eq!(run(7, 300), run(7, 300));
    }

    #[test]
    fn a_quiet_mailbox_bootstraps_and_converges() {
        let result = replay(1, &[]);
        assert!(result.passed(), "{result:#?}");
    }

    #[test]
    fn position_tokens_continue_after_a_deleted_boundary_and_skip_newer_mail() {
        let mut gmail = Gmail::default();
        let ids: Vec<_> = (0..7)
            .map(|_| gmail.add(ThreadId("t1".into()), labels::set(["INBOX"])))
            .collect();
        let first = gmail.list(&ListScope::All, None, false);
        assert_eq!(first.messages.last().expect("first page").0, ids[2]);
        gmail.delete(&ids[2]);
        gmail.add(ThreadId("t1".into()), labels::set(["INBOX"]));
        let next = gmail.list(&ListScope::All, first.next_page_token.as_ref(), false);
        assert_eq!(
            next.messages
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            [ids[1].clone(), ids[0].clone()]
        );
        assert!(next.next_page_token.is_none());
    }

    #[test]
    fn the_audit_recovers_a_message_reconciliation_skipped_with_offset_paging() {
        let mut sim = Sim::new(
            Rng(34),
            Faults {
                offset_paging: true,
                ..Faults::none()
            },
            None,
        );
        sim.gmail = Gmail::default();
        let messages: Vec<_> = (0..7)
            .map(|_| sim.gmail.add(ThreadId("t1".into()), labels::set(["INBOX"])))
            .collect();
        let baseline = sim.gmail.current();
        sim.pending.extend(sim.engine.start(sim.now));
        let mut churned = [false; 3];
        for _ in 0..500 {
            if sim.mirror.record.sync == SyncState::Live {
                break;
            }
            for command in &sim.pending {
                let CommandKind::Gmail(call) = &command.kind else {
                    continue;
                };
                match &call.request {
                    GmailRequest::ListMessages {
                        scope: ListScope::All,
                        page_token: Some(_),
                    } if !churned[0] => {
                        sim.gmail.delete(&messages[5]);
                        churned[0] = true;
                    }
                    GmailRequest::ListMessages {
                        scope: ListScope::Label(label),
                        page_token: None,
                    } if label.0 == "INBOX" && !churned[1] => {
                        sim.gmail.add(ThreadId("t1".into()), labels::set(["INBOX"]));
                        churned[1] = true;
                    }
                    GmailRequest::ListMessages {
                        scope: ListScope::Label(label),
                        page_token: Some(_),
                    } if label.0 == "INBOX" && !churned[2] => {
                        sim.gmail.delete(&messages[4]);
                        churned[2] = true;
                    }
                    _ => {}
                }
            }
            sim.advance();
        }
        assert_eq!(churned, [true; 3]);
        assert_eq!(sim.mirror.record.sync, SyncState::Live);
        assert_eq!(sim.mirror.record.cursor, Some(baseline));
        let missed = &messages[1];
        assert!(sim.gmail.messages.contains_key(missed));
        assert!(!sim.mirror.messages.contains_key(missed));
        assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        assert!(matches!(
            sim.mirror.messages[missed].content,
            Content::Imported(_)
        ));
    }

    #[test]
    #[ignore = "debugging aid: prints the first failing seed's trace"]
    fn print_first_failure() {
        if let Some(result) = (0..200).map(|seed| run(seed, 400)).find(|r| !r.passed()) {
            println!("seed {} stats {:?}", result.seed, result.stats);
            if let Convergence::NotReached { difference, trace } = &result.convergence {
                println!("difference: {difference}");
                for line in trace {
                    println!("  {line}");
                }
            }
            for violation in &result.violations {
                println!("violation {violation:?}");
            }
        }
    }

    #[test]
    fn opening_messages_never_breaks_the_invariants() {
        // Other seeds than the general campaign: opens happen in every
        // phase, beside crashes, expiries and rate limits.
        let results: Vec<RunResult> = (200..400).map(|seed| run(seed, 400)).collect();
        let failures: Vec<&RunResult> = results.iter().filter(|r| !r.passed()).collect();
        assert!(
            failures.is_empty(),
            "{} failing seeds, first: {:#?}",
            failures.len(),
            failures.first()
        );
        let opens: u64 = results.iter().map(|r| r.stats.opens).sum();
        let raised: u64 = results.iter().map(|r| r.stats.raised).sum();
        assert!(
            opens > 0 && raised > 0,
            "{opens} opens raised {raised} imports"
        );
    }

    #[test]
    fn purges_never_tombstone_a_message_gmail_still_has() {
        // Every delete must find its message in the bin, every tombstone
        // must have lost its Gmail message, and the mirror must converge.
        let results: Vec<RunResult> = (400..600).map(|seed| run(seed, 400)).collect();
        let failures: Vec<&RunResult> = results.iter().filter(|r| !r.passed()).collect();
        assert!(
            failures.is_empty(),
            "{} failing seeds, first: {:#?}",
            failures.len(),
            failures.first()
        );
        let calls: u64 = results.iter().map(|r| r.stats.purges).sum();
        let deletes: u64 = results.iter().map(|r| r.stats.purge_deletes).sum();
        let recorded: u64 = results.iter().map(|r| r.stats.purged).sum();
        assert!(
            calls > 0 && deletes > 0 && recorded > 0,
            "{calls} purges deleted {deletes} and recorded {recorded}"
        );
    }

    fn purge_fixture(n: usize) -> (Sim, Vec<MessageId>) {
        let mut sim = Sim::new(Rng(11), Faults::none(), Some(Vec::new()));
        while sim.gmail.messages.len() < n {
            sim.gmail.apply(&UserOp::Receive { thread: None });
        }
        let ids: Vec<_> = sim.gmail.messages.keys().take(n).cloned().collect();
        assert!(matches!(
            sim.gmail.modify(&ModifyGroup {
                messages: ids.clone(),
                add: vec![Bin::Trash.label()],
                remove: vec![LabelId(labels::system::INBOX.into())],
                versions: Vec::new(),
            }),
            Modified::Done
        ));
        let start = sim.engine.start(sim.now);
        sim.pending.extend(start);
        assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        (sim, ids)
    }

    fn restore(sim: &mut Sim, id: &MessageId) {
        assert!(matches!(
            sim.gmail.modify(&ModifyGroup {
                messages: vec![id.clone()],
                add: vec![LabelId(labels::system::INBOX.into())],
                remove: vec![Bin::Trash.label()],
                versions: Vec::new(),
            }),
            Modified::Done
        ));
    }

    #[test]
    fn a_restore_during_one_single_delete_protects_the_next_target() {
        let (mut sim, ids) = purge_fixture(2);
        let mut scan = sim.purge_check().expect("live");
        assert!(
            sim.purge_round_with(&ids, Scope::TrashOrSpam, &mut scan, None, |sim, point| {
                if point == PurgePoint::DuringSingle {
                    restore(sim, &ids[1]);
                }
            },)
        );
        assert_eq!(sim.stats.purge_restores_between_requests, 1);
        assert_eq!(sim.stats.purge_deletes, 1);
        assert!(sim.gmail.messages.contains_key(&ids[1]));
        assert!(sim.violations.is_empty());
    }

    #[test]
    fn a_restore_after_the_last_observation_can_escape_the_check() {
        let (mut sim, ids) = purge_fixture(1);
        let mut scan = sim.purge_check().expect("live");
        assert!(
            sim.purge_round_with(&ids, Scope::TrashOrSpam, &mut scan, None, |sim, point| {
                if point == PurgePoint::AfterCheck {
                    restore(sim, &ids[0]);
                }
            },)
        );
        assert_eq!(sim.stats.purge_deletes, 1);
        assert!(matches!(
            sim.violations.as_slice(),
            [ObservedViolation { violation: Violation::PurgedOutsideTrashOrSpam { message }, .. }]
            if message == &ids[0]
        ));
    }

    #[test]
    fn empty_in_the_model_exercises_batches_and_the_final_small_page() {
        let (mut sim, _) = purge_fixture(9);
        sim.host_empty(false);
        assert_eq!(sim.stats.purge_batches, 1);
        assert_eq!(sim.stats.purge_deletes, 9);
        assert_eq!(sim.stats.purged, 9);
        assert!(sim.violations.is_empty());
    }

    #[test]
    fn purge_faults_keep_evidence_and_application_distinct() {
        for fault in [
            PurgeFault::Token,
            PurgeFault::Release,
            PurgeFault::Partial,
            PurgeFault::Late,
        ] {
            let (mut sim, ids) = purge_fixture(if fault == PurgeFault::Release { 2 } else { 5 });
            let mut scan = sim.purge_check().expect("live");
            let completed =
                sim.purge_round_with(&ids, Scope::TrashOrSpam, &mut scan, Some(fault), |_, _| {});
            let counters = (
                sim.stats.purge_token_failures,
                sim.stats.purge_release_failures,
                sim.stats.purge_partial_refusals,
                sim.stats.purge_late_confirmations,
                sim.stats.purge_deletes,
                sim.stats.purged,
                completed,
            );
            let expected = match fault {
                PurgeFault::Token => (1, 0, 0, 0, 0, 0, false),
                PurgeFault::Release => (0, 1, 0, 0, 1, 1, false),
                PurgeFault::Partial => (0, 0, 1, 0, 2, 2, true),
                PurgeFault::Late => (0, 0, 0, 1, 5, 0, true),
                _ => unreachable!("case specifies a fault"),
            };
            assert_eq!(counters, expected);
            assert!(sim.violations.is_empty());
            assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        }
    }

    #[test]
    fn an_opened_message_is_imported_within_a_bounded_number_of_imports() {
        const MESSAGES: usize = 200;
        let mut sim = Sim::new(Rng(11), Faults::none(), Some(Vec::new()));
        while sim.gmail.messages.len() < MESSAGES {
            sim.gmail.apply(&UserOp::Receive { thread: None });
        }
        let start = sim.engine.start(sim.now);
        sim.pending.extend(start);
        let advance = |sim: &mut Sim| {
            sim.step += 1;
            assert!(sim.step < 100_000, "the simulation stalled");
            sim.advance();
        };
        while sim.mirror.messages.len() < MESSAGES {
            advance(&mut sim);
        }
        let imported = |sim: &Sim| {
            sim.mirror
                .messages
                .values()
                .filter(|r| matches!(r.content, Content::Imported(_)))
                .count()
        };
        // The simulator's clock stands still while listing, so queued
        // imports tie on due time and run in id order: open the one the
        // backlog would import last.
        let backlog: Vec<(Timestamp, &MessageId)> = sim
            .mirror
            .jobs
            .values()
            .filter_map(|job| match (&job.kind, &job.state, job.priority) {
                (JobKind::Import(id), JobState::Ready { due_at }, Priority::Backfill) => {
                    Some((*due_at, id))
                }
                _ => None,
            })
            .collect();
        assert!(backlog.len() > 50, "{} queued at Backfill", backlog.len());
        let opened = backlog
            .iter()
            .max()
            .map(|(_, id)| (*id).clone())
            .expect("a backlog");
        let report = sim
            .mirror
            .prioritise(std::slice::from_ref(&opened), sim.now);
        assert_eq!(report.queued, vec![opened.clone()]);
        let before = imported(&sim);
        while sim.mirror.messages[&opened].content == Content::Pending {
            advance(&mut sim);
        }
        let others = imported(&sim) - before - 1;
        assert!(
            others <= JOB_CONCURRENCY as usize,
            "{others} other imports completed first"
        );
    }

    #[test]
    fn a_feed_reader_with_random_limits_sees_the_whole_log() {
        let results: Vec<RunResult> = (0..100).map(|seed| run(seed, 400)).collect();
        let diverged: Vec<_> = results
            .iter()
            .flat_map(|result| &result.violations)
            .filter(|v| matches!(v.violation, Violation::FeedPagesDiverged { .. }))
            .collect();
        assert!(diverged.is_empty(), "{diverged:#?}");
        let split = results
            .iter()
            .filter(|r| r.stats.feed_pages_split > 0)
            .count();
        assert!(
            split > results.len() / 2,
            "most runs' readers page inside commits ({split} did)"
        );
        // A scripted run with crashes, rebuilds and admissions too.
        let script: Vec<UserOp> = (0..40)
            .map(|n| match n % 4 {
                0 | 1 => UserOp::Receive { thread: None },
                2 => UserOp::HostAction {
                    pick: n,
                    action: Action::Archive,
                    whole_thread: false,
                },
                _ => UserOp::Delete { pick: n },
            })
            .collect();
        let result = replay(3, &script);
        assert!(result.passed(), "{result:#?}");
    }

    /// Violations of the consumer rules: a live reader cut off, or a
    /// compaction that kept what every live reader had passed.
    fn consumer_violations(results: &[RunResult]) -> Vec<&ObservedViolation> {
        results
            .iter()
            .flat_map(|result| &result.violations)
            .filter(|v| {
                matches!(
                    v.violation,
                    Violation::ConsumerCutOff { .. }
                        | Violation::AcknowledgedEntriesKept { .. }
                        | Violation::FeedPagesDiverged { .. }
                )
            })
            .collect()
    }

    #[test]
    fn a_steady_consumer_is_never_cut_off() {
        let results: Vec<RunResult> = (400..500).map(|seed| run(seed, 400)).collect();
        let violations = consumer_violations(&results);
        assert!(violations.is_empty(), "{violations:#?}");
        let compacting = results.iter().filter(|r| r.stats.compacted > 0).count();
        assert!(
            compacting == results.len(),
            "every run compacts around its readers ({compacting} did)"
        );
    }

    #[test]
    fn a_stalled_consumer_is_cut_off_and_the_log_shrinks() {
        let results: Vec<RunResult> = (500..600).map(|seed| run(seed, 400)).collect();
        let violations = consumer_violations(&results);
        assert!(violations.is_empty(), "{violations:#?}");
        // The stalled reader stops by step 200 and falls behind; the
        // housekeeping after a quiet spell past the idle limit cuts it off,
        // and its read is then too old (checked as each run finishes).
        let cut_off = results
            .iter()
            .filter(|r| r.stats.consumers_cut_off == 1)
            .count();
        assert!(
            cut_off > results.len() * 9 / 10,
            "most runs cut the stalled reader off ({cut_off} did)"
        );
        assert!(results.iter().all(|r| r.stats.consumers_cut_off <= 1));
        assert!(
            results
                .iter()
                .filter(|r| r.stats.consumers_cut_off == 1)
                .all(|r| r.stats.compacted > 0),
            "what it held was removed"
        );
    }

    #[test]
    fn converged_mirrors_group_messages_as_gmail_does() {
        // A scripted mailbox: replies in one thread, a draft, a deleted
        // member and actions on whole threads.
        let script = [
            UserOp::Receive { thread: Some(0) },
            UserOp::Receive { thread: Some(0) },
            UserOp::SaveDraft,
            UserOp::Receive { thread: Some(1) },
            UserOp::Delete { pick: 2 },
            UserOp::HostAction {
                pick: 0,
                action: Action::SetRead(ReadState::Read),
                whole_thread: true,
            },
            UserOp::HostAction {
                pick: 3,
                action: Action::MarkSpam,
                whole_thread: true,
            },
            UserOp::Receive { thread: Some(0) },
        ];
        for seed in 0..50 {
            let result = replay(seed, &script);
            assert!(result.passed(), "{result:#?}");
        }
        // Random mailboxes: convergence compares every thread id and every
        // thread's view with Gmail's grouping.
        let results: Vec<RunResult> = (0..100).map(|seed| run(seed, 300)).collect();
        let failures: Vec<&RunResult> = results.iter().filter(|r| !r.passed()).collect();
        assert!(failures.is_empty(), "{:#?}", failures.first());
        let messages: u64 = results.iter().map(|r| r.stats.messages).sum();
        let threads: u64 = results.iter().map(|r| r.stats.threads).sum();
        assert!(
            threads > 0 && messages > threads,
            "threads hold several messages"
        );
        assert!(
            results.iter().any(|r| r.stats.deliveries > 0),
            "actions reached Gmail"
        );
    }

    #[test]
    fn facts_refreshes_interleaved_with_sync_keep_the_invariants() {
        let mut refreshed = 0;
        for seed in 0..100 {
            let mut rng = Rng(seed);
            let faults = Faults {
                facts_refresh: Probability::new(0.3).expect("valid"),
                ..Faults::swarm(&mut rng)
            };
            let result = Sim::new(rng, faults, None).run(seed, 400);
            assert!(result.passed(), "seed {seed}: {result:#?}");
            refreshed += result.stats.facts_refreshed;
        }
        assert!(refreshed > 100, "refreshes applied: {refreshed}");
    }

    #[test]
    fn labels_edited_here_and_elsewhere_converge_under_faults() {
        // Other seeds than the general campaign: labels created, renamed and
        // deleted by the host through the driver (some records lost to a
        // crash) and by another client (some deletions without history),
        // beside actions adding labels Gmail no longer has.
        let results: Vec<RunResult> = (600..800)
            .map(|seed| {
                // Some crashes in every run: a crash between Gmail's answer
                // and the record is one of the paths.
                let mut rng = Rng(seed);
                let faults = Faults {
                    crash: Probability::new(0.02).expect("valid"),
                    ..Faults::swarm(&mut rng)
                };
                Sim::new(rng, faults, None).run(seed, 400)
            })
            .collect();
        let failures: Vec<&RunResult> = results.iter().filter(|r| !r.passed()).collect();
        assert!(
            failures.is_empty(),
            "{} failing seeds, first: {:#?}",
            failures.len(),
            failures.first()
        );
        let total = |stat: fn(&Stats) -> u64| results.iter().map(|r| stat(&r.stats)).sum::<u64>();
        assert!(
            total(|s| s.label_writes_recorded) > 0,
            "host writes recorded"
        );
        assert!(total(|s| s.label_writes_lost) > 0, "host writes lost");
        assert!(
            total(|s| s.quiet_label_deletes) > 0,
            "deletions without history"
        );
        assert!(
            total(|s| s.refused_deliveries) > 0,
            "adds of deleted labels refused"
        );
        assert!(
            total(|s| s.bad_listings) > 0,
            "empty and truncated listings"
        );
        assert!(total(|s| s.fenced_listings) > 0, "stale listings fenced");
        assert!(total(|s| s.forgotten_deletions) > 0, "the memory expired");
        // A script: an action adds a label another client deletes before it
        // is delivered, the host deletes and recreates labels.
        let script = [
            UserOp::Receive { thread: None },
            UserOp::HostAction {
                pick: 0,
                action: Action::ChangeLabels(
                    LabelDelta::new(vec![LabelId("Label_1".into())], Vec::new())
                        .expect("a valid change"),
                ),
                whole_thread: false,
            },
            UserOp::DeleteLabel { pick: 0 },
            UserOp::HostCreateLabel,
            UserOp::HostAction {
                pick: 1,
                action: Action::SetStar(StarState::Starred),
                whole_thread: false,
            },
            UserOp::HostDeleteLabel { pick: 0 },
            UserOp::HostCreateLabel,
            UserOp::DeleteLabelQuietly { pick: 0 },
        ];
        for seed in 0..50 {
            let result = replay(seed, &script);
            assert!(result.passed(), "{result:#?}");
        }
    }

    #[test]
    fn drafts_changed_here_and_elsewhere_converge_under_faults() {
        let results: Vec<RunResult> = (0..150).map(|seed| run(seed, 400)).collect();
        let failures: Vec<&RunResult> = results.iter().filter(|r| !r.passed()).collect();
        assert!(
            failures.is_empty(),
            "{} failing seeds, first: {:#?}",
            failures.len(),
            failures.first()
        );
        let writes: u64 = results.iter().map(|r| r.stats.draft_writes).sum();
        let sent: u64 = results.iter().map(|r| r.stats.drafts_sent).sum();
        assert!(
            writes > 100,
            "the host saved, deleted and sent drafts: {writes}"
        );
        assert!(sent > 10, "the host sent drafts: {sent}");
        assert!(
            results
                .iter()
                .any(|r| r.faults.draft_record_lost != Probability::NEVER),
            "records were lost to crashes"
        );
        assert!(
            results
                .iter()
                .any(|r| r.faults.draft_late != Probability::NEVER),
            "draft calls were not atomic"
        );
    }

    #[test]
    fn two_identical_core_complete_cuts_do_not_strip_a_live_user_label() {
        let mut sim = Sim::new(Rng(1), Faults::none(), None);
        let live = LabelId("Label_1".into());
        let id = sim.gmail.add(
            ThreadId("label-test".into()),
            labels::set(["Label_1", "INBOX"]),
        );
        sim.pending.extend(sim.engine.start(sim.now));
        assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        assert!(sim.mirror.messages[&id].labels.contains(&live));
        sim.faults.repeat_label_cut = true;
        sim.now = sim.now.plus(EngineConfig::default().label_refresh);
        for _ in 0..2 {
            let commands = sim.engine.handle(Event {
                now: sim.now,
                kind: EventKind::TimerFired {
                    timer: TimerKind::Labels,
                },
            });
            let listing = commands
                .into_iter()
                .find(|command| {
                    matches!(&command.kind,
                        CommandKind::Gmail(call) if call.request == GmailRequest::ListLabels
                    )
                })
                .expect("label listing");
            let answer = sim.list_labels(listing.id);
            let EventKind::LabelsListed { labels, .. } = &answer else {
                panic!("well-formed cut");
            };
            assert!(
                LABELS
                    .iter()
                    .all(|id| labels.iter().any(|label| label.id.0 == *id))
            );
            assert!(labels.iter().all(|label| label.id != live));
            let lookup = sim
                .engine
                .handle(Event {
                    now: sim.now,
                    kind: answer,
                })
                .remove(0);
            let CommandKind::Gmail(call) = &lookup.kind else {
                panic!("point lookup");
            };
            assert_eq!(call.request, GmailRequest::GetLabel { id: live.clone() });
            let proof = sim.gmail_result(lookup.id, &call.request);
            let rejected = sim.engine.handle(Event {
                now: sim.now,
                kind: proof,
            });
            assert!(
                rejected
                    .iter()
                    .all(|command| !matches!(command.kind, CommandKind::Commit(_)))
            );
            assert!(sim.mirror.messages[&id].labels.contains(&live));
            sim.now = sim.now.plus(mailtide::schedule::UNKNOWN_LABEL_GAP);
        }
        assert_eq!(sim.stats.label_proof_live, 2);
        assert!(sim.violations.is_empty());
    }

    #[test]
    fn retained_history_replays_the_removal_after_deleted_label_memory_expires() {
        let mut sim = Sim::new(
            Rng(11),
            Faults::none(),
            Some(vec![UserOp::MonthPassesKeepHistory]),
        );
        sim.gmail.apply(&UserOp::CreateLabel);
        let start = sim.engine.start(sim.now);
        sim.pending.extend(start);
        assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        let cursor = sim.mirror.record.cursor.expect("live");
        let message = sim.gmail.messages.keys().next().expect("message").clone();
        let label = sim.gmail.user_label(0).expect("label");
        sim.gmail.modify(&ModifyGroup {
            messages: vec![message.clone()],
            add: vec![label.clone()],
            remove: Vec::new(),
            versions: Vec::new(),
        });
        sim.gmail.delete_label(&label, true);
        sim.record_label(&LabelOp::Remove {
            id: label.clone(),
            at: sim.now,
        });
        sim.user_op();
        sim.pending.extend(sim.engine.handle(Event {
            now: sim.now,
            kind: EventKind::TimerFired {
                timer: TimerKind::Labels,
            },
        }));
        for _ in 0..100 {
            if !sim.mirror.record.deleted_labels.contains_key(&label) {
                break;
            }
            sim.advance();
        }
        assert!(!sim.mirror.record.deleted_labels.contains_key(&label));
        assert_eq!(sim.mirror.record.cursor, Some(cursor));
        assert!(sim.gmail.history_page(cursor, None).is_some());
        sim.pending.extend(sim.engine.handle(Event {
            now: sim.now,
            kind: EventKind::TimerFired {
                timer: TimerKind::Poll,
            },
        }));
        assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        assert_eq!(sim.mirror.record.cursor, Some(sim.gmail.current()));
        assert!(!sim.mirror.messages[&message].labels.contains(&label));
    }

    #[test]
    fn many_seeds_hold_the_invariants_and_converge() {
        let failures: Vec<RunResult> = (0..200)
            .map(|seed| run(seed, 400))
            .filter(|result| !result.passed())
            .collect();
        assert!(
            failures.is_empty(),
            "{} failing seeds, first: {:#?}",
            failures.len(),
            failures.first()
        );
    }

    /// A sim with one draft the host saved and began sending, its answers
    /// always lost (the host crashes after every call).
    fn sending_draft() -> (Sim, DraftRecord, Timestamp) {
        let faults = Faults {
            draft_record_lost: Probability::new(1.0).expect("valid"),
            ..Faults::none()
        };
        let mut sim = Sim::new(Rng(1), Faults::none(), Some(Vec::new()));
        sim.host_draft(&UserOp::HostSaveDraft { pick: None });
        sim.faults = faults;
        let row = sim.mirror.drafts.values().next().cloned().expect("a row");
        let begin = DraftWrite::BeginSend {
            draft: row.id.clone(),
            retry_at: sim.now.plus(SEND_WINDOW),
        };
        let DraftRecorded::Started { draft, .. } = sim.record_draft(&begin, false) else {
            panic!("started");
        };
        let started = draft.state.attempt().expect("an attempt").started;
        (sim, row, started)
    }

    #[test]
    fn a_send_applied_late_within_its_window_is_not_sent_again() {
        let (mut sim, row, started) = sending_draft();
        // Gmail applies it as late as the window allows; its answer is lost.
        sim.sends.push(InFlightSend {
            draft: row.id.clone(),
            started,
            retry: false,
            act_at: sim.now.plus(SEND_WINDOW).minus(Duration::from_millis(1)),
            reaches_gmail: true,
        });
        sim.now = sim.now.plus(SEND_WINDOW);
        sim.host_tick();
        // The retry reads the draft first: gone, so nothing is sent.
        sim.host_send(&row);
        assert!(sim.violations.is_empty(), "{:?}", sim.violations);
        assert_eq!(sim.gmail.sent_from.len(), 1, "sent once");
    }

    /// The invariant itself: were a send applied after the window (a fence
    /// too short), a retry would send the draft again, and it is caught.
    #[test]
    fn a_send_issued_while_an_earlier_one_may_apply_is_caught() {
        let (mut sim, row, started) = sending_draft();
        sim.sends.push(InFlightSend {
            draft: row.id.clone(),
            started,
            retry: false,
            act_at: sim.now.plus(SEND_WINDOW * 2),
            reaches_gmail: true,
        });
        sim.now = sim.now.plus(SEND_WINDOW);
        sim.host_tick();
        sim.host_send(&row);
        assert!(
            sim.violations.iter().any(|v| v.violation
                == Violation::DraftSentTwice {
                    draft: row.id.clone()
                }),
            "{:?}",
            sim.violations
        );
    }

    #[test]
    fn a_draft_entry_untrue_of_gmail_is_caught() {
        let mut sim = Sim::new(Rng(1), Faults::none(), Some(Vec::new()));
        sim.host_draft(&UserOp::HostSaveDraft { pick: None });
        let row = sim.mirror.drafts.values().next().cloned().expect("a row");
        assert!(sim.violations.is_empty(), "{:?}", sim.violations);
        // A removal recorded for a draft Gmail still has.
        let untrue = DraftWrite::Removed {
            draft: row.id,
            reason: RemovedReason::Deleted,
        };
        sim.record_draft(&untrue, false);
        assert!(
            sim.violations
                .iter()
                .any(|v| matches!(v.violation, Violation::DraftFeedUntrue { .. })),
            "{:?}",
            sim.violations
        );
    }

    #[test]
    fn difference_rejects_blocked_jobs_and_blocked_intents_for_live_labels() {
        let mut sim = Sim::new(Rng(1), Faults::none(), Some(Vec::new()));
        let start = sim.engine.start(sim.now);
        sim.pending.extend(start);
        assert!(matches!(sim.heal(), Convergence::Reached { .. }));
        assert!(sim.difference().is_none());

        let msg = sim.gmail.messages.keys().next().cloned().expect("message");
        let permanent = BlockingFailure {
            class: Blocking::Permanent,
            detail: "synthetic".into(),
        };

        // 1. A Blocked job must fail convergence.
        sim.mirror.jobs.insert(
            JobKind::Verify(msg.clone()),
            mailtide::jobs::Job {
                kind: JobKind::Verify(msg.clone()),
                priority: Priority::Live,
                failed_attempts: 1,
                state: JobState::Blocked(permanent.clone()),
            },
        );
        assert!(
            sim.difference().is_some(),
            "Blocked job must fail I9 convergence"
        );
        sim.mirror.jobs.clear();
        assert!(sim.difference().is_none());

        // 2. A Blocked intent for a LIVE Gmail label must fail convergence.
        let live_label = LabelId("Label_1".into());
        assert!(sim.gmail.defines(&live_label));
        sim.mirror.intents.insert(
            (msg.clone(), live_label.clone()),
            mailtide::outbox::Intent {
                message: msg.clone(),
                label: live_label,
                change: mailtide::outbox::LabelChange::Add,
                version: mailtide::outbox::IntentVersion(1),
                base_checkpoint: sim.mirror.messages[&msg].checkpoint,
                state: IntentState::Blocked(permanent.clone()),
            },
        );
        assert!(
            sim.difference().is_some(),
            "Blocked intent for live Gmail label must fail I9 convergence"
        );

        // 3. A Blocked Remove intent for an absent label still fails convergence
        // (Gmail never 400s removals), whereas a Blocked Add intent for an absent
        // label is legitimately blocked and does not fail convergence.
        sim.mirror.intents.clear();
        let gone_label = LabelId("Label_999".into());
        assert!(!sim.gmail.defines(&gone_label));
        sim.mirror.intents.insert(
            (msg.clone(), gone_label.clone()),
            mailtide::outbox::Intent {
                message: msg.clone(),
                label: gone_label.clone(),
                change: mailtide::outbox::LabelChange::Remove,
                version: mailtide::outbox::IntentVersion(1),
                base_checkpoint: None,
                state: IntentState::Blocked(permanent.clone()),
            },
        );
        assert!(
            sim.difference().is_some(),
            "Blocked Remove intent for absent label must fail I9 convergence"
        );
        sim.mirror.intents.insert(
            (msg.clone(), gone_label.clone()),
            mailtide::outbox::Intent {
                message: msg,
                label: gone_label,
                change: mailtide::outbox::LabelChange::Add,
                version: mailtide::outbox::IntentVersion(1),
                base_checkpoint: None,
                state: IntentState::Blocked(permanent),
            },
        );
        assert!(sim.difference().is_none());
    }

    #[test]
    fn raw_submissions_and_swarm_faults_converge_with_nonzero_coverage() {
        let results: Vec<RunResult> = (800..950).map(|seed| run(seed, 600)).collect();
        let failures: Vec<&RunResult> = results.iter().filter(|r| !r.passed()).collect();
        assert!(
            failures.is_empty(),
            "{} failing seeds, first: {:#?}",
            failures.len(),
            failures.first()
        );
        let total = |f: fn(&Stats) -> u64| results.iter().map(|r| f(&r.stats)).sum::<u64>();
        assert!(total(|s| s.raw_submissions_admitted) > 0, "raw admitted");
        assert!(total(|s| s.raw_sends) > 0, "raw sends");
        assert!(total(|s| s.raw_not_sent) > 0, "raw NotSent");
        assert!(total(|s| s.raw_lost_answers) > 0, "raw lost answers");
        assert!(total(|s| s.raw_refusals) > 0, "raw refusals");
        assert!(total(|s| s.raw_token_conflicts) > 0, "raw token conflicts");
        assert!(total(|s| s.raw_submissions_canceled) > 0, "raw canceled");
        assert!(total(|s| s.raw_pruned) > 0, "raw pruned");
        assert!(total(|s| s.raw_prune_deferrals) > 0, "raw prune deferrals");
        assert!(total(|s| s.request_deferrals) > 0, "RequestDeferred");
        assert!(total(|s| s.project_rate_limits) > 0, "ProjectRateLimited");
        assert!(total(|s| s.bandwidth_limits) > 0, "AccountBandwidth");
        assert!(total(|s| s.empty_history_pages) > 0, "empty history pages");
        assert!(
            total(|s| s.shared_history_id_records) > 0,
            "shared HistoryId records"
        );
        assert!(total(|s| s.audit_faults) > 0, "audit faults");
        assert!(
            total(|s| s.audit_malformed_pages) > 0,
            "audit malformed pages"
        );
        assert!(
            total(|s| s.audit_reconcile_races) > 0,
            "audit reconcile races"
        );
    }
}

#[cfg(test)]
mod submission_tests {
    use mailtide::ids::{AccountId, BlobRef, ENGINE_VERSION, Timestamp};
    use mailtide::jobs::AttemptId;
    use mailtide::mirror::AccountMirror;
    use mailtide::submission::{
        Disposition, Submission, SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite,
        SubmissionWritten,
    };
    use std::time::Duration;

    #[test]
    fn sends_under_faults_are_never_duplicated_and_always_settle() {
        for seed in 0..24 {
            let mut mirror = AccountMirror::new(AccountId("sender@example.org".into()), 1);
            let now = Timestamp(100);
            let key = SubmissionKey("key".into());
            let write = |mirror: &mut AccountMirror, op: &SubmissionWrite| {
                mirror.write_submission(1, op, now)
            };
            let row = SubmissionRow {
                view: Submission {
                    key: key.clone(),
                    tracking_id: format!("tracking-token-{seed:04}"),
                    state: SubmissionState::Pending,
                    send_at: now,
                    confirmation_deadline: None,
                    message_id: None,
                    thread_id: None,
                    refusal: None,
                    retry_at: None,
                },
                fingerprint: "same".into(),
                content_digest: "bytes".into(),
                target_thread: None,
                blob: Some(BlobRef("candidate".into())),
                due_at: Some(now),
                dispatch: None,
                terminal_at: None,
            };
            write(&mut mirror, &SubmissionWrite::Admit(Box::new(row)));
            let first = AttemptId(1);
            mirror
                .claim_jobs(mirror.record.epoch, 1, now, first)
                .unwrap();
            if seed % 4 == 0 {
                write(&mut mirror, &SubmissionWrite::Cancel(key.clone()));
            }
            write(&mut mirror, &SubmissionWrite::Take(first));
            let dispatch = write(&mut mirror, &SubmissionWrite::Begin(first, key.clone()));
            let expected = match seed % 4 {
                0 => {
                    assert_eq!(dispatch, SubmissionWritten::Stale);
                    SubmissionState::Canceled
                }
                1 => {
                    assert!(matches!(dispatch, SubmissionWritten::Row(_)));
                    write(
                        &mut mirror,
                        &SubmissionWrite::Complete(
                            first,
                            key.clone(),
                            Disposition::Refused {
                                reason: "refused".into(),
                                retry_at: None,
                            },
                        ),
                    );
                    SubmissionState::Refused
                }
                2 => {
                    assert!(matches!(dispatch, SubmissionWritten::Row(_)));
                    write(
                        &mut mirror,
                        &SubmissionWrite::Complete(first, key.clone(), Disposition::Unanswered),
                    );
                    SubmissionState::Unknown
                }
                _ => {
                    assert!(matches!(dispatch, SubmissionWritten::Row(_)));
                    SubmissionState::Unknown
                }
            };
            mirror.claim(ENGINE_VERSION).unwrap();
            let successor = AttemptId(2);
            mirror
                .claim_jobs(mirror.record.epoch, 1, now, successor)
                .unwrap();
            write(&mut mirror, &SubmissionWrite::Take(successor));
            assert_eq!(
                write(&mut mirror, &SubmissionWrite::Begin(successor, key.clone())),
                SubmissionWritten::Stale
            );
            mirror.write_submission(
                1,
                &SubmissionWrite::Expire,
                now.plus(Duration::from_mins(10)),
            );
            assert_eq!(mirror.submissions[&key].view.state, expected);
        }
    }
}
