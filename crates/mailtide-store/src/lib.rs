//! Storage for mailtide mirrors.
//!
//! The [`mailtide`] core emits atomic commits of conditional operations; a
//! store applies each in one transaction with epoch, version and cursor
//! fencing, appends the change log in the same transaction, and hands new
//! engines their snapshot. Ships memory, `SQLite` and Postgres stores, their
//! migrations, and a conformance suite every store must pass.
//!
//! SPEC §4, §10.3. Zero counterpart: the Durable Object `SQLite` stores
//! (`lib/mail-*-store.ts`).

use std::future::Future;

use mailtide::audit::{AuditOutcome, AuditRequest};
use mailtide::commit::{Commit, CommitOutcome, DeletionEvidence, LabelOp};
use mailtide::drafts::{DraftRecorded, DraftView, DraftWrite};
use mailtide::gmail::Label;
use mailtide::ids::{
    AccountId, DraftId, EngineVersion, Epoch, LabelId, MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{AttemptId, ClaimOutcome, Prioritised};
use mailtide::mirror::{FactsUpdate, Located, MessageView};
use mailtide::outbox::ActionRequest;
use mailtide::revision::{
    AckOutcome, ChangeFeed, ConsumerList, ConsumerName, FeedCursor, FeedPosition, Retention,
};
use mailtide::state::StoreSnapshot;
use mailtide::status::{AccountHead, AccountStatus, ForgetOutcome, ResumeOutcome, TrackOutcome};
use mailtide::submission::{
    SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite, SubmissionWritten,
};
use mailtide::thread::ThreadView;

pub mod config;
pub mod conformance;
pub mod memory;
pub mod postgres;
pub mod sql;
pub mod sqlite;

/// A store failure, as distinct from a commit's guard rejecting it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// The store couldn't be reached or failed; nothing was applied.
    Unavailable(String),
    /// The outcome is unknown (e.g. the connection dropped during commit):
    /// the commit may or may not have applied. Rebuild the engine.
    OutcomeUnknown(String),
    /// A guard rejected the operation (e.g. claiming with an older version).
    Rejected(mailtide::commit::Rejection),
    /// Stored data failed validation when read back.
    Corrupt(String),
    /// The store can't be opened with this configuration.
    Misconfigured(String),
    /// The account isn't tracked: mirroring starts only with `track`.
    NotTracked,
    /// The database's schema doesn't match this build: `applied` below
    /// `expected` needs migrations; above it, a newer mailtide migrated the
    /// database and this build must neither read nor write it. Nothing was
    /// read or written.
    SchemaOutOfDate {
        /// The newest migration applied (0: none).
        applied: u32,
        /// The newest this build knows.
        expected: u32,
    },
}

/// The store contract.
pub trait Store: Send + Sync {
    /// Start mirroring `account` (a no-op if it already is), as incarnation
    /// `generation` of its feed. The caller supplies a value never used
    /// for this account before. Use `track_new` to allocate it in the store.
    fn track(
        &self,
        account: &AccountId,
        generation: u64,
    ) -> impl Future<Output = Result<TrackOutcome, StoreError>> + Send;

    /// Track with a fresh store-allocated incarnation and feed generation.
    fn track_new(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<TrackOutcome, StoreError>> + Send;

    /// Claim the account for a new engine: bump its epoch, record `version`,
    /// and return the snapshot to build the engine from. Fails if a newer
    /// engine version already wrote to the account.
    fn claim(
        &self,
        account: &AccountId,
        version: EngineVersion,
    ) -> impl Future<Output = Result<StoreSnapshot, StoreError>> + Send;

    /// Apply a commit atomically. Rejections are outcomes, not errors.
    fn apply(
        &self,
        commit: &Commit,
    ) -> impl Future<Output = Result<CommitOutcome, StoreError>> + Send;

    /// Apply one bounded audit step with its continuation and verification jobs.
    fn advance_audit(
        &self,
        request: &AuditRequest,
    ) -> impl Future<Output = Result<AuditOutcome, StoreError>> + Send;

    /// Claim up to `limit` jobs of at least `floor` priority due at `now`
    /// for `attempt`, highest priority first (see
    /// [`mailtide::jobs::pick_next_from`]).
    fn claim_jobs(
        &self,
        account: &AccountId,
        claim: (Epoch, u64),
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
        floor: mailtide::quota::Priority,
    ) -> impl Future<Output = Result<ClaimOutcome, StoreError>> + Send;

    /// The change feed after `since`: at most `limit` entries (clamped to
    /// `1..=MAX_FEED_PAGE`), in `(state, index)` order, ending at the last
    /// commit boundary within `limit` and inside a commit only when that
    /// commit alone is larger (see [`mailtide::revision::cut_page`]); or
    /// `TooOld` if entries after `since` were compacted away (it is behind
    /// the floor, or inside the floor commit).
    fn changes(
        &self,
        account: &AccountId,
        since: FeedCursor,
        limit: u32,
    ) -> impl Future<Output = Result<ChangeFeed, StoreError>> + Send;

    /// Drop whole commits of the feed as `retention` allows, under the
    /// account row lock: no further than its bound, nor past the slowest
    /// live consumer (see [`mailtide::revision::compaction_target`]);
    /// cursors at the head are seen at `retention.now` first. Later reads
    /// from before the new floor get `TooOld`. Returns how many entries were
    /// removed. Unfenced: no epoch is involved.
    fn compact(
        &self,
        account: &AccountId,
        retention: &Retention,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// Consumer `consumer` has processed the feed up to `at`: set its cursor
    /// there at `now` (see [`mailtide::mirror::AccountMirror::ack`]), under
    /// the account row lock. Unfenced, and never touches the mirror or the
    /// feed. `NotTracked` for an unknown account.
    fn ack(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
        at: FeedPosition,
        now: Timestamp,
    ) -> impl Future<Output = Result<AckOutcome, StoreError>> + Send;

    /// The account's registered consumers, in name order, with its
    /// generation and floor (empty, generation 0, for an unknown account).
    fn consumers(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<ConsumerList, StoreError>> + Send;

    /// Forget consumer `consumer`: it no longer holds the log. Whether it
    /// was registered.
    fn drop_consumer(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Up to `limit` message ids after `after`, in id order.
    fn message_ids(
        &self,
        account: &AccountId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<MessageId>, StoreError>> + Send;

    /// Admit a user action without an engine (no epoch fence), atomically;
    /// the current engine delivers it. Returns how many messages got new
    /// intents (0 for unknown or draft targets, or nothing new).
    fn admit(
        &self,
        account: &AccountId,
        request: &ActionRequest,
        now: Timestamp,
    ) -> impl Future<Output = Result<u32, StoreError>> + Send;

    /// A user opened these messages: raise their queued body imports to the
    /// Foreground class (see [`mailtide::mirror::AccountMirror::prioritise`]),
    /// atomically and without an engine (no epoch fence, like `admit`): the
    /// change only ever raises a class, so it is safe beside any engine.
    /// Creates no row, job or feed entry. An untracked account answers every
    /// id as unknown.
    fn prioritise(
        &self,
        account: &AccountId,
        ids: &[MessageId],
        now: Timestamp,
    ) -> impl Future<Output = Result<Prioritised, StoreError>> + Send;

    /// Record deletions a purge proved from Gmail's evidence (see
    /// [`mailtide::mirror::AccountMirror::record_deleted`]), atomically with
    /// their feed entries and without an engine (no epoch fence, like
    /// `admit`): deletion is final, so applying it ahead of the cursor is
    /// sound. Returns how many messages it deleted (a message already
    /// tombstoned counts nothing and logs nothing). An untracked account
    /// returns `StoreError::NotTracked`.
    fn record_deleted(
        &self,
        account: &AccountId,
        deletions: &[(MessageId, DeletionEvidence)],
        now: Timestamp,
    ) -> impl Future<Output = Result<u32, StoreError>> + Send;

    /// Up to `limit` ids of messages whose observed labels hold exactly
    /// `label`, after `after`, in id order (what emptying a bin pages
    /// through). Empty for an untracked account.
    fn message_ids_labelled(
        &self,
        account: &AccountId,
        label: &LabelId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<MessageId>, StoreError>> + Send;

    /// Lightweight per-account head state, read without claiming the account
    /// and without counting messages, jobs or intents. `None` for an unknown
    /// account.
    fn account_head(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<Option<AccountHead>, StoreError>> + Send;

    /// What the store holds about an account, read without claiming it (so
    /// it never preempts a running sync). `None` for an unknown account.
    fn status(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<Option<AccountStatus>, StoreError>> + Send;

    /// Every account the store holds.
    fn accounts(&self) -> impl Future<Output = Result<Vec<AccountId>, StoreError>> + Send;

    /// Resume a blocked account after an operator fixed the cause (see
    /// [`mailtide::mirror::AccountMirror::resume`]).
    fn resume(
        &self,
        account: &AccountId,
        now: Timestamp,
    ) -> impl Future<Output = Result<ResumeOutcome, StoreError>> + Send;

    /// Delete everything the store holds for an account (shadow resets,
    /// offboarding). An engine still running for it is fenced out: its
    /// commits are rejected. Blob content is the caller's to delete.
    fn forget(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<ForgetOutcome, StoreError>> + Send;

    /// Bring stored message facts up to date, atomically and without an
    /// engine: not fenced by the epoch (it neither supersedes a running sync
    /// nor is rejected by one), but conditional per row
    /// ([`mailtide::mirror::refresh_applies`]). Applied updates log
    /// `FactsRefreshed` under one new state. Returns how many applied (0 for
    /// an unknown account).
    fn refresh_facts(
        &self,
        account: &AccountId,
        updates: &[FactsUpdate],
    ) -> impl Future<Output = Result<u32, StoreError>> + Send;

    /// How hosts see these messages; unknown ids are left out.
    fn messages(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> impl Future<Output = Result<Vec<MessageView>, StoreError>> + Send;

    /// How hosts see these threads, in the order asked: every member with its
    /// view, folded by [`mailtide::thread::view`]. A thread the mirror has no
    /// message in is left out, as is every id of an untracked account; no ids
    /// read nothing. Each answer comes from one consistent read of its rows.
    fn threads(
        &self,
        account: &AccountId,
        ids: &[ThreadId],
    ) -> impl Future<Output = Result<Vec<ThreadView>, StoreError>> + Send;

    /// What the mirror holds for each of `ids` (at most 500), in the order
    /// given: a row with or without its content, a tombstone, or nothing
    /// (see [`mailtide::mirror::AccountMirror::locate`]). A read that claims
    /// nothing, by primary key; an untracked account holds nothing.
    fn locate(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> impl Future<Output = Result<Vec<(MessageId, Located)>, StoreError>> + Send;

    /// The account's label definitions as the mirror last synced them, in id
    /// order: empty before the first label sync, and for an unknown account.
    /// A `LabelDefinitionsChanged` feed entry means they changed: read again.
    fn labels(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<Vec<Label>, StoreError>> + Send;

    /// Stored user label ids in first-definition order, breaking ties by id.
    fn user_labels_oldest_first(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<Vec<LabelId>, StoreError>> + Send;

    /// Record Gmail's answer to a local label write (`Upsert` after a create
    /// or a patch, `Remove` after a delete or its 404; see
    /// [`mailtide::mirror::AccountMirror::record_label`]): the definition,
    /// a removed label's strip from every row and intent, and their feed
    /// entries, in one transaction that also bumps the label generation.
    /// Not fenced by an epoch, like `admit`: a label write must survive a
    /// sync superseding another. `NotTracked` for an untracked account.
    fn record_label(
        &self,
        account: &AccountId,
        op: &LabelOp,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// The account's label generation, which every local label write bumps:
    /// read it before sending `labels.list` and report it with the listing,
    /// so a listing older than a local write is not applied. 0 for an
    /// untracked account.
    fn label_generation(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// Record what mailtide's own draft call learned (see
    /// [`mailtide::mirror::AccountMirror::record_draft`]), atomically and
    /// without an engine: not fenced by an epoch, like `admit`, since a
    /// save must survive a sync superseding another. `BeginSend` is a
    /// compare-and-set: of concurrent callers in any process, one wins.
    /// [`StoreError::NotTracked`] for an account not mirrored.
    fn record_draft(
        &self,
        account: &AccountId,
        write: &DraftWrite,
        now: Timestamp,
    ) -> impl Future<Output = Result<DraftRecorded, StoreError>> + Send;

    /// Apply a raw submission transition under the account lock and incarnation.
    fn write_submission(
        &self,
        account: &AccountId,
        generation: u64,
        write: &SubmissionWrite,
        now: Timestamp,
    ) -> impl Future<Output = Result<SubmissionWritten, StoreError>> + Send;

    /// Read one raw submission and its staging reference.
    fn submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> impl Future<Output = Result<Option<SubmissionRow>, StoreError>> + Send;

    /// Page raw submissions, optionally restricted to the requested states.
    fn submissions(
        &self,
        account: &AccountId,
        after: Option<&SubmissionKey>,
        states: &[SubmissionState],
        limit: u32,
    ) -> impl Future<Output = Result<Vec<SubmissionRow>, StoreError>> + Send;

    /// Up to `limit` drafts of the index after `after`, in draft id order
    /// (empty for an unknown account).
    fn drafts(
        &self,
        account: &AccountId,
        after: Option<&DraftId>,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<DraftView>, StoreError>> + Send;

    /// One draft of the index, if the mirror knows it.
    fn draft(
        &self,
        account: &AccountId,
        id: &DraftId,
    ) -> impl Future<Output = Result<Option<DraftView>, StoreError>> + Send;

    /// Drafts of the index belonging to any of `thread_ids`, in draft id order
    /// (empty for an empty list or an unknown account).
    fn drafts_for_threads(
        &self,
        account: &AccountId,
        thread_ids: &[ThreadId],
    ) -> impl Future<Output = Result<Vec<DraftView>, StoreError>> + Send;
}

/// Forward every [`Store`] method of `$ty` to `self.$field`.
macro_rules! delegate_store {
    ($ty:ty, $field:ident) => {
        impl $crate::Store for $ty {
            async fn track(
                &self,
                account: &mailtide::ids::AccountId,
                generation: u64,
            ) -> Result<mailtide::status::TrackOutcome, $crate::StoreError> {
                $crate::Store::track(&self.$field, account, generation).await
            }

            async fn track_new(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<mailtide::status::TrackOutcome, $crate::StoreError> {
                $crate::Store::track_new(&self.$field, account).await
            }

            async fn claim(
                &self,
                account: &mailtide::ids::AccountId,
                version: mailtide::ids::EngineVersion,
            ) -> Result<mailtide::state::StoreSnapshot, $crate::StoreError> {
                $crate::Store::claim(&self.$field, account, version).await
            }

            async fn apply(
                &self,
                commit: &mailtide::commit::Commit,
            ) -> Result<mailtide::commit::CommitOutcome, $crate::StoreError> {
                $crate::Store::apply(&self.$field, commit).await
            }

            async fn advance_audit(
                &self,
                request: &mailtide::audit::AuditRequest,
            ) -> Result<mailtide::audit::AuditOutcome, $crate::StoreError> {
                $crate::Store::advance_audit(&self.$field, request).await
            }

            async fn claim_jobs(
                &self,
                account: &mailtide::ids::AccountId,
                claim: (mailtide::ids::Epoch, u64),
                limit: u32,
                now: mailtide::ids::Timestamp,
                attempt: mailtide::jobs::AttemptId,
                floor: mailtide::quota::Priority,
            ) -> Result<mailtide::jobs::ClaimOutcome, $crate::StoreError> {
                $crate::Store::claim_jobs(&self.$field, account, claim, limit, now, attempt, floor)
                    .await
            }

            async fn changes(
                &self,
                account: &mailtide::ids::AccountId,
                since: mailtide::revision::FeedCursor,
                limit: u32,
            ) -> Result<mailtide::revision::ChangeFeed, $crate::StoreError> {
                $crate::Store::changes(&self.$field, account, since, limit).await
            }

            async fn compact(
                &self,
                account: &mailtide::ids::AccountId,
                retention: &mailtide::revision::Retention,
            ) -> Result<u64, $crate::StoreError> {
                $crate::Store::compact(&self.$field, account, retention).await
            }

            async fn ack(
                &self,
                account: &mailtide::ids::AccountId,
                consumer: &mailtide::revision::ConsumerName,
                at: mailtide::revision::FeedPosition,
                now: mailtide::ids::Timestamp,
            ) -> Result<mailtide::revision::AckOutcome, $crate::StoreError> {
                $crate::Store::ack(&self.$field, account, consumer, at, now).await
            }

            async fn consumers(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<mailtide::revision::ConsumerList, $crate::StoreError> {
                $crate::Store::consumers(&self.$field, account).await
            }

            async fn drop_consumer(
                &self,
                account: &mailtide::ids::AccountId,
                consumer: &mailtide::revision::ConsumerName,
            ) -> Result<bool, $crate::StoreError> {
                $crate::Store::drop_consumer(&self.$field, account, consumer).await
            }

            async fn message_ids(
                &self,
                account: &mailtide::ids::AccountId,
                after: Option<&mailtide::ids::MessageId>,
                limit: u32,
            ) -> Result<Vec<mailtide::ids::MessageId>, $crate::StoreError> {
                $crate::Store::message_ids(&self.$field, account, after, limit).await
            }

            async fn admit(
                &self,
                account: &mailtide::ids::AccountId,
                request: &mailtide::outbox::ActionRequest,
                now: mailtide::ids::Timestamp,
            ) -> Result<u32, $crate::StoreError> {
                $crate::Store::admit(&self.$field, account, request, now).await
            }

            async fn prioritise(
                &self,
                account: &mailtide::ids::AccountId,
                ids: &[mailtide::ids::MessageId],
                now: mailtide::ids::Timestamp,
            ) -> Result<mailtide::jobs::Prioritised, $crate::StoreError> {
                $crate::Store::prioritise(&self.$field, account, ids, now).await
            }

            async fn record_deleted(
                &self,
                account: &mailtide::ids::AccountId,
                deletions: &[(mailtide::ids::MessageId, mailtide::commit::DeletionEvidence)],
                now: mailtide::ids::Timestamp,
            ) -> Result<u32, $crate::StoreError> {
                $crate::Store::record_deleted(&self.$field, account, deletions, now).await
            }

            async fn message_ids_labelled(
                &self,
                account: &mailtide::ids::AccountId,
                label: &mailtide::ids::LabelId,
                after: Option<&mailtide::ids::MessageId>,
                limit: u32,
            ) -> Result<Vec<mailtide::ids::MessageId>, $crate::StoreError> {
                $crate::Store::message_ids_labelled(&self.$field, account, label, after, limit)
                    .await
            }

            async fn account_head(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<Option<mailtide::status::AccountHead>, $crate::StoreError> {
                $crate::Store::account_head(&self.$field, account).await
            }

            async fn status(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<Option<mailtide::status::AccountStatus>, $crate::StoreError> {
                $crate::Store::status(&self.$field, account).await
            }

            async fn accounts(&self) -> Result<Vec<mailtide::ids::AccountId>, $crate::StoreError> {
                $crate::Store::accounts(&self.$field).await
            }

            async fn resume(
                &self,
                account: &mailtide::ids::AccountId,
                now: mailtide::ids::Timestamp,
            ) -> Result<mailtide::status::ResumeOutcome, $crate::StoreError> {
                $crate::Store::resume(&self.$field, account, now).await
            }

            async fn forget(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<mailtide::status::ForgetOutcome, $crate::StoreError> {
                $crate::Store::forget(&self.$field, account).await
            }

            async fn refresh_facts(
                &self,
                account: &mailtide::ids::AccountId,
                updates: &[mailtide::mirror::FactsUpdate],
            ) -> Result<u32, $crate::StoreError> {
                $crate::Store::refresh_facts(&self.$field, account, updates).await
            }

            async fn messages(
                &self,
                account: &mailtide::ids::AccountId,
                ids: &[mailtide::ids::MessageId],
            ) -> Result<Vec<mailtide::mirror::MessageView>, $crate::StoreError> {
                $crate::Store::messages(&self.$field, account, ids).await
            }

            async fn threads(
                &self,
                account: &mailtide::ids::AccountId,
                ids: &[mailtide::ids::ThreadId],
            ) -> Result<Vec<mailtide::thread::ThreadView>, $crate::StoreError> {
                $crate::Store::threads(&self.$field, account, ids).await
            }

            async fn locate(
                &self,
                account: &mailtide::ids::AccountId,
                ids: &[mailtide::ids::MessageId],
            ) -> Result<
                Vec<(mailtide::ids::MessageId, mailtide::mirror::Located)>,
                $crate::StoreError,
            > {
                $crate::Store::locate(&self.$field, account, ids).await
            }

            async fn labels(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<Vec<mailtide::gmail::Label>, $crate::StoreError> {
                $crate::Store::labels(&self.$field, account).await
            }

            async fn user_labels_oldest_first(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<Vec<mailtide::ids::LabelId>, $crate::StoreError> {
                $crate::Store::user_labels_oldest_first(&self.$field, account).await
            }

            async fn record_label(
                &self,
                account: &mailtide::ids::AccountId,
                op: &mailtide::commit::LabelOp,
            ) -> Result<(), $crate::StoreError> {
                $crate::Store::record_label(&self.$field, account, op).await
            }

            async fn label_generation(
                &self,
                account: &mailtide::ids::AccountId,
            ) -> Result<u64, $crate::StoreError> {
                $crate::Store::label_generation(&self.$field, account).await
            }

            async fn record_draft(
                &self,
                account: &mailtide::ids::AccountId,
                write: &mailtide::drafts::DraftWrite,
                now: mailtide::ids::Timestamp,
            ) -> Result<mailtide::drafts::DraftRecorded, $crate::StoreError> {
                $crate::Store::record_draft(&self.$field, account, write, now).await
            }

            async fn write_submission(
                &self,
                account: &mailtide::ids::AccountId,
                generation: u64,
                write: &mailtide::submission::SubmissionWrite,
                now: mailtide::ids::Timestamp,
            ) -> Result<mailtide::submission::SubmissionWritten, $crate::StoreError> {
                $crate::Store::write_submission(&self.$field, account, generation, write, now).await
            }

            async fn submission(
                &self,
                account: &mailtide::ids::AccountId,
                key: &mailtide::submission::SubmissionKey,
            ) -> Result<Option<mailtide::submission::SubmissionRow>, $crate::StoreError> {
                $crate::Store::submission(&self.$field, account, key).await
            }

            async fn submissions(
                &self,
                account: &mailtide::ids::AccountId,
                after: Option<&mailtide::submission::SubmissionKey>,
                states: &[mailtide::submission::SubmissionState],
                limit: u32,
            ) -> Result<Vec<mailtide::submission::SubmissionRow>, $crate::StoreError> {
                $crate::Store::submissions(&self.$field, account, after, states, limit).await
            }

            async fn drafts(
                &self,
                account: &mailtide::ids::AccountId,
                after: Option<&mailtide::ids::DraftId>,
                limit: u32,
            ) -> Result<Vec<mailtide::drafts::DraftView>, $crate::StoreError> {
                $crate::Store::drafts(&self.$field, account, after, limit).await
            }

            async fn draft(
                &self,
                account: &mailtide::ids::AccountId,
                id: &mailtide::ids::DraftId,
            ) -> Result<Option<mailtide::drafts::DraftView>, $crate::StoreError> {
                $crate::Store::draft(&self.$field, account, id).await
            }

            async fn drafts_for_threads(
                &self,
                account: &mailtide::ids::AccountId,
                thread_ids: &[mailtide::ids::ThreadId],
            ) -> Result<Vec<mailtide::drafts::DraftView>, $crate::StoreError> {
                $crate::Store::drafts_for_threads(&self.$field, account, thread_ids).await
            }
        }
    };
}

pub(crate) use delegate_store;
