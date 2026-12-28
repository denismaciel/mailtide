//! In-memory store for tests, the simulator and single-process hosts. Applies
//! commits with the core's shared rules ([`mailtide::mirror`]).

use std::collections::BTreeMap;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};

use mailtide::commit::{Commit, CommitOutcome, DeletionEvidence, LabelOp};
use mailtide::drafts::{DraftRecorded, DraftView, DraftWrite};
use mailtide::gmail::Label;
use mailtide::ids::{
    AccountId, DraftId, EngineVersion, Epoch, LabelId, MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{AttemptId, ClaimOutcome, Prioritised};
use mailtide::mirror::{AccountMirror, FactsUpdate, Located, MessageView};
use mailtide::outbox::ActionRequest;
use mailtide::revision::{
    AckOutcome, ChangeFeed, ConsumerList, ConsumerName, FeedCursor, FeedPosition, Retention,
    StateSeq,
};
use mailtide::state::StoreSnapshot;
use mailtide::status::{AccountHead, AccountStatus, ForgetOutcome, ResumeOutcome, TrackOutcome};
use mailtide::submission::{
    SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite, SubmissionWritten,
};
use mailtide::thread::ThreadView;

use crate::{Store, StoreError};

/// A store held in memory.
#[derive(Debug, Default)]
pub struct MemoryStore {
    accounts: Mutex<BTreeMap<AccountId, AccountMirror>>,
    generation: AtomicU64,
}

impl MemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A store already tracking `accounts` (generation 1), for tests and
    /// tools that build a store synchronously.
    #[must_use]
    pub fn tracking(accounts: &[AccountId]) -> Self {
        let store = Self::default();
        if let Ok(mut map) = store.lock() {
            for account in accounts {
                map.insert(account.clone(), AccountMirror::new(account.clone(), 1));
            }
        }
        store
    }

    /// A copy of one account's mirror, for inspection.
    #[must_use]
    pub fn mirror(&self, account: &AccountId) -> Option<AccountMirror> {
        self.lock()
            .ok()
            .and_then(|accounts| accounts.get(account).cloned())
    }

    fn lock(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, BTreeMap<AccountId, AccountMirror>>, StoreError> {
        self.accounts
            .lock()
            .map_err(|_| StoreError::Unavailable("memory store lock poisoned".into()))
    }

    /// Run `f` on a tracked account's mirror.
    fn with_account<T>(
        &self,
        account: &AccountId,
        f: impl FnOnce(&mut AccountMirror) -> T,
    ) -> Result<T, StoreError> {
        let mut accounts = self.lock()?;
        let mirror = accounts.get_mut(account).ok_or(StoreError::NotTracked)?;
        Ok(f(mirror))
    }

    /// Run `f` on a tracked account's mirror, or answer `untracked` (what the
    /// SQL store answers for a missing row).
    fn on_account<T>(
        &self,
        account: &AccountId,
        untracked: T,
        f: impl FnOnce(&mut AccountMirror) -> T,
    ) -> Result<T, StoreError> {
        let mut accounts = self.lock()?;
        Ok(accounts.get_mut(account).map_or(untracked, f))
    }
}

impl Store for MemoryStore {
    async fn track(
        &self,
        account: &AccountId,
        generation: u64,
    ) -> Result<TrackOutcome, StoreError> {
        let mut accounts = self.lock()?;
        if accounts.contains_key(account) {
            return Ok(TrackOutcome::AlreadyTracked);
        }
        self.generation.fetch_max(generation, Ordering::Relaxed);
        accounts.insert(
            account.clone(),
            AccountMirror::new(account.clone(), generation),
        );
        Ok(TrackOutcome::Tracked { generation })
    }

    async fn track_new(&self, account: &AccountId) -> Result<TrackOutcome, StoreError> {
        let mut accounts = self.lock()?;
        if accounts.contains_key(account) {
            return Ok(TrackOutcome::AlreadyTracked);
        }
        let generation = self
            .generation
            .load(Ordering::Relaxed)
            .max(1 << 62)
            .checked_add(1)
            .ok_or_else(|| StoreError::Unavailable("account generations exhausted".into()))?;
        self.generation.store(generation, Ordering::Relaxed);
        accounts.insert(
            account.clone(),
            AccountMirror::new(account.clone(), generation),
        );
        Ok(TrackOutcome::Tracked { generation })
    }

    async fn claim(
        &self,
        account: &AccountId,
        version: EngineVersion,
    ) -> Result<StoreSnapshot, StoreError> {
        self.with_account(account, |mirror| mirror.claim(version))?
            .map_err(StoreError::Rejected)
    }

    async fn apply(&self, commit: &Commit) -> Result<CommitOutcome, StoreError> {
        self.on_account(
            &commit.account,
            CommitOutcome::Rejected(mailtide::commit::Rejection::StaleEpoch),
            |mirror| mirror.apply(commit),
        )
    }

    async fn advance_audit(
        &self,
        request: &mailtide::audit::AuditRequest,
    ) -> Result<mailtide::audit::AuditOutcome, StoreError> {
        self.on_account(
            &request.account,
            mailtide::audit::AuditOutcome::Rejected(mailtide::commit::Rejection::StaleEpoch),
            |mirror| mirror.advance_audit(request),
        )
    }

    async fn claim_jobs(
        &self,
        account: &AccountId,
        claim: (Epoch, u64),
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
        floor: mailtide::quota::Priority,
    ) -> Result<ClaimOutcome, StoreError> {
        let untracked = ClaimOutcome::Rejected(mailtide::commit::Rejection::StaleEpoch);
        self.on_account(account, untracked, |mirror| {
            if claim.1 != mirror.record.generation {
                return ClaimOutcome::Rejected(mailtide::commit::Rejection::StaleEpoch);
            }
            match mirror.claim_jobs_from(claim.0, limit, now, attempt, floor) {
                Ok(jobs) => ClaimOutcome::Claimed {
                    jobs,
                    next_due: mirror.next_due(),
                },
                Err(rejection) => ClaimOutcome::Rejected(rejection),
            }
        })
    }

    async fn changes(
        &self,
        account: &AccountId,
        since: FeedCursor,
        limit: u32,
    ) -> Result<ChangeFeed, StoreError> {
        let untracked = ChangeFeed::Page(mailtide::revision::ChangePage {
            generation: 0,
            head: StateSeq(0),
            changes: Vec::new(),
            next: since,
            has_more: false,
        });
        self.on_account(account, untracked, |mirror| mirror.feed(since, limit))
    }

    async fn compact(&self, account: &AccountId, retention: &Retention) -> Result<u64, StoreError> {
        self.on_account(account, 0, |mirror| mirror.compact(retention))
    }

    async fn ack(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
        at: FeedPosition,
        now: Timestamp,
    ) -> Result<AckOutcome, StoreError> {
        self.with_account(account, |mirror| mirror.ack(consumer, at, now))
    }

    async fn consumers(&self, account: &AccountId) -> Result<ConsumerList, StoreError> {
        let untracked = ConsumerList {
            generation: 0,
            floor: StateSeq(0),
            cursors: Vec::new(),
        };
        self.on_account(account, untracked, |mirror| mirror.consumer_list())
    }

    async fn drop_consumer(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
    ) -> Result<bool, StoreError> {
        self.on_account(account, false, |mirror| mirror.drop_consumer(consumer))
    }

    async fn message_ids(
        &self,
        account: &AccountId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        Ok(self
            .lock()?
            .get(account)
            .map_or_default(|mirror| mirror.message_ids(after, limit)))
    }

    async fn account_head(&self, account: &AccountId) -> Result<Option<AccountHead>, StoreError> {
        Ok(self.lock()?.get(account).map(AccountMirror::head))
    }

    async fn status(&self, account: &AccountId) -> Result<Option<AccountStatus>, StoreError> {
        Ok(self.lock()?.get(account).map(AccountMirror::status))
    }

    async fn accounts(&self) -> Result<Vec<AccountId>, StoreError> {
        Ok(self.lock()?.keys().cloned().collect())
    }

    async fn resume(
        &self,
        account: &AccountId,
        now: Timestamp,
    ) -> Result<ResumeOutcome, StoreError> {
        Ok(self
            .lock()?
            .get_mut(account)
            .map_or(ResumeOutcome::Unknown, |mirror| mirror.resume(now)))
    }

    async fn forget(&self, account: &AccountId) -> Result<ForgetOutcome, StoreError> {
        Ok(self
            .lock()?
            .remove(account)
            .map_or(ForgetOutcome::Unknown, |mirror| ForgetOutcome::Forgotten {
                messages: mirror.messages.len() as u64,
            }))
    }

    async fn admit(
        &self,
        account: &AccountId,
        request: &ActionRequest,
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        self.on_account(account, 0, |mirror| mirror.admit_action(request, now))
    }

    async fn prioritise(
        &self,
        account: &AccountId,
        ids: &[MessageId],
        now: Timestamp,
    ) -> Result<Prioritised, StoreError> {
        self.on_account(account, Prioritised::unknown(ids), |mirror| {
            mirror.prioritise(ids, now)
        })
    }

    async fn refresh_facts(
        &self,
        account: &AccountId,
        updates: &[FactsUpdate],
    ) -> Result<u32, StoreError> {
        self.on_account(account, 0, |mirror| mirror.refresh_facts(updates))
    }

    async fn record_deleted(
        &self,
        account: &AccountId,
        deletions: &[(MessageId, DeletionEvidence)],
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        self.with_account(account, |mirror| mirror.record_deleted(deletions, now))
    }

    async fn message_ids_labelled(
        &self,
        account: &AccountId,
        label: &LabelId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            mirror.message_ids_labelled(label, after, limit)
        })
    }

    async fn messages(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<MessageView>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            ids.iter().filter_map(|id| mirror.view(id)).collect()
        })
    }

    async fn threads(
        &self,
        account: &AccountId,
        ids: &[ThreadId],
    ) -> Result<Vec<ThreadView>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            ids.iter().filter_map(|id| mirror.thread(id)).collect()
        })
    }

    async fn locate(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<(MessageId, Located)>, StoreError> {
        let absent = ids.iter().map(|id| (id.clone(), Located::Absent)).collect();
        self.on_account(account, absent, |mirror| mirror.locate(ids))
    }

    async fn labels(&self, account: &AccountId) -> Result<Vec<Label>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| mirror.label_definitions())
    }

    async fn user_labels_oldest_first(
        &self,
        account: &AccountId,
    ) -> Result<Vec<mailtide::ids::LabelId>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            mirror.user_labels_oldest_first()
        })
    }

    async fn record_label(&self, account: &AccountId, op: &LabelOp) -> Result<(), StoreError> {
        self.with_account(account, |mirror| mirror.record_label(op))
    }

    async fn label_generation(&self, account: &AccountId) -> Result<u64, StoreError> {
        self.on_account(account, 0, |mirror| mirror.record.label_generation)
    }

    async fn record_draft(
        &self,
        account: &AccountId,
        write: &DraftWrite,
        now: Timestamp,
    ) -> Result<DraftRecorded, StoreError> {
        self.with_account(account, |mirror| mirror.record_draft(write, now))
    }

    async fn write_submission(
        &self,
        account: &AccountId,
        generation: u64,
        write: &SubmissionWrite,
        now: Timestamp,
    ) -> Result<SubmissionWritten, StoreError> {
        self.on_account(account, SubmissionWritten::Stale, |mirror| {
            mirror.write_submission(generation, write, now)
        })
    }

    async fn submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<SubmissionRow>, StoreError> {
        self.on_account(account, None, |mirror| mirror.submissions.get(key).cloned())
    }

    async fn submissions(
        &self,
        account: &AccountId,
        after: Option<&SubmissionKey>,
        states: &[SubmissionState],
        limit: u32,
    ) -> Result<Vec<SubmissionRow>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            mirror
                .submissions
                .values()
                .filter(|row| {
                    after.is_none_or(|key| &row.view.key > key)
                        && (states.is_empty() || states.contains(&row.view.state))
                })
                .take(limit as usize)
                .cloned()
                .collect()
        })
    }

    async fn drafts(
        &self,
        account: &AccountId,
        after: Option<&DraftId>,
        limit: u32,
    ) -> Result<Vec<DraftView>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            mirror.draft_views(after, limit)
        })
    }

    async fn draft(
        &self,
        account: &AccountId,
        id: &DraftId,
    ) -> Result<Option<DraftView>, StoreError> {
        self.on_account(account, None, |mirror| mirror.draft_view(id))
    }

    async fn drafts_for_threads(
        &self,
        account: &AccountId,
        thread_ids: &[ThreadId],
    ) -> Result<Vec<DraftView>, StoreError> {
        self.on_account(account, Vec::new(), |mirror| {
            mirror.draft_views_for_threads(thread_ids)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passes_the_conformance_suite() {
        let results =
            pollster::block_on(crate::conformance::run(|| async { Ok(MemoryStore::new()) }));
        let failures: Vec<_> = results.iter().filter(|r| r.failure.is_some()).collect();
        assert!(failures.is_empty(), "{failures:#?}");
        assert!(results.len() >= 6);
    }
}
