//! Unit tests for the runner loop, direct calls, and concurrent DB safety.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use mailtide::EngineConfig;
use mailtide::audit::{AuditOutcome, AuditRequest};
use mailtide::command::GmailRequest;
use mailtide::commit::{
    Commit, CommitOutcome, CursorMove, DeletionEvidence, JobPlan, LabelOp, MessageOp,
};
use mailtide::drafts::{DraftRecorded, DraftView, DraftWrite};
use mailtide::event::EventKind;
use mailtide::gmail::{Label, MessageObservation};
use mailtide::ids::{
    AccountId, CommitId, DraftId, ENGINE_VERSION, EngineVersion, Epoch, HistoryId, LabelId,
    MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{AttemptId, ClaimOutcome, Prioritised};
use mailtide::mirror::{FactsUpdate, Located, MessageView};
use mailtide::outbox::{ActionRequest, ModifyGroup};
use mailtide::quota::{Admission, Budget, Lease, Priority, QuotaUnits};
use mailtide::revision::{
    AckOutcome, ChangeFeed, ConsumerList, ConsumerName, FeedCursor, FeedPosition, Retention,
};
use mailtide::state::StoreSnapshot;
use mailtide::status::{AccountHead, AccountStatus, ForgetOutcome, ResumeOutcome, TrackOutcome};
use mailtide::submission::{
    SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite, SubmissionWritten,
};
use mailtide::thread::ThreadView;
use mailtide_gmail::http::{HttpRequest, HttpResponse};
use mailtide_store::memory::MemoryStore;
use mailtide_store::sqlite::SqliteStore;
use mailtide_store::{Store, StoreError};

use crate::auth::{AccessToken, StaticTokens};
use crate::blobs::{BlobError, BlobStore, ObjectBlobs, blob_key};
use crate::quota_gate::{GateError, LocalGate, QuotaGate};
use crate::transport::{GmailTransport, TransportError};

use super::direct::DIRECT_CALL;
use super::{
    Access, CallError, DirectCallResponse, LogAccounts, Notified, RunError, Runner, RunnerConfig,
    StopReason, WatchMode, WriteSettings,
};

fn account() -> AccountId {
    AccountId("alice@example.com".into())
}

fn static_tokens() -> StaticTokens {
    StaticTokens(BTreeMap::from([(
        account(),
        AccessToken {
            secret: "tok".into(),
            expires_at: Timestamp(i64::MAX),
        },
    )]))
}

mod direct_call_tests {
    use mailtide::retry::{Cooldown, Retryable, RetryableFailure};

    use super::*;

    struct Answer(std::sync::Mutex<Option<Result<HttpResponse, TransportError>>>);

    impl GmailTransport for Answer {
        async fn send(
            &self,
            _request: HttpRequest,
            _token: &AccessToken,
        ) -> Result<HttpResponse, TransportError> {
            self.0.lock().expect("lock").take().expect("one call")
        }
    }

    struct FailingCleanup {
        inner: LocalGate,
        release: bool,
    }

    impl QuotaGate for FailingCleanup {
        async fn admit(
            &self,
            account: &AccountId,
            cost: QuotaUnits,
            priority: Priority,
            now: Timestamp,
        ) -> Result<Admission, GateError> {
            self.inner.admit(account, cost, priority, now).await
        }

        async fn release(&self, lease: Lease, bytes: u64, now: Timestamp) -> Result<(), GateError> {
            if self.release {
                return Err(GateError("release failed".into()));
            }
            self.inner.release(lease, bytes, now).await
        }

        async fn cool_down(&self, _cooldown: Cooldown) -> Result<(), GateError> {
            Err(GateError("cooldown failed".into()))
        }
    }

    fn direct_runner(
        answer: Result<HttpResponse, TransportError>,
        fail_release: bool,
    ) -> Runner<MemoryStore, ObjectBlobs, Answer, FailingCleanup, StaticTokens> {
        let tokens = StaticTokens(BTreeMap::from([(
            account(),
            AccessToken {
                secret: "test-token".into(),
                expires_at: Timestamp(i64::MAX),
            },
        )]));
        Runner::new(
            MemoryStore::tracking(&[account()]),
            ObjectBlobs::memory(),
            Answer(std::sync::Mutex::new(Some(answer))),
            FailingCleanup {
                inner: LocalGate::new(Budget::GMAIL_DEFAULT),
                release: fail_release,
            },
            tokens,
            RunnerConfig {
                access: Access::ReadWrite,
                engine: EngineConfig::default(),
                watch: WatchMode::Disabled,
                log_accounts: LogAccounts::default(),
                writes: WriteSettings::default(),
            },
        )
    }

    async fn call_with_cleanup(
        answer: Result<HttpResponse, TransportError>,
        fail_release: bool,
    ) -> DirectCallResponse {
        direct_runner(answer, fail_release)
            .direct_call_with_cleanup(
                &account(),
                GmailRequest::GetProfile,
                Priority::Foreground,
                Instant::now(),
            )
            .await
            .expect("an attempted call")
    }

    #[tokio::test]
    async fn release_failure_keeps_the_answer_or_unknown_disposition() {
        let answer = call_with_cleanup(
            Ok(HttpResponse {
                status: 200,
                headers: Vec::new(),
                body: br#"{"historyId":"42"}"#.to_vec(),
            }),
            true,
        )
        .await;
        assert_eq!(
            answer.outcome,
            Ok(EventKind::ProfileFetched {
                command: DIRECT_CALL,
                history_id: HistoryId(42),
            })
        );
        assert_eq!(
            answer.cleanup,
            Some(RunError::Quota("release failed".into()))
        );

        let lost =
            call_with_cleanup(Err(TransportError::OutcomeUnknown("timeout".into())), true).await;
        assert_eq!(
            lost.outcome,
            Err(CallError::OutcomeUnknown("timeout".into()))
        );
        assert_eq!(lost.cleanup, Some(RunError::Quota("release failed".into())));
    }

    #[tokio::test]
    async fn cooldown_failure_keeps_the_rate_limit_disposition() {
        let answer = call_with_cleanup(
            Ok(HttpResponse {
                status: 429,
                headers: Vec::new(),
                body: Vec::new(),
            }),
            false,
        )
        .await;
        assert!(matches!(
            answer.outcome,
            Err(CallError::Retryable(RetryableFailure {
                class: Retryable::AccountRateLimited,
                ..
            }))
        ));
        assert_eq!(
            answer.cleanup,
            Some(RunError::Quota("cooldown failed".into()))
        );
    }

    #[tokio::test]
    async fn raw_send_keeps_its_disposition_when_quota_cleanup_fails() {
        for (status, body, release_error) in [
            (200, r#"{"id":"m","threadId":"t"}"#, true),
            (200, r#"{"id":"m"}"#, true),
            (400, r#"{"error":{"message":"Message refused"}}"#, true),
            (429, "", false),
            (503, "", true),
        ] {
            let runner = direct_runner(
                Ok(HttpResponse {
                    status,
                    headers: Vec::new(),
                    body: body.as_bytes().to_vec(),
                }),
                release_error,
            );
            let deadline = Instant::now() + Duration::from_secs(5);
            let response = runner
                .direct_call_before(
                    &account(),
                    GmailRequest::MessagesSend {
                        raw: b"To: a@example.com\r\n\r\nhello\r\n".to_vec(),
                        thread_id: None,
                    },
                    Priority::Foreground,
                    deadline,
                    deadline,
                )
                .await
                .expect("a direct call")
                .expect("issued before the deadline");
            assert!(!response.not_sent);
            let error = if release_error {
                "release failed"
            } else {
                "cooldown failed"
            };
            assert_eq!(response.cleanup, Some(RunError::Quota(error.into())));
            match status {
                200 if body.contains("threadId") => assert!(matches!(
                    response.outcome,
                    Ok(EventKind::MessageSent { message_id, thread_id, .. })
                        if message_id.0 == "m" && thread_id.0 == "t"
                )),
                400 => assert!(matches!(
                    response.outcome,
                    Err(CallError::Refused(failure)) if failure.detail.contains("Message refused")
                )),
                429 => assert!(matches!(
                    response.outcome,
                    Err(CallError::Retryable(failure)) if failure.class == Retryable::AccountRateLimited
                )),
                _ => assert!(matches!(
                    response.outcome,
                    Err(CallError::OutcomeUnknown(_))
                )),
            }
        }
    }
}

/// A transport no test here may reach.
struct Unreachable;

impl GmailTransport for Unreachable {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        panic!("{} {} was sent", request.method.as_str(), request.path)
    }
}

fn runner(
    access: Access,
) -> Runner<MemoryStore, ObjectBlobs, Unreachable, LocalGate, StaticTokens> {
    Runner::new(
        MemoryStore::tracking(&[account()]),
        ObjectBlobs::memory(),
        Unreachable,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        StaticTokens::default(),
        RunnerConfig {
            access,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    )
}

fn writes() -> Vec<GmailRequest> {
    let m = MessageId("m1".into());
    vec![
        GmailRequest::Modify(ModifyGroup {
            messages: vec![m.clone()],
            add: Vec::new(),
            remove: vec![LabelId("INBOX".into())],
            versions: Vec::new(),
        }),
        GmailRequest::DeleteMessage { id: m.clone() },
        GmailRequest::BatchDeleteMessages { ids: vec![m] },
    ]
}

#[tokio::test]
async fn read_only_mode_refuses_a_direct_write_before_any_token_or_quota() {
    let runner = runner(Access::ReadOnly);
    for request in writes() {
        let answer = runner
            .direct_call(&account(), request, Priority::Foreground, Instant::now())
            .await;
        assert_eq!(answer, Err(CallError::ReadOnly));
    }
}

struct FailingDeleteBlobs {
    mode: BlobError,
    delete_calls: AtomicU32,
}

impl BlobStore for FailingDeleteBlobs {
    async fn put(&self, _key: &mailtide::ids::BlobRef, _bytes: Vec<u8>) -> Result<(), BlobError> {
        Ok(())
    }
    async fn get(&self, _key: &mailtide::ids::BlobRef) -> Result<Vec<u8>, BlobError> {
        Err(BlobError::NotFound)
    }
    async fn delete(&self, _key: &mailtide::ids::BlobRef) -> Result<(), BlobError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        Err(self.mode.clone())
    }
    async fn delete_account(&self, _account: &AccountId) -> Result<u64, BlobError> {
        Ok(0)
    }
}

struct EmptyHistory;

impl GmailTransport for EmptyHistory {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        let body = if request.path.ends_with("/history") {
            r#"{"historyId":"10"}"#
        } else if request.path.ends_with("/labels") {
            r#"{"labels":[{"id":"INBOX","name":"INBOX","type":"system"},{"id":"UNREAD","name":"UNREAD","type":"system"},{"id":"SENT","name":"SENT","type":"system"},{"id":"TRASH","name":"TRASH","type":"system"},{"id":"SPAM","name":"SPAM","type":"system"},{"id":"DRAFT","name":"DRAFT","type":"system"}]}"#
        } else if request.path.ends_with("/drafts") {
            r#"{"drafts":[]}"#
        } else {
            r#"{"historyId":"10"}"#
        };
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        })
    }
}

async fn store_with_blob_cleanups() -> MemoryStore {
    let at = Timestamp(1_000);
    let plan = JobPlan {
        priority: Priority::Live,
        import_due_at: at,
        draft_import_due_at: at,
        verify_due_at: at,
        cleanup_due_at: at,
        deliver_due_at: at,
        confirm_due_at: at,
        draft_refresh_due_at: at,
    };
    let store = MemoryStore::tracking(&[account()]);
    let snap = store
        .claim(&account(), ENGINE_VERSION)
        .await
        .expect("claim");
    let ids = ["m1", "m2", "m3", "m4", "m5", "m6"];
    let seed = Commit {
        id: CommitId {
            epoch: snap.epoch,
            seq: 1,
        },
        account: account(),
        epoch: snap.epoch,
        account_generation: snap.account_generation,
        engine_version: ENGINE_VERSION,
        cursor: Some(CursorMove {
            expected: None,
            to: HistoryId(10),
        }),
        claim: None,
        sync: Some(mailtide::state::SyncState::Live),
        messages: ids
            .iter()
            .map(|id| MessageOp::MarkImported {
                observation: MessageObservation {
                    id: MessageId((*id).into()),
                    thread_id: ThreadId(format!("t-{id}")),
                    labels: mailtide::labels::set(["INBOX"]),
                    checkpoint: HistoryId(10),
                },
                blob: blob_key(&account(), &MessageId((*id).into())),
                size: 10,
                internal_date: at,
                headers: Box::default(),
                facts: None,
            })
            .collect(),
        labels: Vec::new(),
        account_ops: Vec::new(),
        job_plan: plan,
        jobs: Vec::new(),
        intents: Vec::new(),
        drafts: Vec::new(),
    };
    store.apply(&seed).await.expect("seed");
    let del = Commit {
        id: CommitId {
            epoch: snap.epoch,
            seq: 2,
        },
        account: account(),
        epoch: snap.epoch,
        account_generation: snap.account_generation,
        engine_version: ENGINE_VERSION,
        cursor: None,
        claim: None,
        sync: None,
        messages: ids
            .iter()
            .map(|id| MessageOp::Tombstone {
                id: MessageId((*id).into()),
                evidence: DeletionEvidence::History { at: HistoryId(11) },
            })
            .collect(),
        labels: Vec::new(),
        account_ops: Vec::new(),
        job_plan: plan,
        jobs: Vec::new(),
        intents: Vec::new(),
        drafts: Vec::new(),
    };
    store.apply(&del).await.expect("tombstone");
    store
}

struct SeqTransport {
    statuses: std::sync::Mutex<VecDeque<u16>>,
    paths: std::sync::Mutex<Vec<String>>,
}

impl GmailTransport for SeqTransport {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        self.paths.lock().expect("lock").push(request.path);
        let status = self
            .statuses
            .lock()
            .expect("lock")
            .pop_front()
            .expect("status");
        Ok(HttpResponse {
            status,
            headers: Vec::new(),
            body: if status == 200 {
                b"{}".to_vec()
            } else {
                br#"{"error":{"code":404,"message":"Not found","errors":[{"reason":"notFound"}]}}"#
                    .to_vec()
            },
        })
    }
}

fn seq_runner(
    statuses: &[u16],
) -> Runner<MemoryStore, ObjectBlobs, SeqTransport, LocalGate, StaticTokens> {
    Runner::new(
        MemoryStore::tracking(&[account()]),
        ObjectBlobs::memory(),
        SeqTransport {
            statuses: std::sync::Mutex::new(statuses.iter().copied().collect()),
            paths: std::sync::Mutex::new(Vec::new()),
        },
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    )
}

#[tokio::test]
async fn delete_blob_transient_failure_frees_slot_and_misconfigured_fails_run() {
    let config = RunnerConfig {
        access: Access::ReadWrite,
        engine: EngineConfig::default(),
        watch: WatchMode::Disabled,
        log_accounts: LogAccounts::default(),
        writes: WriteSettings::default(),
    };

    // 1. Transient failure: frees slots so all 6 (> JOB_CONCURRENCY=4) cleanup jobs run.
    let transient_runner = Runner::new(
        store_with_blob_cleanups().await,
        FailingDeleteBlobs {
            mode: BlobError::Unavailable("s3 timeout".into()),
            delete_calls: AtomicU32::new(0),
        },
        EmptyHistory,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        config.clone(),
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
    let outcome = transient_runner
        .run(&account(), Duration::from_secs(5))
        .await
        .expect("transient delete failure does not abort run");
    assert!(matches!(outcome.stop, StopReason::Idle { next: Some(_) }));
    assert_eq!(
        transient_runner.blobs().delete_calls.load(Ordering::SeqCst),
        6,
        "all 6 cleanup jobs ran (> JOB_CONCURRENCY=4), proving no leaked slots"
    );

    // 2. Misconfigured blob store: fails the run immediately with RunError::Blobs.
    let misconfigured_runner = Runner::new(
        store_with_blob_cleanups().await,
        FailingDeleteBlobs {
            mode: BlobError::Misconfigured("bad bucket".into()),
            delete_calls: AtomicU32::new(0),
        },
        EmptyHistory,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        config,
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
    let err = misconfigured_runner
        .run(&account(), Duration::from_secs(5))
        .await
        .expect_err("misconfigured blob store aborts run");
    assert_eq!(err, RunError::Blobs("bad bucket".into()));
}

#[tokio::test]
async fn multi_request_modify_group_handles_partial_and_total_404_safely() {
    let group = ModifyGroup {
        messages: vec![MessageId("m1".into()), MessageId("m2".into())],
        add: Vec::new(),
        remove: vec![LabelId("INBOX".into())],
        versions: Vec::new(),
    };

    // Partial 404 (m1=200, m2=404): must NOT return NotFound (would tombstone m1).
    let r1 = seq_runner(&[200, 404]);
    let res1 = r1
        .direct_call(
            &account(),
            GmailRequest::Modify(group.clone()),
            Priority::Foreground,
            crate::deadline_from_now(Duration::from_secs(5)),
        )
        .await;
    assert!(matches!(res1, Err(CallError::Refused(_))), "{res1:?}");
    assert_eq!(r1.transport().paths.lock().expect("lock").len(), 2);

    // Partial 404 first (m1=404, m2=200): m2 still gets modified (partial progress preserved).
    let r2 = seq_runner(&[404, 200]);
    let res2 = r2
        .direct_call(
            &account(),
            GmailRequest::Modify(group.clone()),
            Priority::Foreground,
            crate::deadline_from_now(Duration::from_secs(5)),
        )
        .await;
    assert!(matches!(res2, Err(CallError::Refused(_))), "{res2:?}");
    assert_eq!(r2.transport().paths.lock().expect("lock").len(), 2);

    // All 404 (m1=404, m2=404): returns CallError::NotFound.
    let r3 = seq_runner(&[404, 404]);
    let res3 = r3
        .direct_call(
            &account(),
            GmailRequest::Modify(group),
            Priority::Foreground,
            crate::deadline_from_now(Duration::from_secs(5)),
        )
        .await;
    assert_eq!(res3, Err(CallError::NotFound));
}

#[test]
fn checked_deadline_and_timestamp_helpers_never_overflow() {
    let now = Instant::now();
    let far = crate::checked_deadline(now, Duration::MAX);
    assert!(far > now);
    assert!(!crate::fits_before_deadline(now, Duration::MAX, far));
    assert!(crate::fits_before_deadline(
        now,
        Duration::from_secs(1),
        far
    ));
    assert_eq!(
        crate::duration_until(Timestamp(i64::MAX), Timestamp(i64::MIN)),
        Duration::from_millis(u64::try_from(i64::MAX).expect("i64::MAX fits in u64"))
    );
    assert_eq!(
        crate::duration_until(Timestamp(10), Timestamp(20)),
        Duration::ZERO
    );
}

/// Single-connection / single-permit `Store` wrapper that yields while holding
/// its sole permit inside `label_generation` and `user_labels_oldest_first`.
///
/// If an in-flight `FuturesUnordered` task ever acquires a store connection,
/// another concurrent Gmail command completing first and triggering a
/// serialized `Commit` (`apply`) would block forever waiting for the permit
/// held by the unpolled `in_flight` future.
struct SinglePermitStore {
    inner: MemoryStore,
    permit: Arc<tokio::sync::Semaphore>,
    in_flight_transport_active: Arc<AtomicBool>,
    store_called_during_transport: Arc<AtomicBool>,
    status_calls: Arc<AtomicU32>,
    head_calls: Arc<AtomicU32>,
}

impl SinglePermitStore {
    fn new(inner: MemoryStore, in_flight_transport_active: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            permit: Arc::new(tokio::sync::Semaphore::new(1)),
            in_flight_transport_active,
            store_called_during_transport: Arc::new(AtomicBool::new(false)),
            status_calls: Arc::new(AtomicU32::new(0)),
            head_calls: Arc::new(AtomicU32::new(0)),
        }
    }
}

impl Store for SinglePermitStore {
    async fn track(
        &self,
        account: &AccountId,
        generation: u64,
    ) -> Result<TrackOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.track(account, generation).await
    }

    async fn track_new(&self, account: &AccountId) -> Result<TrackOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.track_new(account).await
    }

    async fn claim(
        &self,
        account: &AccountId,
        version: EngineVersion,
    ) -> Result<StoreSnapshot, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.claim(account, version).await
    }

    async fn apply(&self, commit: &Commit) -> Result<CommitOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.apply(commit).await
    }

    async fn advance_audit(&self, request: &AuditRequest) -> Result<AuditOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.advance_audit(request).await
    }

    async fn claim_jobs(
        &self,
        account: &AccountId,
        claim: (Epoch, u64),
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
        floor: Priority,
    ) -> Result<ClaimOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner
            .claim_jobs(account, claim, limit, now, attempt, floor)
            .await
    }

    async fn changes(
        &self,
        account: &AccountId,
        since: FeedCursor,
        limit: u32,
    ) -> Result<ChangeFeed, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.changes(account, since, limit).await
    }

    async fn compact(&self, account: &AccountId, retention: &Retention) -> Result<u64, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.compact(account, retention).await
    }

    async fn ack(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
        at: FeedPosition,
        now: Timestamp,
    ) -> Result<AckOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.ack(account, consumer, at, now).await
    }

    async fn consumers(&self, account: &AccountId) -> Result<ConsumerList, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.consumers(account).await
    }

    async fn drop_consumer(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
    ) -> Result<bool, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.drop_consumer(account, consumer).await
    }

    async fn message_ids(
        &self,
        account: &AccountId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.message_ids(account, after, limit).await
    }

    async fn admit(
        &self,
        account: &AccountId,
        request: &ActionRequest,
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.admit(account, request, now).await
    }

    async fn prioritise(
        &self,
        account: &AccountId,
        ids: &[MessageId],
        now: Timestamp,
    ) -> Result<Prioritised, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.prioritise(account, ids, now).await
    }

    async fn record_deleted(
        &self,
        account: &AccountId,
        deletions: &[(MessageId, DeletionEvidence)],
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.record_deleted(account, deletions, now).await
    }

    async fn message_ids_labelled(
        &self,
        account: &AccountId,
        label: &LabelId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner
            .message_ids_labelled(account, label, after, limit)
            .await
    }

    async fn account_head(&self, account: &AccountId) -> Result<Option<AccountHead>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.head_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.account_head(account).await
    }

    async fn status(&self, account: &AccountId) -> Result<Option<AccountStatus>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.status_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.status(account).await
    }

    async fn accounts(&self) -> Result<Vec<AccountId>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.accounts().await
    }

    async fn resume(
        &self,
        account: &AccountId,
        now: Timestamp,
    ) -> Result<ResumeOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.resume(account, now).await
    }

    async fn forget(&self, account: &AccountId) -> Result<ForgetOutcome, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.forget(account).await
    }

    async fn refresh_facts(
        &self,
        account: &AccountId,
        updates: &[FactsUpdate],
    ) -> Result<u32, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.refresh_facts(account, updates).await
    }

    async fn messages(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<MessageView>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.messages(account, ids).await
    }

    async fn threads(
        &self,
        account: &AccountId,
        ids: &[ThreadId],
    ) -> Result<Vec<ThreadView>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.threads(account, ids).await
    }

    async fn locate(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<(MessageId, Located)>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.locate(account, ids).await
    }

    async fn labels(&self, account: &AccountId) -> Result<Vec<Label>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.labels(account).await
    }

    async fn user_labels_oldest_first(
        &self,
        account: &AccountId,
    ) -> Result<Vec<LabelId>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        if self.in_flight_transport_active.load(Ordering::SeqCst) {
            self.store_called_during_transport
                .store(true, Ordering::SeqCst);
        }
        // Yield twice while holding the single DB permit: if this ran inside
        // `FuturesUnordered`, a concurrent Gmail call finishing after 1 yield
        // would trigger a serialized `Commit` (`apply`) and deadlock on `permit`.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        self.inner.user_labels_oldest_first(account).await
    }

    async fn record_label(&self, account: &AccountId, op: &LabelOp) -> Result<(), StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.record_label(account, op).await
    }

    async fn label_generation(&self, account: &AccountId) -> Result<u64, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        if self.in_flight_transport_active.load(Ordering::SeqCst) {
            self.store_called_during_transport
                .store(true, Ordering::SeqCst);
        }
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        self.inner.label_generation(account).await
    }

    async fn record_draft(
        &self,
        account: &AccountId,
        write: &DraftWrite,
        now: Timestamp,
    ) -> Result<DraftRecorded, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.record_draft(account, write, now).await
    }

    async fn write_submission(
        &self,
        account: &AccountId,
        generation: u64,
        write: &SubmissionWrite,
        now: Timestamp,
    ) -> Result<SubmissionWritten, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner
            .write_submission(account, generation, write, now)
            .await
    }

    async fn submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<SubmissionRow>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.submission(account, key).await
    }

    async fn submissions(
        &self,
        account: &AccountId,
        after: Option<&SubmissionKey>,
        states: &[SubmissionState],
        limit: u32,
    ) -> Result<Vec<SubmissionRow>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.submissions(account, after, states, limit).await
    }

    async fn drafts(
        &self,
        account: &AccountId,
        after: Option<&DraftId>,
        limit: u32,
    ) -> Result<Vec<DraftView>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.drafts(account, after, limit).await
    }

    async fn draft(
        &self,
        account: &AccountId,
        id: &DraftId,
    ) -> Result<Option<DraftView>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.draft(account, id).await
    }

    async fn drafts_for_threads(
        &self,
        account: &AccountId,
        thread_ids: &[ThreadId],
    ) -> Result<Vec<DraftView>, StoreError> {
        let _guard = self.permit.acquire().await.expect("open");
        self.inner.drafts_for_threads(account, thread_ids).await
    }
}

struct ConcurrentHistoryAndLabelsTransport {
    in_flight_transport_active: Arc<AtomicBool>,
    history_calls: AtomicU32,
    label_calls: AtomicU32,
}

impl GmailTransport for ConcurrentHistoryAndLabelsTransport {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        self.in_flight_transport_active
            .store(true, Ordering::SeqCst);
        let body = if request.path.ends_with("/history") {
            self.history_calls.fetch_add(1, Ordering::SeqCst);
            // Complete on the next poll (faster than the 2-yield store read),
            // advancing historyId to 11 so the engine emits a Commit immediately.
            tokio::task::yield_now().await;
            r#"{"historyId":"11"}"#
        } else if request.path.ends_with("/labels") {
            self.label_calls.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            r#"{"labels":[{"id":"INBOX","name":"INBOX","type":"system"},{"id":"UNREAD","name":"UNREAD","type":"system"},{"id":"SENT","name":"SENT","type":"system"},{"id":"TRASH","name":"TRASH","type":"system"},{"id":"SPAM","name":"SPAM","type":"system"},{"id":"DRAFT","name":"DRAFT","type":"system"},{"id":"Label_1","name":"Work","type":"user"}]}"#
        } else if request.path.ends_with("/drafts") {
            r#"{"drafts":[]}"#
        } else {
            r#"{"historyId":"11"}"#
        };
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        })
    }
}

async fn seed_live_account_without_labels<S: Store>(store: &S) {
    let at = Timestamp(1_000);
    let plan = JobPlan {
        priority: Priority::Live,
        import_due_at: at,
        draft_import_due_at: at,
        verify_due_at: at,
        cleanup_due_at: at,
        deliver_due_at: at,
        confirm_due_at: at,
        draft_refresh_due_at: at,
    };
    let snap = store
        .claim(&account(), ENGINE_VERSION)
        .await
        .expect("claim");
    let seed = Commit {
        id: CommitId {
            epoch: snap.epoch,
            seq: 1,
        },
        account: account(),
        epoch: snap.epoch,
        account_generation: snap.account_generation,
        engine_version: ENGINE_VERSION,
        cursor: Some(CursorMove {
            expected: None,
            to: HistoryId(10),
        }),
        claim: None,
        sync: Some(mailtide::state::SyncState::Live),
        messages: Vec::new(),
        labels: Vec::new(),
        account_ops: Vec::new(),
        job_plan: plan,
        jobs: Vec::new(),
        intents: Vec::new(),
        drafts: Vec::new(),
    };
    store.apply(&seed).await.expect("seed live account");
}

#[tokio::test]
async fn concurrent_list_labels_and_commit_never_deadlock_single_permit_store() {
    let inner = MemoryStore::tracking(&[account()]);
    seed_live_account_without_labels(&inner).await;

    let transport_active = Arc::new(AtomicBool::new(false));
    let store = SinglePermitStore::new(inner, Arc::clone(&transport_active));
    let store_called_during_transport = Arc::clone(&store.store_called_during_transport);

    let runner = Runner::new(
        store,
        ObjectBlobs::memory(),
        ConcurrentHistoryAndLabelsTransport {
            in_flight_transport_active: transport_active,
            history_calls: AtomicU32::new(0),
            label_calls: AtomicU32::new(0),
        },
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        runner.run(&account(), Duration::from_secs(5)),
    )
    .await
    .expect("must not deadlock on 1-permit store pool")
    .expect("run succeeds");

    assert!(
        matches!(outcome.stop, StopReason::Idle { .. }),
        "{outcome:?}"
    );
    assert_eq!(outcome.report.cursor_after, Some(HistoryId(11)));
    assert!(outcome.report.commits >= 2, "{outcome:?}");
    assert_eq!(
        runner.transport().history_calls.load(Ordering::SeqCst),
        1,
        "history was fetched"
    );
    assert_eq!(
        runner.transport().label_calls.load(Ordering::SeqCst),
        1,
        "labels were listed"
    );
    assert!(
        !store_called_during_transport.load(Ordering::SeqCst),
        "label_listing_context must be read before any in_flight transport starts"
    );
    let labels = runner.labels(&account()).await.expect("labels");
    assert!(
        labels.iter().any(|label| label.id.0 == "Label_1"),
        "user label synced: {labels:?}"
    );
}

#[tokio::test]
async fn concurrent_list_labels_and_commit_never_deadlock_sqlite_store() {
    let store = SqliteStore::connect("sqlite::memory:")
        .await
        .expect("sqlite");
    store.migrate().await.expect("migrate");
    store.track_new(&account()).await.expect("track");
    seed_live_account_without_labels(&store).await;

    let runner = Runner::new(
        store,
        ObjectBlobs::memory(),
        ConcurrentHistoryAndLabelsTransport {
            in_flight_transport_active: Arc::new(AtomicBool::new(false)),
            history_calls: AtomicU32::new(0),
            label_calls: AtomicU32::new(0),
        },
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        runner.run(&account(), Duration::from_secs(5)),
    )
    .await
    .expect("must not deadlock on 1-connection SQLite store")
    .expect("run succeeds");

    assert!(
        matches!(outcome.stop, StopReason::Idle { .. }),
        "{outcome:?}"
    );
    assert_eq!(outcome.report.cursor_after, Some(HistoryId(11)));
    assert_eq!(runner.transport().history_calls.load(Ordering::SeqCst), 1);
    assert_eq!(runner.transport().label_calls.load(Ordering::SeqCst), 1);
    let labels = runner.labels(&account()).await.expect("labels");
    assert!(labels.iter().any(|label| label.id.0 == "Label_1"));
}

#[tokio::test]
async fn compact_and_notify_use_account_head_without_calling_status() {
    let inner = MemoryStore::tracking(&[account()]);
    seed_live_account_without_labels(&inner).await;

    let store = SinglePermitStore::new(inner, Arc::new(AtomicBool::new(false)));
    let status_calls = Arc::clone(&store.status_calls);
    let head_calls = Arc::clone(&store.head_calls);

    let runner = Runner::new(
        store,
        ObjectBlobs::memory(),
        ConcurrentHistoryAndLabelsTransport {
            in_flight_transport_active: Arc::new(AtomicBool::new(false)),
            history_calls: AtomicU32::new(0),
            label_calls: AtomicU32::new(0),
        },
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));

    let head = runner
        .head(&account())
        .await
        .expect("head")
        .expect("tracked");
    assert_eq!(head.cursor, Some(HistoryId(10)));
    assert!(!head.has_pending_imports);

    let through = FeedPosition {
        generation: head.generation,
        at: head.state.into(),
    };
    let compacted = runner
        .compact(&account(), Some(through), Duration::from_secs(60))
        .await
        .expect("compact");
    assert_eq!(compacted, 0);

    let notified = runner
        .notify(&account(), HistoryId(10), Duration::from_secs(5))
        .await
        .expect("notify current");
    assert!(matches!(notified, Notified::Current), "{notified:?}");

    let unknown = AccountId("unknown@example.com".into());
    let notified_unknown = runner
        .notify(&unknown, HistoryId(10), Duration::from_secs(5))
        .await
        .expect("notify unknown");
    assert!(
        matches!(notified_unknown, Notified::UnknownAccount),
        "{notified_unknown:?}"
    );

    assert_eq!(
        status_calls.load(Ordering::SeqCst),
        0,
        "head, compact, and notify must never call store.status()"
    );
    assert_eq!(
        head_calls.load(Ordering::SeqCst),
        4,
        "head, compact, and both notify calls should use store.account_head()"
    );
}

struct TrackingGate {
    inner: LocalGate,
    saw_deadline: AtomicBool,
    granted: AtomicU32,
    released: AtomicU32,
    abandoned: AtomicU32,
}

impl QuotaGate for TrackingGate {
    async fn admit(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
    ) -> Result<Admission, GateError> {
        let res = self.inner.admit(account, cost, priority, now).await;
        if matches!(res, Ok(Admission::Granted(_))) {
            self.granted.fetch_add(1, Ordering::SeqCst);
        }
        res
    }

    async fn admit_before(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
        deadline: Option<Instant>,
    ) -> Result<Admission, GateError> {
        if deadline.is_some() {
            self.saw_deadline.store(true, Ordering::SeqCst);
        }
        self.admit(account, cost, priority, now).await
    }

    async fn release(&self, lease: Lease, bytes: u64, now: Timestamp) -> Result<(), GateError> {
        self.released.fetch_add(1, Ordering::SeqCst);
        self.inner.release(lease, bytes, now).await
    }

    async fn cool_down(&self, cooldown: mailtide::retry::Cooldown) -> Result<(), GateError> {
        self.inner.cool_down(cooldown).await
    }

    fn abandon(&self, lease: Lease) {
        self.abandoned.fetch_add(1, Ordering::SeqCst);
        self.inner.abandon(lease);
    }
}

/// Completes `/history` immediately (advancing the cursor so a Commit is
/// queued), while hanging `/labels` forever as a straggler.
struct FastHistoryHangingLabels;

impl GmailTransport for FastHistoryHangingLabels {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        if request.path.ends_with("/labels") {
            tokio::time::sleep(Duration::from_secs(30)).await;
            unreachable!("straggler must be dropped when budget expires")
        }
        let body = if request.path.ends_with("/drafts") {
            r#"{"drafts":[]}"#
        } else {
            r#"{"historyId":"11"}"#
        };
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        })
    }
}

#[tokio::test]
async fn run_enforces_budget_deadline_drops_stragglers_and_flushes_commits() {
    let store = MemoryStore::tracking(&[account()]);
    seed_live_account_without_labels(&store).await;
    let runner = Runner::new(
        store,
        ObjectBlobs::memory(),
        FastHistoryHangingLabels,
        TrackingGate {
            inner: LocalGate::new(Budget::GMAIL_DEFAULT),
            saw_deadline: AtomicBool::new(false),
            granted: AtomicU32::new(0),
            released: AtomicU32::new(0),
            abandoned: AtomicU32::new(0),
        },
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));

    let started = Instant::now();
    let outcome = runner
        .run(&account(), Duration::from_millis(80))
        .await
        .expect("budget expiry stops cleanly");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "must stop promptly at budget, took {:?}",
        started.elapsed()
    );
    assert_eq!(outcome.stop, StopReason::BudgetExhausted);
    assert!(
        outcome.report.commits >= 1,
        "fast history commit must be flushed before returning: {outcome:?}"
    );
    assert_eq!(outcome.report.cursor_after, Some(HistoryId(11)));
    assert!(
        runner.quota.saw_deadline.load(Ordering::SeqCst),
        "admit_before must receive run deadline"
    );
    let granted = runner.quota.granted.load(Ordering::SeqCst);
    let released = runner.quota.released.load(Ordering::SeqCst);
    let abandoned = runner.quota.abandoned.load(Ordering::SeqCst);
    assert!(
        abandoned >= 1,
        "dropped straggler must abandon its lease via LeaseGuard::drop"
    );
    assert_eq!(
        granted,
        released + abandoned,
        "no quota leases leaked (granted={granted}, released={released}, abandoned={abandoned})"
    );
}

struct HangingBlobs {
    hang_put: bool,
    hang_delete: bool,
    put_calls: AtomicU32,
    delete_calls: AtomicU32,
}

impl BlobStore for HangingBlobs {
    async fn put(&self, _key: &mailtide::ids::BlobRef, _bytes: Vec<u8>) -> Result<(), BlobError> {
        self.put_calls.fetch_add(1, Ordering::SeqCst);
        if self.hang_put {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        Ok(())
    }

    async fn get(&self, _key: &mailtide::ids::BlobRef) -> Result<Vec<u8>, BlobError> {
        Err(BlobError::NotFound)
    }

    async fn delete(&self, _key: &mailtide::ids::BlobRef) -> Result<(), BlobError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        if self.hang_delete {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        Ok(())
    }

    async fn delete_account(&self, _account: &AccountId) -> Result<u64, BlobError> {
        Ok(0)
    }
}

struct OneImportTransport;

impl GmailTransport for OneImportTransport {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        use base64::Engine as _;
        let body = if request.path.ends_with("/history") {
            r#"{"historyId":"11","history":[{"id":"11","messagesAdded":[{"message":{"id":"m9","threadId":"t9","labelIds":["INBOX"]}}]}]}"#
                .to_owned()
        } else if request.path.ends_with("/messages/m9") {
            let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(b"Message-ID: <m9@example.com>\r\nSubject: Hi\r\n\r\nBody\r\n");
            format!(
                r#"{{"id":"m9","threadId":"t9","labelIds":["INBOX"],"historyId":"11","internalDate":"1000","sizeEstimate":40,"snippet":"hi","raw":"{raw}"}}"#
            )
        } else if request.path.ends_with("/labels") {
            r#"{"labels":[{"id":"INBOX","name":"INBOX","type":"system"},{"id":"UNREAD","name":"UNREAD","type":"system"},{"id":"SENT","name":"SENT","type":"system"},{"id":"TRASH","name":"TRASH","type":"system"},{"id":"SPAM","name":"SPAM","type":"system"},{"id":"DRAFT","name":"DRAFT","type":"system"}]}"#
                .to_owned()
        } else if request.path.ends_with("/drafts") {
            r#"{"drafts":[]}"#.to_owned()
        } else {
            r#"{"historyId":"11"}"#.to_owned()
        };
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: body.into_bytes(),
        })
    }
}

#[tokio::test]
async fn run_bounds_hanging_blob_delete_by_timeout_and_budget() {
    // 1. Hanging `blobs.delete` bounded by `request_timeout` frees job slots so
    //    all 6 (> JOB_CONCURRENCY=4) cleanup jobs run and fail transiently.
    let delete_timeout_runner = Runner::new(
        store_with_blob_cleanups().await,
        HangingBlobs {
            hang_put: false,
            hang_delete: true,
            put_calls: AtomicU32::new(0),
            delete_calls: AtomicU32::new(0),
        },
        EmptyHistory,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings {
                request_timeout: Duration::from_millis(40),
                ..WriteSettings::default()
            },
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
    let started = Instant::now();
    let outcome = delete_timeout_runner
        .run(&account(), Duration::from_secs(5))
        .await
        .expect("timed-out delete is transient");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timed out promptly, took {:?}",
        started.elapsed()
    );
    assert!(matches!(outcome.stop, StopReason::Idle { next: Some(_) }));
    assert_eq!(
        delete_timeout_runner
            .blobs()
            .delete_calls
            .load(Ordering::SeqCst),
        6
    );

    // 2. Hanging `blobs.delete` cancelled cleanly by short run budget without
    //    recording a spurious durable failure.
    let delete_budget_runner = Runner::new(
        store_with_blob_cleanups().await,
        HangingBlobs {
            hang_put: false,
            hang_delete: true,
            put_calls: AtomicU32::new(0),
            delete_calls: AtomicU32::new(0),
        },
        EmptyHistory,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings {
                request_timeout: Duration::from_secs(30),
                ..WriteSettings::default()
            },
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
    let started = Instant::now();
    let outcome = delete_budget_runner
        .run(&account(), Duration::from_millis(60))
        .await
        .expect("cancelled at budget");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "cancelled at budget, took {:?}",
        started.elapsed()
    );
    assert_eq!(outcome.stop, StopReason::BudgetExhausted);
    assert_eq!(outcome.report.failed_requests, 0);
    assert_eq!(outcome.report.last_failure, None);
    assert!(
        delete_budget_runner
            .blobs()
            .delete_calls
            .load(Ordering::SeqCst)
            >= 1
    );
}

#[tokio::test]
async fn run_bounds_hanging_blob_put_bytes_by_timeout_and_budget() {
    // 1. `request_timeout` (40ms) < `budget` (5s) -> transient failure, Idle.
    let store_a = MemoryStore::tracking(&[account()]);
    seed_live_account_without_labels(&store_a).await;
    let put_timeout_runner = Runner::new(
        store_a,
        HangingBlobs {
            hang_put: true,
            hang_delete: false,
            put_calls: AtomicU32::new(0),
            delete_calls: AtomicU32::new(0),
        },
        OneImportTransport,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings {
                request_timeout: Duration::from_millis(40),
                ..WriteSettings::default()
            },
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
    let started = Instant::now();
    let outcome = put_timeout_runner
        .run(&account(), Duration::from_secs(5))
        .await
        .expect("timed-out put_bytes is transient");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "put_bytes timed out promptly, took {:?}",
        started.elapsed()
    );
    assert!(
        matches!(outcome.stop, StopReason::Idle { next: Some(_) }),
        "{outcome:?}"
    );
    assert_eq!(outcome.report.last_failure, Some("blob_store"));
    assert_eq!(
        put_timeout_runner.blobs().put_calls.load(Ordering::SeqCst),
        1
    );

    // 2. `budget` (60ms) < `request_timeout` (30s) -> BudgetExhausted cleanly
    //    without recording a spurious durable failure.
    let store_b = MemoryStore::tracking(&[account()]);
    seed_live_account_without_labels(&store_b).await;
    let put_budget_runner = Runner::new(
        store_b,
        HangingBlobs {
            hang_put: true,
            hang_delete: false,
            put_calls: AtomicU32::new(0),
            delete_calls: AtomicU32::new(0),
        },
        OneImportTransport,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        static_tokens(),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings {
                request_timeout: Duration::from_secs(30),
                ..WriteSettings::default()
            },
        },
    )
    .with_clock(crate::Clock::from_fn(|| Timestamp(2_000)));
    let started = Instant::now();
    let outcome = put_budget_runner
        .run(&account(), Duration::from_millis(60))
        .await
        .expect("cancelled at budget");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "put_bytes cancelled at budget, took {:?}",
        started.elapsed()
    );
    assert_eq!(outcome.stop, StopReason::BudgetExhausted);
    assert_eq!(outcome.report.failed_requests, 0);
    assert_eq!(outcome.report.last_failure, None);
    assert_eq!(
        put_budget_runner.blobs().put_calls.load(Ordering::SeqCst),
        1
    );
}
