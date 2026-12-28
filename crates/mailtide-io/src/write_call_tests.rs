//! Direct calls that change the mailbox, which only the crate can make
//! (`Runner::direct_call`; the public `call_gmail` only reads, see
//! `tests/direct_calls.rs`): what a write's answer means when it cannot be
//! trusted, and a send's issue deadline at the gate.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mailtide::EngineConfig;
use mailtide::command::GmailRequest;
use mailtide::drafts::{DraftStatus, DraftWrite, ListedDraft};
use mailtide::event::EventKind;
use mailtide::ids::{AccountId, DraftId, MessageId, ThreadId, Timestamp};
use mailtide::quota::{Admission, Budget, Lease, Priority, QuotaUnits};
use mailtide::retry::Cooldown;
use mailtide_gmail::http::{HttpRequest, HttpResponse};
use mailtide_store::Store as _;
use mailtide_store::memory::MemoryStore;

use crate::auth::{AccessToken, TokenError, TokenSource};
use crate::blobs::ObjectBlobs;
use crate::drafts::DraftError;
use crate::quota_gate::{GateError, LocalGate, QuotaGate};
use crate::runner::{
    Access, CallError, LogAccounts, Runner, RunnerConfig, WatchMode, WriteSettings,
};
use crate::transport::{GmailTransport, TransportError};

fn account() -> AccountId {
    AccountId("alice@example.com".into())
}

fn answer(status: u16, body: &str) -> HttpResponse {
    HttpResponse {
        status,
        headers: vec![("retry-after".into(), "300".into())],
        body: body.as_bytes().to_vec(),
    }
}

#[derive(Debug, Default)]
struct Scripted {
    answers: Mutex<VecDeque<Result<HttpResponse, TransportError>>>,
    sent: Mutex<Vec<String>>,
}

impl GmailTransport for Scripted {
    async fn send(
        &self,
        request: HttpRequest,
        _token: &AccessToken,
    ) -> Result<HttpResponse, TransportError> {
        self.sent.lock().expect("lock").push(format!(
            "{} {}",
            request.method.as_str(),
            request.path_and_query()
        ));
        self.answers
            .lock()
            .expect("lock")
            .pop_front()
            .expect("an answer is scripted")
    }
}

/// A [`LocalGate`] that defers the first `defer_first` admissions by
/// `defer_by`, fails admission once `fail_admit` is set, and fails every
/// release once `fail_release` is set.
#[derive(Debug)]
struct Gate {
    inner: LocalGate,
    defer_first: AtomicU32,
    defer_by: Duration,
    fail_admit: Arc<AtomicBool>,
    fail_release: Arc<AtomicBool>,
}

impl QuotaGate for Gate {
    async fn admit(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
    ) -> Result<Admission, GateError> {
        if self.fail_admit.load(Ordering::SeqCst) {
            return Err(GateError("admit gate down".into()));
        }
        let deferring = self
            .defer_first
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if deferring {
            return Ok(Admission::Deferred {
                until: now.plus(self.defer_by),
            });
        }
        self.inner.admit(account, cost, priority, now).await
    }

    async fn release(&self, lease: Lease, bytes: u64, now: Timestamp) -> Result<(), GateError> {
        if self.fail_release.load(Ordering::SeqCst) {
            return Err(GateError("the gate is down".into()));
        }
        self.inner.release(lease, bytes, now).await
    }

    async fn cool_down(&self, cooldown: Cooldown) -> Result<(), GateError> {
        self.inner.cool_down(cooldown).await
    }
}

#[derive(Debug, Default)]
struct Tokens {
    minted: AtomicU32,
    dropped: AtomicU32,
}

#[derive(Debug)]
struct Shared(Arc<Tokens>);

impl TokenSource for Shared {
    async fn token(&self, _account: &AccountId) -> Result<AccessToken, TokenError> {
        self.0.minted.fetch_add(1, Ordering::SeqCst);
        Ok(AccessToken {
            secret: "test".into(),
            expires_at: Timestamp(i64::MAX),
        })
    }

    fn invalidate(&self, _account: &AccountId) {
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct Setup {
    runner: Runner<MemoryStore, ObjectBlobs, Scripted, Gate, Shared>,
    fail_admit: Arc<AtomicBool>,
    fail_release: Arc<AtomicBool>,
}

impl Setup {
    fn new(
        answers: Vec<Result<HttpResponse, TransportError>>,
        defer_first: u32,
        defer_by: Duration,
        writes: WriteSettings,
    ) -> Self {
        let fail_admit = Arc::new(AtomicBool::new(false));
        let fail_release = Arc::new(AtomicBool::new(false));
        let gate = Gate {
            inner: LocalGate::new(Budget::GMAIL_DEFAULT),
            defer_first: AtomicU32::new(defer_first),
            defer_by,
            fail_admit: Arc::clone(&fail_admit),
            fail_release: Arc::clone(&fail_release),
        };
        Self {
            fail_admit,
            fail_release,
            runner: Runner::new(
                MemoryStore::tracking(&[account()]),
                ObjectBlobs::memory(),
                Scripted {
                    answers: Mutex::new(answers.into()),
                    ..Scripted::default()
                },
                gate,
                Shared(Arc::new(Tokens::default())),
                RunnerConfig {
                    access: Access::ReadWrite,
                    engine: EngineConfig::default(),
                    watch: WatchMode::Disabled,
                    log_accounts: LogAccounts::default(),
                    writes,
                },
            ),
        }
    }

    async fn call(&self, request: GmailRequest) -> Result<EventKind, CallError> {
        self.runner
            .direct_call(
                &account(),
                request,
                Priority::Foreground,
                Instant::now() + BUDGET,
            )
            .await
    }

    fn sent(&self) -> Vec<String> {
        self.runner.transport().sent.lock().expect("lock").clone()
    }
}

const BUDGET: Duration = Duration::from_secs(5);

const SENT: &str = r#"{"id": "s1", "threadId": "t1", "labelIds": ["SENT"]}"#;

fn get_m1() -> GmailRequest {
    GmailRequest::GetMessage {
        id: MessageId("m1".into()),
    }
}

fn send_r1() -> GmailRequest {
    GmailRequest::SendDraft {
        id: DraftId("r1".into()),
    }
}

/// A write answered 2xx with a body that does not decode may have changed
/// the mailbox: an unknown outcome, never a refusal. A read is refused.
#[tokio::test]
async fn an_undecodable_write_answer_is_unknown() {
    let setup = Setup::new(
        vec![Ok(answer(200, "{}")), Ok(answer(200, "{}"))],
        0,
        Duration::ZERO,
        WriteSettings::default(),
    );
    let unknown = setup.call(send_r1()).await;
    assert!(
        matches!(unknown, Err(CallError::OutcomeUnknown(_))),
        "{unknown:?}"
    );
    let read = setup.call(get_m1()).await;
    assert!(matches!(read, Err(CallError::Refused(_))), "{read:?}");
}

/// A draft in the index, saved through mailtide.
async fn saved_draft(setup: &Setup) {
    let save = DraftWrite::Saved {
        draft: ListedDraft {
            id: DraftId("r1".into()),
            message: MessageId("m1".into()),
            thread_id: ThreadId("t1".into()),
        },
        tracking_id: "tracking-0123456789".into(),
        created: true,
    };
    setup
        .runner
        .store()
        .record_draft(&account(), &save, crate::now())
        .await
        .expect("save");
}

/// Gmail answered 200 and the gate's release failed after it: the send
/// happened and is reported as sent, the row settled; never "not sent".
#[tokio::test]
async fn a_send_answered_200_is_sent_though_the_gate_release_fails() {
    let setup = Setup::new(
        vec![Ok(answer(200, SENT))],
        0,
        Duration::ZERO,
        WriteSettings::default(),
    );
    saved_draft(&setup).await;
    setup.fail_release.store(true, Ordering::SeqCst);
    let sent = setup
        .runner
        .send_draft(&account(), &DraftId("r1".into()), None, BUDGET)
        .await
        .expect("sent");
    assert_eq!(sent.message_id, MessageId("s1".into()));
    assert_eq!(setup.sent().len(), 1);
    let row = setup
        .runner
        .store()
        .draft(&account(), &DraftId("r1".into()))
        .await
        .expect("draft");
    assert_eq!(row, None, "settled as sent");
}

/// The gate would admit a send only after the latest time its request may
/// be issued (and so after the row's fence starts counting): nothing is
/// sent, the row returns to `saved`. Waiting would have sent it while a
/// retry could already take the row over.
#[tokio::test]
async fn a_send_the_gate_defers_past_its_issue_time_sends_nothing() {
    let writes = WriteSettings {
        request_timeout: Duration::from_millis(50),
        ..WriteSettings::default()
    };
    let setup = Setup::new(
        vec![Ok(answer(200, SENT))],
        1,
        Duration::from_millis(300),
        writes,
    );
    saved_draft(&setup).await;
    let store = setup.runner.store();
    let error = setup
        .runner
        .send_draft(&account(), &DraftId("r1".into()), None, BUDGET)
        .await
        .expect_err("deferred");
    assert!(matches!(error, DraftError::Deferred(_)), "{error:?}");
    assert!(setup.sent().is_empty(), "never issued");
    let row = store
        .draft(&account(), &DraftId("r1".into()))
        .await
        .expect("draft")
        .expect("row");
    assert_eq!(row.state, DraftStatus::Saved);
}

/// A pre-send `CallError::Run` (e.g. quota gate `admit` error) never reached
/// Gmail, so the draft row must revert to `Saved` instead of staying stuck in
/// `Sending`.
#[tokio::test]
async fn send_draft_pre_send_run_error_reverts_to_saved() {
    let setup = Setup::new(Vec::new(), 0, Duration::ZERO, WriteSettings::default());
    saved_draft(&setup).await;
    setup.fail_admit.store(true, Ordering::SeqCst);
    let error = setup
        .runner
        .send_draft(&account(), &DraftId("r1".into()), None, BUDGET)
        .await
        .expect_err("gate failure");
    assert!(
        matches!(
            error,
            DraftError::Run(crate::runner::RunError::Quota(ref detail)) if detail == "admit gate down"
        ),
        "{error:?}"
    );
    assert!(setup.sent().is_empty(), "never issued");
    let row = setup
        .runner
        .store()
        .draft(&account(), &DraftId("r1".into()))
        .await
        .expect("draft")
        .expect("row");
    assert_eq!(row.state, DraftStatus::Saved);
}

/// A 401 authentication rejection proves Gmail never sent the draft, so the
/// row returns to `Saved` and returns `Retryable`.
#[tokio::test]
async fn send_draft_401_reverts_to_saved() {
    let setup = Setup::new(
        vec![Ok(HttpResponse {
            status: 401,
            headers: Vec::new(),
            body: br#"{"error":{"code":401,"message":"Invalid Credentials","errors":[{"reason":"authError"}]}}"#.to_vec(),
        })],
        0,
        Duration::ZERO,
        WriteSettings::default(),
    );
    saved_draft(&setup).await;
    let error = setup
        .runner
        .send_draft(&account(), &DraftId("r1".into()), None, BUDGET)
        .await
        .expect_err("401");
    assert!(matches!(error, DraftError::Retryable(_)), "{error:?}");
    let row = setup
        .runner
        .store()
        .draft(&account(), &DraftId("r1".into()))
        .await
        .expect("draft")
        .expect("row");
    assert_eq!(row.state, DraftStatus::Saved);
}

/// `SendDraft` enforces `WriteSettings::request_timeout` on the transport so
/// a hung connection times out promptly as `OutcomeUnknown`.
#[tokio::test]
async fn send_draft_enforces_write_request_timeout() {
    struct HangingTransport;
    impl GmailTransport for HangingTransport {
        async fn send(
            &self,
            _request: HttpRequest,
            _token: &AccessToken,
        ) -> Result<HttpResponse, TransportError> {
            tokio::time::sleep(Duration::from_secs(30)).await;
            unreachable!("should time out first")
        }
    }

    let runner = Runner::new(
        MemoryStore::tracking(&[account()]),
        ObjectBlobs::memory(),
        HangingTransport,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        Shared(Arc::new(Tokens::default())),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings {
                request_timeout: Duration::from_millis(60),
                ..WriteSettings::default()
            },
        },
    );
    let save = DraftWrite::Saved {
        draft: ListedDraft {
            id: DraftId("r1".into()),
            message: MessageId("m1".into()),
            thread_id: ThreadId("t1".into()),
        },
        tracking_id: "tracking-0123456789".into(),
        created: true,
    };
    runner
        .store()
        .record_draft(&account(), &save, crate::now())
        .await
        .expect("save");
    let started = Instant::now();
    let error = runner
        .send_draft(
            &account(),
            &DraftId("r1".into()),
            None,
            Duration::from_secs(5),
        )
        .await
        .expect_err("timed out");
    assert!(matches!(error, DraftError::OutcomeUnknown(_)), "{error:?}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timed out promptly, took {:?}",
        started.elapsed()
    );
}

struct LateLeaseGate {
    inner: LocalGate,
    saw_deadline: Arc<AtomicBool>,
    abandoned: Arc<AtomicU32>,
}

impl QuotaGate for LateLeaseGate {
    async fn admit(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
    ) -> Result<Admission, GateError> {
        self.inner.admit(account, cost, priority, now).await
    }

    async fn admit_before(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
        deadline: Option<Instant>,
    ) -> Result<Admission, GateError> {
        if let Some(deadline) = deadline {
            self.saw_deadline.store(true, Ordering::SeqCst);
            let admission = self.inner.admit(account, cost, priority, now).await;
            // Complete synchronously just after `deadline` so `timeout_at`
            // returns `Ok(Ok(Admission::Granted(lease)))` past the budget.
            let past = deadline
                .saturating_duration_since(Instant::now())
                .saturating_add(Duration::from_millis(5));
            std::thread::sleep(past);
            return admission;
        }
        self.inner.admit(account, cost, priority, now).await
    }

    async fn release(&self, lease: Lease, bytes: u64, now: Timestamp) -> Result<(), GateError> {
        self.inner.release(lease, bytes, now).await
    }

    async fn cool_down(&self, cooldown: Cooldown) -> Result<(), GateError> {
        self.inner.cool_down(cooldown).await
    }

    fn abandon(&self, lease: Lease) {
        self.abandoned.fetch_add(1, Ordering::SeqCst);
        self.inner.abandon(lease);
    }
}

/// `QuotaGate::admit_before` receives the dispatch deadline, and if a lease
/// arrives after the deadline has elapsed it is immediately abandoned rather
/// than leaked or used to dispatch a request.
#[tokio::test]
async fn admit_before_receives_deadline_and_abandons_late_lease() {
    let saw_deadline = Arc::new(AtomicBool::new(false));
    let abandoned = Arc::new(AtomicU32::new(0));
    let mut single_slot = Budget::GMAIL_DEFAULT;
    single_slot.account_concurrency = 1;
    let runner = Runner::new(
        MemoryStore::tracking(&[account()]),
        ObjectBlobs::memory(),
        Scripted::default(),
        LateLeaseGate {
            inner: LocalGate::new(single_slot),
            saw_deadline: Arc::clone(&saw_deadline),
            abandoned: Arc::clone(&abandoned),
        },
        Shared(Arc::new(Tokens::default())),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    );
    let deadline = Instant::now() + Duration::from_millis(20);
    let response = runner
        .direct_call_before(
            &account(),
            send_r1(),
            Priority::Foreground,
            deadline,
            deadline,
        )
        .await
        .expect("no error");
    assert!(response.is_none(), "late admission expires dispatch");
    assert!(
        saw_deadline.load(Ordering::SeqCst),
        "admit_before received the dispatch deadline"
    );
    assert_eq!(
        abandoned.load(Ordering::SeqCst),
        1,
        "late lease must be immediately abandoned"
    );
    assert!(
        runner.transport().sent.lock().expect("lock").is_empty(),
        "request must not be sent after deadline"
    );
    // Verify the single concurrency slot was returned to LocalGate.
    let next = runner
        .quota
        .admit(
            &account(),
            QuotaUnits(5),
            Priority::Foreground,
            crate::now(),
        )
        .await
        .expect("admit");
    assert!(
        matches!(next, Admission::Granted(_)),
        "abandoned lease must free the concurrency slot: {next:?}"
    );
}

/// A hanging `QuotaGate::admit_before` is cancelled cleanly when the dispatch
/// deadline expires.
#[tokio::test]
async fn admit_before_cancels_hanging_admit_at_deadline() {
    struct HangingGate {
        saw_deadline: Arc<AtomicBool>,
    }

    impl QuotaGate for HangingGate {
        async fn admit(
            &self,
            _account: &AccountId,
            _cost: QuotaUnits,
            _priority: Priority,
            _now: Timestamp,
        ) -> Result<Admission, GateError> {
            tokio::time::sleep(Duration::from_secs(30)).await;
            unreachable!("should time out first")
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

        async fn release(
            &self,
            _lease: Lease,
            _bytes: u64,
            _now: Timestamp,
        ) -> Result<(), GateError> {
            Ok(())
        }

        async fn cool_down(&self, _cooldown: Cooldown) -> Result<(), GateError> {
            Ok(())
        }
    }

    let saw_deadline = Arc::new(AtomicBool::new(false));
    let runner = Runner::new(
        MemoryStore::tracking(&[account()]),
        ObjectBlobs::memory(),
        Scripted::default(),
        HangingGate {
            saw_deadline: Arc::clone(&saw_deadline),
        },
        Shared(Arc::new(Tokens::default())),
        RunnerConfig {
            access: Access::ReadWrite,
            engine: EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::default(),
            writes: WriteSettings::default(),
        },
    );
    let started = Instant::now();
    let deadline = started + Duration::from_millis(40);
    let response = runner
        .direct_call_before(
            &account(),
            send_r1(),
            Priority::Foreground,
            deadline,
            deadline,
        )
        .await
        .expect("no error");
    assert!(response.is_none());
    assert!(saw_deadline.load(Ordering::SeqCst));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "timed out promptly, took {:?}",
        started.elapsed()
    );
}
