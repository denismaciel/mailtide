//! Postgres store: mailtide's tables inside the host database.

use crate::StoreError;
use crate::config::DatabaseUrl;
use crate::sql::SqlStore;

/// Postgres store: mailtide's tables inside the host database.
#[derive(Debug, Clone)]
pub struct PostgresStore {
    inner: SqlStore,
}

impl PostgresStore {
    /// Connect to `url`, e.g. `postgres://user:pass@host/db`.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let url = DatabaseUrl::parse(url).map_err(|e| StoreError::Misconfigured(e.to_string()))?;
        if !matches!(url, DatabaseUrl::Postgres(_)) {
            return Err(StoreError::Misconfigured(
                "PostgresStore requires a postgres:// or postgresql:// URL".to_owned(),
            ));
        }
        SqlStore::connect(&url, &crate::config::PoolConfig::default())
            .await
            .map(|inner| Self { inner })
    }

    /// Create mailtide's tables if they don't exist.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        self.inner.migrate().await
    }
}

crate::delegate_store!(PostgresStore, inner);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;
    use mailtide::ids::AccountId;

    /// The tests share one database; the conformance suite resets it.
    static DATABASE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn postgres_connect_rejects_sqlite_urls() {
        assert!(matches!(
            PostgresStore::connect("sqlite::memory:").await,
            Err(StoreError::Misconfigured(_))
        ));
        assert!(matches!(
            PostgresStore::connect("sqlite:mail.db").await,
            Err(StoreError::Misconfigured(_))
        ));
    }

    /// Runs only when `MAILTIDE_TEST_POSTGRES_URL` points at a scratch
    /// database; each case uses a fresh schema-qualified account, and the
    /// tables are created if missing.
    #[tokio::test]
    async fn passes_the_conformance_suite() {
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        let results = crate::conformance::run(|| async {
            let store = PostgresStore::connect(&url).await?;
            store.migrate().await?;
            store.inner.reset_for_tests().await?;
            Ok(store)
        })
        .await;
        let failures: Vec<_> = results.iter().filter(|r| r.failure.is_some()).collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Concurrent first claims of a new account get distinct epochs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_first_claims_get_distinct_epochs() {
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        let setup = PostgresStore::connect(&url).await.expect("connect");
        setup.migrate().await.expect("migrate");
        for round in 0..5 {
            let account = AccountId(format!("race{round}-{}@example.com", std::process::id()));
            setup.track(&account, 1).await.expect("track");
            let mut handles = Vec::new();
            for _ in 0..4 {
                let url = url.clone();
                let account = account.clone();
                handles.push(tokio::spawn(async move {
                    let store = PostgresStore::connect(&url).await.expect("connect");
                    store
                        .claim(&account, mailtide::ids::ENGINE_VERSION)
                        .await
                        .expect("claim")
                        .epoch
                }));
            }
            let mut epochs = Vec::new();
            for handle in handles {
                epochs.push(handle.await.expect("join"));
            }
            epochs.sort();
            epochs.dedup();
            assert_eq!(epochs.len(), 4, "round {round}: epochs {epochs:?}");
        }
    }

    /// Sends of one draft begun at once from separate connections (as from
    /// separate processes): exactly one marks the row `sending`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_sends_from_separate_connections_have_one_winner() {
        use mailtide::drafts::{DraftRecorded, DraftWrite, ListedDraft};
        use mailtide::ids::{DraftId, MessageId, ThreadId, Timestamp};
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        let setup = PostgresStore::connect(&url).await.expect("connect");
        setup.migrate().await.expect("migrate");
        for round in 0..5 {
            let account = AccountId(format!("send{round}-{}@example.com", std::process::id()));
            setup.track(&account, 1).await.expect("track");
            let save = DraftWrite::Saved {
                draft: ListedDraft {
                    id: DraftId("r1".into()),
                    message: MessageId(format!("m{round}")),
                    thread_id: ThreadId("t1".into()),
                },
                tracking_id: format!("tracking-race-{round:010}"),
                created: true,
            };
            setup
                .record_draft(&account, &save, Timestamp(1))
                .await
                .expect("save");
            let mut handles = Vec::new();
            for _ in 0..4 {
                let url = url.clone();
                let account = account.clone();
                handles.push(tokio::spawn(async move {
                    let store = PostgresStore::connect(&url).await.expect("connect");
                    let begin = DraftWrite::BeginSend {
                        draft: DraftId("r1".into()),
                        retry_at: Timestamp(60_000),
                    };
                    store
                        .record_draft(&account, &begin, Timestamp(2))
                        .await
                        .expect("begin")
                }));
            }
            let mut winners = 0;
            for handle in handles {
                match handle.await.expect("join") {
                    DraftRecorded::Started { .. } => winners += 1,
                    DraftRecorded::InProgress { retry_at } => {
                        assert_eq!(retry_at, Timestamp(60_000));
                    }
                    other => panic!("round {round}: {other:?}"),
                }
            }
            assert_eq!(winners, 1, "round {round}");
        }
    }

    /// Concurrent `track_new` from separate connections leaves
    /// `mailtide_generation` incremented by exactly 1.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_track_new_increments_generation_once() {
        use mailtide::status::TrackOutcome;
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        let setup = PostgresStore::connect(&url).await.expect("connect");
        setup.migrate().await.expect("migrate");
        for round in 0..5 {
            let gen_before: u64 = setup
                .inner
                .text_for_tests(
                    "SELECT CAST(generation AS TEXT) FROM mailtide_generation WHERE singleton = 1",
                )
                .await
                .expect("gen before")
                .parse()
                .expect("u64");
            let account = AccountId(format!("track{round}-{}@example.com", std::process::id()));
            let mut handles = Vec::new();
            for _ in 0..6 {
                let url = url.clone();
                let account = account.clone();
                handles.push(tokio::spawn(async move {
                    let store = PostgresStore::connect(&url).await.expect("connect");
                    store.track_new(&account).await.expect("track_new")
                }));
            }
            let mut tracked = Vec::new();
            let mut already = 0usize;
            for handle in handles {
                match handle.await.expect("join") {
                    TrackOutcome::Tracked { generation } => tracked.push(generation),
                    TrackOutcome::AlreadyTracked => already += 1,
                }
            }
            assert_eq!(tracked, vec![gen_before + 1], "round {round}");
            assert_eq!(already, 5, "round {round}");
            let gen_after: u64 = setup
                .inner
                .text_for_tests(
                    "SELECT CAST(generation AS TEXT) FROM mailtide_generation WHERE singleton = 1",
                )
                .await
                .expect("gen after")
                .parse()
                .expect("u64");
            assert_eq!(
                gen_after,
                gen_before + 1,
                "round {round}: concurrent track_new must increment mailtide_generation by 1"
            );
        }
    }

    fn pg_commit(
        account: &AccountId,
        epoch: mailtide::ids::Epoch,
        seq: u64,
    ) -> mailtide::commit::Commit {
        use mailtide::commit::{Commit, JobPlan};
        use mailtide::ids::{CommitId, ENGINE_VERSION, Timestamp};
        use mailtide::quota::Priority;
        Commit {
            id: CommitId { epoch, seq },
            account: account.clone(),
            epoch,
            account_generation: 1,
            engine_version: ENGINE_VERSION,
            cursor: None,
            claim: None,
            sync: None,
            messages: Vec::new(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: JobPlan {
                priority: Priority::Live,
                import_due_at: Timestamp(10),
                draft_import_due_at: Timestamp(10),
                verify_due_at: Timestamp(10),
                cleanup_due_at: Timestamp(10),
                deliver_due_at: Timestamp(10),
                confirm_due_at: Timestamp(10),
                draft_refresh_due_at: Timestamp(10),
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        }
    }

    async fn setup_pg_padded_message(
        store: &PostgresStore,
        account: &AccountId,
    ) -> (mailtide::ids::Epoch, Vec<(String, Option<String>)>) {
        use mailtide::commit::{CommitOutcome, CursorMove, LabelOp, MessageOp};
        use mailtide::gmail::{HeaderFacts, Label, LabelKind, MessageObservation};
        use mailtide::ids::{
            BlobRef, ENGINE_VERSION, HistoryId, LabelId, MessageId, ThreadId, Timestamp,
        };
        use mailtide::labels::set;
        use mailtide::state::SyncState;

        let _ = store.forget(account).await;
        store.track(account, 1).await.expect("track");
        let epoch = store
            .claim(account, ENGINE_VERSION)
            .await
            .expect("claim")
            .epoch;

        let mut setup = pg_commit(account, epoch, 1);
        setup.cursor = Some(CursorMove {
            expected: None,
            to: HistoryId(10),
        });
        setup.sync = Some(SyncState::Live);
        setup.labels = vec![LabelOp::ReplaceAll {
            labels: vec![
                Label::plain(LabelId("INBOX".into()), "INBOX", LabelKind::System),
                Label::plain(LabelId("Label_1".into()), "Work", LabelKind::User),
                Label::plain(LabelId("Label_2".into()), "Keep", LabelKind::User),
            ],
            generation: 0,
            at: Timestamp(1),
            removed: set([]),
        }];
        setup.messages = vec![MessageOp::MarkImported {
            observation: MessageObservation {
                id: MessageId("m1".into()),
                thread_id: ThreadId("t1".into()),
                labels: set(["INBOX", "Label_1", "Label_2"]),
                checkpoint: HistoryId(10),
            },
            blob: BlobRef("blobs/m1.eml".into()),
            size: 1_024,
            internal_date: Timestamp(1_000),
            headers: Box::new(HeaderFacts {
                subject: Some("Postgres metadata-only test".into()),
                ..HeaderFacts::default()
            }),
            facts: None,
        }];
        assert!(matches!(
            store.apply(&setup).await.expect("setup"),
            CommitOutcome::Applied { .. }
        ));

        store
            .inner
            .execute_for_tests(&format!(
                "UPDATE mailtide_messages
                 SET content = '  ' || content || '  '
                 WHERE account = '{}' AND id = 'm1'",
                account.as_str()
            ))
            .await
            .expect("pad content");

        let expected_raw = store
            .inner
            .raw_contents_for_tests(account)
            .await
            .expect("raw contents before");
        assert_eq!(expected_raw.len(), 1);
        let raw_m1 = expected_raw[0].1.as_deref().expect("imported");
        assert!(raw_m1.starts_with("  ") && raw_m1.ends_with("  "));
        (epoch, expected_raw)
    }

    async fn assert_metadata_updates_preserve_raw_content(store: &PostgresStore) {
        use mailtide::commit::{CommitOutcome, CursorMove, LabelOp, MessageOp};
        use mailtide::ids::{HistoryId, LabelId, MessageId, Timestamp};
        use mailtide::labels::set;
        use mailtide::reconcile::{ReconcileProgress, ReconcileReason};
        use mailtide::state::SyncState;

        let account = AccountId(format!("mig15-{}@example.com", std::process::id()));
        let (epoch, expected_raw) = setup_pg_padded_message(store, &account).await;

        // 1. record_label(Remove) updates metadata only (unverified stays NULL).
        store
            .record_label(
                &account,
                &LabelOp::Remove {
                    id: LabelId("Label_1".into()),
                    at: Timestamp(20),
                },
            )
            .await
            .expect("record_label remove");
        assert_eq!(
            store
                .inner
                .raw_contents_for_tests(&account)
                .await
                .expect("raw contents after record_label"),
            expected_raw,
            "record_label(Remove) must preserve non-canonical content bytes on Postgres"
        );

        // 2. FinishReconcile updates metadata only (sets unverified to non-NULL).
        let mut start = pg_commit(&account, epoch, 2);
        start.sync = Some(SyncState::Reconciling(ReconcileProgress::begin(
            ReconcileReason::HistoryExpired,
        )));
        assert!(matches!(
            store.apply(&start).await.expect("start reconcile"),
            CommitOutcome::Applied { .. }
        ));
        let mut finish = pg_commit(&account, epoch, 3);
        finish.cursor = Some(CursorMove {
            expected: Some(HistoryId(10)),
            to: HistoryId(20),
        });
        finish.sync = Some(SyncState::Live);
        finish.messages = vec![MessageOp::FinishReconcile {
            baseline: HistoryId(20),
        }];
        assert!(matches!(
            store.apply(&finish).await.expect("finish reconcile"),
            CommitOutcome::Applied { .. }
        ));
        assert_eq!(
            store
                .inner
                .raw_contents_for_tests(&account)
                .await
                .expect("raw contents after finish reconcile"),
            expected_raw,
            "FinishReconcile must preserve non-canonical content bytes on Postgres"
        );

        let views = store
            .messages(&account, &[MessageId("m1".into())])
            .await
            .expect("view");
        assert_eq!(views.len(), 1);
        assert!(views[0].unverified);
        assert_eq!(views[0].observed_labels, set(["INBOX", "Label_2"]));
        assert_eq!(
            views[0]
                .content
                .as_ref()
                .and_then(|c| c.headers.subject.as_deref()),
            Some("Postgres metadata-only test")
        );

        store.forget(&account).await.expect("forget");
    }

    /// Migration 15 sets Postgres storage parameters on churn tables, replaces
    /// `mailtide_jobs_ready` / adds `mailtide_jobs_due` as partial indexes,
    /// drops `mailtide_messages_checkpoint`, and metadata-only updates leave
    /// non-canonical `content` bytes untouched.
    #[tokio::test]
    async fn migration_15_storage_parameters_indexes_and_metadata_updates() {
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        let store = PostgresStore::connect(&url).await.expect("connect");
        store.migrate().await.expect("migrate");

        for table in [
            "mailtide_jobs",
            "mailtide_changes",
            "mailtide_audit_seen",
            "mailtide_seen",
            "mailtide_accounts",
        ] {
            let raw = store
                .inner
                .text_for_tests(&format!(
                    "SELECT COALESCE(array_to_string(reloptions, ','), '')
                     FROM pg_class
                     WHERE oid = to_regclass('{table}')"
                ))
                .await
                .expect("reloptions");
            let options: Vec<&str> = raw.split(',').collect();
            for expected in [
                "fillfactor=70",
                "autovacuum_vacuum_scale_factor=0.05",
                "autovacuum_vacuum_threshold=50",
            ] {
                assert!(
                    options.contains(&expected),
                    "{table}: missing {expected} in {raw:?}"
                );
            }
        }

        let ready_def = store
            .inner
            .text_for_tests(
                "SELECT indexdef FROM pg_indexes
                 WHERE schemaname = ANY (current_schemas(false))
                   AND indexname = 'mailtide_jobs_ready'",
            )
            .await
            .expect("mailtide_jobs_ready");
        assert!(
            ready_def.contains("(account, priority DESC, due_at, kind, message)"),
            "unexpected mailtide_jobs_ready definition: {ready_def}"
        );
        assert!(
            ready_def.contains("WHERE")
                && ready_def.contains("'ready'")
                && ready_def.contains("'deferred'"),
            "expected partial predicate on mailtide_jobs_ready: {ready_def}"
        );

        let due_def = store
            .inner
            .text_for_tests(
                "SELECT indexdef FROM pg_indexes
                 WHERE schemaname = ANY (current_schemas(false))
                   AND indexname = 'mailtide_jobs_due'",
            )
            .await
            .expect("mailtide_jobs_due");
        assert!(
            due_def.contains("(account, due_at)"),
            "unexpected mailtide_jobs_due definition: {due_def}"
        );
        assert!(
            due_def.contains("WHERE")
                && due_def.contains("'ready'")
                && due_def.contains("'deferred'"),
            "expected partial predicate on mailtide_jobs_due: {due_def}"
        );

        assert_eq!(
            store
                .inner
                .text_for_tests(
                    "SELECT CAST(COUNT(*) AS TEXT) FROM pg_indexes
                     WHERE schemaname = ANY (current_schemas(false))
                       AND indexname = 'mailtide_messages_checkpoint'",
                )
                .await
                .expect("checkpoint index count"),
            "0",
            "mailtide_messages_checkpoint must be absent after migration 15"
        );

        assert_metadata_updates_preserve_raw_content(&store).await;
    }
}
