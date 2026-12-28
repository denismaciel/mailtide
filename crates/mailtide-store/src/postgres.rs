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
            ready_def.contains(r#"(account, priority DESC, due_at, kind, message COLLATE "C")"#),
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

    struct IsolatedPgSchema {
        admin: PostgresStore,
        name: String,
        url: String,
    }

    impl IsolatedPgSchema {
        async fn create(base_url: &str, label: &str) -> Self {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let name = format!("mt_test_{label}_{}_{n}", std::process::id());
            let admin = PostgresStore::connect(base_url)
                .await
                .expect("admin connect");
            admin
                .inner
                .execute_for_tests(&format!("DROP SCHEMA IF EXISTS {name} CASCADE"))
                .await
                .expect("drop stale schema");
            admin
                .inner
                .execute_for_tests(&format!("CREATE SCHEMA {name}"))
                .await
                .expect("create schema");
            let sep = if base_url.contains('?') { '&' } else { '?' };
            let url = format!("{base_url}{sep}options[search_path]={name}");
            Self { admin, name, url }
        }

        async fn drop_schema(self) {
            self.admin
                .inner
                .execute_for_tests(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.name))
                .await
                .expect("drop schema");
        }
    }

    /// Run `body` against an isolated Postgres schema and always drop the
    /// schema afterwards, even if an assertion panics.
    async fn with_isolated_schema<F, Fut>(base_url: &str, label: &str, body: F)
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let schema = IsolatedPgSchema::create(base_url, label).await;
        let schema_url = schema.url.clone();
        let outcome = tokio::spawn(async move { body(schema_url).await }).await;
        schema.drop_schema().await;
        if let Err(err) = outcome {
            std::panic::resume_unwind(err.into_panic());
        }
    }

    #[tokio::test]
    async fn isolated_schema_states_empty_behind_current_ahead() {
        use crate::sql::{SCHEMA_VERSION, SchemaState, migrations};
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        with_isolated_schema(&url, "states", |schema_url| async move {
            let store = PostgresStore::connect(&schema_url).await.expect("connect");

            assert_eq!(
                store.inner.schema().await.expect("empty schema"),
                SchemaState::Behind {
                    applied: 0,
                    expected: SCHEMA_VERSION,
                }
            );

            // Apply only the first migration to verify partial behind state.
            for statement in &migrations()[0].statements {
                store
                    .inner
                    .execute_for_tests(statement)
                    .await
                    .expect("migration 1");
            }
            assert_eq!(
                store.inner.schema().await.expect("behind schema"),
                SchemaState::Behind {
                    applied: 1,
                    expected: SCHEMA_VERSION,
                }
            );

            store.migrate().await.expect("migrate to current");
            assert_eq!(
                store.inner.schema().await.expect("current schema"),
                SchemaState::Current {
                    version: SCHEMA_VERSION,
                }
            );

            store
                .inner
                .execute_for_tests(&format!(
                    "INSERT INTO mailtide_schema (version) VALUES ({})",
                    SCHEMA_VERSION + 1
                ))
                .await
                .expect("ahead version");
            assert_eq!(
                store.inner.schema().await.expect("ahead schema"),
                SchemaState::Ahead {
                    applied: SCHEMA_VERSION + 1,
                    expected: SCHEMA_VERSION,
                }
            );
        })
        .await;
    }

    #[tokio::test]
    async fn exposed_migrations_match_migrate() {
        use crate::sql::{Dialect, SCHEMA_VERSION, SchemaState, migrations_for};
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        with_isolated_schema(&url, "exposed", |schema_url| async move {
            let store = PostgresStore::connect(&schema_url).await.expect("connect");

            assert_eq!(
                store.inner.schema().await.expect("empty"),
                SchemaState::Behind {
                    applied: 0,
                    expected: SCHEMA_VERSION,
                }
            );
            for migration in migrations_for(Dialect::Postgres) {
                for statement in &migration.statements {
                    store
                        .inner
                        .execute_for_tests(statement)
                        .await
                        .expect("migration statement");
                }
            }
            assert_eq!(
                store.inner.schema().await.expect("after exposed"),
                SchemaState::Current {
                    version: SCHEMA_VERSION,
                }
            );
            store.migrate().await.expect("idempotent migrate");
            assert_eq!(
                store.inner.schema().await.expect("after migrate"),
                SchemaState::Current {
                    version: SCHEMA_VERSION,
                }
            );
            // Verify migration 17's Postgres-only COLLATE "C" index was created.
            let msg_idx = store
                .inner
                .text_for_tests(
                    "SELECT indexdef FROM pg_indexes
                     WHERE schemaname = ANY (current_schemas(false))
                       AND indexname = 'mailtide_messages_id_c'",
                )
                .await
                .expect("mailtide_messages_id_c");
            assert!(
                msg_idx.contains(r#"COLLATE "C""#),
                "expected COLLATE \"C\" index from migrations_for(Postgres): {msg_idx}"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn schema_out_of_date_is_refused_on_postgres() {
        use crate::sql::SCHEMA_VERSION;
        use mailtide::ids::{DraftId, MessageId, Timestamp};
        use mailtide::revision::StateSeq;
        use mailtide::submission::SubmissionKey;
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        with_isolated_schema(&url, "refuse", |schema_url| async move {
            let account = AccountId("refuse@example.com".into());

            let assert_refused = |store: PostgresStore, applied: u32| {
                let account = account.clone();
                async move {
                    let expected = Some(StoreError::SchemaOutOfDate {
                        applied,
                        expected: SCHEMA_VERSION,
                    });
                    assert_eq!(store.accounts().await.err(), expected, "accounts");
                    assert_eq!(store.track(&account, 1).await.err(), expected, "track");
                    assert_eq!(store.track_new(&account).await.err(), expected, "track_new");
                    assert_eq!(
                        store.changes(&account, StateSeq(0).into(), 10).await.err(),
                        expected,
                        "changes"
                    );
                    assert_eq!(
                        store.message_ids(&account, None, 10).await.err(),
                        expected,
                        "message_ids"
                    );
                    assert_eq!(
                        store.drafts(&account, None, 10).await.err(),
                        expected,
                        "drafts"
                    );
                    assert_eq!(
                        store.draft(&account, &DraftId("d1".into())).await.err(),
                        expected,
                        "draft"
                    );
                    assert_eq!(
                        store
                            .submission(&account, &SubmissionKey("k1".into()))
                            .await
                            .err(),
                        expected,
                        "submission"
                    );
                    assert_eq!(
                        store.submissions(&account, None, &[], 10).await.err(),
                        expected,
                        "submissions"
                    );
                    assert_eq!(
                        store
                            .prioritise(&account, &[MessageId("m1".into())], Timestamp(0))
                            .await
                            .err(),
                        expected,
                        "prioritise"
                    );
                }
            };

            // Behind (empty schema): refuses without creating tables.
            let behind = PostgresStore::connect(&schema_url).await.expect("connect");
            assert_refused(behind, 0).await;

            // Ahead: migrate, insert SCHEMA_VERSION + 1, then a fresh store must refuse.
            let migrator = PostgresStore::connect(&schema_url).await.expect("connect");
            migrator.migrate().await.expect("migrate");
            migrator
                .inner
                .execute_for_tests(&format!(
                    "INSERT INTO mailtide_schema (version) VALUES ({})",
                    SCHEMA_VERSION + 1
                ))
                .await
                .expect("ahead version");
            let ahead = PostgresStore::connect(&schema_url).await.expect("connect");
            assert_refused(ahead, SCHEMA_VERSION + 1).await;
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_postgres_migrate_on_isolated_schema() {
        use crate::sql::{SCHEMA_VERSION, SchemaState};
        use std::sync::Arc;
        use tokio::sync::Barrier;

        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        with_isolated_schema(&url, "race_mig", |schema_url| async move {
            let workers = 6;
            let barrier = Arc::new(Barrier::new(workers));
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                let schema_url = schema_url.clone();
                let barrier = Arc::clone(&barrier);
                handles.push(tokio::spawn(async move {
                    let store = PostgresStore::connect(&schema_url).await.expect("connect");
                    barrier.wait().await;
                    store.migrate().await
                }));
            }
            for handle in handles {
                handle.await.expect("join").expect("concurrent migrate");
            }
            let check = PostgresStore::connect(&schema_url).await.expect("connect");
            assert_eq!(
                check.inner.schema().await.expect("schema"),
                SchemaState::Current {
                    version: SCHEMA_VERSION,
                }
            );
        })
        .await;
    }

    /// Migration 17's Postgres-only `COLLATE "C"` indexes serve keyset
    /// pagination, audit sweep/cleanup (SELECT and DELETE), submission
    /// listing/scheduling, and `claim_jobs` without falling back to full
    /// sorts on non-C-locale Postgres databases (e.g. `en_US.UTF-8`).
    #[tokio::test]
    async fn migration_17_collate_c_indexes_serve_ordered_queries() {
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        with_isolated_schema(&url, "plans17", |schema_url| async move {
            let store = PostgresStore::connect(&schema_url).await.expect("connect");
            store.migrate().await.expect("migrate");
            seed_plan_rows(&store).await;
            assert_collate_c_plans(&store).await;
        })
        .await;
    }

    async fn seed_plan_rows(store: &PostgresStore) {
        let statements = [
            "INSERT INTO mailtide_messages (account, id, thread_id, labels, checkpoint)
             SELECT 'a@example.com', 'm' || lpad(g::text, 4, '0'), 't' || g::text, '[\"INBOX\"]', g
             FROM generate_series(1, 1500) g",
            "INSERT INTO mailtide_audit_seen (account, id)
             SELECT 'a@example.com', 'm:m' || lpad(g::text, 4, '0')
             FROM generate_series(1, 1500) g",
            "INSERT INTO mailtide_jobs (account, kind, message, priority, failed_attempts, state, due_at)
             SELECT 'a@example.com', 0, 'm' || lpad(g::text, 4, '0'), 0, 0, 'ready', 100
             FROM generate_series(1, 1500) g",
            "INSERT INTO mailtide_drafts (account, id, message, thread_id, state, since)
             SELECT 'a@example.com', 'd' || lpad(g::text, 4, '0'), 'dm' || g::text, 't' || g::text, '\"Saved\"', 1
             FROM generate_series(1, 1000) g",
            "INSERT INTO mailtide_submissions (account, key, tracking_id, state, due_at, data)
             SELECT 'a@example.com', 's' || lpad(g::text, 4, '0'), 'tok' || g::text, 'pending', 100 + (g % 5), '{}'
             FROM generate_series(1, 1000) g",
            "ANALYZE mailtide_messages, mailtide_audit_seen, mailtide_jobs, mailtide_drafts, mailtide_submissions",
        ];
        for stmt in statements {
            store
                .inner
                .execute_for_tests(stmt)
                .await
                .expect("seed plan rows");
        }
    }

    async fn assert_collate_c_plans(store: &PostgresStore) {
        let checks = [
            (
                "message_ids_op",
                "SELECT id FROM mailtide_messages
                 WHERE account = 'a@example.com' AND id COLLATE \"C\" > 'm0100'
                 ORDER BY id COLLATE \"C\" LIMIT 50",
                "mailtide_messages_id_c",
            ),
            (
                "audit::sweep inner page",
                "SELECT id FROM mailtide_messages
                 WHERE account = 'a@example.com' AND id COLLATE \"C\" > 'm0100'
                 ORDER BY id COLLATE \"C\" LIMIT 500",
                "mailtide_messages_id_c",
            ),
            (
                "audit::clear_seen SELECT",
                "SELECT id FROM mailtide_audit_seen
                 WHERE account = 'a@example.com' AND id COLLATE \"C\" > 'm:m0100'
                 ORDER BY id COLLATE \"C\" LIMIT 500",
                "mailtide_audit_seen_id_c",
            ),
            (
                "audit::clear_seen DELETE",
                "DELETE FROM mailtide_audit_seen
                 WHERE account = 'a@example.com'
                   AND id COLLATE \"C\" > 'm:m0100' AND id COLLATE \"C\" <= 'm:m0200'",
                "mailtide_audit_seen_id_c",
            ),
            (
                "claim_jobs",
                "SELECT kind, message, priority, failed_attempts, state, due_at, attempt, failure
                 FROM mailtide_jobs
                 WHERE account = 'a@example.com' AND state IN ('ready', 'deferred')
                   AND due_at <= 100 AND priority >= 0
                 ORDER BY priority DESC, due_at ASC, kind ASC, message COLLATE \"C\" ASC
                 LIMIT 10 FOR UPDATE SKIP LOCKED",
                "mailtide_jobs_ready",
            ),
            (
                "draft_views",
                "SELECT d.id, d.message, d.thread_id, d.tracking_id, d.state, d.since, m.content
                 FROM mailtide_drafts d LEFT JOIN mailtide_messages m
                   ON m.account = d.account AND m.id = d.message
                 WHERE d.account = 'a@example.com' AND d.id COLLATE \"C\" > 'd0100'
                 ORDER BY d.id COLLATE \"C\" LIMIT 50",
                "mailtide_drafts_id_c",
            ),
            (
                "submissions",
                "SELECT data FROM mailtide_submissions
                 WHERE account = 'a@example.com' AND key COLLATE \"C\" > 's0100'
                 ORDER BY key COLLATE \"C\" LIMIT 50",
                "mailtide_submissions_key_c",
            ),
            (
                "write_submission(Take)",
                "SELECT data FROM mailtide_submissions
                 WHERE account = 'a@example.com' AND due_at IS NOT NULL
                 ORDER BY due_at, key COLLATE \"C\" LIMIT 1",
                "mailtide_submissions_due",
            ),
        ];
        for (name, sql, expected_index) in checks {
            let plan = store
                .inner
                .pg_explain_for_tests(sql)
                .await
                .expect("explain");
            assert!(
                plan.contains(expected_index),
                "{name}: expected index {expected_index} in plan:\n{plan}"
            );
            assert!(
                !plan.contains("Sort  (") && !plan.contains("Sort\n"),
                "{name}: unexpected Sort in plan:\n{plan}"
            );
        }
    }

    /// Mixed-case and punctuated keys that genuinely invert between
    /// `en_US.UTF-8` and `C` byte order sort in byte-wise UTF-8 order on
    /// Postgres across accounts, consumers, submissions, messages, drafts,
    /// and `claim_jobs`.
    #[tokio::test]
    async fn byte_wise_ordering_for_mixed_case_and_punctuated_keys_on_postgres() {
        let Ok(url) = std::env::var("MAILTIDE_TEST_POSTGRES_URL") else {
            eprintln!("MAILTIDE_TEST_POSTGRES_URL not set; skipping");
            return;
        };
        let _database = DATABASE.lock().await;
        with_isolated_schema(&url, "collate", |schema_url| async move {
            let store = PostgresStore::connect(&schema_url).await.expect("connect");
            store.migrate().await.expect("migrate");
            let plain = assert_pg_collation_accounts_and_consumers(&store).await;
            assert_pg_collation_submissions(&store, &plain).await;
            assert_pg_collation_messages_and_jobs(&store).await;
            assert_pg_collation_drafts(&store).await;
        })
        .await;
    }

    async fn assert_pg_collation_accounts_and_consumers(store: &PostgresStore) -> AccountId {
        use mailtide::ids::Timestamp;
        use mailtide::revision::{ConsumerName, FeedPosition, StateSeq};
        let plain = AccountId("aa@example.com".into());
        let dashed = AccountId("a-b@example.com".into());
        store.track(&plain, 1).await.expect("track plain");
        store.track(&dashed, 2).await.expect("track dashed");
        assert_eq!(
            store.accounts().await.expect("accounts"),
            vec![dashed, plain.clone()]
        );

        let pos = FeedPosition {
            generation: 1,
            at: StateSeq(0).into(),
        };
        let idx = ConsumerName::parse("indexer").expect("indexer");
        let search = ConsumerName::parse("Search.v2").expect("Search.v2");
        store
            .ack(&plain, &idx, pos, Timestamp(1))
            .await
            .expect("ack");
        store
            .ack(&plain, &search, pos, Timestamp(2))
            .await
            .expect("ack");
        let consumer_names: Vec<String> = store
            .consumers(&plain)
            .await
            .expect("consumers")
            .cursors
            .into_iter()
            .map(|c| c.name.as_str().to_owned())
            .collect();
        assert_eq!(consumer_names, vec!["Search.v2", "indexer"]);
        plain
    }

    async fn assert_pg_collation_submissions(store: &PostgresStore, account: &AccountId) {
        use mailtide::ids::{BlobRef, ENGINE_VERSION, ThreadId, Timestamp};
        use mailtide::jobs::AttemptId;
        use mailtide::quota::Priority;
        use mailtide::submission::{
            Submission, SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite,
            SubmissionWritten,
        };
        // ["Sub2", "sub-b", "sub1", "suba"] in C vs ["sub1", "Sub2", "suba", "sub-b"] in en_US.UTF-8.
        let snap = store.claim(account, ENGINE_VERSION).await.expect("claim");
        for (key, tok) in [
            ("suba", "tok-4"),
            ("sub1", "tok-3"),
            ("sub-b", "tok-2"),
            ("Sub2", "tok-1"),
        ] {
            let row = SubmissionRow {
                view: Submission {
                    key: SubmissionKey(key.into()),
                    tracking_id: tok.into(),
                    state: SubmissionState::Pending,
                    send_at: Timestamp(10),
                    confirmation_deadline: None,
                    message_id: None,
                    thread_id: None,
                    refusal: None,
                    retry_at: None,
                },
                fingerprint: "fp".into(),
                content_digest: "dg".into(),
                target_thread: Some(ThreadId("t".into())),
                blob: Some(BlobRef("b".into())),
                due_at: Some(Timestamp(10)),
                dispatch: None,
                terminal_at: None,
            };
            store
                .write_submission(
                    account,
                    1,
                    &SubmissionWrite::Admit(Box::new(row)),
                    Timestamp(10),
                )
                .await
                .expect("admit");
        }
        let sub_keys: Vec<String> = store
            .submissions(account, None, &[], 10)
            .await
            .expect("submissions")
            .into_iter()
            .map(|r| r.view.key.0)
            .collect();
        assert_eq!(sub_keys, vec!["Sub2", "sub-b", "sub1", "suba"]);
        let after_sub_b: Vec<String> = store
            .submissions(account, Some(&SubmissionKey("sub-b".into())), &[], 10)
            .await
            .expect("submissions after")
            .into_iter()
            .map(|r| r.view.key.0)
            .collect();
        assert_eq!(after_sub_b, vec!["sub1", "suba"]);
        store
            .claim_jobs(
                account,
                (snap.epoch, 1),
                1,
                Timestamp(10),
                AttemptId(1),
                Priority::Foreground,
            )
            .await
            .expect("claim SendSubmissions");
        let taken = store
            .write_submission(
                account,
                1,
                &SubmissionWrite::Take(AttemptId(1)),
                Timestamp(10),
            )
            .await
            .expect("take");
        assert!(
            matches!(taken, SubmissionWritten::Row(ref row) if row.view.key.0 == "Sub2"),
            "Take tie-break must pick Sub2 first: {taken:?}"
        );
    }

    async fn assert_pg_collation_messages_and_jobs(store: &PostgresStore) {
        use mailtide::commit::{CommitOutcome, MessageOp};
        use mailtide::gmail::MessageObservation;
        use mailtide::ids::{ENGINE_VERSION, HistoryId, LabelId, MessageId, ThreadId, Timestamp};
        use mailtide::jobs::{AttemptId, ClaimOutcome, JobKind};
        use mailtide::labels::set;
        use mailtide::quota::Priority;

        let account = AccountId("msg-ord@example.com".into());
        store.track(&account, 1).await.expect("track");
        let snap = store.claim(&account, ENGINE_VERSION).await.expect("claim");
        let mut c = pg_commit(&account, snap.epoch, 1);
        c.messages = ["ma", "m1", "m-b", "M2"]
            .into_iter()
            .map(|id| {
                MessageOp::Observe(MessageObservation {
                    id: MessageId(id.into()),
                    thread_id: ThreadId("t".into()),
                    labels: set(["INBOX"]),
                    checkpoint: HistoryId(1),
                })
            })
            .collect();
        assert!(matches!(
            store.apply(&c).await.expect("apply"),
            CommitOutcome::Applied { .. }
        ));
        let expected_ids = vec![
            MessageId("M2".into()),
            MessageId("m-b".into()),
            MessageId("m1".into()),
            MessageId("ma".into()),
        ];
        assert_eq!(
            store.message_ids(&account, None, 10).await.expect("ids"),
            expected_ids
        );
        assert_eq!(
            store
                .message_ids(&account, Some(&MessageId("m-b".into())), 10)
                .await
                .expect("ids after"),
            expected_ids[2..]
        );
        let inbox = LabelId("INBOX".into());
        assert_eq!(
            store
                .message_ids_labelled(&account, &inbox, None, 10)
                .await
                .expect("labelled"),
            expected_ids
        );
        let ClaimOutcome::Claimed { jobs, .. } = store
            .claim_jobs(
                &account,
                (snap.epoch, 1),
                4,
                Timestamp(10),
                AttemptId(2),
                Priority::Backfill,
            )
            .await
            .expect("claim_jobs")
        else {
            panic!("expected Claimed");
        };
        let claimed_kinds: Vec<JobKind> =
            jobs.iter().map(mailtide::jobs::ClaimedJob::kind).collect();
        assert_eq!(
            claimed_kinds,
            expected_ids
                .into_iter()
                .map(JobKind::Import)
                .collect::<Vec<_>>()
        );
    }

    async fn assert_pg_collation_drafts(store: &PostgresStore) {
        use mailtide::drafts::{DraftWrite, ListedDraft};
        use mailtide::ids::{DraftId, MessageId, ThreadId, Timestamp};

        let account = AccountId("msg-ord@example.com".into());
        for (id, msg, tok) in [
            ("drafta", "dm-a", "tok-a"),
            ("draft1", "dm-1", "tok-1"),
            ("draft-b", "dm-b", "tok-b"),
            ("Draft2", "dm-2", "tok-2"),
        ] {
            store
                .record_draft(
                    &account,
                    &DraftWrite::Saved {
                        draft: ListedDraft {
                            id: DraftId(id.into()),
                            message: MessageId(msg.into()),
                            thread_id: ThreadId("t".into()),
                        },
                        tracking_id: tok.into(),
                        created: true,
                    },
                    Timestamp(1),
                )
                .await
                .expect("save draft");
        }
        let draft_ids: Vec<String> = store
            .drafts(&account, None, 10)
            .await
            .expect("drafts")
            .into_iter()
            .map(|d| d.draft_id.0)
            .collect();
        assert_eq!(draft_ids, vec!["Draft2", "draft-b", "draft1", "drafta"]);
        let drafts_after: Vec<String> = store
            .drafts(&account, Some(&DraftId("draft-b".into())), 10)
            .await
            .expect("drafts after")
            .into_iter()
            .map(|d| d.draft_id.0)
            .collect();
        assert_eq!(drafts_after, vec!["draft1", "drafta"]);
    }
}
