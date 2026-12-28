//! `SQLite` store: the reference store for open-source users and tests.

use crate::StoreError;
use crate::config::DatabaseUrl;
use crate::sql::SqlStore;

/// `SQLite` store: the reference store for open-source users and tests.
#[derive(Debug, Clone)]
pub struct SqliteStore {
    inner: SqlStore,
}

impl SqliteStore {
    /// Connect to `url`, e.g. `sqlite::memory:` or `sqlite:mail.db?mode=rwc`.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let url = DatabaseUrl::parse(url).map_err(|e| StoreError::Misconfigured(e.to_string()))?;
        if !matches!(
            url,
            DatabaseUrl::SqliteFile(_) | DatabaseUrl::SqliteMemory(_)
        ) {
            return Err(StoreError::Misconfigured(
                "SqliteStore requires a sqlite: URL".to_owned(),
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

crate::delegate_store!(SqliteStore, inner);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;
    use mailtide::commit::{Commit, CommitOutcome};
    use mailtide::ids::{AccountId, EngineVersion, MessageId, ThreadId, Timestamp};
    use mailtide::jobs::AttemptId;
    use mailtide::mirror::FactsUpdate;
    use mailtide::outbox::ActionRequest;
    use mailtide::revision::{ChangeFeed, ConsumerName, FeedPosition, Retention, StateSeq};
    use mailtide::state::StoreSnapshot;
    use mailtide::thread::ThreadView;

    #[tokio::test]
    async fn passes_the_conformance_suite() {
        let results = crate::conformance::run(|| async {
            let store = SqliteStore::connect("sqlite::memory:").await?;
            store.migrate().await?;
            Ok(store)
        })
        .await;
        let failures: Vec<_> = results.iter().filter(|r| r.failure.is_some()).collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// A host running the exposed SQL with its own tool ends up exactly where
    /// `migrate()` would, and `migrate()` then does nothing.
    #[tokio::test]
    async fn exposed_migrations_match_migrate() {
        use crate::sql::{SCHEMA_VERSION, SchemaState, migrations};
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: 0,
                expected: SCHEMA_VERSION
            }
        );
        for migration in migrations() {
            for statement in &migration.statements {
                store
                    .inner
                    .execute_for_tests(statement)
                    .await
                    .expect("statement");
            }
        }
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Current {
                version: SCHEMA_VERSION
            }
        );
        store.migrate().await.expect("idempotent");
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Current {
                version: SCHEMA_VERSION
            }
        );
    }

    /// Every [`Store`] method of `store`, each expected to refuse with
    /// `SchemaOutOfDate { applied, .. }` before reading or writing.
    async fn assert_every_call_refused(store: &SqliteStore, commit: &Commit, applied: u32) {
        use crate::sql::SCHEMA_VERSION;
        use mailtide::outbox::Action;
        let account = &commit.account;
        let ids = [MessageId("m".into())];
        let action = ActionRequest::Messages {
            ids: ids.to_vec(),
            action: Action::Archive,
        };
        let refused = |what: &str, error: Option<StoreError>| {
            assert_eq!(
                error,
                Some(StoreError::SchemaOutOfDate {
                    applied,
                    expected: SCHEMA_VERSION
                }),
                "{what}"
            );
        };
        let now = Timestamp(0);
        let floor = mailtide::quota::Priority::Backfill;
        refused("track", store.track(account, 1).await.err());
        refused(
            "claim",
            store
                .claim(account, mailtide::ids::ENGINE_VERSION)
                .await
                .err(),
        );
        refused("apply", store.apply(commit).await.err());
        let jobs = store
            .claim_jobs(
                account,
                (commit.epoch, commit.account_generation),
                1,
                now,
                AttemptId(1),
                floor,
            )
            .await;
        refused("claim_jobs", jobs.err());
        refused(
            "changes",
            store.changes(account, StateSeq(0).into(), 10).await.err(),
        );
        let retention = Retention::new(now).through(StateSeq(1));
        refused("compact", store.compact(account, &retention).await.err());
        let consumer = ConsumerName::parse("reader").expect("a valid name");
        let position = FeedPosition {
            generation: 1,
            at: StateSeq(0).into(),
        };
        refused(
            "ack",
            store.ack(account, &consumer, position, now).await.err(),
        );
        refused("consumers", store.consumers(account).await.err());
        refused(
            "drop_consumer",
            store.drop_consumer(account, &consumer).await.err(),
        );
        refused(
            "message_ids",
            store.message_ids(account, None, 10).await.err(),
        );
        refused("admit", store.admit(account, &action, now).await.err());
        refused(
            "prioritise",
            store.prioritise(account, &ids, now).await.err(),
        );
        let update = FactsUpdate {
            id: MessageId("m".into()),
            blob: mailtide::ids::BlobRef("m.eml".into()),
            read_size: 1,
            size: 1,
            facts: mailtide::gmail::MessageFacts::empty(),
        };
        refused(
            "refresh_facts",
            store.refresh_facts(account, &[update]).await.err(),
        );
        purge_calls_refused(store, account, &refused).await;
        refused("account_head", store.account_head(account).await.err());
        refused("status", store.status(account).await.err());
        refused("accounts", store.accounts().await.err());
        refused("resume", store.resume(account, now).await.err());
        refused("forget", store.forget(account).await.err());
        refused("messages", store.messages(account, &ids).await.err());
        let threads = [ThreadId("t".into())];
        refused("threads", store.threads(account, &threads).await.err());
        refused("locate", store.locate(account, &ids).await.err());
        assert_maintenance_refused(store, commit, applied, refused).await;
    }

    async fn assert_maintenance_refused(
        store: &SqliteStore,
        commit: &Commit,
        applied: u32,
        refused: impl Fn(&str, Option<StoreError>),
    ) {
        let account = &commit.account;
        let now = Timestamp(0);
        let audit = mailtide::audit::AuditRequest {
            account: account.clone(),
            epoch: commit.epoch,
            account_generation: commit.account_generation,
            expected: None,
            step: mailtide::audit::AuditStep::Page {
                ids: Vec::new(),
                next: None,
            },
            now,
            interval: std::time::Duration::from_hours(24),
        };
        refused("advance_audit", store.advance_audit(&audit).await.err());
        refused("labels", store.labels(account).await.err());
        refused("track_new", store.track_new(account).await.err());
        refused(
            "user_labels_oldest_first",
            store.user_labels_oldest_first(account).await.err(),
        );
        let write = mailtide::commit::LabelOp::Remove {
            id: mailtide::ids::LabelId("Label_1".into()),
            at: now,
        };
        refused(
            "record_label",
            store.record_label(account, &write).await.err(),
        );
        refused(
            "label_generation",
            store.label_generation(account).await.err(),
        );
        assert_draft_calls_refused(store, account, applied).await;
    }

    /// The draft index's [`Store`] methods, as [`assert_every_call_refused`].
    async fn assert_draft_calls_refused(store: &SqliteStore, account: &AccountId, applied: u32) {
        let refusal = Some(StoreError::SchemaOutOfDate {
            applied,
            expected: crate::sql::SCHEMA_VERSION,
        });
        let now = Timestamp(0);
        let write = mailtide::drafts::DraftWrite::Refresh { at: now };
        let draft = mailtide::ids::DraftId("r1".into());
        assert_eq!(
            store.record_draft(account, &write, now).await.err(),
            refusal
        );
        assert_eq!(store.drafts(account, None, 10).await.err(), refusal);
        assert_eq!(store.draft(account, &draft).await.err(), refusal);
    }

    /// The purge's store calls, each refused like every other call.
    async fn purge_calls_refused(
        store: &SqliteStore,
        account: &AccountId,
        refused: &impl Fn(&str, Option<StoreError>),
    ) {
        use mailtide::commit::DeletionEvidence;
        let at = mailtide::ids::HistoryId(1);
        let deleted = [(MessageId("m".into()), DeletionEvidence::History { at })];
        let recorded = store.record_deleted(account, &deleted, Timestamp(0)).await;
        refused("record_deleted", recorded.err());
        let trash = mailtide::ids::LabelId("TRASH".into());
        let labelled = store.message_ids_labelled(account, &trash, None, 10).await;
        refused("message_ids_labelled", labelled.err());
    }

    /// Reads refuse a schema this build doesn't match as writes do: one
    /// that is behind would fail mid-call, one that is ahead may hold rows
    /// this build would misread. Nothing is created on the way.
    #[tokio::test]
    async fn every_read_and_write_refuses_a_schema_out_of_date() {
        use crate::sql::SCHEMA_VERSION;
        use mailtide::state::SyncState;
        let current = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        current.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        current.track(&account, 1).await.expect("track");
        let snapshot = current
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        let commit = lifecycle_commit(&snapshot, 0, SyncState::Live, None, 0);

        let behind = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        assert_every_call_refused(&behind, &commit, 0).await;
        assert_eq!(
            behind
                .inner
                .text_for_tests(
                    "SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_master WHERE type = 'table'"
                )
                .await
                .expect("tables"),
            "0",
            "no table was created"
        );

        let ahead = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        ahead.migrate().await.expect("migrate");
        ahead
            .inner
            .execute_for_tests(&format!(
                "INSERT INTO mailtide_schema (version) VALUES ({})",
                SCHEMA_VERSION + 1
            ))
            .await
            .expect("a newer build's migration");
        assert_every_call_refused(&ahead, &commit, SCHEMA_VERSION + 1).await;
    }

    /// The check costs one query per store, not one per call: once the
    /// schema was seen current, a clone of the store does not ask again.
    #[tokio::test]
    async fn a_current_schema_is_checked_once() {
        use crate::sql::SCHEMA_VERSION;
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        assert_eq!(store.accounts().await, Ok(Vec::new()));
        store
            .inner
            .execute_for_tests(&format!(
                "INSERT INTO mailtide_schema (version) VALUES ({})",
                SCHEMA_VERSION + 1
            ))
            .await
            .expect("a newer build's migration");
        assert_eq!(store.clone().accounts().await, Ok(Vec::new()), "cached");
        let fresh = SqliteStore {
            inner: crate::sql::SqlStore::clone(&store.inner),
        };
        assert_eq!(fresh.accounts().await, Ok(Vec::new()), "shared by clones");
    }

    /// A commit moving `snapshot`'s account to `sync`, recording a label
    /// listing at `listed`.
    fn lifecycle_commit(
        snapshot: &StoreSnapshot,
        seq: u64,
        sync: mailtide::state::SyncState,
        cursor: Option<mailtide::commit::CursorMove>,
        listed: i64,
    ) -> Commit {
        let now = Timestamp(0);
        Commit {
            id: mailtide::ids::CommitId {
                epoch: snapshot.epoch,
                seq,
            },
            account: snapshot.account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            engine_version: mailtide::ids::ENGINE_VERSION,
            cursor,
            claim: None,
            sync: Some(sync),
            messages: Vec::new(),
            labels: Vec::new(),
            account_ops: vec![mailtide::commit::AccountOp::SetLabelsRefreshedAt(
                Timestamp(listed),
            )],
            job_plan: mailtide::commit::JobPlan {
                priority: mailtide::quota::Priority::Live,
                import_due_at: now,
                draft_import_due_at: now,
                verify_due_at: now,
                cleanup_due_at: now,
                deliver_due_at: now,
                confirm_due_at: now,
                draft_refresh_due_at: now,
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        }
    }

    /// The `sync` column keeps the format earlier builds write and read (the
    /// bare lifecycle); the label refresh time has a column of its own, so an
    /// older build never meets a value it can't parse.
    #[tokio::test]
    async fn the_sync_column_keeps_its_format() {
        use mailtide::reconcile::{ReconcileProgress, ReconcileReason};
        use mailtide::state::SyncState;
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        store.track(&account, 1).await.expect("track");
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        let live = lifecycle_commit(
            &snapshot,
            0,
            SyncState::Live,
            Some(mailtide::commit::CursorMove {
                expected: None,
                to: mailtide::ids::HistoryId(7),
            }),
            5_000,
        );
        assert!(matches!(
            store.apply(&live).await.expect("apply"),
            CommitOutcome::Applied { .. }
        ));
        let column = |name: &str| format!("SELECT {name} FROM mailtide_accounts");
        assert_eq!(
            store
                .inner
                .text_for_tests(&column("sync"))
                .await
                .expect("sync"),
            r#""Live""#
        );
        assert_eq!(
            store
                .inner
                .text_for_tests(&column("CAST(labels_refreshed_at AS TEXT)"))
                .await
                .expect("refreshed"),
            "5000"
        );
        let reconciling = lifecycle_commit(
            &snapshot,
            1,
            SyncState::Reconciling(ReconcileProgress::begin(ReconcileReason::HistoryExpired)),
            None,
            6_000,
        );
        assert!(matches!(
            store.apply(&reconciling).await.expect("apply"),
            CommitOutcome::Applied { .. }
        ));
        assert_eq!(
            store
                .inner
                .text_for_tests(&column("sync"))
                .await
                .expect("sync"),
            r#"{"Reconciling":{"reason":"HistoryExpired","step":"CaptureBaseline"}}"#
        );
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.labels_refreshed_at, Some(Timestamp(6_000)));
    }

    /// Migration 4 adds a nullable column: accounts from version 3 read as
    /// never refreshed. Reverting it (drop the column, forget the version) is
    /// safe: nothing else depends on it, and migrating again restores it.
    #[tokio::test]
    async fn migration_4_is_additive_and_revertible() {
        use crate::sql::{SCHEMA_VERSION, SchemaState, migrations};
        let all = migrations();
        assert_eq!(all[3].version, 4);
        assert_eq!(
            all[3].statements[1..],
            [
                "ALTER TABLE mailtide_accounts ADD COLUMN labels_refreshed_at BIGINT".to_owned(),
                "INSERT INTO mailtide_schema (version) VALUES (4)".to_owned(),
            ]
        );
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        let run = |statements: Vec<String>| {
            let store = &store;
            async move {
                for statement in statements {
                    store
                        .inner
                        .execute_for_tests(&statement)
                        .await
                        .expect("statement");
                }
            }
        };
        run(all[..3].iter().flat_map(|m| m.statements.clone()).collect()).await;
        // A live account as version 3 stored it.
        run(vec![
            "INSERT INTO mailtide_accounts
               (account, epoch, engine_version, cursor, sync, watch_expiration, last_activity,
                cooldown, rng_seed, seq, log_floor, generation)
             VALUES ('a@example.com', 1, 1, 7, '\"Live\"', NULL, NULL, NULL, 0, 0, 0, 1)"
                .to_owned(),
        ])
        .await;
        // Migration 4, and the later ones a current build expects.
        run(all[3..].iter().flat_map(|m| m.statements.clone()).collect()).await;
        let account = AccountId("a@example.com".into());
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.sync, mailtide::state::SyncState::Live);
        assert_eq!(snapshot.labels_refreshed_at, None);
        // The documented downgrade, after reverting the later migrations
        // (label editing's columns) and forgetting the rest (version-only, or
        // an index that migrating again keeps).
        run(later_rollbacks()).await;
        run(vec![
            "DELETE FROM mailtide_schema WHERE version > 4".to_owned(),
            "ALTER TABLE mailtide_accounts DROP COLUMN labels_refreshed_at".to_owned(),
            "DELETE FROM mailtide_schema WHERE version = 4".to_owned(),
        ])
        .await;
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: 3,
                expected: SCHEMA_VERSION
            }
        );
        store.migrate().await.expect("migrate again");
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.cursor, Some(mailtide::ids::HistoryId(7)));
    }

    /// Migration 5 has no statement of its own: it only keeps builds that
    /// can't decode a position inside a commit away from the database.
    /// Reverting it is forgetting the version.
    #[tokio::test]
    async fn migration_5_is_version_only_and_revertible() {
        use crate::sql::{SCHEMA_VERSION, SchemaState, migrations};
        let all = migrations();
        assert_eq!(all[4].version, 5);
        assert_eq!(
            all[4].statements[1..],
            ["INSERT INTO mailtide_schema (version) VALUES (5)".to_owned()]
        );
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        // The documented downgrade, after reverting label editing (its
        // columns) and forgetting the other later migrations (what they add,
        // migrating again keeps).
        for statement in later_rollbacks().into_iter().chain([
            "DELETE FROM mailtide_schema WHERE version > 5".to_owned(),
            "DELETE FROM mailtide_schema WHERE version = 5".to_owned(),
        ]) {
            store
                .inner
                .execute_for_tests(&statement)
                .await
                .expect("revert");
        }
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: 4,
                expected: SCHEMA_VERSION
            }
        );
        store.migrate().await.expect("migrate again");
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Current {
                version: SCHEMA_VERSION
            }
        );
    }

    /// The consumers migration creates an empty table beside an existing
    /// log: the log and its floor are kept, and no consumer is registered.
    /// Reverting it (drop the table, forget the version) loses only the
    /// cursors. Found by its statement: its number is assigned when it
    /// lands.
    #[tokio::test]
    async fn the_consumers_migration_applies_to_an_existing_database() {
        use crate::sql::{SchemaState, migrations};
        let all = migrations();
        let index = all
            .iter()
            .position(|m| {
                m.statements
                    .iter()
                    .any(|s| s.contains("mailtide_consumers"))
            })
            .expect("the consumers migration");
        let version = all[index].version;
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        let run = |statements: Vec<String>| {
            let store = &store;
            async move {
                for statement in statements {
                    store
                        .inner
                        .execute_for_tests(&statement)
                        .await
                        .expect("statement");
                }
            }
        };
        run(all[..index]
            .iter()
            .flat_map(|m| m.statements.clone())
            .collect())
        .await;
        // An account at the previous version: commits 1 to 4, compacted
        // through 2.
        let change = serde_json::to_string(&mailtide::revision::Change::LabelDefinitionsChanged)
            .expect("json");
        run(vec![
            "INSERT INTO mailtide_accounts
               (account, epoch, engine_version, cursor, sync, watch_expiration, last_activity,
                cooldown, rng_seed, seq, log_floor, generation)
             VALUES ('a@example.com', 1, 1, 7, '\"Live\"', NULL, NULL, NULL, 0, 4, 2, 1)"
                .to_owned(),
            format!(
                "INSERT INTO mailtide_changes (account, seq, idx, change)
                 VALUES ('a@example.com', 3, 0, '{change}'), ('a@example.com', 4, 0, '{change}')"
            ),
        ])
        .await;
        run(all[index..]
            .iter()
            .flat_map(|m| m.statements.clone())
            .collect())
        .await;
        let account = AccountId("a@example.com".into());
        let list = store.consumers(&account).await.expect("consumers");
        assert_eq!((list.generation, list.floor), (1, StateSeq(2)));
        assert!(list.cursors.is_empty(), "no cursors");
        match store
            .changes(&account, StateSeq(2).into(), 10)
            .await
            .expect("changes")
        {
            ChangeFeed::Page(page) => assert_eq!(page.changes.len(), 2, "the log is kept"),
            ChangeFeed::TooOld { .. } => panic!("the floor is kept, not raised"),
        }
        assert_eq!(
            store.compact(&account, &Retention::new(Timestamp(0))).await,
            Ok(0),
            "no consumer and no bound: nothing"
        );
        // The documented downgrade, after reverting label editing (its
        // columns) and forgetting the other later migrations.
        run(later_rollbacks()).await;
        run(vec![
            format!("DELETE FROM mailtide_schema WHERE version > {version}"),
            "DROP TABLE mailtide_consumers".to_owned(),
            format!("DELETE FROM mailtide_schema WHERE version = {version}"),
        ])
        .await;
        assert!(matches!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind { applied, .. } if applied == version - 1
        ));
        store.migrate().await.expect("migrate again");
        assert_eq!(
            store.consumers(&account).await.map(|list| list.cursors),
            Ok(Vec::new())
        );
    }

    /// The draft index's migration, and the ones before it.
    fn drafts_migration() -> (Vec<crate::sql::Migration>, crate::sql::Migration) {
        let all = crate::sql::migrations();
        let index = all
            .iter()
            .position(|m| {
                m.statements
                    .iter()
                    .any(|s| s.contains("TABLE IF NOT EXISTS mailtide_drafts"))
            })
            .expect("the draft migration");
        (all[..index].to_vec(), all[index].clone())
    }

    /// SPEC §11's rollback of the draft index migration, as written there.
    fn drafts_rollback() -> Vec<String> {
        let (_, migration) = drafts_migration();
        [
            "DELETE FROM mailtide_jobs WHERE kind = 4",
            "DELETE FROM mailtide_changes WHERE change LIKE '{\"DraftSaved\"%'
                OR change LIKE '{\"DraftRemoved\"%' OR change LIKE '{\"DraftSent\"%'",
            "DROP TABLE mailtide_drafts",
            "ALTER TABLE mailtide_accounts DROP COLUMN drafts_generation",
            "ALTER TABLE mailtide_accounts DROP COLUMN drafts_refreshed_at",
        ]
        .map(str::to_owned)
        .into_iter()
        .chain([format!(
            "DELETE FROM mailtide_schema WHERE version = {}",
            migration.version
        )])
        .collect()
    }

    /// The documented rollbacks of the migrations after message facts, the
    /// latest first: the audit, the draft index, then label editing.
    fn later_rollbacks() -> Vec<String> {
        audit_rollback()
            .into_iter()
            .chain(drafts_rollback())
            .chain(label_editing_rollback())
            .collect()
    }

    /// The draft migration adds the draft index; an account from before
    /// reads as never having listed its drafts. Its rollback leaves a
    /// database a version behind that the build before it reads (no draft
    /// entry in the feed), and migrating again restores it with no draft
    /// rows.
    #[tokio::test]
    async fn the_draft_migration_is_additive_and_revertible() {
        use crate::sql::{SCHEMA_VERSION, SchemaState};
        use mailtide::drafts::{DraftWrite, ListedDraft};
        use mailtide::ids::DraftId;
        let (before, migration) = drafts_migration();
        assert_eq!(migration.version as usize, before.len() + 1);
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        store.track(&account, 1).await.expect("track");
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.drafts_refreshed_at, None);
        let saved = DraftWrite::Saved {
            draft: ListedDraft {
                id: DraftId("r1".into()),
                message: MessageId("m1".into()),
                thread_id: ThreadId("t1".into()),
            },
            tracking_id: "tracking-0123456789".into(),
            created: true,
        };
        store
            .record_draft(&account, &saved, Timestamp(5))
            .await
            .expect("record");
        let refresh = DraftWrite::Refresh { at: Timestamp(6) };
        store
            .record_draft(&account, &refresh, Timestamp(6))
            .await
            .expect("record");
        for statement in audit_rollback().into_iter().chain(drafts_rollback()) {
            store
                .inner
                .execute_for_tests(&statement)
                .await
                .expect("statement");
        }
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: migration.version - 1,
                expected: SCHEMA_VERSION
            }
        );
        assert_eq!(
            store
                .inner
                .text_for_tests("SELECT CAST(COUNT(*) AS TEXT) FROM mailtide_changes")
                .await
                .expect("changes"),
            "0",
            "no entry an older build can't decode"
        );
        store.migrate().await.expect("migrate again");
        assert_eq!(store.drafts(&account, None, 10).await, Ok(Vec::new()));
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.drafts_refreshed_at, None);
    }

    /// Migration 8 is version only: content records written by version 7
    /// read back with no facts, and an older build sees the database as
    /// ahead. The documented rollback (drop the refresh entries, forget the
    /// version) leaves a database version 7 can run, and migrating again
    /// restores it.
    #[tokio::test]
    async fn migration_8_is_version_only_and_revertible() {
        use crate::sql::{SCHEMA_VERSION, SchemaState, migrations};
        let all = migrations();
        assert_eq!(all[7].version, 8);
        assert_eq!(
            all[7].statements[1..],
            ["INSERT INTO mailtide_schema (version) VALUES (8)".to_owned()]
        );
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        let run = |statements: Vec<String>| {
            let store = &store;
            async move {
                for statement in statements {
                    store
                        .inner
                        .execute_for_tests(&statement)
                        .await
                        .expect("statement");
                }
            }
        };
        run(all[..7].iter().flat_map(|m| m.statements.clone()).collect()).await;
        // An account and an imported message as version 7 stored them.
        run(vec![
            "INSERT INTO mailtide_accounts
               (account, epoch, engine_version, cursor, sync, watch_expiration, last_activity,
                cooldown, rng_seed, seq, log_floor, generation)
             VALUES ('a@example.com', 1, 1, 7, '\"Live\"', NULL, NULL, NULL, 0, 1, 0, 1)"
                .to_owned(),
            r#"INSERT INTO mailtide_messages (account, id, thread_id, labels, checkpoint, unverified, content)
               VALUES ('a@example.com', 'm1', 't1', '["INBOX"]', 7, NULL,
                 '{"blob":"a/m1.eml","size":10,"internal_date":0,"headers":{"rfc822_message_id":null,"in_reply_to":null,"references":[],"from":"x@example.com","to":[],"cc":[],"subject":"hi","snippet":null}}')"#
                .to_owned(),
        ])
        .await;
        store.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        let views = store
            .messages(&account, &[MessageId("m1".into())])
            .await
            .expect("messages");
        let content = views[0].content.clone().expect("imported");
        assert_eq!(content.headers.subject.as_deref(), Some("hi"));
        assert_eq!(content.facts, None);
        // The documented downgrade, after reverting label editing (its
        // columns) and forgetting the other later migrations.
        run(later_rollbacks()).await;
        run(vec![
            r#"INSERT INTO mailtide_changes (account, seq, idx, change)
               VALUES ('a@example.com', 1, 0, '{"FactsRefreshed":{"id":"m1","thread_id":"t1"}}')"#
                .to_owned(),
            "DELETE FROM mailtide_schema WHERE version > 8".to_owned(),
            r#"DELETE FROM mailtide_changes WHERE change LIKE '{"FactsRefreshed"%'"#.to_owned(),
            "DELETE FROM mailtide_schema WHERE version = 8".to_owned(),
        ])
        .await;
        assert_eq!(
            store
                .inner
                .text_for_tests("SELECT CAST(COUNT(*) AS TEXT) FROM mailtide_changes")
                .await
                .expect("count"),
            "0"
        );
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: 7,
                expected: SCHEMA_VERSION
            }
        );
        store.migrate().await.expect("migrate again");
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Current {
                version: SCHEMA_VERSION
            }
        );
    }

    /// A stored number out of range is corrupt, never read as another value.
    #[tokio::test]
    async fn a_negative_stored_cursor_is_corrupt() {
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        store.track(&account, 1).await.expect("track");
        store
            .claim(&account, EngineVersion(1))
            .await
            .expect("claim");
        store
            .inner
            .execute_for_tests("UPDATE mailtide_accounts SET cursor = -5")
            .await
            .expect("update");
        match store.claim(&account, EngineVersion(1)).await {
            Err(StoreError::Corrupt(reason)) => assert!(reason.contains("history id"), "{reason}"),
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }

    /// The migration that adds the thread index, by its statement (its
    /// number is assigned when it lands), and the migrations before it.
    fn thread_index_migration() -> (Vec<crate::sql::Migration>, crate::sql::Migration) {
        let all = crate::sql::migrations();
        let index = all
            .iter()
            .position(|m| {
                m.statements
                    .iter()
                    .any(|s| s.contains("mailtide_messages_thread"))
            })
            .expect("the thread index migration");
        (all[..index].to_vec(), all[index].clone())
    }

    /// The label-editing migration, by its statements (its number is
    /// assigned when it lands), and the migrations before it.
    fn label_editing_migration() -> (Vec<crate::sql::Migration>, crate::sql::Migration) {
        let all = crate::sql::migrations();
        let index = all
            .iter()
            .position(|m| m.statements.iter().any(|s| s.contains("COLUMN attrs")))
            .expect("the label-editing migration");
        (all[..index].to_vec(), all[index].clone())
    }

    /// The label-editing migration's documented rollback (SPEC §11).
    fn label_editing_rollback() -> Vec<String> {
        let (_, migration) = label_editing_migration();
        vec![
            "ALTER TABLE mailtide_labels DROP COLUMN attrs".to_owned(),
            "ALTER TABLE mailtide_accounts DROP COLUMN label_generation".to_owned(),
            "ALTER TABLE mailtide_accounts DROP COLUMN deleted_labels".to_owned(),
            format!(
                "DELETE FROM mailtide_schema WHERE version = {}",
                migration.version
            ),
        ]
    }

    /// The label-editing migration adds columns only: a label row from
    /// before it reads with no visibility or colour, an account with no
    /// local label write and nothing remembered as deleted. Its rollback
    /// takes the database back a version, and migrating again restores it.
    #[tokio::test]
    async fn the_label_editing_migration_is_additive_and_revertible() {
        use crate::sql::{SCHEMA_VERSION, SchemaState};
        use mailtide::gmail::{Label, LabelKind};
        use mailtide::ids::LabelId;
        let (before, migration) = label_editing_migration();
        assert_eq!(
            migration.statements[1..],
            [
                "ALTER TABLE mailtide_labels ADD COLUMN attrs TEXT".to_owned(),
                "ALTER TABLE mailtide_accounts ADD COLUMN label_generation BIGINT NOT NULL DEFAULT 0"
                    .to_owned(),
                "ALTER TABLE mailtide_accounts ADD COLUMN deleted_labels TEXT".to_owned(),
                format!(
                    "INSERT INTO mailtide_schema (version) VALUES ({})",
                    migration.version
                ),
            ]
        );
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        run_statements(&store, &before).await;
        // An account and a label as the version before stored them.
        for statement in [
            "INSERT INTO mailtide_accounts
               (account, epoch, engine_version, cursor, sync, watch_expiration, last_activity,
                cooldown, rng_seed, seq, log_floor, generation, labels_refreshed_at)
             VALUES ('a@example.com', 1, 1, 7, '\"Live\"', NULL, NULL, NULL, 0, 0, 0, 1, 5000)",
            "INSERT INTO mailtide_labels (account, id, name, kind)
             VALUES ('a@example.com', 'Label_1', 'Travel', 'user')",
        ] {
            store
                .inner
                .execute_for_tests(statement)
                .await
                .expect("statement");
        }
        store.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        let travel = vec![Label::plain(
            LabelId("Label_1".into()),
            "Travel",
            LabelKind::User,
        )];
        assert_eq!(store.labels(&account).await, Ok(travel.clone()));
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.labels_refreshed_at, Some(Timestamp(5_000)));
        for statement in later_rollbacks() {
            store
                .inner
                .execute_for_tests(&statement)
                .await
                .expect("rollback");
        }
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: migration.version - 1,
                expected: SCHEMA_VERSION
            }
        );
        store.migrate().await.expect("migrate again");
        assert_eq!(store.labels(&account).await, Ok(travel));
    }

    fn audit_migration() -> (Vec<crate::sql::Migration>, crate::sql::Migration) {
        let all = crate::sql::migrations();
        let index = all
            .iter()
            .position(|m| m.statements.iter().any(|s| s.contains("COLUMN audited_at")))
            .expect("the audit migration");
        (all[..index].to_vec(), all[index].clone())
    }

    fn audit_rollback() -> Vec<String> {
        let (_, migration) = audit_migration();
        let statements = vec![
            "UPDATE mailtide_jobs SET state = 'ready' WHERE state = 'deferred'".to_owned(),
            "DROP TABLE mailtide_audit_seen".to_owned(),
            "DROP TABLE mailtide_generation".to_owned(),
            "ALTER TABLE mailtide_labels DROP COLUMN defined_seq".to_owned(),
            "ALTER TABLE mailtide_accounts DROP COLUMN audit_progress".to_owned(),
            "ALTER TABLE mailtide_accounts DROP COLUMN audit_schedule".to_owned(),
            "ALTER TABLE mailtide_accounts DROP COLUMN audited_at".to_owned(),
            format!(
                "DELETE FROM mailtide_schema WHERE version = {}",
                migration.version
            ),
        ];
        // Revert newer migrations before rolling back the audit.
        [
            "DROP INDEX IF EXISTS mailtide_messages_unverified",
            "DROP INDEX IF EXISTS mailtide_messages_pending_content",
            "DELETE FROM mailtide_schema WHERE version = 14",
            "DROP INDEX IF EXISTS mailtide_jobs_message",
            "DELETE FROM mailtide_schema WHERE version = 13",
            "DELETE FROM mailtide_jobs WHERE kind = 5",
            "DELETE FROM mailtide_changes WHERE change LIKE '{\"SubmissionChanged\"%'",
            "DROP TABLE mailtide_send_tokens",
            "DROP TABLE mailtide_submissions",
            "DELETE FROM mailtide_schema WHERE version = 12",
        ]
        .map(str::to_owned)
        .into_iter()
        .chain(statements)
        .collect()
    }

    #[tokio::test]
    async fn the_audit_migration_is_additive_and_revertible() {
        use crate::sql::{SCHEMA_VERSION, SchemaState};
        let (before, migration) = audit_migration();
        assert!(
            migration
                .statements
                .iter()
                .any(|s| s == "ALTER TABLE mailtide_accounts ADD COLUMN audited_at BIGINT")
        );
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        run_statements(&store, &before).await;
        store.inner.execute_for_tests(
            "INSERT INTO mailtide_accounts (account, epoch, engine_version, cursor, sync, rng_seed, seq)
             VALUES ('a@example.com', 1, 1, 7, '\"Live\"', 0, 0)"
        ).await.expect("old account");
        store.migrate().await.expect("migrate");
        store
            .inner
            .execute_for_tests(
                "INSERT INTO mailtide_jobs
                 (account, kind, message, priority, failed_attempts, state, due_at)
                 VALUES ('a@example.com', 1, 'm', 0, 0, 'deferred', 9000)",
            )
            .await
            .expect("deferred job");
        let account = AccountId("a@example.com".into());
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.audited_at, None);
        assert_eq!(snapshot.audit_progress, None);
        assert_eq!(
            snapshot.audit_schedule,
            mailtide::audit::AuditSchedule::default()
        );
        for statement in audit_rollback() {
            store
                .inner
                .execute_for_tests(&statement)
                .await
                .expect("rollback");
        }
        assert_eq!(
            store
                .inner
                .text_for_tests("SELECT state || ':' || CAST(due_at AS TEXT) FROM mailtide_jobs")
                .await
                .expect("job after rollback"),
            "ready:9000"
        );
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: migration.version - 1,
                expected: SCHEMA_VERSION,
            }
        );
        store.migrate().await.expect("migrate again");
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        assert_eq!(snapshot.cursor, Some(mailtide::ids::HistoryId(7)));
    }

    async fn run_statements(store: &SqliteStore, migrations: &[crate::sql::Migration]) {
        for statement in migrations.iter().flat_map(|m| &m.statements) {
            store
                .inner
                .execute_for_tests(statement)
                .await
                .expect("statement");
        }
    }

    /// Two threads, one with a draft, a message awaiting import and a
    /// pending action; returns the views of both.
    async fn populate(store: &SqliteStore) -> Vec<ThreadView> {
        use mailtide::gmail::{HeaderFacts, MessageObservation};
        use mailtide::ids::{BlobRef, HistoryId};
        use mailtide::labels::set;
        let account = AccountId("a@example.com".into());
        store.track(&account, 1).await.expect("track");
        let snapshot = store
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        let mut commit = lifecycle_commit(
            &snapshot,
            0,
            mailtide::state::SyncState::Live,
            Some(mailtide::commit::CursorMove {
                expected: None,
                to: HistoryId(7),
            }),
            0,
        );
        let observation = |thread: &str, id: &str, labels: &[&str]| MessageObservation {
            id: MessageId(id.into()),
            thread_id: ThreadId(thread.into()),
            labels: set(labels.iter().copied()),
            checkpoint: HistoryId(1),
        };
        let import = |thread: &str, id: &str, labels: &[&str], date: i64| {
            mailtide::commit::MessageOp::MarkImported {
                observation: observation(thread, id, labels),
                blob: BlobRef(format!("{id}.eml")),
                size: 10,
                internal_date: Timestamp(date),
                headers: Box::new(HeaderFacts {
                    from: Some(format!("{id}@example.com")),
                    ..HeaderFacts::default()
                }),
                facts: None,
            }
        };
        commit.messages = vec![
            import("t1", "a", &["INBOX"], 20),
            import("t1", "b", &["INBOX", "UNREAD"], 10),
            mailtide::commit::MessageOp::Observe(observation("t1", "c", &["INBOX"])),
            import("t1", "d", &["DRAFT"], 30),
            import("t2", "e", &["INBOX"], 5),
        ];
        assert!(matches!(
            store.apply(&commit).await.expect("apply"),
            CommitOutcome::Applied { .. }
        ));
        store
            .admit(
                &account,
                &ActionRequest::Thread {
                    id: ThreadId("t2".into()),
                    action: mailtide::outbox::Action::Archive,
                },
                Timestamp(0),
            )
            .await
            .expect("admit");
        views(store).await
    }

    async fn views(store: &SqliteStore) -> Vec<ThreadView> {
        store
            .threads(
                &AccountId("a@example.com".into()),
                &[ThreadId("t1".into()), ThreadId("t2".into())],
            )
            .await
            .expect("threads")
    }

    async fn has_thread_index(store: &SqliteStore) -> bool {
        store
            .inner
            .text_for_tests(
                "SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_master
                 WHERE type = 'index' AND name = 'mailtide_messages_thread'",
            )
            .await
            .expect("index count")
            == "1"
    }

    /// The documented rollback (SPEC §11) takes a populated database back to
    /// the previous version and loses nothing; migrating again restores the
    /// index, and the views read the same.
    #[tokio::test]
    async fn the_thread_index_migration_applies_to_a_populated_database() {
        use crate::sql::{SCHEMA_VERSION, SchemaState};
        let (_, migration) = thread_index_migration();
        assert_eq!(
            migration.statements[1..],
            [
                "CREATE INDEX IF NOT EXISTS mailtide_messages_thread ON mailtide_messages (account, thread_id, id)"
                    .to_owned(),
                format!(
                    "INSERT INTO mailtide_schema (version) VALUES ({})",
                    migration.version
                ),
            ]
        );
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        let read = populate(&store).await;
        assert_eq!(read.len(), 2);
        assert_eq!(read[0].message_count, 3);
        assert_eq!(read[1].labels.len(), 0, "the archive overlays");
        // After reverting label editing (its columns) and forgetting the
        // other later migrations (what they add, migrating again keeps).
        for statement in later_rollbacks().into_iter().chain([
            format!(
                "DELETE FROM mailtide_schema WHERE version > {}",
                migration.version
            ),
            "DROP INDEX mailtide_messages_thread".to_owned(),
            format!(
                "DELETE FROM mailtide_schema WHERE version = {}",
                migration.version
            ),
        ]) {
            store
                .inner
                .execute_for_tests(&statement)
                .await
                .expect("rollback");
        }
        assert!(!has_thread_index(&store).await);
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Behind {
                applied: migration.version - 1,
                expected: SCHEMA_VERSION
            }
        );
        store.migrate().await.expect("migrate");
        assert!(has_thread_index(&store).await);
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Current {
                version: SCHEMA_VERSION
            }
        );
        assert_eq!(views(&store).await, read);
    }

    /// The thread read and the admission lookup search the thread index
    /// instead of reading every row of the account.
    #[tokio::test]
    async fn thread_reads_and_thread_actions_use_the_thread_index() {
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        populate(&store).await;
        for (statement, binds) in [
            (
                crate::sql::thread_rows(2),
                vec!["a@example.com", "t1", "t2"],
            ),
            (
                crate::sql::THREAD_MEMBERS.to_owned(),
                vec!["a@example.com", "t1"],
            ),
        ] {
            let plan = store
                .inner
                .plan_for_tests(&statement, &binds)
                .await
                .expect("plan");
            let messages: Vec<&String> = plan
                .iter()
                .filter(|step| step.contains(" m ") || step.contains("mailtide_messages"))
                .collect();
            assert!(
                messages
                    .iter()
                    .any(|step| step.contains("mailtide_messages_thread")),
                "{statement}: {plan:?}"
            );
            assert!(
                messages.iter().all(|step| !step.starts_with("SCAN")
                    && !step.contains("sqlite_autoindex_mailtide_messages")),
                "{statement}: {plan:?}"
            );
        }
    }

    /// A host that built the index itself (on Postgres, `CREATE INDEX
    /// CONCURRENTLY` under the same name) runs the migration as a no-op.
    #[tokio::test]
    async fn the_index_a_host_created_beforehand_is_kept() {
        use crate::sql::{SCHEMA_VERSION, SchemaState};
        let (before, _) = thread_index_migration();
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        run_statements(&store, &before).await;
        store
            .inner
            .execute_for_tests(
                "CREATE INDEX mailtide_messages_thread ON mailtide_messages (account, thread_id, id)",
            )
            .await
            .expect("the host's index");
        let host_sql = store
            .inner
            .text_for_tests("SELECT sql FROM sqlite_master WHERE name = 'mailtide_messages_thread'")
            .await
            .expect("sql");
        store.migrate().await.expect("migrate");
        assert_eq!(
            store.inner.schema().await.expect("schema"),
            SchemaState::Current {
                version: SCHEMA_VERSION
            }
        );
        assert!(has_thread_index(&store).await);
        assert_eq!(
            store
                .inner
                .text_for_tests(
                    "SELECT sql FROM sqlite_master WHERE name = 'mailtide_messages_thread'",
                )
                .await
                .expect("sql"),
            host_sql
        );
        let read = populate(&store).await;
        assert_eq!(read.len(), 2);
        assert_eq!(views(&store).await, read);
    }

    #[tokio::test]
    async fn sqlite_connect_rejects_postgres_urls() {
        assert!(matches!(
            SqliteStore::connect("postgres://user:pass@localhost/db").await,
            Err(StoreError::Misconfigured(_))
        ));
        assert!(matches!(
            SqliteStore::connect("postgresql://user:pass@localhost/db").await,
            Err(StoreError::Misconfigured(_))
        ));
    }

    #[tokio::test]
    async fn migration_13_adds_jobs_message_index_used_by_lookups() {
        use crate::sql::SCHEMA_VERSION;
        const { assert!(SCHEMA_VERSION >= 13) };
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        assert_eq!(
            store
                .inner
                .text_for_tests(
                    "SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_master
                     WHERE type = 'index' AND name = 'mailtide_jobs_message'",
                )
                .await
                .expect("index count"),
            "1"
        );
        let plan = store
            .inner
            .plan_for_tests(
                "SELECT kind, message, priority, failed_attempts, state, due_at, attempt, failure
                 FROM mailtide_jobs WHERE account = $1 AND message = $2",
                &["a@example.com", "m1"],
            )
            .await
            .expect("plan");
        assert!(
            plan.iter()
                .any(|step| step.contains("mailtide_jobs_message")),
            "{plan:?}"
        );
    }

    #[tokio::test]
    async fn migration_14_adds_partial_message_indexes_used_by_status_and_head() {
        use crate::sql::SCHEMA_VERSION;
        assert_eq!(SCHEMA_VERSION, 14);
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        for index in [
            "mailtide_messages_pending_content",
            "mailtide_messages_unverified",
        ] {
            assert_eq!(
                store
                    .inner
                    .text_for_tests(&format!(
                        "SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_master
                         WHERE type = 'index' AND name = '{index}'"
                    ))
                    .await
                    .expect("index count"),
                "1",
                "{index}"
            );
        }
        let pending_plan = store
            .inner
            .plan_for_tests(
                "SELECT COUNT(*) FROM mailtide_messages WHERE account = $1 AND content IS NULL",
                &["a@example.com"],
            )
            .await
            .expect("pending plan");
        assert!(
            pending_plan
                .iter()
                .any(|step| step.contains("mailtide_messages_pending_content")),
            "{pending_plan:?}"
        );
        let unverified_plan = store
            .inner
            .plan_for_tests(
                "SELECT COUNT(*) FROM mailtide_messages WHERE account = $1 AND unverified IS NOT NULL",
                &["a@example.com"],
            )
            .await
            .expect("unverified plan");
        assert!(
            unverified_plan
                .iter()
                .any(|step| step.contains("mailtide_messages_unverified")),
            "{unverified_plan:?}"
        );
        let exists_plan = store
            .inner
            .plan_for_tests(
                "SELECT CAST(CASE WHEN EXISTS(SELECT 1 FROM mailtide_messages WHERE account = $1 AND content IS NULL) THEN 1 ELSE 0 END AS BIGINT) AS has_pending",
                &["a@example.com"],
            )
            .await
            .expect("exists plan");
        assert!(
            exists_plan
                .iter()
                .any(|step| step.contains("mailtide_messages_pending_content")),
            "{exists_plan:?}"
        );
    }

    #[tokio::test]
    async fn noop_track_does_not_bump_global_generation_and_status_counts_match() {
        let store = SqliteStore::connect("sqlite::memory:")
            .await
            .expect("store");
        store.migrate().await.expect("migrate");
        let account = AccountId("a@example.com".into());
        let first = store.track_new(&account).await.expect("track_new");
        assert!(matches!(
            first,
            mailtide::status::TrackOutcome::Tracked { .. }
        ));
        let gen_before = store
            .inner
            .text_for_tests(
                "SELECT CAST(generation AS TEXT) FROM mailtide_generation WHERE singleton = 1",
            )
            .await
            .expect("gen before");
        assert_eq!(
            store.track_new(&account).await.expect("track_new noop"),
            mailtide::status::TrackOutcome::AlreadyTracked
        );
        assert_eq!(
            store
                .track(&account, 9_999_999_999_999_999)
                .await
                .expect("track noop"),
            mailtide::status::TrackOutcome::AlreadyTracked
        );
        let gen_after = store
            .inner
            .text_for_tests(
                "SELECT CAST(generation AS TEXT) FROM mailtide_generation WHERE singleton = 1",
            )
            .await
            .expect("gen after");
        assert_eq!(
            gen_before, gen_after,
            "no-op track must not bump mailtide_generation"
        );

        // Status on an empty tracked account returns 0 counts (COALESCE handles NULL SUM).
        let empty_status = store
            .status(&account)
            .await
            .expect("status")
            .expect("tracked");
        assert_eq!(empty_status.messages, 0);
        assert_eq!(empty_status.pending_imports, 0);
        assert_eq!(empty_status.unverified, 0);
        assert_eq!(empty_status.jobs, mailtide::status::JobCounts::default());

        // Populate messages + multi-intent thread + jobs and verify status & threads.
        let _ = populate(&store).await;
        let status = store
            .status(&account)
            .await
            .expect("status")
            .expect("tracked");
        assert_eq!(status.messages, 5);
        assert_eq!(status.pending_imports, 1);
        assert!(status.jobs.ready >= 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_track_new_increments_generation_once() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let path = std::env::temp_dir().join(format!(
            "mailtide-track-race-{}-{nanos}.db",
            std::process::id()
        ));
        let url = format!("sqlite://{}?mode=rwc", path.display());
        let store = SqliteStore::connect(&url).await.expect("store");
        store.migrate().await.expect("migrate");

        let gen_before: u64 = store
            .inner
            .text_for_tests(
                "SELECT CAST(generation AS TEXT) FROM mailtide_generation WHERE singleton = 1",
            )
            .await
            .expect("gen before")
            .parse()
            .expect("u64");

        let account = AccountId("race@example.com".into());
        let mut handles = Vec::new();
        for _ in 0..8 {
            let store = store.clone();
            let account = account.clone();
            handles.push(tokio::spawn(async move {
                store.track_new(&account).await.expect("track_new")
            }));
        }

        let mut tracked = Vec::new();
        let mut already = 0usize;
        for handle in handles {
            match handle.await.expect("join") {
                mailtide::status::TrackOutcome::Tracked { generation } => tracked.push(generation),
                mailtide::status::TrackOutcome::AlreadyTracked => already += 1,
            }
        }
        assert_eq!(tracked, vec![gen_before + 1]);
        assert_eq!(already, 7);

        let gen_after: u64 = store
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
            "concurrent track_new must increment mailtide_generation by exactly 1"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }
}
