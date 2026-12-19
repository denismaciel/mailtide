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
}
