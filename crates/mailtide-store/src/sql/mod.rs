//! Shared SQL backend for Postgres and `SQLite`.
//!
//! Both backends run the same SQL through `sqlx::Any`. Differences are kept
//! to small dialect helpers ([`SqlStore::lock_suffix`], [`SqlStore::c_collate`],
//! `BEGIN IMMEDIATE` + WAL mode on `SQLite`) and the connection pool setup:
//! Postgres uses `FOR UPDATE` on the account row and a connection pool;
//! `SQLite` uses a single connection per store and serializes writers with
//! `BEGIN IMMEDIATE`.
//!
//! Every commit loads only the rows it can touch into a partial
//! [`AccountMirror`], runs [`AccountMirror::apply`] so the rules live in one
//! place, and writes back what changed.

mod audit;
mod drafts;
mod feed;
mod load;
mod migrations;
mod queries;
mod submissions;
mod write;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use mailtide::audit::{AuditOutcome, AuditRequest};
use mailtide::commit::{Commit, CommitOutcome, DeletionEvidence, LabelOp};
use mailtide::drafts::{DraftRecorded, DraftView, DraftWrite};
use mailtide::gmail::Label;
use mailtide::ids::{
    AccountId, DraftId, EngineVersion, Epoch, LabelId, MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{AttemptId, ClaimOutcome, JobKind, Prioritised};
use mailtide::mirror::{FactsUpdate, Located, MessageView};
use mailtide::outbox::ActionRequest;
use mailtide::quota::Priority;
use mailtide::reconcile::ListScope;
use mailtide::revision::{
    AckOutcome, ChangeFeed, ConsumerList, ConsumerName, FeedCursor, FeedPosition, Retention,
};
use mailtide::state::StoreSnapshot;
use mailtide::status::{AccountHead, AccountStatus, ForgetOutcome, ResumeOutcome, TrackOutcome};
use mailtide::submission::{
    SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite, SubmissionWritten,
};
use mailtide::thread::ThreadView;
#[cfg(test)]
use sqlx::AssertSqlSafe;
use sqlx::pool::PoolOptions;
use sqlx::{Any, Pool, Row, Transaction};

type AnyPool = Pool<Any>;

use crate::StoreError;
use crate::config::{Connect, DatabaseUrl, PoolConfig};

#[cfg(test)]
pub(crate) use drafts::drafts_for_threads_sql;
pub use migrations::{Dialect, Migration, SCHEMA_VERSION, SchemaState, migrations, migrations_for};
#[cfg(test)]
pub(crate) use queries::{THREAD_MEMBERS, thread_rows};

/// A store in a SQL database.
#[derive(Debug, Clone)]
pub struct SqlStore {
    pool: AnyPool,
    dialect: Dialect,
    /// Whether this store points at a file-backed `SQLite` database (eligible
    /// for WAL mode during `migrate()`).
    sqlite_file: bool,
    /// Set once the schema was seen current; shared by clones.
    schema_current: Arc<AtomicBool>,
}

fn unavailable(error: &sqlx::Error) -> StoreError {
    StoreError::Unavailable(error.to_string())
}

fn corrupt(what: &str, error: impl std::fmt::Display) -> StoreError {
    StoreError::Corrupt(format!("{what}: {error}"))
}

/// A number as the database stores it (`BIGINT`). A value that doesn't fit
/// fails the operation: storing a different number would silently move a
/// cursor or a checkpoint.
fn int(field: &str, value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| corrupt(field, format!("{value} exceeds BIGINT")))
}

/// A stored number back; a negative one is corrupt, never zero.
fn uint(field: &str, value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| corrupt(field, format!("negative value {value}")))
}

fn json<T: serde::Serialize>(value: &T) -> Result<String, StoreError> {
    serde_json::to_string(value).map_err(|e| corrupt("encode", e))
}

fn parse<T: serde::de::DeserializeOwned>(what: &str, text: &str) -> Result<T, StoreError> {
    serde_json::from_str(text).map_err(|e| corrupt(what, e))
}

// Column encodings shared by reads and writes.

/// A job's kind and message key; an account-level job's key is empty.
fn kind_code(kind: &JobKind) -> (i64, &str) {
    match kind {
        JobKind::Import(id) => (0, id.0.as_str()),
        JobKind::Verify(id) => (1, id.0.as_str()),
        JobKind::BlobCleanup(id) => (2, id.0.as_str()),
        JobKind::Deliver(id) => (3, id.0.as_str()),
        JobKind::RefreshDrafts => (4, ""),
        JobKind::SendSubmissions => (5, ""),
    }
}

fn kind_from(code: i64, message: String) -> Result<JobKind, StoreError> {
    let id = MessageId(message);
    match code {
        0 => Ok(JobKind::Import(id)),
        1 => Ok(JobKind::Verify(id)),
        2 => Ok(JobKind::BlobCleanup(id)),
        3 => Ok(JobKind::Deliver(id)),
        4 if id.0.is_empty() => Ok(JobKind::RefreshDrafts),
        5 if id.0.is_empty() => Ok(JobKind::SendSubmissions),
        other => Err(corrupt("job kind", other)),
    }
}

fn priority_code(priority: Priority) -> i64 {
    match priority {
        Priority::Backfill => 0,
        Priority::Live => 1,
        Priority::Foreground => 2,
    }
}

fn priority_from(code: i64) -> Result<Priority, StoreError> {
    match code {
        0 => Ok(Priority::Backfill),
        1 => Ok(Priority::Live),
        2 => Ok(Priority::Foreground),
        other => Err(corrupt("job priority", other)),
    }
}

fn scope_code(scope: &ListScope) -> String {
    match scope {
        ListScope::All => "*".to_owned(),
        ListScope::Label(label) => format!("label:{}", label.0),
    }
}

fn scope_from(text: &str) -> Result<ListScope, StoreError> {
    match text {
        "*" => Ok(ListScope::All),
        other => other
            .strip_prefix("label:")
            .map(|label| ListScope::Label(LabelId(label.to_owned())))
            .ok_or_else(|| corrupt("seen scope", other)),
    }
}

impl SqlStore {
    /// Open a store at `url` with `pool` limits (Postgres only; `SQLite`
    /// always uses one connection, opened eagerly).
    pub async fn connect(url: &DatabaseUrl, pool: &PoolConfig) -> Result<Self, StoreError> {
        sqlx::any::install_default_drivers();
        let (dialect, options, connect) = match url {
            // One connection: SQLite serializes writers, and an in-memory
            // database lives only as long as its connection.
            DatabaseUrl::SqliteMemory(_) | DatabaseUrl::SqliteFile(_) => (
                Dialect::Sqlite,
                PoolOptions::<Any>::new()
                    .max_connections(1)
                    .min_connections(1)
                    .idle_timeout(None)
                    .max_lifetime(None),
                Connect::Eager,
            ),
            DatabaseUrl::Postgres(_) => (
                Dialect::Postgres,
                PoolOptions::<Any>::new()
                    .max_connections(pool.max_connections())
                    .min_connections(pool.min_connections())
                    .acquire_timeout(pool.acquire_timeout())
                    .idle_timeout(pool.idle_timeout())
                    .max_lifetime(pool.max_lifetime()),
                pool.connect(),
            ),
        };
        let sqlite_file = matches!(url, DatabaseUrl::SqliteFile(_));
        let pool = match connect {
            Connect::Lazy => options.connect_lazy(url.as_str()),
            Connect::Eager => options.connect(url.as_str()).await,
        }
        .map_err(|e| unavailable(&e))?;
        if dialect == Dialect::Sqlite {
            // Set busy_timeout explicitly on the single eager SQLite connection
            // rather than relying on sqlx's internal default.
            sqlx::query("PRAGMA busy_timeout = 5000")
                .execute(&pool)
                .await
                .map_err(|e| unavailable(&e))?;
        }
        Ok(Self {
            pool,
            dialect,
            sqlite_file,
            schema_current: Arc::default(),
        })
    }

    /// Whether this store connects to a file-backed `SQLite` database.
    #[must_use]
    pub fn is_sqlite_file(&self) -> bool {
        self.sqlite_file
    }

    /// Close all pooled database connections cleanly (including checkpointing
    /// and closing file-backed `SQLite` WAL handles).
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Whether the database answers within the pool's acquire timeout.
    pub async fn ping(&self) -> Result<(), StoreError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(|e| unavailable(&e))
    }

    /// The text a query's first column holds in its first row (tests only).
    #[cfg(test)]
    pub(crate) async fn text_for_tests(&self, query: &str) -> Result<String, StoreError> {
        let row = sqlx::query(AssertSqlSafe(query.to_owned()))
            .fetch_one(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
        row.try_get(0).map_err(|e| corrupt("text", e))
    }

    /// The steps of `SQLite`'s plan for `statement` with `binds` (tests only).
    #[cfg(test)]
    pub(crate) async fn plan_for_tests(
        &self,
        statement: &str,
        binds: &[&str],
    ) -> Result<Vec<String>, StoreError> {
        let mut query = sqlx::query(AssertSqlSafe(format!("EXPLAIN QUERY PLAN {statement}")));
        for bind in binds {
            query = query.bind(*bind);
        }
        query
            .fetch_all(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?
            .iter()
            .map(|row| row.try_get("detail").map_err(|e| corrupt("detail", e)))
            .collect()
    }

    /// Postgres `EXPLAIN (FORMAT TEXT)` output for `statement` (tests only).
    #[cfg(test)]
    pub(crate) async fn pg_explain_for_tests(&self, statement: &str) -> Result<String, StoreError> {
        let rows = sqlx::query(AssertSqlSafe(format!("EXPLAIN (FORMAT TEXT) {statement}")))
            .fetch_all(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
        let lines = rows
            .iter()
            .map(|row| row.try_get::<String, _>(0).map_err(|e| corrupt("plan", e)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(lines.join("\n"))
    }

    /// Run one statement (tests only).
    #[cfg(test)]
    pub(crate) async fn execute_for_tests(&self, statement: &str) -> Result<(), StoreError> {
        sqlx::query(AssertSqlSafe(statement.to_owned()))
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(|e| unavailable(&e))
    }

    /// Raw `(id, content)` pairs for every message of `account` in id order (tests only).
    #[cfg(test)]
    pub(crate) async fn raw_contents_for_tests(
        &self,
        account: &AccountId,
    ) -> Result<Vec<(String, Option<String>)>, StoreError> {
        let c = self.c_collate();
        let sql =
            format!("SELECT id, content FROM mailtide_messages WHERE account = $1 ORDER BY id{c}");
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(account.as_str())
            .fetch_all(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
        rows.iter()
            .map(|row| {
                Ok((
                    row.try_get("id").map_err(|e| corrupt("id", e))?,
                    row.try_get("content").map_err(|e| corrupt("content", e))?,
                ))
            })
            .collect()
    }

    /// Delete every row (tests only).
    #[cfg(test)]
    pub(crate) async fn reset_for_tests(&self) -> Result<(), StoreError> {
        for table in [
            "mailtide_accounts",
            "mailtide_messages",
            "mailtide_tombstones",
            "mailtide_jobs",
            "mailtide_seen",
            "mailtide_audit_seen",
            "mailtide_labels",
            "mailtide_intents",
            "mailtide_changes",
            "mailtide_consumers",
            "mailtide_drafts",
            "mailtide_submissions",
            "mailtide_send_tokens",
        ] {
            // Table names are constants, never input.
            sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
                .execute(&self.pool)
                .await
                .map_err(|e| unavailable(&e))?;
        }
        Ok(())
    }

    fn lock_suffix(&self) -> &'static str {
        match self.dialect {
            Dialect::Postgres => " FOR UPDATE",
            Dialect::Sqlite => "",
        }
    }

    /// Byte-wise UTF-8 collation clause for keyset and tie-breaking text
    /// ordering on Postgres (where the database locale may be e.g.
    /// `en_US.UTF8`). `SQLite` already uses binary (`BINARY`) collation and
    /// rejects `COLLATE "C"`.
    pub(super) fn c_collate(&self) -> &'static str {
        match self.dialect {
            Dialect::Postgres => r#" COLLATE "C""#,
            Dialect::Sqlite => "",
        }
    }

    async fn begin(&self) -> Result<Transaction<'static, Any>, StoreError> {
        match self.dialect {
            Dialect::Postgres => self.pool.begin().await.map_err(|e| unavailable(&e)),
            Dialect::Sqlite => self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| unavailable(&e)),
        }
    }

    /// Begin a read-only transaction with snapshot isolation (`REPEATABLE READ
    /// READ ONLY` on Postgres; deferred read transaction on `SQLite`).
    async fn begin_read_snapshot(&self) -> Result<Transaction<'static, Any>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| unavailable(&e))?;
        if self.dialect == Dialect::Postgres {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
        Ok(tx)
    }

    async fn count(
        &self,
        tx: &mut Transaction<'static, Any>,
        sql: &'static str,
        account: &AccountId,
    ) -> Result<u64, StoreError> {
        let row = sqlx::query(sql)
            .bind(account.as_str())
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
        let n: i64 = row.try_get("n").map_err(|e| corrupt("count", e))?;
        uint("count", n)
    }
}

/// Ids per `IN (...)` query when reading views and feed content (well under
/// every backend's bind-parameter limit).
const VIEW_CHUNK: usize = 500;

/// Ids per `IN (...)` query when loading the rows a commit touches: a label
/// removal can touch every row of the account, and each query is a round
/// trip (under every backend's bind-parameter limit: `SQLite`'s is 32,766).
const LOAD_CHUNK: usize = 2_000;

/// Rows per multi-row `INSERT` when writing a commit's rows and feed entries
/// (six or three bound values each). Larger statements cost `SQLite` more
/// than they save it: 2,000 rows each took a 50,000-row label removal from
/// 1.6 s to 3.5 s (`examples/label_removal.rs`).
const WRITE_CHUNK: usize = 500;

impl crate::Store for SqlStore {
    async fn track(
        &self,
        account: &AccountId,
        generation: u64,
    ) -> Result<TrackOutcome, StoreError> {
        Self::track(self, account, generation).await
    }

    async fn track_new(&self, account: &AccountId) -> Result<TrackOutcome, StoreError> {
        self.track_with(account, None).await
    }

    async fn claim(
        &self,
        account: &AccountId,
        version: EngineVersion,
    ) -> Result<StoreSnapshot, StoreError> {
        Self::claim(self, account, version).await
    }

    async fn apply(&self, commit: &Commit) -> Result<CommitOutcome, StoreError> {
        Self::apply(self, commit).await
    }

    async fn advance_audit(&self, request: &AuditRequest) -> Result<AuditOutcome, StoreError> {
        Self::advance_audit(self, request).await
    }

    async fn claim_jobs(
        &self,
        account: &AccountId,
        guard: (Epoch, u64),
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
        floor: Priority,
    ) -> Result<ClaimOutcome, StoreError> {
        Self::claim_jobs(self, account, guard, limit, now, attempt, floor).await
    }

    async fn changes(
        &self,
        account: &AccountId,
        since: FeedCursor,
        limit: u32,
    ) -> Result<ChangeFeed, StoreError> {
        Self::changes(self, account, since, limit).await
    }

    async fn compact(&self, account: &AccountId, retention: &Retention) -> Result<u64, StoreError> {
        self.compact_op(account, retention).await
    }

    async fn ack(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
        at: FeedPosition,
        now: Timestamp,
    ) -> Result<AckOutcome, StoreError> {
        self.ack_op(account, consumer, at, now).await
    }

    async fn consumers(&self, account: &AccountId) -> Result<ConsumerList, StoreError> {
        self.consumers_op(account).await
    }

    async fn drop_consumer(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
    ) -> Result<bool, StoreError> {
        self.drop_consumer_op(account, consumer).await
    }

    async fn message_ids(
        &self,
        account: &AccountId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        self.message_ids_op(account, after, limit).await
    }

    async fn account_head(&self, account: &AccountId) -> Result<Option<AccountHead>, StoreError> {
        self.account_head_op(account).await
    }

    async fn status(&self, account: &AccountId) -> Result<Option<AccountStatus>, StoreError> {
        self.status_op(account).await
    }

    async fn accounts(&self) -> Result<Vec<AccountId>, StoreError> {
        self.accounts_op().await
    }

    async fn resume(
        &self,
        account: &AccountId,
        now: Timestamp,
    ) -> Result<ResumeOutcome, StoreError> {
        self.resume_op(account, now).await
    }

    async fn forget(&self, account: &AccountId) -> Result<ForgetOutcome, StoreError> {
        self.forget_op(account).await
    }

    async fn admit(
        &self,
        account: &AccountId,
        request: &ActionRequest,
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        self.admit_op(account, request, now).await
    }

    async fn refresh_facts(
        &self,
        account: &AccountId,
        updates: &[FactsUpdate],
    ) -> Result<u32, StoreError> {
        self.refresh_facts_op(account, updates).await
    }

    async fn prioritise(
        &self,
        account: &AccountId,
        ids: &[MessageId],
        now: Timestamp,
    ) -> Result<Prioritised, StoreError> {
        self.prioritise_op(account, ids, now).await
    }

    async fn record_deleted(
        &self,
        account: &AccountId,
        deletions: &[(MessageId, DeletionEvidence)],
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        self.record_deleted_op(account, deletions, now).await
    }

    async fn message_ids_labelled(
        &self,
        account: &AccountId,
        label: &LabelId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        self.message_ids_labelled_op(account, label, after, limit)
            .await
    }

    async fn messages(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<MessageView>, StoreError> {
        self.messages_op(account, ids).await
    }

    async fn threads(
        &self,
        account: &AccountId,
        ids: &[ThreadId],
    ) -> Result<Vec<ThreadView>, StoreError> {
        self.threads_op(account, ids).await
    }

    async fn locate(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<(MessageId, Located)>, StoreError> {
        self.locate_op(account, ids).await
    }

    async fn labels(&self, account: &AccountId) -> Result<Vec<Label>, StoreError> {
        self.labels_op(account).await
    }

    async fn user_labels_oldest_first(
        &self,
        account: &AccountId,
    ) -> Result<Vec<LabelId>, StoreError> {
        self.user_labels_oldest_first_op(account).await
    }

    async fn record_label(&self, account: &AccountId, op: &LabelOp) -> Result<(), StoreError> {
        Self::record_label(self, account, op).await
    }

    async fn label_generation(&self, account: &AccountId) -> Result<u64, StoreError> {
        Self::label_generation(self, account).await
    }

    async fn record_draft(
        &self,
        account: &AccountId,
        write: &DraftWrite,
        now: Timestamp,
    ) -> Result<DraftRecorded, StoreError> {
        Self::record_draft(self, account, write, now).await
    }

    async fn write_submission(
        &self,
        account: &AccountId,
        generation: u64,
        write: &SubmissionWrite,
        now: Timestamp,
    ) -> Result<SubmissionWritten, StoreError> {
        Self::write_submission(self, account, generation, write, now).await
    }

    async fn submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<SubmissionRow>, StoreError> {
        Self::submission(self, account, key).await
    }

    async fn submissions(
        &self,
        account: &AccountId,
        after: Option<&SubmissionKey>,
        states: &[SubmissionState],
        limit: u32,
    ) -> Result<Vec<SubmissionRow>, StoreError> {
        Self::submissions(self, account, after, states, limit).await
    }

    async fn drafts(
        &self,
        account: &AccountId,
        after: Option<&DraftId>,
        limit: u32,
    ) -> Result<Vec<DraftView>, StoreError> {
        self.draft_views(account, after, None, limit).await
    }

    async fn draft(
        &self,
        account: &AccountId,
        id: &DraftId,
    ) -> Result<Option<DraftView>, StoreError> {
        Ok(self
            .draft_views(account, None, Some(id), 1)
            .await?
            .into_iter()
            .next())
    }

    async fn drafts_for_threads(
        &self,
        account: &AccountId,
        thread_ids: &[ThreadId],
    ) -> Result<Vec<DraftView>, StoreError> {
        self.draft_views_for_threads(account, thread_ids).await
    }
}
