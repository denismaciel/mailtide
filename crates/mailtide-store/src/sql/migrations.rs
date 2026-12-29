//! SQL schema migrations and schema-state checks.

use std::sync::atomic::Ordering;

use sqlx::Row;

use crate::StoreError;

use super::{SqlStore, corrupt, unavailable};

/// Which database the URL points at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    /// Postgres: account rows are locked with `FOR UPDATE`.
    Postgres,
    /// `SQLite`: one connection serializes everything.
    Sqlite,
}

/// Schema migrations, in order; `mailtide_schema` records which ran. Never
/// edit a released migration: append a new one. Table names are prefixed so
/// the schema can live inside a host's database.
const MIGRATIONS: &[&[&str]] = &[&[
    "CREATE TABLE IF NOT EXISTS mailtide_accounts (
        account TEXT PRIMARY KEY, epoch BIGINT NOT NULL, engine_version BIGINT NOT NULL,
        cursor BIGINT, sync TEXT NOT NULL, watch_expiration BIGINT, last_activity BIGINT,
        cooldown TEXT, rng_seed BIGINT NOT NULL, seq BIGINT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS mailtide_messages (
        account TEXT NOT NULL, id TEXT NOT NULL, thread_id TEXT NOT NULL, labels TEXT NOT NULL,
        checkpoint BIGINT, unverified BIGINT, content TEXT, PRIMARY KEY (account, id))",
    "CREATE INDEX IF NOT EXISTS mailtide_messages_checkpoint ON mailtide_messages (account, checkpoint)",
    "CREATE TABLE IF NOT EXISTS mailtide_tombstones (
        account TEXT NOT NULL, id TEXT NOT NULL, checkpoint BIGINT NOT NULL, PRIMARY KEY (account, id))",
    "CREATE TABLE IF NOT EXISTS mailtide_jobs (
        account TEXT NOT NULL, kind BIGINT NOT NULL, message TEXT NOT NULL, priority BIGINT NOT NULL,
        failed_attempts BIGINT NOT NULL, state TEXT NOT NULL, due_at BIGINT, attempt BIGINT,
        failure TEXT, PRIMARY KEY (account, kind, message))",
    "CREATE INDEX IF NOT EXISTS mailtide_jobs_ready ON mailtide_jobs (account, state, priority, due_at)",
    "CREATE TABLE IF NOT EXISTS mailtide_seen (
        account TEXT NOT NULL, id TEXT NOT NULL, scope TEXT NOT NULL, PRIMARY KEY (account, id, scope))",
    "CREATE TABLE IF NOT EXISTS mailtide_labels (
        account TEXT NOT NULL, id TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL,
        PRIMARY KEY (account, id))",
    "CREATE TABLE IF NOT EXISTS mailtide_intents (
        account TEXT NOT NULL, message TEXT NOT NULL, label TEXT NOT NULL, intent TEXT NOT NULL,
        PRIMARY KEY (account, message, label))",
    "CREATE TABLE IF NOT EXISTS mailtide_changes (
        account TEXT NOT NULL, seq BIGINT NOT NULL, idx BIGINT NOT NULL, change TEXT NOT NULL,
        PRIMARY KEY (account, seq, idx))",
],
// 2: change-feed compaction.
&["ALTER TABLE mailtide_accounts ADD COLUMN log_floor BIGINT NOT NULL DEFAULT 0"],
// 3: account generations (feed positions name an incarnation).
&["ALTER TABLE mailtide_accounts ADD COLUMN generation BIGINT NOT NULL DEFAULT 0"],
// 4: when the label definitions were last listed (NULL: never). Disposable:
// dropping it only makes the next run list them again.
&["ALTER TABLE mailtide_accounts ADD COLUMN labels_refreshed_at BIGINT"],
// 5: version only. State strings may name an entry inside a commit
// (`mt2-<gen>.<seq>.<idx>`), which older builds can't decode: they must see
// the database as ahead.
&[],
// 6: thread lookups (thread views, thread action admission) read the
// thread's rows, not every row of the account. Only an index: dropping it
// makes them slow, never wrong.
&["CREATE INDEX IF NOT EXISTS mailtide_messages_thread ON mailtide_messages (account, thread_id, id)"],
// 7: consumer cursors. Older builds would compact past them, and `idx` set
// is a position inside a commit, which they can't read.
&["CREATE TABLE IF NOT EXISTS mailtide_consumers (
    account TEXT NOT NULL, name TEXT NOT NULL, seq BIGINT NOT NULL, idx BIGINT,
    seen_at BIGINT NOT NULL, PRIMARY KEY (account, name))"],

// 8: message facts, inside the existing content record, and the
// FactsRefreshed feed entry. Version only: nothing to migrate, but an older
// build would drop the facts from every row it rewrites and cannot read the
// entry, so it must see this database as ahead.
&[],
// 9: label editing. Each definition's visibility and colour (JSON; NULL:
// unknown until the next listing), and on the account the label generation
// (bumped by every local label write, it fences older listings) and the
// deleted-label memory (JSON: id to when it was deleted; NULL: none).
&[
    "ALTER TABLE mailtide_labels ADD COLUMN attrs TEXT",
    "ALTER TABLE mailtide_accounts ADD COLUMN label_generation BIGINT NOT NULL DEFAULT 0",
    "ALTER TABLE mailtide_accounts ADD COLUMN deleted_labels TEXT",
],
// 10: the draft index (SPEC §7a): a row per draft naming its current message,
// a generation that fences listings, and when the drafts were last listed.
// Raises the version so an older build refuses a database holding draft
// feed entries and RefreshDrafts jobs it cannot read.
&[
    "CREATE TABLE IF NOT EXISTS mailtide_drafts (
        account TEXT NOT NULL, id TEXT NOT NULL, message TEXT NOT NULL, thread_id TEXT NOT NULL,
        tracking_id TEXT, state TEXT NOT NULL, since BIGINT NOT NULL, PRIMARY KEY (account, id))",
    "CREATE UNIQUE INDEX IF NOT EXISTS mailtide_drafts_message ON mailtide_drafts (account, message)",
    "CREATE INDEX IF NOT EXISTS mailtide_drafts_tracking ON mailtide_drafts (account, tracking_id)",
    "ALTER TABLE mailtide_accounts ADD COLUMN drafts_generation BIGINT NOT NULL DEFAULT 0",
    "ALTER TABLE mailtide_accounts ADD COLUMN drafts_refreshed_at BIGINT",
],
// 11: audit completion time, durable continuation and temporary membership.
&[
    "ALTER TABLE mailtide_accounts ADD COLUMN audited_at BIGINT",
    "ALTER TABLE mailtide_accounts ADD COLUMN audit_progress TEXT",
    "ALTER TABLE mailtide_accounts ADD COLUMN audit_schedule TEXT",
    "ALTER TABLE mailtide_labels ADD COLUMN defined_seq BIGINT NOT NULL DEFAULT 0",
    "CREATE TABLE IF NOT EXISTS mailtide_generation (singleton BIGINT PRIMARY KEY, generation BIGINT NOT NULL)",
    "INSERT INTO mailtide_generation (singleton, generation)
       SELECT 1, COALESCE(MAX(CASE WHEN generation > 4611686018427387904 THEN generation ELSE 4611686018427387904 END), 4611686018427387904)
       FROM mailtide_accounts
       WHERE true
       ON CONFLICT (singleton) DO NOTHING",
    "CREATE TABLE IF NOT EXISTS mailtide_audit_seen (
        account TEXT NOT NULL, id TEXT NOT NULL, PRIMARY KEY (account, id))",
],
// 12: durable raw submissions and the tracking tokens shared with draft sends.
&[
    "CREATE TABLE IF NOT EXISTS mailtide_submissions (
       account TEXT NOT NULL, key TEXT NOT NULL, tracking_id TEXT NOT NULL,
       state TEXT NOT NULL, due_at BIGINT, data TEXT NOT NULL, PRIMARY KEY(account, key))",
    "CREATE UNIQUE INDEX IF NOT EXISTS mailtide_submissions_tracking ON mailtide_submissions(account, tracking_id)",
    "CREATE INDEX IF NOT EXISTS mailtide_submissions_due ON mailtide_submissions(account, due_at, key)",
    "CREATE TABLE IF NOT EXISTS mailtide_send_tokens (
       account TEXT NOT NULL, tracking_id TEXT NOT NULL, owner TEXT NOT NULL,
       PRIMARY KEY(account, tracking_id))",
],
// 13: message-keyed job lookups (`load_rows`, `load_account_jobs`).
&["CREATE INDEX IF NOT EXISTS mailtide_jobs_message ON mailtide_jobs (account, message)"],
// 14: partial indexes for pending content imports and unverified messages
// (`status_op`, `account_head_op`).
&[
    "CREATE INDEX IF NOT EXISTS mailtide_messages_pending_content ON mailtide_messages (account) WHERE content IS NULL",
    "CREATE INDEX IF NOT EXISTS mailtide_messages_unverified ON mailtide_messages (account) WHERE unverified IS NOT NULL",
],
// 15: partial indexes for claiming and next-due job lookups, and drop
// `mailtide_messages_checkpoint` (avoids non-HOT rewrites on label edits and
// prevents Postgres from scanning it for `WHERE account = $1`).
&[
    "DROP INDEX IF EXISTS mailtide_jobs_ready",
    "CREATE INDEX IF NOT EXISTS mailtide_jobs_ready ON mailtide_jobs (account, priority DESC, due_at ASC, kind ASC, message ASC) WHERE state IN ('ready', 'deferred')",
    "CREATE INDEX IF NOT EXISTS mailtide_jobs_due ON mailtide_jobs (account, due_at) WHERE state IN ('ready', 'deferred')",
    "DROP INDEX IF EXISTS mailtide_messages_checkpoint",
],
// 16: thread-scoped draft lookups (`drafts_for_threads`).
&["CREATE INDEX IF NOT EXISTS mailtide_drafts_thread ON mailtide_drafts (account, thread_id, id)"],
// 17: Postgres-only `COLLATE "C"` indexes for byte-wise UTF-8 ordering on
// non-C-locale databases (`POSTGRES_MIGRATION_17`). `SQLite` already uses
// binary collation on all keys and secondary indexes, so no DDL is needed there.
&[]];

/// Postgres-only storage parameters applied once migration 15 runs (not part
/// of the portable `MIGRATIONS` list because `SQLite` rejects `ALTER TABLE ...
/// SET (...)`).
const POSTGRES_MIGRATION_15: &[&str] = &[
    "ALTER TABLE mailtide_jobs SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 50)",
    "ALTER TABLE mailtide_changes SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 50)",
    "ALTER TABLE mailtide_audit_seen SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 50)",
    "ALTER TABLE mailtide_seen SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 50)",
    "ALTER TABLE mailtide_accounts SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 50)",
];

/// Postgres-only `COLLATE "C"` indexes applied once migration 17 runs so
/// keyset pagination, audit sweep/cleanup, submission scheduling, and
/// `claim_jobs` stay indexed on non-C-locale Postgres databases (e.g.
/// `en_US.UTF-8`). Not part of portable `MIGRATIONS` because `SQLite` rejects
/// `COLLATE "C"`.
const POSTGRES_MIGRATION_17: &[&str] = &[
    r#"CREATE INDEX IF NOT EXISTS mailtide_messages_id_c ON mailtide_messages (account, id COLLATE "C")"#,
    r#"CREATE INDEX IF NOT EXISTS mailtide_audit_seen_id_c ON mailtide_audit_seen (account, id COLLATE "C")"#,
    r#"CREATE INDEX IF NOT EXISTS mailtide_drafts_id_c ON mailtide_drafts (account, id COLLATE "C")"#,
    r#"CREATE INDEX IF NOT EXISTS mailtide_submissions_key_c ON mailtide_submissions (account, key COLLATE "C")"#,
    "DROP INDEX IF EXISTS mailtide_submissions_due",
    r#"CREATE INDEX IF NOT EXISTS mailtide_submissions_due ON mailtide_submissions (account, due_at, key COLLATE "C")"#,
    "DROP INDEX IF EXISTS mailtide_jobs_ready",
    r#"CREATE INDEX IF NOT EXISTS mailtide_jobs_ready ON mailtide_jobs (account, priority DESC, due_at ASC, kind ASC, message COLLATE "C" ASC) WHERE state IN ('ready', 'deferred')"#,
];

fn postgres_only_statements(version: u32) -> &'static [&'static str] {
    match version {
        15 => POSTGRES_MIGRATION_15,
        17 => POSTGRES_MIGRATION_17,
        _ => &[],
    }
}

/// The schema version this build expects.
#[allow(clippy::cast_possible_truncation)] // a handful of migrations, checked at compile time below
pub const SCHEMA_VERSION: u32 = MIGRATIONS.len() as u32;
const _: () = assert!(MIGRATIONS.len() < u32::MAX as usize);

const SCHEMA_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS mailtide_schema (version BIGINT PRIMARY KEY)";

/// One schema migration as SQL, for hosts that run migrations with their own
/// tool (e.g. an Alembic revision executing each statement in order). Each
/// migration records itself in `mailtide_schema`; apply them in order,
/// skipping versions already recorded there. Postgres and `SQLite` share it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    /// Its version (1, 2, ...).
    pub version: u32,
    /// The statements, bookkeeping included.
    pub statements: Vec<String>,
}

/// Every portable migration, in order (shared by `SQLite` and Postgres).
/// Hosts running migrations externally on Postgres should prefer
/// [`migrations_for`]`(`[`Dialect::Postgres`]`)` so Postgres-only storage
/// parameters and `COLLATE "C"` indexes are included.
#[must_use]
pub fn migrations() -> Vec<Migration> {
    migrations_for(Dialect::Sqlite)
}

/// Every migration for `dialect`, in order. For [`Dialect::Postgres`],
/// includes Postgres-only storage-parameter and `COLLATE "C"` index
/// statements that `SQLite` does not accept.
#[must_use]
pub fn migrations_for(dialect: Dialect) -> Vec<Migration> {
    MIGRATIONS
        .iter()
        .zip(1_u32..)
        .map(|(statements, version)| {
            let mut all = vec![SCHEMA_TABLE.to_owned()];
            all.extend(statements.iter().map(|s| (*s).to_owned()));
            if dialect == Dialect::Postgres {
                all.extend(
                    postgres_only_statements(version)
                        .iter()
                        .map(|s| (*s).to_owned()),
                );
            }
            all.push(format!(
                "INSERT INTO mailtide_schema (version) VALUES ({version})"
            ));
            Migration {
                version,
                statements: all,
            }
        })
        .collect()
}

/// Where a database's schema stands against this build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaState {
    /// Every migration this build knows is applied.
    Current {
        /// The version.
        version: u32,
    },
    /// Migrations are missing: run them before syncing.
    Behind {
        /// The newest applied (0: none).
        applied: u32,
        /// The newest this build expects.
        expected: u32,
    },
    /// A newer mailtide migrated this database: this build must not write.
    Ahead {
        /// The newest applied.
        applied: u32,
        /// The newest this build knows.
        expected: u32,
    },
}

impl SqlStore {
    /// Where this database's schema stands (read-only; works on an empty
    /// database).
    pub async fn schema(&self) -> Result<SchemaState, StoreError> {
        let exists = match self.dialect {
            Dialect::Postgres => {
                "SELECT COUNT(*) AS n FROM information_schema.tables WHERE table_name = 'mailtide_schema' AND table_schema = ANY (current_schemas(false))"
            }
            Dialect::Sqlite => {
                "SELECT COUNT(*) AS n FROM sqlite_master WHERE type = 'table' AND name = 'mailtide_schema'"
            }
        };
        let row = sqlx::query(exists)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
        let tables: i64 = row.try_get("n").map_err(|e| corrupt("schema", e))?;
        let applied = if tables == 0 {
            0
        } else {
            let row = sqlx::query(
                "SELECT COUNT(*) AS n, COUNT(version) AS non_null, MIN(version) AS min_v, MAX(version) AS max_v FROM mailtide_schema",
            )
            .fetch_one(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
            let count: i64 = row.try_get("n").map_err(|e| corrupt("schema count", e))?;
            let non_null: i64 = row
                .try_get("non_null")
                .map_err(|e| corrupt("schema non-null count", e))?;
            let min_v: Option<i64> = row.try_get("min_v").map_err(|e| corrupt("schema min", e))?;
            let max_v: Option<i64> = row.try_get("max_v").map_err(|e| corrupt("schema max", e))?;
            validate_schema_range(count, non_null, min_v, max_v)?
        };
        Ok(match applied.cmp(&SCHEMA_VERSION) {
            std::cmp::Ordering::Equal => SchemaState::Current { version: applied },
            std::cmp::Ordering::Less => SchemaState::Behind {
                applied,
                expected: SCHEMA_VERSION,
            },
            std::cmp::Ordering::Greater => SchemaState::Ahead {
                applied,
                expected: SCHEMA_VERSION,
            },
        })
    }

    /// Refuse to read or write a database whose schema this build doesn't
    /// match: one that is behind would fail mid-operation with a SQL error,
    /// and one a newer mailtide migrated may hold rows this build would
    /// misread or drop. Every [`crate::Store`] method checks it first (in
    /// the inherent method, for those the wrappers call directly). The
    /// answer is cached once current, shared by clones: one query per
    /// store, not one per call.
    pub(super) async fn ensure_schema(&self) -> Result<(), StoreError> {
        if self.schema_current.load(Ordering::Relaxed) {
            return Ok(());
        }
        match self.schema().await? {
            SchemaState::Current { .. } => {
                self.schema_current.store(true, Ordering::Relaxed);
                Ok(())
            }
            SchemaState::Behind { applied, expected }
            | SchemaState::Ahead { applied, expected } => {
                Err(StoreError::SchemaOutOfDate { applied, expected })
            }
        }
    }

    /// Enable WAL mode on file-backed `SQLite` databases before starting the
    /// migration transaction. Switching into WAL requires an exclusive lock and
    /// does not wait on `sqlite3_busy_timeout`, so concurrent migrators guard
    /// the switch behind a read check and retry on busy errors.
    async fn enable_sqlite_wal(&self) -> Result<(), StoreError> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match self.try_enable_sqlite_wal().await {
                Ok(()) => return Ok(()),
                Err(error) if is_sqlite_busy(&error) && std::time::Instant::now() < deadline => {
                    yield_now().await;
                    if matches!(self.sqlite_journal_mode().await, Ok(mode) if mode.eq_ignore_ascii_case("wal"))
                    {
                        return Ok(());
                    }
                    // Wait for active locks to clear using BEGIN EXCLUSIVE (which
                    // honors sqlite3_busy_timeout) instead of busy-spinning.
                    if let Ok(tx) = self.pool.begin_with("BEGIN EXCLUSIVE").await {
                        let _ = tx.rollback().await;
                    }
                }
                Err(error) => return Err(unavailable(&error)),
            }
        }
    }

    async fn sqlite_journal_mode(&self) -> Result<String, sqlx::Error> {
        sqlx::query("PRAGMA journal_mode")
            .fetch_one(&self.pool)
            .await?
            .try_get(0)
    }

    async fn try_enable_sqlite_wal(&self) -> Result<(), sqlx::Error> {
        if self
            .sqlite_journal_mode()
            .await?
            .eq_ignore_ascii_case("wal")
        {
            return Ok(());
        }
        let _ = sqlx::query("PRAGMA journal_mode = WAL")
            .fetch_one(&self.pool)
            .await?;
        Ok(())
    }

    /// Bring the schema up to date. Safe to call on every start and from
    /// several processes at once.
    ///
    /// Per SPEC §11 ("Only `schema`, `migrate`, `health` and `read_blob`
    /// answer whatever the schema"), calling `migrate()` against a database
    /// already migrated by a newer build (`applied > SCHEMA_VERSION`, contiguous)
    /// is an intentional rolling-deploy no-op that never caches
    /// `schema_current = true`, so subsequent reads and writes continue to
    /// refuse with [`StoreError::SchemaOutOfDate`]. Non-contiguous or
    /// non-positive entries in `mailtide_schema` fail with
    /// [`StoreError::Corrupt`].
    pub async fn migrate(&self) -> Result<(), StoreError> {
        if self.sqlite_file {
            self.enable_sqlite_wal().await?;
        }
        // One transaction under one lock: concurrent migrators (several
        // processes starting at once) wait instead of racing on DDL, which
        // Postgres can fail even with IF NOT EXISTS.
        let mut tx = self.begin().await?;
        if self.dialect == Dialect::Postgres {
            sqlx::query("SELECT pg_advisory_xact_lock(7366716)")
                .execute(&mut *tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
        sqlx::query(SCHEMA_TABLE)
            .execute(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?;
        let row = sqlx::query(
            "SELECT COUNT(*) AS n, COUNT(version) AS non_null, MIN(version) AS min_v, MAX(version) AS max_v FROM mailtide_schema",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let count: i64 = row.try_get("n").map_err(|e| corrupt("schema count", e))?;
        let non_null: i64 = row
            .try_get("non_null")
            .map_err(|e| corrupt("schema non-null count", e))?;
        let min_v: Option<i64> = row.try_get("min_v").map_err(|e| corrupt("schema min", e))?;
        let max_v: Option<i64> = row.try_get("max_v").map_err(|e| corrupt("schema max", e))?;
        let applied = validate_schema_range(count, non_null, min_v, max_v)?;
        if applied >= SCHEMA_VERSION {
            return tx.commit().await.map_err(|e| unavailable(&e));
        }
        for (index, migration) in MIGRATIONS.iter().enumerate().skip(applied as usize) {
            let version_u32 = u32::try_from(index + 1).unwrap_or(u32::MAX);
            let version = i64::from(version_u32);
            for statement in *migration {
                sqlx::query(*statement)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| unavailable(&e))?;
            }
            if self.dialect == Dialect::Postgres {
                for statement in postgres_only_statements(version_u32) {
                    sqlx::query(*statement)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| unavailable(&e))?;
                }
            }
            sqlx::query("INSERT INTO mailtide_schema (version) VALUES ($1)")
                .bind(version)
                .execute(&mut *tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
        tx.commit().await.map_err(|e| unavailable(&e))
    }
}

/// Validate that `mailtide_schema` holds a contiguous `1..=max` sequence (or
/// is empty, returning `0`). Any NULL row, gap, or non-positive version is corrupt.
fn validate_schema_range(
    count: i64,
    non_null: i64,
    min_v: Option<i64>,
    max_v: Option<i64>,
) -> Result<u32, StoreError> {
    if non_null != count {
        return Err(StoreError::Corrupt(format!(
            "schema version: NULL version in mailtide_schema (count={count}, non_null={non_null})"
        )));
    }
    if count == 0 {
        return Ok(0);
    }
    let (Some(min_v), Some(max_v)) = (min_v, max_v) else {
        return Err(StoreError::Corrupt(
            "schema version: non-empty mailtide_schema had NULL bounds".to_owned(),
        ));
    };
    if min_v < 1 || max_v < 1 {
        return Err(StoreError::Corrupt(format!(
            "schema version: non-positive version in mailtide_schema (min={min_v}, max={max_v})"
        )));
    }
    if min_v != 1 || count != max_v {
        return Err(StoreError::Corrupt(format!(
            "schema version: non-contiguous migrations in mailtide_schema (count={count}, min={min_v}, max={max_v})"
        )));
    }
    u32::try_from(max_v).map_err(|e| corrupt("schema version", e))
}

fn is_sqlite_busy(error: &sqlx::Error) -> bool {
    let Some(db) = error.as_database_error() else {
        return false;
    };
    if let Some(code) = db.code()
        && let Ok(num) = code.parse::<u32>()
    {
        return matches!(num & 0xff, 5 | 6);
    }
    let message = db.message().to_ascii_lowercase();
    message.contains("database is locked") || message.contains("database is busy")
}

async fn yield_now() {
    struct YieldNow(bool);

    impl std::future::Future for YieldNow {
        type Output = ();

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<()> {
            if self.0 {
                std::task::Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }
    }

    YieldNow(false).await;
}
