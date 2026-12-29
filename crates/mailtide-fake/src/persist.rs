//! Optional SQLite persistence for the fake Gmail server so state survives restarts.

use std::path::Path;
use std::sync::{Arc, Mutex};

use sqlx::Row as _;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};

use crate::state::{
    AccountMeta, AccountState, FakeGmailState, HistoryEvent, SentRecord, StoredMessage,
    derive_metadata,
};

const SCHEMA_STMTS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS fake_accounts (
        email TEXT PRIMARY KEY,
        state_json TEXT NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS fake_messages (
        email TEXT NOT NULL,
        id TEXT NOT NULL,
        thread_id TEXT NOT NULL,
        labels_json TEXT NOT NULL,
        history_id INTEGER NOT NULL,
        internal_date_ms INTEGER NOT NULL,
        snippet TEXT NOT NULL,
        raw BLOB NOT NULL,
        PRIMARY KEY (email, id)
    )",
    "CREATE TABLE IF NOT EXISTS fake_drafts (
        email TEXT NOT NULL,
        draft_id TEXT NOT NULL,
        message_id TEXT NOT NULL,
        PRIMARY KEY (email, draft_id)
    )",
    "CREATE TABLE IF NOT EXISTS fake_history (
        email TEXT NOT NULL,
        history_id INTEGER NOT NULL,
        event_json TEXT NOT NULL,
        PRIMARY KEY (email, history_id)
    )",
    "CREATE TABLE IF NOT EXISTS fake_sent (
        email TEXT NOT NULL,
        seq INTEGER NOT NULL,
        record_json TEXT NOT NULL,
        PRIMARY KEY (email, seq)
    )",
];

/// Incremental persistence delta for a single account.
#[derive(Debug)]
pub(crate) struct AccountDelta {
    pub email: String,
    pub meta: Box<AccountMeta>,
    pub upsert_messages: Vec<StoredMessage>,
    pub delete_messages: Vec<String>,
    pub upsert_drafts: Vec<(String, String)>,
    pub delete_drafts: Vec<String>,
    pub append_history: Vec<HistoryEvent>,
    pub append_sent: Vec<SentRecord>,
    pub prune_history_below: Option<u64>,
}

impl AccountDelta {
    /// Build a metadata-only delta for `email`.
    pub(crate) fn meta_only(email: impl Into<String>, meta: AccountMeta) -> Self {
        Self {
            email: email.into(),
            meta: Box::new(meta),
            upsert_messages: Vec::new(),
            delete_messages: Vec::new(),
            upsert_drafts: Vec::new(),
            delete_drafts: Vec::new(),
            append_history: Vec::new(),
            append_sent: Vec::new(),
            prune_history_below: None,
        }
    }
}

enum PersistOp {
    SaveAccount {
        account: Box<AccountState>,
        ack: oneshot::Sender<Result<(), String>>,
    },
    SaveDelta {
        delta: Box<AccountDelta>,
        ack: oneshot::Sender<Result<(), String>>,
    },
    Clear {
        email: Option<String>,
        ack: oneshot::Sender<Result<(), String>>,
    },
    Flush {
        ack: oneshot::Sender<()>,
    },
}

/// Handle returned when a write is enqueued onto the serialized persistence writer.
#[must_use]
pub(crate) struct PersistAck(Option<oneshot::Receiver<Result<(), String>>>);

impl PersistAck {
    /// A no-op acknowledgement that completes immediately.
    pub(crate) fn noop() -> Self {
        Self(None)
    }

    /// Await completion of the enqueued persistence transaction, logging any failure clearly.
    pub(crate) async fn finish(self) {
        if let Some(rx) = self.0 {
            match rx.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => eprintln!("mailtide-fake persistence error: {err}"),
                Err(_) => eprintln!("mailtide-fake persistence worker closed before ack"),
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn finish_result(self) -> Result<(), String> {
        match self.0 {
            Some(rx) => rx
                .await
                .map_err(|_| "persistence worker closed before ack".to_owned())?,
            None => Ok(()),
        }
    }
}

#[derive(Debug)]
struct PersistInner {
    pool: SqlitePool,
    writer: Mutex<Option<mpsc::UnboundedSender<PersistOp>>>,
    worker: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    worker_abort: AbortHandle,
}

/// SQLite-backed persistence handle (or no-op when running in memory).
///
/// All writes are routed through a single FIFO channel worker so concurrent
/// mutations enqueued under the state lock always commit in exact mutation order.
#[derive(Clone, Debug)]
pub(crate) struct Persistence(Option<Arc<PersistInner>>);

impl Persistence {
    /// No-op persistence for pure in-memory runs.
    pub(crate) fn memory() -> Self {
        Self(None)
    }

    /// Whether SQLite persistence is active.
    pub(crate) fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    fn send_op(&self, op: PersistOp) -> bool {
        let Some(inner) = &self.0 else {
            return false;
        };
        let guard = inner
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().is_some_and(|tx| tx.send(op).is_ok())
    }

    /// Open (or create) a SQLite state file and ensure tables exist.
    pub(crate) async fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let parent_owned = parent.to_path_buf();
            tokio::task::spawn_blocking(move || std::fs::create_dir_all(&parent_owned))
                .await
                .map_err(|e| format!("failed to join state directory task: {e}"))?
                .map_err(|e| format!("failed to create state directory: {e}"))?;
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(|e| format!("failed to open sqlite state: {e}"))?;
        for &stmt in SCHEMA_STMTS {
            sqlx::query(stmt)
                .execute(&pool)
                .await
                .map_err(|e| format!("failed to initialize sqlite schema: {e}"))?;
        }

        let (tx, mut rx) = mpsc::unbounded_channel::<PersistOp>();
        let worker_pool = pool.clone();
        let worker_handle = tokio::spawn(async move {
            while let Some(op) = rx.recv().await {
                match op {
                    PersistOp::SaveAccount { account, ack } => {
                        let res = save_account_tx(&worker_pool, &account).await;
                        let _ = ack.send(res);
                    }
                    PersistOp::SaveDelta { delta, ack } => {
                        let res = save_delta_tx(&worker_pool, &delta).await;
                        let _ = ack.send(res);
                    }
                    PersistOp::Clear { email, ack } => {
                        let res = clear_tx(&worker_pool, email.as_deref()).await;
                        let _ = ack.send(res);
                    }
                    PersistOp::Flush { ack } => {
                        let _ = ack.send(());
                    }
                }
            }
        });
        let worker_abort = worker_handle.abort_handle();

        Ok(Self(Some(Arc::new(PersistInner {
            pool,
            writer: Mutex::new(Some(tx)),
            worker: tokio::sync::Mutex::new(Some(worker_handle)),
            worker_abort,
        }))))
    }

    /// Load all persisted accounts into memory on startup.
    pub(crate) async fn load_all(&self) -> Result<FakeGmailState, String> {
        let mut state = FakeGmailState::default();
        let Some(inner) = &self.0 else {
            return Ok(state);
        };
        let pool = &inner.pool;

        let account_rows = sqlx::query("SELECT email, state_json FROM fake_accounts")
            .fetch_all(pool)
            .await
            .map_err(|e| format!("failed to load fake_accounts: {e}"))?;
        for row in account_rows {
            let email: String = row.get("email");
            let state_json: String = row.get("state_json");
            let meta: AccountMeta = serde_json::from_str(&state_json)
                .map_err(|e| format!("corrupt fake_accounts row for {email}: {e}"))?;
            state
                .accounts
                .insert(email.clone(), AccountState::from_meta(email, meta));
        }

        load_messages(pool, &mut state).await?;
        load_drafts_history_sent(pool, &mut state).await?;
        Ok(state)
    }

    /// Enqueue a full account snapshot transaction (call while holding the state lock to
    /// guarantee commit order matches mutation order).
    pub(crate) fn enqueue_account(&self, account: AccountState) -> PersistAck {
        if self.0.is_none() {
            return PersistAck(None);
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if !self.send_op(PersistOp::SaveAccount {
            account: Box::new(account),
            ack: ack_tx,
        }) {
            eprintln!("mailtide-fake persistence error: worker channel closed");
            return PersistAck(None);
        }
        PersistAck(Some(ack_rx))
    }

    /// Enqueue an incremental delta transaction (call while holding the state lock).
    pub(crate) fn enqueue_delta(&self, delta: AccountDelta) -> PersistAck {
        if self.0.is_none() {
            return PersistAck(None);
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if !self.send_op(PersistOp::SaveDelta {
            delta: Box::new(delta),
            ack: ack_tx,
        }) {
            eprintln!("mailtide-fake persistence error: worker channel closed");
            return PersistAck(None);
        }
        PersistAck(Some(ack_rx))
    }

    /// Enqueue deletion of one account or all accounts from SQLite.
    pub(crate) fn enqueue_clear(&self, email: Option<String>) -> PersistAck {
        if self.0.is_none() {
            return PersistAck(None);
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if !self.send_op(PersistOp::Clear { email, ack: ack_tx }) {
            eprintln!("mailtide-fake persistence error: worker channel closed");
            return PersistAck(None);
        }
        PersistAck(Some(ack_rx))
    }

    /// Wait until all previously enqueued persistence operations have completed.
    pub(crate) async fn flush(&self) {
        if self.0.is_none() {
            return;
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.send_op(PersistOp::Flush { ack: ack_tx }) {
            let _ = ack_rx.await;
        }
    }

    /// Flush pending operations, close the writer channel, join the writer task, and close the
    /// SQLite pool so no file handles or background tasks outlive server shutdown.
    pub(crate) async fn close(&self) {
        let Some(inner) = &self.0 else { return };
        self.flush().await;
        {
            let mut writer = inner
                .writer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            writer.take();
        }
        if let Some(handle) = inner.worker.lock().await.take() {
            let _ = handle.await;
        }
        inner.pool.close().await;
    }

    /// Synchronously drop the writer sender and abort the writer task (used in `Drop`).
    pub(crate) fn abort(&self) {
        let Some(inner) = &self.0 else { return };
        {
            let mut writer = inner
                .writer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            writer.take();
        }
        inner.worker_abort.abort();
    }

    #[cfg(test)]
    pub(crate) fn is_pool_closed(&self) -> bool {
        self.0.as_ref().is_none_or(|inner| inner.pool.is_closed())
    }
}

fn u64_to_i64(val: u64, field: &str) -> Result<i64, String> {
    i64::try_from(val).map_err(|_| format!("{field} value {val} overflows SQLite INTEGER"))
}

async fn load_messages(pool: &SqlitePool, state: &mut FakeGmailState) -> Result<(), String> {
    let msg_rows = sqlx::query(
        "SELECT email, id, thread_id, labels_json, history_id, internal_date_ms, snippet, raw \
         FROM fake_messages",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| format!("failed to load fake_messages: {e}"))?;
    for row in msg_rows {
        let email: String = row.get("email");
        let Some(account) = state.accounts.get_mut(&email) else {
            continue;
        };
        let id: String = row.get("id");
        let thread_id: String = row.get("thread_id");
        let labels_json: String = row.get("labels_json");
        let labels: Vec<String> = serde_json::from_str(&labels_json)
            .map_err(|e| format!("corrupt fake_messages labels for {email}/{id}: {e}"))?;
        let history_id: i64 = row.get("history_id");
        let internal_date_ms: i64 = row.get("internal_date_ms");
        let snippet: String = row.get("snippet");
        let raw: Vec<u8> = row.get("raw");
        let derived = derive_metadata(&raw, Some(internal_date_ms));
        account.messages.insert(
            id.clone(),
            StoredMessage {
                id,
                thread_id,
                labels,
                history_id: u64::try_from(history_id).unwrap_or(0),
                internal_date_ms,
                snippet: if snippet.is_empty() {
                    derived.snippet
                } else {
                    snippet
                },
                raw,
                from: derived.from,
                to: derived.to,
                cc: derived.cc,
                subject: derived.subject,
                rfc822_message_id: derived.rfc822_message_id,
                has_attachment: derived.has_attachment,
                search_text: derived.search_text,
            },
        );
    }
    Ok(())
}

async fn load_drafts_history_sent(
    pool: &SqlitePool,
    state: &mut FakeGmailState,
) -> Result<(), String> {
    let draft_rows = sqlx::query("SELECT email, draft_id, message_id FROM fake_drafts")
        .fetch_all(pool)
        .await
        .map_err(|e| format!("failed to load fake_drafts: {e}"))?;
    for row in draft_rows {
        let email: String = row.get("email");
        if let Some(account) = state.accounts.get_mut(&email) {
            let draft_id: String = row.get("draft_id");
            let message_id: String = row.get("message_id");
            account.drafts.insert(draft_id, message_id);
        }
    }

    let history_rows = sqlx::query(
        "SELECT email, history_id, event_json FROM fake_history ORDER BY history_id ASC",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| format!("failed to load fake_history: {e}"))?;
    for row in history_rows {
        let email: String = row.get("email");
        if let Some(account) = state.accounts.get_mut(&email) {
            let history_id: i64 = row.get("history_id");
            let event_json: String = row.get("event_json");
            let record = serde_json::from_str(&event_json)
                .map_err(|e| format!("corrupt fake_history row for {email}: {e}"))?;
            account.history.push(HistoryEvent {
                id: u64::try_from(history_id).unwrap_or(0),
                record,
            });
        }
    }

    let sent_rows = sqlx::query("SELECT email, record_json FROM fake_sent ORDER BY seq ASC")
        .fetch_all(pool)
        .await
        .map_err(|e| format!("failed to load fake_sent: {e}"))?;
    for row in sent_rows {
        let email: String = row.get("email");
        if let Some(account) = state.accounts.get_mut(&email) {
            let record_json: String = row.get("record_json");
            let record: SentRecord = serde_json::from_str(&record_json)
                .map_err(|e| format!("corrupt fake_sent row for {email}: {e}"))?;
            account.sent_log.push(record);
        }
    }
    Ok(())
}

async fn save_account_tx(pool: &SqlitePool, account: &AccountState) -> Result<(), String> {
    let meta_json = serde_json::to_string(&account.meta())
        .map_err(|e| format!("failed to serialize account metadata: {e}"))?;

    let mut tx = pool
        .begin()
        .await
        .map_err(|e| format!("failed to begin sqlite transaction: {e}"))?;

    sqlx::query(
        "INSERT INTO fake_accounts(email, state_json) VALUES (?, ?) \
         ON CONFLICT(email) DO UPDATE SET state_json = excluded.state_json",
    )
    .bind(&account.email)
    .bind(&meta_json)
    .execute(&mut *tx)
    .await
    .map_err(|e| format!("failed to upsert fake_accounts: {e}"))?;

    sqlx::query("DELETE FROM fake_messages WHERE email = ?")
        .bind(&account.email)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("failed to clear fake_messages: {e}"))?;
    for msg in account.messages.values() {
        let labels_json = serde_json::to_string(&msg.labels)
            .map_err(|e| format!("failed to serialize labels for {}: {e}", msg.id))?;
        let hid = u64_to_i64(msg.history_id, "history_id")?;
        sqlx::query(
            "INSERT INTO fake_messages(email, id, thread_id, labels_json, history_id, \
             internal_date_ms, snippet, raw) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&account.email)
        .bind(&msg.id)
        .bind(&msg.thread_id)
        .bind(&labels_json)
        .bind(hid)
        .bind(msg.internal_date_ms)
        .bind(&msg.snippet)
        .bind(&msg.raw)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("failed to insert fake_messages {}: {e}", msg.id))?;
    }

    sqlx::query("DELETE FROM fake_drafts WHERE email = ?")
        .bind(&account.email)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("failed to clear fake_drafts: {e}"))?;
    for (draft_id, mid) in &account.drafts {
        sqlx::query("INSERT INTO fake_drafts(email, draft_id, message_id) VALUES (?, ?, ?)")
            .bind(&account.email)
            .bind(draft_id)
            .bind(mid)
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("failed to insert fake_drafts {draft_id}: {e}"))?;
    }

    sqlx::query("DELETE FROM fake_history WHERE email = ?")
        .bind(&account.email)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("failed to clear fake_history: {e}"))?;
    for ev in &account.history {
        let event_json = serde_json::to_string(&ev.record)
            .map_err(|e| format!("failed to serialize history {}: {e}", ev.id))?;
        let hid = u64_to_i64(ev.id, "history_id")?;
        sqlx::query("INSERT INTO fake_history(email, history_id, event_json) VALUES (?, ?, ?)")
            .bind(&account.email)
            .bind(hid)
            .bind(&event_json)
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("failed to insert fake_history {}: {e}", ev.id))?;
    }

    sqlx::query("DELETE FROM fake_sent WHERE email = ?")
        .bind(&account.email)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("failed to clear fake_sent: {e}"))?;
    for rec in &account.sent_log {
        let rec_json = serde_json::to_string(rec)
            .map_err(|e| format!("failed to serialize sent record {}: {e}", rec.seq))?;
        let seq = u64_to_i64(rec.seq, "seq")?;
        sqlx::query("INSERT INTO fake_sent(email, seq, record_json) VALUES (?, ?, ?)")
            .bind(&account.email)
            .bind(seq)
            .bind(&rec_json)
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("failed to insert fake_sent {}: {e}", rec.seq))?;
    }

    tx.commit()
        .await
        .map_err(|e| format!("failed to commit save_account: {e}"))
}

async fn save_delta_tx(pool: &SqlitePool, delta: &AccountDelta) -> Result<(), String> {
    let meta_json = serde_json::to_string(&delta.meta)
        .map_err(|e| format!("failed to serialize account metadata: {e}"))?;

    let mut tx = pool
        .begin()
        .await
        .map_err(|e| format!("failed to begin sqlite transaction: {e}"))?;

    sqlx::query(
        "INSERT INTO fake_accounts(email, state_json) VALUES (?, ?) \
         ON CONFLICT(email) DO UPDATE SET state_json = excluded.state_json",
    )
    .bind(&delta.email)
    .bind(&meta_json)
    .execute(&mut *tx)
    .await
    .map_err(|e| format!("failed to upsert fake_accounts: {e}"))?;

    save_delta_messages_and_drafts(&mut tx, delta).await?;
    save_delta_history_and_sent(&mut tx, delta).await?;

    tx.commit()
        .await
        .map_err(|e| format!("failed to commit save_delta: {e}"))
}

async fn save_delta_messages_and_drafts(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    delta: &AccountDelta,
) -> Result<(), String> {
    for mid in &delta.delete_messages {
        sqlx::query("DELETE FROM fake_messages WHERE email = ? AND id = ?")
            .bind(&delta.email)
            .bind(mid)
            .execute(&mut **tx)
            .await
            .map_err(|e| format!("failed to delete fake_messages {mid}: {e}"))?;
    }
    for msg in &delta.upsert_messages {
        let labels_json = serde_json::to_string(&msg.labels)
            .map_err(|e| format!("failed to serialize labels for {}: {e}", msg.id))?;
        let hid = u64_to_i64(msg.history_id, "history_id")?;
        sqlx::query(
            "INSERT INTO fake_messages(email, id, thread_id, labels_json, history_id, \
             internal_date_ms, snippet, raw) VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(email, id) DO UPDATE SET \
             thread_id = excluded.thread_id, labels_json = excluded.labels_json, \
             history_id = excluded.history_id, internal_date_ms = excluded.internal_date_ms, \
             snippet = excluded.snippet, raw = excluded.raw",
        )
        .bind(&delta.email)
        .bind(&msg.id)
        .bind(&msg.thread_id)
        .bind(&labels_json)
        .bind(hid)
        .bind(msg.internal_date_ms)
        .bind(&msg.snippet)
        .bind(&msg.raw)
        .execute(&mut **tx)
        .await
        .map_err(|e| format!("failed to upsert fake_messages {}: {e}", msg.id))?;
    }
    for draft_id in &delta.delete_drafts {
        sqlx::query("DELETE FROM fake_drafts WHERE email = ? AND draft_id = ?")
            .bind(&delta.email)
            .bind(draft_id)
            .execute(&mut **tx)
            .await
            .map_err(|e| format!("failed to delete fake_drafts {draft_id}: {e}"))?;
    }
    for (draft_id, mid) in &delta.upsert_drafts {
        sqlx::query(
            "INSERT INTO fake_drafts(email, draft_id, message_id) VALUES (?, ?, ?) \
             ON CONFLICT(email, draft_id) DO UPDATE SET message_id = excluded.message_id",
        )
        .bind(&delta.email)
        .bind(draft_id)
        .bind(mid)
        .execute(&mut **tx)
        .await
        .map_err(|e| format!("failed to upsert fake_drafts {draft_id}: {e}"))?;
    }
    Ok(())
}

async fn save_delta_history_and_sent(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    delta: &AccountDelta,
) -> Result<(), String> {
    if let Some(floor) = delta.prune_history_below {
        let floor_i64 = u64_to_i64(floor, "history_floor")?;
        sqlx::query("DELETE FROM fake_history WHERE email = ? AND history_id < ?")
            .bind(&delta.email)
            .bind(floor_i64)
            .execute(&mut **tx)
            .await
            .map_err(|e| format!("failed to prune fake_history: {e}"))?;
    }
    for ev in &delta.append_history {
        let event_json = serde_json::to_string(&ev.record)
            .map_err(|e| format!("failed to serialize history {}: {e}", ev.id))?;
        let hid = u64_to_i64(ev.id, "history_id")?;
        sqlx::query(
            "INSERT OR REPLACE INTO fake_history(email, history_id, event_json) \
             VALUES (?, ?, ?)",
        )
        .bind(&delta.email)
        .bind(hid)
        .bind(&event_json)
        .execute(&mut **tx)
        .await
        .map_err(|e| format!("failed to insert fake_history {}: {e}", ev.id))?;
    }
    for rec in &delta.append_sent {
        let rec_json = serde_json::to_string(rec)
            .map_err(|e| format!("failed to serialize sent record {}: {e}", rec.seq))?;
        let seq = u64_to_i64(rec.seq, "seq")?;
        sqlx::query("INSERT OR REPLACE INTO fake_sent(email, seq, record_json) VALUES (?, ?, ?)")
            .bind(&delta.email)
            .bind(seq)
            .bind(&rec_json)
            .execute(&mut **tx)
            .await
            .map_err(|e| format!("failed to insert fake_sent {}: {e}", rec.seq))?;
    }
    Ok(())
}

async fn clear_tx(pool: &SqlitePool, email: Option<&str>) -> Result<(), String> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| format!("failed to begin sqlite clear transaction: {e}"))?;
    if let Some(addr) = email {
        for stmt in [
            "DELETE FROM fake_messages WHERE email = ?",
            "DELETE FROM fake_drafts WHERE email = ?",
            "DELETE FROM fake_history WHERE email = ?",
            "DELETE FROM fake_sent WHERE email = ?",
            "DELETE FROM fake_accounts WHERE email = ?",
        ] {
            sqlx::query(stmt)
                .bind(addr)
                .execute(&mut *tx)
                .await
                .map_err(|e| format!("failed to clear account {addr}: {e}"))?;
        }
    } else {
        for stmt in [
            "DELETE FROM fake_messages",
            "DELETE FROM fake_drafts",
            "DELETE FROM fake_history",
            "DELETE FROM fake_sent",
            "DELETE FROM fake_accounts",
        ] {
            sqlx::query(stmt)
                .execute(&mut *tx)
                .await
                .map_err(|e| format!("failed to clear all accounts: {e}"))?;
        }
    }
    tx.commit()
        .await
        .map_err(|e| format!("failed to commit clear: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cleanup(base: &Path) {
        let _ = std::fs::remove_file(base);
        let mut wal = base.as_os_str().to_os_string();
        wal.push("-wal");
        let _ = std::fs::remove_file(wal);
        let mut shm = base.as_os_str().to_os_string();
        shm.push("-shm");
        let _ = std::fs::remove_file(shm);
    }

    #[tokio::test]
    async fn serialized_deltas_preserve_order_and_prune_expired_history() {
        let tmp = std::env::temp_dir().join(format!(
            "mailtide-fake-persist-unit-{}.db",
            std::process::id()
        ));
        cleanup(&tmp);

        let persist = Persistence::open(&tmp).await.expect("open");
        let mut acc = AccountState::new("alice@example.com".to_owned());
        let raw = b"From: a@example.com\r\nSubject: Hi\r\n\r\nBody\r\n".to_vec();

        let (m1, ev1) = acc.add_message(None, None, vec!["INBOX".to_owned()], None, raw.clone());
        let ack1 = persist.enqueue_delta(AccountDelta {
            email: acc.email.clone(),
            meta: Box::new(acc.meta()),
            upsert_messages: vec![m1],
            delete_messages: Vec::new(),
            upsert_drafts: Vec::new(),
            delete_drafts: Vec::new(),
            append_history: vec![ev1],
            append_sent: Vec::new(),
            prune_history_below: None,
        });

        let (m2, ev2) = acc.add_message(None, None, vec!["INBOX".to_owned()], None, raw);
        let ack2 = persist.enqueue_delta(AccountDelta {
            email: acc.email.clone(),
            meta: Box::new(acc.meta()),
            upsert_messages: vec![m2],
            delete_messages: Vec::new(),
            upsert_drafts: Vec::new(),
            delete_drafts: Vec::new(),
            append_history: vec![ev2],
            append_sent: Vec::new(),
            prune_history_below: None,
        });

        acc.expire_history();
        let mut expire_delta = AccountDelta::meta_only(acc.email.clone(), acc.meta());
        expire_delta.prune_history_below = Some(acc.history_floor);
        let ack3 = persist.enqueue_delta(expire_delta);

        // Await in reverse order to confirm FIFO channel still commits 1 -> 2 -> 3 in order.
        ack3.finish_result().await.expect("ack3");
        ack2.finish_result().await.expect("ack2");
        ack1.finish_result().await.expect("ack1");
        persist.flush().await;

        let reloaded = persist.load_all().await.expect("reload");
        let loaded_acc = &reloaded.accounts["alice@example.com"];
        assert_eq!(loaded_acc.history_id, acc.history_id);
        assert_eq!(loaded_acc.history_floor, acc.history_floor);
        assert_eq!(loaded_acc.messages.len(), 2);
        assert!(loaded_acc.history.is_empty());

        persist.close().await;
        assert!(persist.is_pool_closed());
        cleanup(&tmp);
    }
}
