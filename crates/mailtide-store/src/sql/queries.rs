//! Read-only SQL queries: status, messages, threads, locate, labels, and scans.

use std::collections::{BTreeMap, BTreeSet};

use mailtide::gmail::Label;
use mailtide::ids::{AccountId, LabelId, MessageId, ThreadId};
use mailtide::labels::LabelSet;
use mailtide::mirror::{Located, MessageRecord, MessageView};
use mailtide::outbox::Intent;
use mailtide::status::{AccountHead, AccountStatus, ActionCounts, JobCounts};
use mailtide::thread::ThreadView;
use sqlx::{AssertSqlSafe, Row};

use crate::StoreError;

use super::load::{load_labels, message_from_row};
use super::{SqlStore, VIEW_CHUNK, corrupt, json, parse, uint, unavailable};

impl SqlStore {
    pub(super) async fn message_ids_op(
        &self,
        account: &AccountId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        self.ensure_schema().await?;
        let c = self.c_collate();
        let rows = if let Some(after) = after {
            let sql = format!(
                "SELECT id FROM mailtide_messages
                 WHERE account = $1 AND id{c} > $2 ORDER BY id{c} LIMIT $3"
            );
            sqlx::query(AssertSqlSafe(sql))
                .bind(account.as_str())
                .bind(after.0.as_str())
                .bind(i64::from(limit))
                .fetch_all(&self.pool)
                .await
        } else {
            let sql = format!(
                "SELECT id FROM mailtide_messages
                 WHERE account = $1 ORDER BY id{c} LIMIT $2"
            );
            sqlx::query(AssertSqlSafe(sql))
                .bind(account.as_str())
                .bind(i64::from(limit))
                .fetch_all(&self.pool)
                .await
        }
        .map_err(|e| unavailable(&e))?;
        rows.iter()
            .map(|row| Ok(MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?)))
            .collect()
    }

    pub(super) async fn account_head_op(
        &self,
        account: &AccountId,
    ) -> Result<Option<AccountHead>, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin_read_snapshot().await?;
        let Some((record, seq)) = self.load_account_unlocked(&mut tx, account).await? else {
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(None);
        };
        let row = sqlx::query(
            "SELECT CAST(CASE WHEN EXISTS(SELECT 1 FROM mailtide_messages WHERE account = $1 AND content IS NULL) THEN 1 ELSE 0 END AS BIGINT) AS has_pending",
        )
        .bind(account.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let has_pending: i64 = row
            .try_get("has_pending")
            .map_err(|e| corrupt("has_pending", e))?;
        tx.rollback().await.map_err(|e| unavailable(&e))?;
        Ok(Some(AccountHead {
            account: account.clone(),
            sync: record.sync,
            epoch: record.epoch,
            cursor: record.cursor,
            watch_expiration: record.watch_expiration,
            last_activity: record.last_activity,
            cooldown: record.cooldown,
            state: seq,
            generation: record.generation,
            has_pending_imports: has_pending != 0,
        }))
    }

    pub(super) async fn status_op(
        &self,
        account: &AccountId,
    ) -> Result<Option<AccountStatus>, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin_read_snapshot().await?;
        let Some((record, seq)) = self.load_account_unlocked(&mut tx, account).await? else {
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(None);
        };
        let counts = sqlx::query(
            "SELECT (SELECT COUNT(*) FROM mailtide_messages WHERE account = $1) AS messages,
                    (SELECT COUNT(*) FROM mailtide_messages WHERE account = $1 AND content IS NULL) AS pending_imports,
                    (SELECT COUNT(*) FROM mailtide_messages WHERE account = $1 AND unverified IS NOT NULL) AS unverified",
        )
        .bind(account.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let messages = uint(
            "messages",
            counts
                .try_get("messages")
                .map_err(|e| corrupt("messages", e))?,
        )?;
        let pending_imports = uint(
            "pending_imports",
            counts
                .try_get("pending_imports")
                .map_err(|e| corrupt("pending_imports", e))?,
        )?;
        let unverified = uint(
            "unverified",
            counts
                .try_get("unverified")
                .map_err(|e| corrupt("unverified", e))?,
        )?;
        let mut jobs = JobCounts::default();
        for row in sqlx::query(
            "SELECT state, COUNT(*) AS n FROM mailtide_jobs WHERE account = $1 GROUP BY state",
        )
        .bind(account.as_str())
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?
        {
            let state: String = row.try_get("state").map_err(|e| corrupt("state", e))?;
            let n = uint("count", row.try_get("n").map_err(|e| corrupt("count", e))?)?;
            match state.as_str() {
                "ready" | "deferred" => jobs.ready += n,
                "running" => jobs.running += n,
                "blocked" => jobs.blocked += n,
                other => return Err(corrupt("state", other)),
            }
        }
        let mut actions = ActionCounts::default();
        for row in sqlx::query("SELECT intent FROM mailtide_intents WHERE account = $1")
            .bind(account.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?
        {
            let text: String = row.try_get("intent").map_err(|e| corrupt("intent", e))?;
            actions.add(&parse::<Intent>("intent", &text)?.state);
        }
        tx.rollback().await.map_err(|e| unavailable(&e))?;
        Ok(Some(AccountStatus {
            account: account.clone(),
            sync: record.sync,
            epoch: record.epoch,
            cursor: record.cursor,
            watch_expiration: record.watch_expiration,
            last_activity: record.last_activity,
            cooldown: record.cooldown,
            state: seq,
            generation: record.generation,
            messages,
            pending_imports,
            unverified,
            jobs,
            actions,
        }))
    }

    pub(super) async fn accounts_op(&self) -> Result<Vec<AccountId>, StoreError> {
        self.ensure_schema().await?;
        let rows = sqlx::query("SELECT account FROM mailtide_accounts")
            .fetch_all(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
        let mut accounts = rows
            .iter()
            .map(|row| {
                let text: String = row.try_get("account").map_err(|e| corrupt("account", e))?;
                AccountId::parse(&text).map_err(|e| corrupt("account", format!("{e:?}")))
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        accounts.sort();
        Ok(accounts)
    }

    pub(super) async fn message_ids_labelled_op(
        &self,
        account: &AccountId,
        label: &LabelId,
        after: Option<&MessageId>,
        limit: u32,
    ) -> Result<Vec<MessageId>, StoreError> {
        self.ensure_schema().await?;
        // `labels` holds a JSON array of ids: match the label's JSON string
        // as text, then confirm on the parsed set, reading on until `limit`
        // rows hold it exactly (a text match is only a filter).
        let c = self.c_collate();
        let pattern = label_pattern(label)?;
        let wanted = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut found = Vec::new();
        let mut from = after.map(|id| id.0.clone());
        while found.len() < wanted {
            let rows = if let Some(after) = from.as_deref() {
                let sql = format!(
                    "SELECT id, labels FROM mailtide_messages
                     WHERE account = $1 AND id{c} > $2 AND labels LIKE $3 ESCAPE '!'
                     ORDER BY id{c} LIMIT $4"
                );
                sqlx::query(AssertSqlSafe(sql))
                    .bind(account.as_str())
                    .bind(after)
                    .bind(pattern.as_str())
                    .bind(i64::from(limit))
                    .fetch_all(&self.pool)
                    .await
            } else {
                let sql = format!(
                    "SELECT id, labels FROM mailtide_messages
                     WHERE account = $1 AND labels LIKE $2 ESCAPE '!'
                     ORDER BY id{c} LIMIT $3"
                );
                sqlx::query(AssertSqlSafe(sql))
                    .bind(account.as_str())
                    .bind(pattern.as_str())
                    .bind(i64::from(limit))
                    .fetch_all(&self.pool)
                    .await
            }
            .map_err(|e| unavailable(&e))?;
            let read = rows.len();
            for row in rows {
                let id: String = row.try_get("id").map_err(|e| corrupt("id", e))?;
                let labels: String = row.try_get("labels").map_err(|e| corrupt("labels", e))?;
                if parse::<LabelSet>("labels", &labels)?.contains(label) && found.len() < wanted {
                    found.push(MessageId(id.clone()));
                }
                from = Some(id);
            }
            if read < wanted {
                break;
            }
        }
        Ok(found)
    }

    pub(super) async fn messages_op(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<MessageView>, StoreError> {
        self.ensure_schema().await?;
        // Read each row and its intents in the same statement, so a view
        // cannot combine an old observation with a newly cleared intent.
        let mut records: BTreeMap<MessageId, (MessageRecord, Vec<Intent>)> = BTreeMap::new();
        let wanted: Vec<&MessageId> = ids.iter().collect::<BTreeSet<_>>().into_iter().collect();
        for chunk in wanted.chunks(VIEW_CHUNK) {
            let placeholders = (2..chunk.len() + 2)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            // Only numbered placeholders are interpolated; ids are bound.
            let sql = format!(
                "SELECT m.id, m.thread_id, m.labels, m.checkpoint, m.unverified, m.content, i.intent
                 FROM mailtide_messages m LEFT JOIN mailtide_intents i
                 ON i.account = m.account AND i.message = m.id
                 WHERE m.account = $1 AND m.id IN ({placeholders})"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            for row in query
                .fetch_all(&self.pool)
                .await
                .map_err(|e| unavailable(&e))?
            {
                let id = MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?);
                let (_, intents) = match records.entry(id) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let record = message_from_row(entry.key(), &row)?;
                        entry.insert((record, Vec::new()))
                    }
                };
                let text: Option<String> =
                    row.try_get("intent").map_err(|e| corrupt("intent", e))?;
                if let Some(text) = text {
                    intents.push(parse::<Intent>("intent", &text)?);
                }
            }
        }
        Ok(ids
            .iter()
            .filter_map(|id| {
                records
                    .get(id)
                    .map(|(record, intents)| record.view(intents))
            })
            .collect())
    }

    pub(super) async fn threads_op(
        &self,
        account: &AccountId,
        ids: &[ThreadId],
    ) -> Result<Vec<ThreadView>, StoreError> {
        self.ensure_schema().await?;
        // The empty id is never a thread; each id is read once.
        let wanted: Vec<&ThreadId> = ids
            .iter()
            .filter(|id| !id.0.is_empty())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut members: BTreeMap<ThreadId, BTreeMap<MessageId, (MessageRecord, Vec<Intent>)>> =
            BTreeMap::new();
        for chunk in wanted.chunks(VIEW_CHUNK) {
            // One statement per chunk: each thread's rows and their intents
            // come from one snapshot, never a row from before a commit with
            // an intent from after it.
            let mut query =
                sqlx::query(AssertSqlSafe(thread_rows(chunk.len()))).bind(account.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            for row in query
                .fetch_all(&self.pool)
                .await
                .map_err(|e| unavailable(&e))?
            {
                let id = MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?);
                let thread_id = ThreadId(
                    row.try_get("thread_id")
                        .map_err(|e| corrupt("thread_id", e))?,
                );
                let (_, intents) = match members.entry(thread_id).or_default().entry(id) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let record = message_from_row(entry.key(), &row)?;
                        entry.insert((record, Vec::new()))
                    }
                };
                let intent: Option<String> =
                    row.try_get("intent").map_err(|e| corrupt("intent", e))?;
                if let Some(text) = intent {
                    intents.push(parse::<Intent>("intent", &text)?);
                }
            }
        }
        let views: BTreeMap<&ThreadId, ThreadView> = members
            .iter()
            .filter_map(|(id, rows)| {
                let views = rows
                    .values()
                    .map(|(record, intents)| record.view(intents))
                    .collect();
                Some((id, mailtide::thread::view(id, views)?))
            })
            .collect();
        Ok(ids.iter().filter_map(|id| views.get(id).cloned()).collect())
    }

    pub(super) async fn locate_op(
        &self,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<Vec<(MessageId, Located)>, StoreError> {
        self.ensure_schema().await?;
        // Two primary-key reads per chunk, rows first: a message deleted
        // between them has a tombstone by the second, which wins, so it is
        // never reported absent while it has a row.
        let mut found: BTreeMap<MessageId, Located> = BTreeMap::new();
        for chunk in ids.chunks(VIEW_CHUNK) {
            let placeholders = (2..chunk.len() + 2)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            // Only numbered placeholders are interpolated; ids are bound.
            let sql = format!(
                "SELECT id, CAST(CASE WHEN content IS NULL THEN 0 ELSE 1 END AS BIGINT) AS imported
                 FROM mailtide_messages WHERE account = $1 AND id IN ({placeholders})"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            for row in query
                .fetch_all(&self.pool)
                .await
                .map_err(|e| unavailable(&e))?
            {
                let id: String = row.try_get("id").map_err(|e| corrupt("id", e))?;
                let imported: i64 = row
                    .try_get("imported")
                    .map_err(|e| corrupt("imported", e))?;
                found.insert(
                    MessageId(id),
                    Located::Row {
                        imported: imported != 0,
                    },
                );
            }
            let sql = format!(
                "SELECT id FROM mailtide_tombstones WHERE account = $1 AND id IN ({placeholders})"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            for row in query
                .fetch_all(&self.pool)
                .await
                .map_err(|e| unavailable(&e))?
            {
                let id: String = row.try_get("id").map_err(|e| corrupt("id", e))?;
                found.insert(MessageId(id), Located::Tombstone);
            }
        }
        Ok(ids
            .iter()
            .map(|id| {
                let located = found.get(id).copied().unwrap_or(Located::Absent);
                (id.clone(), located)
            })
            .collect())
    }

    pub(super) async fn labels_op(&self, account: &AccountId) -> Result<Vec<Label>, StoreError> {
        self.ensure_schema().await?;
        load_labels(&self.pool, account).await
    }

    pub(super) async fn user_labels_oldest_first_op(
        &self,
        account: &AccountId,
    ) -> Result<Vec<LabelId>, StoreError> {
        self.ensure_schema().await?;
        let rows = sqlx::query(
            "SELECT id, defined_seq FROM mailtide_labels WHERE account = $1 AND kind = 'user'",
        )
        .bind(account.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| unavailable(&e))?;
        let mut ids = Vec::new();
        for row in rows {
            let id: String = row.try_get("id").map_err(|e| corrupt("id", e))?;
            if !mailtide::labels::system::is_system(&id) {
                let seq: i64 = row
                    .try_get("defined_seq")
                    .map_err(|e| corrupt("defined_seq", e))?;
                ids.push((seq, LabelId(id)));
            }
        }
        ids.sort_unstable();
        Ok(ids.into_iter().map(|(_, id)| id).collect())
    }
}

/// A `LIKE … ESCAPE '!'` pattern finding rows whose `labels` column holds
/// `label`: the id as the column's JSON spells it, `LIKE`'s wildcards and
/// the escape character escaped (`!`, not a backslash, whose meaning in a
/// Postgres string literal depends on `standard_conforming_strings`). A
/// match is only a filter (`SQLite` compares ASCII case-insensitively):
/// callers check the parsed set.
pub(super) fn label_pattern(label: &LabelId) -> Result<String, StoreError> {
    let mut pattern = String::from("%");
    for c in json(&label.0)?.chars() {
        if matches!(c, '!' | '%' | '_') {
            pattern.push('!');
        }
        pattern.push(c);
    }
    pattern.push('%');
    Ok(pattern)
}

/// The ids of a thread's rows, for thread action admission. Served by the
/// `mailtide_messages_thread` index (migration 6).
pub(crate) const THREAD_MEMBERS: &str =
    "SELECT id FROM mailtide_messages WHERE account = $1 AND thread_id = $2";

/// The rows of `count` threads with their intents, one row per (message,
/// intent): one statement, so one snapshot. Served by the
/// `mailtide_messages_thread` index (migration 6).
pub(crate) fn thread_rows(count: usize) -> String {
    let placeholders = (2..count + 2)
        .map(|n| format!("${n}"))
        .collect::<Vec<_>>()
        .join(", ");
    // Only numbered placeholders are interpolated; ids are bound.
    format!(
        "SELECT m.id, m.thread_id, m.labels, m.checkpoint, m.unverified, m.content, i.intent
         FROM mailtide_messages m
         LEFT JOIN mailtide_intents i ON i.account = m.account AND i.message = m.id
         WHERE m.account = $1 AND m.thread_id IN ({placeholders})"
    )
}
