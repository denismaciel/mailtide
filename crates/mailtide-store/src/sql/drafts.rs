//! Draft index reads and writes in SQL.

use std::collections::BTreeSet;

use mailtide::drafts::{
    DraftIndex, DraftRecord, DraftRecorded, DraftState, DraftView, DraftWrite, SendEnd,
};
use mailtide::ids::{AccountId, DraftId, MessageId, ThreadId, Timestamp};
use mailtide::mirror::{AccountMirror, StoredContent};
use sqlx::any::AnyRow;
use sqlx::{Any, AssertSqlSafe, Row, Transaction};

use crate::StoreError;

use super::load::LoadContent;
use super::submissions::load_token;
use super::{SqlStore, VIEW_CHUNK, corrupt, json, parse, unavailable};

impl SqlStore {
    /// Record mailtide's own draft call (`Store::record_draft`): one
    /// transaction under the account row's lock, so `BeginSend`'s
    /// compare-and-set has one winner across processes.
    pub(crate) async fn record_draft(
        &self,
        account: &AccountId,
        write: &DraftWrite,
        now: Timestamp,
    ) -> Result<DraftRecorded, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            return Err(StoreError::NotTracked);
        };
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        mirror.drafts = load_drafts(&mut *tx, account).await?;
        if let DraftWrite::BeginSend { draft, .. } = write
            && let Some(token) = mirror
                .drafts
                .get(draft)
                .and_then(|row| row.tracking_id.clone())
        {
            load_token(&mut tx, account, &token, &mut mirror).await?;
        }
        Self::load_account_jobs(&mut tx, account, &mut mirror).await?;
        // A sent message the mirror may not have seen gets a verification;
        // a changed draft may point at an already-imported message whose
        // tracking id should populate the row.
        match write {
            DraftWrite::EndSend {
                end: SendEnd::Sent { message, .. },
                ..
            } => {
                Self::load_rows(
                    &mut tx,
                    account,
                    std::slice::from_ref(message),
                    LoadContent::PresenceOnly,
                    &mut mirror,
                )
                .await?;
            }
            DraftWrite::EndSend {
                end: SendEnd::Changed { message, .. },
                ..
            } => {
                Self::load_rows(
                    &mut tx,
                    account,
                    std::slice::from_ref(message),
                    LoadContent::Full,
                    &mut mirror,
                )
                .await?;
            }
            _ => {}
        }
        let before = mirror.clone();
        let outcome = mirror.record_draft(write, now);
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(outcome)
    }

    /// Up to `limit` drafts after `after` (`Store::drafts`), or the one
    /// named `only`, with the Message-ID of their imported messages.
    pub(super) async fn draft_views(
        &self,
        account: &AccountId,
        after: Option<&DraftId>,
        only: Option<&DraftId>,
        limit: u32,
    ) -> Result<Vec<DraftView>, StoreError> {
        self.ensure_schema().await?;
        let c = self.c_collate();
        let rows = match (only, after) {
            (Some(id), _) => {
                let sql = format!(
                    "SELECT d.id, d.message, d.thread_id, d.tracking_id, d.state, d.since, m.content
                     FROM mailtide_drafts d LEFT JOIN mailtide_messages m
                       ON m.account = d.account AND m.id = d.message
                     WHERE d.account = $1 AND d.id = $2 ORDER BY d.id{c} LIMIT $3"
                );
                sqlx::query(AssertSqlSafe(sql))
                    .bind(account.as_str())
                    .bind(id.0.as_str())
                    .bind(i64::from(limit))
                    .fetch_all(&self.pool)
                    .await
            }
            (None, Some(after)) => {
                let sql = format!(
                    "SELECT d.id, d.message, d.thread_id, d.tracking_id, d.state, d.since, m.content
                     FROM mailtide_drafts d LEFT JOIN mailtide_messages m
                       ON m.account = d.account AND m.id = d.message
                     WHERE d.account = $1 AND d.id{c} > $2 ORDER BY d.id{c} LIMIT $3"
                );
                sqlx::query(AssertSqlSafe(sql))
                    .bind(account.as_str())
                    .bind(after.0.as_str())
                    .bind(i64::from(limit))
                    .fetch_all(&self.pool)
                    .await
            }
            (None, None) => {
                let sql = format!(
                    "SELECT d.id, d.message, d.thread_id, d.tracking_id, d.state, d.since, m.content
                     FROM mailtide_drafts d LEFT JOIN mailtide_messages m
                       ON m.account = d.account AND m.id = d.message
                     WHERE d.account = $1 ORDER BY d.id{c} LIMIT $2"
                );
                sqlx::query(AssertSqlSafe(sql))
                    .bind(account.as_str())
                    .bind(i64::from(limit))
                    .fetch_all(&self.pool)
                    .await
            }
        }
        .map_err(|e| unavailable(&e))?;
        rows.iter().map(draft_view_from_row).collect()
    }

    /// Drafts belonging to any of `thread_ids`, in draft id order, with the
    /// Message-ID of their imported messages.
    pub(super) async fn draft_views_for_threads(
        &self,
        account: &AccountId,
        thread_ids: &[ThreadId],
    ) -> Result<Vec<DraftView>, StoreError> {
        self.ensure_schema().await?;
        let wanted: Vec<&ThreadId> = thread_ids
            .iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let mut views = Vec::new();
        for chunk in wanted.chunks(VIEW_CHUNK) {
            let sql = drafts_for_threads_sql(chunk.len());
            let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            let rows = query
                .fetch_all(&self.pool)
                .await
                .map_err(|e| unavailable(&e))?;
            for row in &rows {
                views.push(draft_view_from_row(row)?);
            }
        }
        views.sort_by(|a, b| a.draft_id.cmp(&b.draft_id));
        Ok(views)
    }
}

/// The drafts of `count` threads with their imported message content. Served
/// by the `mailtide_drafts_thread` index (migration 15); sorted by draft id
/// in Rust so SQLite never prefers a full-account PK scan to avoid a sort.
pub(crate) fn drafts_for_threads_sql(count: usize) -> String {
    let placeholders = (2..count + 2)
        .map(|n| format!("${n}"))
        .collect::<Vec<_>>()
        .join(", ");
    // Only numbered placeholders are interpolated; values are bound.
    format!(
        "SELECT d.id, d.message, d.thread_id, d.tracking_id, d.state, d.since, m.content
         FROM mailtide_drafts d LEFT JOIN mailtide_messages m
           ON m.account = d.account AND m.id = d.message
         WHERE d.account = $1 AND d.thread_id IN ({placeholders})"
    )
}

fn draft_view_from_row(row: &AnyRow) -> Result<DraftView, StoreError> {
    let record = draft_from_row(row)?;
    let content: Option<String> = row.try_get("content").map_err(|e| corrupt("content", e))?;
    let message_id = content
        .as_deref()
        .map(|text| parse::<StoredContent>("content", text))
        .transpose()?
        .and_then(|stored| stored.headers.rfc822_message_id);
    Ok(record.view(message_id))
}

/// Every draft row of `account`.
pub(super) async fn load_drafts<'e, E>(
    executor: E,
    account: &AccountId,
) -> Result<DraftIndex, StoreError>
where
    E: sqlx::Executor<'e, Database = Any>,
{
    let rows = sqlx::query(
        "SELECT id, message, thread_id, tracking_id, state, since FROM mailtide_drafts WHERE account = $1",
    )
    .bind(account.as_str())
    .fetch_all(executor)
    .await
    .map_err(|e| unavailable(&e))?;
    rows.iter()
        .map(|row| draft_from_row(row).map(|record| (record.id.clone(), record)))
        .collect()
}

/// The draft rows whose `column` (`message` or `tracking_id`) is one of
/// `values`, into `mirror`.
pub(super) async fn load_drafts_where(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
    column: &'static str,
    values: &[&str],
    mirror: &mut AccountMirror,
) -> Result<(), StoreError> {
    for chunk in values.chunks(VIEW_CHUNK) {
        let placeholders = (2..chunk.len() + 2)
            .map(|n| format!("${n}"))
            .collect::<Vec<_>>()
            .join(", ");
        // Only a constant column and numbered placeholders are interpolated.
        let sql = format!(
            "SELECT id, message, thread_id, tracking_id, state, since FROM mailtide_drafts
             WHERE account = $1 AND {column} IN ({placeholders})"
        );
        let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
        for value in chunk {
            query = query.bind(*value);
        }
        for row in query
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?
        {
            let record = draft_from_row(&row)?;
            mirror.drafts.insert(record.id.clone(), record);
        }
    }
    Ok(())
}

pub(super) fn draft_from_row(row: &AnyRow) -> Result<DraftRecord, StoreError> {
    let state: String = row
        .try_get("state")
        .map_err(|e| corrupt("draft state", e))?;
    Ok(DraftRecord {
        id: DraftId(row.try_get("id").map_err(|e| corrupt("draft id", e))?),
        message: MessageId(
            row.try_get("message")
                .map_err(|e| corrupt("draft message", e))?,
        ),
        thread_id: ThreadId(
            row.try_get("thread_id")
                .map_err(|e| corrupt("draft thread_id", e))?,
        ),
        tracking_id: row
            .try_get("tracking_id")
            .map_err(|e| corrupt("tracking_id", e))?,
        state: parse::<DraftState>("draft state", &state)?,
        since: Timestamp(row.try_get("since").map_err(|e| corrupt("since", e))?),
    })
}

/// Write the draft rows that changed: rows that go or change are deleted
/// first, so a row re-pointed at a message never meets the unique index
/// while another still names it.
pub(super) async fn write_drafts(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    before: &AccountMirror,
    after: &AccountMirror,
) -> Result<(), StoreError> {
    let changed: Vec<&DraftId> = before
        .drafts
        .keys()
        .chain(after.drafts.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|id| before.drafts.get(*id) != after.drafts.get(*id))
        .collect();
    for id in &changed {
        if before.drafts.contains_key(*id) {
            sqlx::query("DELETE FROM mailtide_drafts WHERE account = $1 AND id = $2")
                .bind(account)
                .bind(id.0.as_str())
                .execute(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
    }
    for id in changed {
        let Some(record) = after.drafts.get(id) else {
            continue;
        };
        sqlx::query(
            "INSERT INTO mailtide_drafts (account, id, message, thread_id, tracking_id, state, since)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(account)
        .bind(record.id.0.as_str())
        .bind(record.message.0.as_str())
        .bind(record.thread_id.0.as_str())
        .bind(record.tracking_id.as_deref())
        .bind(json(&record.state)?)
        .bind(record.since.0)
        .execute(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}
