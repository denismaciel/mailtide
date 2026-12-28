//! Change feed pagination, consumer cursors, and log compaction in SQL.

use std::collections::{BTreeMap, BTreeSet};

use mailtide::ids::{AccountId, LabelId, MessageId, Timestamp};
use mailtide::mirror::StoredContent;
use mailtide::revision::{
    AckOutcome, Change, ChangeEntry, ChangeFeed, ChangePage, ConsumerList, ConsumerName,
    FeedCursor, FeedPosition, Retention, StateSeq, cut_page, page_window,
};
use sqlx::{Any, AssertSqlSafe, Row, Transaction};

use crate::StoreError;

use super::load::read_consumers;
use super::queries::label_pattern;
use super::write::write_consumers;
use super::{SqlStore, VIEW_CHUNK, corrupt, int, parse, uint, unavailable};

impl SqlStore {
    pub(crate) async fn changes(
        &self,
        account: &AccountId,
        since: FeedCursor,
        limit: u32,
    ) -> Result<ChangeFeed, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin_read_snapshot().await?;
        let row = sqlx::query(
            "SELECT log_floor, generation, seq FROM mailtide_accounts WHERE account = $1",
        )
        .bind(account.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let Some(row) = row else {
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(ChangeFeed::Page(ChangePage {
                generation: 0,
                head: StateSeq(0),
                changes: Vec::new(),
                next: since,
                has_more: false,
            }));
        };
        let get = |name: &str| {
            row.try_get::<i64, _>(name)
                .map_err(|e| corrupt(name, e))
                .and_then(|v| uint(name, v))
        };
        let (floor, generation, head) = (
            StateSeq(get("log_floor")?),
            get("generation")?,
            StateSeq(get("seq")?),
        );
        if since.is_compacted(floor) {
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(ChangeFeed::TooOld {
                generation,
                oldest: floor,
            });
        }
        let mut page = Self::change_page(&mut tx, account, since, limit).await?;
        tx.rollback().await.map_err(|e| unavailable(&e))?;
        page.generation = generation;
        page.head = head;
        Ok(ChangeFeed::Page(page))
    }

    pub(super) async fn change_page(
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        since: FeedCursor,
        limit: u32,
    ) -> Result<ChangePage, StoreError> {
        // One keyset read on the log's key for the page's window (`limit`
        // entries and one more, which says where the last commit in the
        // window ends): the page is cut from it at the last commit boundary
        // within `limit`. A commit position reads after every entry of its
        // commit.
        let rows = sqlx::query(
            "SELECT seq, idx, change FROM mailtide_changes
             WHERE account = $1 AND (seq, idx) > ($2, $3) ORDER BY seq, idx LIMIT $4",
        )
        .bind(account.as_str())
        .bind(int("since", since.seq.0)?)
        .bind(since.entry.map_or(i64::MAX, i64::from))
        .bind(i64::from(page_window(limit)))
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let window = rows
            .iter()
            .map(|row| {
                let seq: i64 = row.try_get("seq").map_err(|e| corrupt("seq", e))?;
                let idx: i64 = row.try_get("idx").map_err(|e| corrupt("idx", e))?;
                Ok((
                    StateSeq(uint("seq", seq)?),
                    u32::try_from(idx).map_err(|e| corrupt("idx", e))?,
                ))
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        let cut = cut_page(&window, limit);
        let mut changes = Vec::with_capacity(cut.take);
        for (row, (state, index)) in rows.iter().zip(window).take(cut.take) {
            let change: String = row.try_get("change").map_err(|e| corrupt("change", e))?;
            changes.push(ChangeEntry {
                state,
                index,
                change: parse::<Change>("change", &change)?,
                content: None,
            });
        }
        let with_content = |change: &Change| match change {
            Change::MessageImported { id, .. } | Change::FactsRefreshed { id, .. } => {
                Some(id.clone())
            }
            _ => None,
        };
        let imported: Vec<MessageId> = changes
            .iter()
            .filter_map(|entry| with_content(&entry.change))
            .collect();
        // A page can hold a message's import and its refresh: both show the
        // content as stored now, from the same snapshot transaction.
        let contents = Self::contents(tx, account, &imported).await?;
        for entry in &mut changes {
            if let Some(id) = with_content(&entry.change) {
                entry.content = contents.get(&id).cloned();
            }
        }
        let next = cut.next.unwrap_or(since);
        Ok(ChangePage {
            generation: 0,
            head: next.seq,
            changes,
            next,
            has_more: cut.has_more,
        })
    }

    /// The stored content of those of `ids` that are imported and still
    /// held: one query per chunk of ids (a page can hold up to
    /// `MAX_FEED_PAGE` imports).
    pub(super) async fn contents(
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        ids: &[MessageId],
    ) -> Result<BTreeMap<MessageId, StoredContent>, StoreError> {
        let mut contents = BTreeMap::new();
        for chunk in ids.chunks(VIEW_CHUNK) {
            let placeholders = (2..chunk.len() + 2)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            // Only numbered placeholders are interpolated; ids are bound.
            let sql = format!(
                "SELECT id, content FROM mailtide_messages
                 WHERE account = $1 AND id IN ({placeholders}) AND content IS NOT NULL"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            for row in query
                .fetch_all(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?
            {
                let id = MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?);
                let text: String = row.try_get("content").map_err(|e| corrupt("content", e))?;
                contents.insert(id, parse::<StoredContent>("content", &text)?);
            }
        }
        Ok(contents)
    }

    pub(super) async fn compact_op(
        &self,
        account: &AccountId,
        retention: &Retention,
    ) -> Result<u64, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some(mut mirror) = self.load_consumers(&mut tx, account).await? else {
            return Ok(0);
        };
        let before = mirror.clone();
        let Some(through) = mirror.retain(retention) else {
            // No bound and no consumer: nothing to drop, no cursor to see.
            return Ok(0);
        };
        let removed = sqlx::query("DELETE FROM mailtide_changes WHERE account = $1 AND seq <= $2")
            .bind(account.as_str())
            .bind(int("through", through.0)?)
            .execute(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?
            .rows_affected();
        Self::write_account(&mut tx, account, &mirror.record, mirror.seq).await?;
        write_consumers(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(removed)
    }

    pub(super) async fn ack_op(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
        at: FeedPosition,
        now: Timestamp,
    ) -> Result<AckOutcome, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let mut mirror = self
            .load_consumers(&mut tx, account)
            .await?
            .ok_or(StoreError::NotTracked)?;
        let before = mirror.clone();
        let outcome = mirror.ack(consumer, at, now);
        write_consumers(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(outcome)
    }

    pub(super) async fn consumers_op(
        &self,
        account: &AccountId,
    ) -> Result<ConsumerList, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin_read_snapshot().await?;
        let Some((record, _)) = self.load_account_unlocked(&mut tx, account).await? else {
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(ConsumerList {
                generation: 0,
                floor: StateSeq(0),
                cursors: Vec::new(),
            });
        };
        let cursors = read_consumers(&mut tx, account).await?;
        tx.rollback().await.map_err(|e| unavailable(&e))?;
        Ok(ConsumerList {
            generation: record.generation,
            floor: record.log_floor,
            cursors,
        })
    }

    pub(super) async fn drop_consumer_op(
        &self,
        account: &AccountId,
        consumer: &ConsumerName,
    ) -> Result<bool, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        // The account row lock serializes this with acks and compactions.
        if self.load_account(&mut tx, account).await?.is_none() {
            return Ok(false);
        }
        let removed =
            sqlx::query("DELETE FROM mailtide_consumers WHERE account = $1 AND name = $2")
                .bind(account.as_str())
                .bind(consumer.as_str())
                .execute(&mut *tx)
                .await
                .map_err(|e| unavailable(&e))?
                .rows_affected();
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(removed > 0)
    }
}

/// The messages whose row may carry one of `labels`, or that have an
/// intent on one: one statement per chunk of labels, however many a listing
/// removes. The `labels` column is matched as text, which may find more rows
/// than carry them (`SQLite` compares ASCII case-insensitively); the shared
/// rules decide on each row.
pub(super) async fn carrying(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
    labels: &BTreeSet<LabelId>,
) -> Result<BTreeSet<MessageId>, StoreError> {
    let labels: Vec<&LabelId> = labels.iter().collect();
    let mut ids = BTreeSet::new();
    for chunk in labels.chunks(VIEW_CHUNK / 2) {
        let patterns = chunk
            .iter()
            .map(|label| label_pattern(label))
            .collect::<Result<Vec<_>, _>>()?;
        let n = chunk.len();
        let likes = (2..n + 2)
            .map(|i| format!("labels LIKE ${i} ESCAPE '!'"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let names = (n + 2..2 * n + 2)
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let sql = format!(
            "SELECT id FROM mailtide_messages WHERE account = $1 AND ({likes})
             UNION SELECT message AS id FROM mailtide_intents WHERE account = $1 AND label IN ({names})"
        );
        let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
        for pattern in patterns {
            query = query.bind(pattern);
        }
        for label in chunk {
            query = query.bind(label.0.as_str());
        }
        for row in query
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?
        {
            ids.insert(MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?));
        }
    }
    Ok(ids)
}
