//! Loading accounts, partial mirrors, rows, jobs, intents, labels, and consumers from SQL.

use std::collections::{BTreeMap, BTreeSet};

use mailtide::commit::{Commit, MessageOp};
use mailtide::drafts::DraftOp;
use mailtide::gmail::{Label, LabelColor, LabelKind, LabelListVisibility, MessageListVisibility};
use mailtide::ids::{
    AccountId, EngineVersion, Epoch, HistoryId, LabelId, MessageId, ThreadId, Timestamp,
};
use mailtide::jobs::{AttemptId, Job, JobKind, JobOp, JobState};
use mailtide::labels::LabelSet;
use mailtide::mirror::{AccountMirror, AccountRecord, Content, MessageRecord, StoredContent};
use mailtide::outbox::{ActionRequest, Intent, IntentOp};
use mailtide::revision::{ConsumerCursor, ConsumerName, FeedCursor, StateSeq};
use sqlx::any::AnyRow;
use sqlx::{Any, AssertSqlSafe, Row, Transaction};

use crate::StoreError;

use super::drafts::{load_drafts, load_drafts_where};
use super::feed::carrying;
use super::queries::THREAD_MEMBERS;
use super::submissions::{load_import_submissions, submission_from_row};
use super::{
    LOAD_CHUNK, SqlStore, corrupt, int, kind_from, parse, priority_from, scope_from, uint,
    unavailable,
};

/// Whether [`SqlStore::load_rows`] reads and parses `mailtide_messages.content`
/// JSON or only checks whether `content IS NOT NULL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LoadContent {
    /// Load and parse `StoredContent` JSON into [`Content::Imported`].
    Full,
    /// Only check `content IS NOT NULL`, yielding [`Content::Pending`] or
    /// [`Content::ImportedUnloaded`] without reading or parsing JSON.
    PresenceOnly,
}

impl SqlStore {
    pub(super) async fn load_account(
        &self,
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
    ) -> Result<Option<(AccountRecord, StateSeq)>, StoreError> {
        self.read_account(tx, account, self.lock_suffix()).await
    }

    /// The account row without locking it, for reads that must not wait on
    /// a running commit.
    pub(super) async fn load_account_unlocked(
        &self,
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
    ) -> Result<Option<(AccountRecord, StateSeq)>, StoreError> {
        self.read_account(tx, account, "").await
    }

    pub(super) async fn read_account(
        &self,
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        lock: &'static str,
    ) -> Result<Option<(AccountRecord, StateSeq)>, StoreError> {
        let sql = format!(
            "SELECT epoch, engine_version, cursor, sync, watch_expiration, last_activity, cooldown, rng_seed, seq, log_floor, generation, labels_refreshed_at,
               label_generation, deleted_labels, drafts_generation, drafts_refreshed_at, audited_at, audit_progress, audit_schedule
             FROM mailtide_accounts WHERE account = $1{lock}"
        );
        // Only a constant lock clause is appended.
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(account.as_str())
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
        let Some(row) = row else {
            return Ok(None);
        };
        let get_i = |name: &str| row.try_get::<i64, _>(name).map_err(|e| corrupt(name, e));
        let get_oi = |name: &str| {
            row.try_get::<Option<i64>, _>(name)
                .map_err(|e| corrupt(name, e))
        };
        let sync: String = row.try_get("sync").map_err(|e| corrupt("sync", e))?;
        let cooldown: Option<String> = row
            .try_get("cooldown")
            .map_err(|e| corrupt("cooldown", e))?;
        let deleted_labels: Option<String> = row
            .try_get("deleted_labels")
            .map_err(|e| corrupt("deleted_labels", e))?;
        let audit_progress: Option<String> = row
            .try_get("audit_progress")
            .map_err(|e| corrupt("audit_progress", e))?;
        let audit_schedule: Option<String> = row
            .try_get("audit_schedule")
            .map_err(|e| corrupt("audit_schedule", e))?;
        let record = AccountRecord {
            epoch: Epoch(uint("epoch", get_i("epoch")?)?),
            engine_version: EngineVersion(
                u32::try_from(get_i("engine_version")?)
                    .map_err(|e| corrupt("engine_version", e))?,
            ),
            cursor: get_oi("cursor")?
                .map(|c| uint("history id", c).map(HistoryId))
                .transpose()?,
            sync: parse("sync", &sync)?,
            watch_expiration: get_oi("watch_expiration")?.map(Timestamp),
            last_activity: get_oi("last_activity")?.map(Timestamp),
            cooldown: cooldown
                .as_deref()
                .map(|c| parse("cooldown", c))
                .transpose()?,
            rng_seed: get_i("rng_seed")?.cast_unsigned(),
            labels_refreshed_at: get_oi("labels_refreshed_at")?.map(Timestamp),
            audited_at: get_oi("audited_at")?.map(Timestamp),
            audit_progress: audit_progress
                .as_deref()
                .map(|value| parse("audit_progress", value))
                .transpose()?,
            audit_schedule: audit_schedule
                .as_deref()
                .map(|value| parse("audit_schedule", value))
                .transpose()?
                .unwrap_or_default(),
            log_floor: StateSeq(uint("log_floor", get_i("log_floor")?)?),
            generation: uint("generation", get_i("generation")?)?,
            label_generation: uint("label_generation", get_i("label_generation")?)?,
            deleted_labels: deleted_labels
                .as_deref()
                .map(|text| parse::<BTreeMap<LabelId, i64>>("deleted_labels", text))
                .transpose()?
                .unwrap_or_default()
                .into_iter()
                .map(|(id, at)| (id, Timestamp(at)))
                .collect(),
            drafts_generation: uint("drafts_generation", get_i("drafts_generation")?)?,
            drafts_refreshed_at: get_oi("drafts_refreshed_at")?.map(Timestamp),
        };
        Ok(Some((record, StateSeq(uint("seq", get_i("seq")?)?))))
    }

    /// The account row, locked, with its consumer cursors: what acks and
    /// compactions decide over. `None` for an unknown account.
    pub(super) async fn load_consumers(
        &self,
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
    ) -> Result<Option<AccountMirror>, StoreError> {
        let Some((record, seq)) = self.load_account(tx, account).await? else {
            return Ok(None);
        };
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        for cursor in read_consumers(tx, account).await? {
            mirror.consumers.insert(cursor.name.clone(), cursor);
        }
        Ok(Some(mirror))
    }

    // ------------------------------------------------------------ partial mirror

    /// Load the rows a commit can touch into a partial mirror.
    pub(super) async fn load_partial(
        &self,
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        record: AccountRecord,
        seq: StateSeq,
        commit: &Commit,
    ) -> Result<AccountMirror, StoreError> {
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        let mut ids: BTreeSet<MessageId> = BTreeSet::new();
        let mut finish_baseline: Option<HistoryId> = None;
        for op in &commit.messages {
            match op {
                MessageOp::Observe(observation) | MessageOp::MarkImported { observation, .. } => {
                    ids.insert(observation.id.clone());
                }
                MessageOp::PatchLabels { id, .. }
                | MessageOp::Tombstone { id, .. }
                | MessageOp::Listed { id, .. } => {
                    ids.insert(id.clone());
                }
                MessageOp::FinishReconcile { baseline } => finish_baseline = Some(*baseline),
            }
        }
        let job_messages = commit
            .claim
            .iter()
            .map(|claim| &claim.kind)
            .chain(commit.jobs.iter().map(|op| match op {
                mailtide::jobs::JobOp::Enqueue(job) => &job.kind,
                mailtide::jobs::JobOp::Finish { claim, .. } => &claim.kind,
            }))
            .filter_map(JobKind::message);
        ids.extend(job_messages.cloned());
        // A listing is checked against the tombstones of what it names.
        for op in &commit.drafts {
            match op {
                DraftOp::Reconcile(listing) => {
                    ids.extend(listing.listed.iter().map(|d| d.message.clone()));
                }
            }
        }
        for op in &commit.intents {
            match op {
                IntentOp::Request(ActionRequest::Messages { ids: targets, .. }) => {
                    ids.extend(targets.iter().cloned());
                }
                IntentOp::Request(ActionRequest::Thread { id: thread, .. }) => {
                    let rows = sqlx::query(THREAD_MEMBERS)
                        .bind(account.as_str())
                        .bind(thread.0.as_str())
                        .fetch_all(&mut **tx)
                        .await
                        .map_err(|e| unavailable(&e))?;
                    for row in rows {
                        ids.insert(MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?));
                    }
                }
                IntentOp::Delivered { versions, .. } | IntentOp::Block { versions, .. } => {
                    ids.extend(versions.iter().map(|d| d.message.clone()));
                }
            }
        }
        // A label that goes leaves every row that carries it and every
        // intent on it: load those too (and the definitions, which a listing
        // is compared with).
        if !commit.labels.is_empty() {
            mirror.labels = load_labels(&mut **tx, account).await?;
            let removed: BTreeSet<LabelId> = commit
                .labels
                .iter()
                .flat_map(|op| {
                    mailtide::mirror::removed_labels(
                        &mirror.labels,
                        mirror.record.label_generation,
                        op,
                    )
                })
                .collect();
            ids.extend(carrying(tx, account, &removed).await?);
        }
        if let Some(baseline) = finish_baseline {
            let rows = sqlx::query(
                "SELECT id FROM mailtide_messages WHERE account = $1 AND (checkpoint IS NULL OR checkpoint < $2)
                 UNION SELECT id FROM mailtide_seen WHERE account = $1",
            )
            .bind(account.as_str())
            .bind(int("baseline", baseline.0)?)
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
            for row in rows {
                ids.insert(MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?));
            }
        }
        let ids: Vec<MessageId> = ids.into_iter().collect();
        let load_content = if commit.drafts.is_empty() {
            LoadContent::PresenceOnly
        } else {
            LoadContent::Full
        };
        Self::load_rows(tx, account, &ids, load_content, &mut mirror).await?;
        Self::load_account_jobs(tx, account, &mut mirror).await?;
        Self::load_commit_drafts(tx, account, commit, &ids, &mut mirror).await?;
        load_import_submissions(tx, account, &commit.messages, &mut mirror).await?;
        self.load_pending_submission_if_finishing(tx, account, commit, &mut mirror)
            .await?;
        Ok(mirror)
    }

    async fn load_pending_submission_if_finishing(
        &self,
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        commit: &Commit,
        mirror: &mut AccountMirror,
    ) -> Result<(), StoreError> {
        let finishes_submissions = commit
            .claim
            .as_ref()
            .is_some_and(|claim| claim.kind == JobKind::SendSubmissions)
            || commit.jobs.iter().any(|op| {
                matches!(
                    op,
                    JobOp::Finish { claim, .. } if claim.kind == JobKind::SendSubmissions
                )
            });
        if finishes_submissions {
            let limit =
                i64::try_from(mirror.submissions.len().saturating_add(1)).unwrap_or(i64::MAX);
            let c = self.c_collate();
            // Fetch enough earliest due rows to guarantee including at least one
            // submission not already loaded (which this commit may confirm).
            let sql = format!(
                "SELECT data FROM mailtide_submissions
                 WHERE account = $1 AND due_at IS NOT NULL
                 ORDER BY due_at, key{c} LIMIT $2"
            );
            let rows = sqlx::query(AssertSqlSafe(sql))
                .bind(account.as_str())
                .bind(limit)
                .fetch_all(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?;
            for row in &rows {
                let row = submission_from_row(row)?;
                mirror
                    .submissions
                    .entry(row.view.key.clone())
                    .or_insert(row);
            }
        }
        Ok(())
    }

    /// The draft rows a commit can touch: all of them for a listing;
    /// otherwise those naming its messages (`ids`), and those whose
    /// tracking id an imported message carries.
    pub(super) async fn load_commit_drafts(
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        commit: &Commit,
        ids: &[MessageId],
        mirror: &mut AccountMirror,
    ) -> Result<(), StoreError> {
        if commit.drafts.is_empty() {
            let touches_drafts = commit.messages.iter().any(|op| {
                matches!(
                    op,
                    MessageOp::Observe(_)
                        | MessageOp::PatchLabels { .. }
                        | MessageOp::MarkImported { .. }
                        | MessageOp::Tombstone { .. }
                )
            });
            if !touches_drafts {
                return Ok(());
            }
            let tracking: Vec<&str> = commit
                .messages
                .iter()
                .filter_map(|op| match op {
                    MessageOp::MarkImported { facts, .. } => {
                        facts.as_ref().and_then(|f| f.tracking_id.as_deref())
                    }
                    MessageOp::Observe(_)
                    | MessageOp::PatchLabels { .. }
                    | MessageOp::Tombstone { .. }
                    | MessageOp::Listed { .. }
                    | MessageOp::FinishReconcile { .. } => None,
                })
                .collect();
            let names: Vec<&str> = ids.iter().map(|id| id.0.as_str()).collect();
            load_drafts_where(tx, account, "message", &names, mirror).await?;
            load_drafts_where(tx, account, "tracking_id", &tracking, mirror).await?;
        } else {
            mirror.drafts = load_drafts(&mut **tx, account).await?;
        }
        Ok(())
    }

    /// Load the rows of `ids` into `mirror`: five set-based queries per chunk
    /// of ids, not five per message (a mailbox's first reconcile touches every
    /// message; per-row loading took longer than any timeout on large ones).
    pub(super) async fn load_rows(
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        ids: &[MessageId],
        content: LoadContent,
        mirror: &mut AccountMirror,
    ) -> Result<(), StoreError> {
        for chunk in ids.chunks(LOAD_CHUNK) {
            let placeholders = (2..chunk.len() + 2)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            let fetch = |sql: String| {
                let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
                for id in chunk {
                    query = query.bind(id.0.as_str());
                }
                query
            };
            // Only numbered placeholders are interpolated; ids are bound.
            load_message_chunk(tx, account, chunk, &placeholders, content, mirror).await?;
            for row in fetch(format!(
                "SELECT id, checkpoint FROM mailtide_tombstones WHERE account = $1 AND id IN ({placeholders})"
            ))
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?
            {
                let id = MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?);
                let checkpoint: i64 = row
                    .try_get("checkpoint")
                    .map_err(|e| corrupt("checkpoint", e))?;
                mirror
                    .tombstones
                    .insert(id, HistoryId(uint("checkpoint", checkpoint)?));
            }
            for row in fetch(format!(
                "SELECT kind, message, priority, failed_attempts, state, due_at, attempt, failure
                 FROM mailtide_jobs WHERE account = $1 AND message IN ({placeholders})"
            ))
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?
            {
                let job = job_from_row(&row)?;
                mirror.jobs.insert(job.kind.clone(), job);
            }
            for row in fetch(format!(
                "SELECT intent FROM mailtide_intents WHERE account = $1 AND message IN ({placeholders})"
            ))
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?
            {
                let text: String = row.try_get("intent").map_err(|e| corrupt("intent", e))?;
                let intent = parse::<Intent>("intent", &text)?;
                mirror
                    .intents
                    .insert((intent.message.clone(), intent.label.clone()), intent);
            }
            for row in fetch(format!(
                "SELECT id, scope FROM mailtide_seen WHERE account = $1 AND id IN ({placeholders})"
            ))
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?
            {
                let id = MessageId(row.try_get("id").map_err(|e| corrupt("id", e))?);
                let scope: String = row.try_get("scope").map_err(|e| corrupt("scope", e))?;
                mirror
                    .seen
                    .entry(id)
                    .or_default()
                    .insert(scope_from(&scope)?);
            }
        }
        Ok(())
    }

    /// Load the account-level jobs (an empty message key): a commit that
    /// enqueues one must see it, or it would replace a running claim.
    pub(super) async fn load_account_jobs(
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        mirror: &mut AccountMirror,
    ) -> Result<(), StoreError> {
        for row in sqlx::query(
            "SELECT kind, message, priority, failed_attempts, state, due_at, attempt, failure
             FROM mailtide_jobs WHERE account = $1 AND message = ''",
        )
        .bind(account.as_str())
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?
        {
            let job = job_from_row(&row)?;
            mirror.jobs.insert(job.kind.clone(), job);
        }
        Ok(())
    }
}

async fn load_message_chunk(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
    chunk: &[MessageId],
    placeholders: &str,
    content: LoadContent,
    mirror: &mut AccountMirror,
) -> Result<(), StoreError> {
    let sql = match content {
        LoadContent::Full => format!(
            "SELECT id, thread_id, labels, checkpoint, unverified, content FROM mailtide_messages
             WHERE account = $1 AND id IN ({placeholders})"
        ),
        LoadContent::PresenceOnly => format!(
            "SELECT id, thread_id, labels, checkpoint, unverified,
                    CAST(CASE WHEN content IS NULL THEN 0 ELSE 1 END AS BIGINT) AS imported
             FROM mailtide_messages
             WHERE account = $1 AND id IN ({placeholders})"
        ),
    };
    // Only numbered placeholders are interpolated; ids are bound.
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
        let record = match content {
            LoadContent::Full => message_from_row(&id, &row)?,
            LoadContent::PresenceOnly => message_from_metadata_row(&id, &row)?,
        };
        mirror.messages.insert(id, record);
    }
    Ok(())
}

pub(super) async fn load_intents(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
    id: &MessageId,
) -> Result<Vec<Intent>, StoreError> {
    let rows =
        sqlx::query("SELECT intent FROM mailtide_intents WHERE account = $1 AND message = $2")
            .bind(account.as_str())
            .bind(id.0.as_str())
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    rows.iter()
        .map(|row| {
            let text: String = row.try_get("intent").map_err(|e| corrupt("intent", e))?;
            parse::<Intent>("intent", &text)
        })
        .collect()
}

pub(super) fn message_from_row(id: &MessageId, row: &AnyRow) -> Result<MessageRecord, StoreError> {
    let labels: String = row.try_get("labels").map_err(|e| corrupt("labels", e))?;
    let content: Option<String> = row.try_get("content").map_err(|e| corrupt("content", e))?;
    let checkpoint: Option<i64> = row
        .try_get("checkpoint")
        .map_err(|e| corrupt("checkpoint", e))?;
    let unverified: Option<i64> = row
        .try_get("unverified")
        .map_err(|e| corrupt("unverified", e))?;
    Ok(MessageRecord {
        id: id.clone(),
        thread_id: ThreadId(
            row.try_get("thread_id")
                .map_err(|e| corrupt("thread_id", e))?,
        ),
        labels: parse::<LabelSet>("labels", &labels)?,
        checkpoint: checkpoint
            .map(|c| uint("history id", c).map(HistoryId))
            .transpose()?,
        unverified: unverified
            .map(|c| uint("history id", c).map(HistoryId))
            .transpose()?,
        content: match content {
            None => Content::Pending,
            Some(text) => Content::Imported(Box::new(parse::<StoredContent>("content", &text)?)),
        },
    })
}

pub(super) fn message_from_metadata_row(
    id: &MessageId,
    row: &AnyRow,
) -> Result<MessageRecord, StoreError> {
    let labels: String = row.try_get("labels").map_err(|e| corrupt("labels", e))?;
    let imported: i64 = row
        .try_get("imported")
        .map_err(|e| corrupt("imported", e))?;
    let checkpoint: Option<i64> = row
        .try_get("checkpoint")
        .map_err(|e| corrupt("checkpoint", e))?;
    let unverified: Option<i64> = row
        .try_get("unverified")
        .map_err(|e| corrupt("unverified", e))?;
    Ok(MessageRecord {
        id: id.clone(),
        thread_id: ThreadId(
            row.try_get("thread_id")
                .map_err(|e| corrupt("thread_id", e))?,
        ),
        labels: parse::<LabelSet>("labels", &labels)?,
        checkpoint: checkpoint
            .map(|c| uint("history id", c).map(HistoryId))
            .transpose()?,
        unverified: unverified
            .map(|c| uint("history id", c).map(HistoryId))
            .transpose()?,
        content: if imported == 0 {
            Content::Pending
        } else {
            Content::ImportedUnloaded
        },
    })
}

pub(super) fn job_from_row(row: &AnyRow) -> Result<Job, StoreError> {
    let code: i64 = row.try_get("kind").map_err(|e| corrupt("kind", e))?;
    let message: String = row.try_get("message").map_err(|e| corrupt("message", e))?;
    let state: String = row.try_get("state").map_err(|e| corrupt("state", e))?;
    let due_at: Option<i64> = row.try_get("due_at").map_err(|e| corrupt("due_at", e))?;
    let attempt: Option<i64> = row.try_get("attempt").map_err(|e| corrupt("attempt", e))?;
    let failure: Option<String> = row.try_get("failure").map_err(|e| corrupt("failure", e))?;
    let state = match state.as_str() {
        "ready" => JobState::Ready {
            due_at: Timestamp(due_at.ok_or_else(|| corrupt("due_at", "missing"))?),
        },
        "deferred" => JobState::Deferred {
            due_at: Timestamp(due_at.ok_or_else(|| corrupt("due_at", "missing"))?),
        },
        "running" => JobState::Running(AttemptId(
            attempt
                .ok_or_else(|| corrupt("attempt", "missing"))?
                .cast_unsigned(),
        )),
        "blocked" => JobState::Blocked(parse(
            "failure",
            failure
                .as_deref()
                .ok_or_else(|| corrupt("failure", "missing"))?,
        )?),
        other => return Err(corrupt("state", other)),
    };
    Ok(Job {
        kind: kind_from(code, message)?,
        priority: priority_from(
            row.try_get("priority")
                .map_err(|e| corrupt("priority", e))?,
        )?,
        failed_attempts: u32::try_from(
            row.try_get::<i64, _>("failed_attempts")
                .map_err(|e| corrupt("failed_attempts", e))?,
        )
        .unwrap_or(u32::MAX),
        state,
    })
}

/// An account's consumer cursors, in byte-wise name order.
pub(super) async fn read_consumers(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
) -> Result<Vec<ConsumerCursor>, StoreError> {
    let rows =
        sqlx::query("SELECT name, seq, idx, seen_at FROM mailtide_consumers WHERE account = $1")
            .bind(account.as_str())
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    let mut cursors = rows
        .iter()
        .map(|row| {
            let name: String = row.try_get("name").map_err(|e| corrupt("consumer", e))?;
            let seq: i64 = row.try_get("seq").map_err(|e| corrupt("consumer seq", e))?;
            let idx: Option<i64> = row.try_get("idx").map_err(|e| corrupt("consumer idx", e))?;
            let seen_at: i64 = row
                .try_get("seen_at")
                .map_err(|e| corrupt("consumer seen_at", e))?;
            Ok(ConsumerCursor {
                name: ConsumerName::parse(&name)
                    .map_err(|_| corrupt("consumer", format!("invalid name {name:?}")))?,
                at: FeedCursor {
                    seq: StateSeq(uint("consumer seq", seq)?),
                    entry: idx
                        .map(|idx| u32::try_from(idx).map_err(|e| corrupt("consumer idx", e)))
                        .transpose()?,
                },
                seen_at: Timestamp(seen_at),
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    cursors.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(cursors)
}

/// An account's label definitions, in id order.
pub(super) async fn load_labels<'e, E>(
    executor: E,
    account: &AccountId,
) -> Result<Vec<Label>, StoreError>
where
    E: sqlx::Executor<'e, Database = Any>,
{
    let rows = sqlx::query("SELECT id, name, kind, attrs FROM mailtide_labels WHERE account = $1")
        .bind(account.as_str())
        .fetch_all(executor)
        .await
        .map_err(|e| unavailable(&e))?;
    let mut labels = rows
        .iter()
        .map(|row| {
            let kind: String = row.try_get("kind").map_err(|e| corrupt("kind", e))?;
            let attrs: Option<String> = row.try_get("attrs").map_err(|e| corrupt("attrs", e))?;
            let label = Label::plain(
                LabelId(row.try_get("id").map_err(|e| corrupt("id", e))?),
                row.try_get::<String, _>("name")
                    .map_err(|e| corrupt("name", e))?,
                match kind.as_str() {
                    "system" => LabelKind::System,
                    "user" => LabelKind::User,
                    other => return Err(corrupt("label kind", other)),
                },
            );
            match attrs {
                None => Ok(label),
                Some(text) => parse::<LabelAttrs>("label attrs", &text)?.apply(label),
            }
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    mailtide::mirror::sort_labels(&mut labels);
    Ok(labels)
}

/// A definition's visibility and colour as `mailtide_labels.attrs` holds
/// them (migration 7), in Gmail's spellings; `NULL` when none is known.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct LabelAttrs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    background: Option<String>,
}

impl LabelAttrs {
    /// What `label` stores, or `None` when it knows neither visibility nor
    /// a colour.
    pub(super) fn of(label: &Label) -> Option<Self> {
        let attrs = Self {
            list: label.list_visibility.map(|v| v.gmail_name().to_owned()),
            message: label.message_visibility.map(|v| v.gmail_name().to_owned()),
            text: label.color.as_ref().map(|c| c.text.clone()),
            background: label.color.as_ref().map(|c| c.background.clone()),
        };
        (attrs.list.is_some() || attrs.message.is_some() || attrs.text.is_some()).then_some(attrs)
    }

    /// `label` with these attributes. A spelling this build does not know
    /// is corrupt: only this build's own spellings are ever written.
    fn apply(self, label: Label) -> Result<Label, StoreError> {
        Ok(Label {
            list_visibility: self
                .list
                .map(|v| {
                    LabelListVisibility::from_gmail_name(&v)
                        .ok_or_else(|| corrupt("label list visibility", v))
                })
                .transpose()?,
            message_visibility: self
                .message
                .map(|v| {
                    MessageListVisibility::from_gmail_name(&v)
                        .ok_or_else(|| corrupt("message list visibility", v))
                })
                .transpose()?,
            color: match (self.text, self.background) {
                (Some(text), Some(background)) => Some(LabelColor { text, background }),
                (None, None) => None,
                (text, background) => {
                    return Err(corrupt(
                        "label colour",
                        format!("{text:?} on {background:?}"),
                    ));
                }
            },
            ..label
        })
    }
}
