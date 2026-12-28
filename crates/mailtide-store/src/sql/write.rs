//! SQL write transactions: tracking, claiming, applying commits, and mutations.

use std::collections::{BTreeMap, BTreeSet};

use mailtide::commit::{Commit, CommitOutcome, DeletionEvidence, LabelOp, Rejection};
use mailtide::gmail::{Label, LabelKind};
use mailtide::ids::{AccountId, EngineVersion, Epoch, HistoryId, LabelId, MessageId, Timestamp};
use mailtide::jobs::{
    AttemptId, ClaimContext, ClaimOutcome, ClaimedJob, ClaimedWork, Job, JobKind, JobState,
    Prioritised,
};
use mailtide::mirror::{AccountMirror, AccountRecord, Content, FactsUpdate, MessageRecord};
use mailtide::outbox::{ActionRequest, Intent, IntentOp, plan_delivery};
use mailtide::quota::Priority;
use mailtide::reconcile::ListScope;
use mailtide::revision::{Change, StateSeq};
use mailtide::state::StoreSnapshot;
use mailtide::status::{ForgetOutcome, ResumeOutcome, TrackOutcome};
use sqlx::{Any, AssertSqlSafe, Row, Transaction};

use crate::StoreError;

use super::drafts::write_drafts;
use super::load::{LabelAttrs, LoadContent, job_from_row, load_intents, load_labels};
use super::migrations::Dialect;
use super::submissions::write_submission_diff;
use super::{
    SqlStore, VIEW_CHUNK, WRITE_CHUNK, corrupt, int, json, kind_code, priority_code, scope_code,
    uint, unavailable,
};

impl SqlStore {
    pub(super) async fn write_account(
        tx: &mut Transaction<'static, Any>,
        account: &AccountId,
        record: &AccountRecord,
        seq: StateSeq,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO mailtide_accounts
               (account, epoch, engine_version, cursor, sync, watch_expiration, last_activity, cooldown, rng_seed, seq, log_floor, generation, labels_refreshed_at,
                label_generation, deleted_labels, drafts_generation, drafts_refreshed_at, audited_at, audit_progress, audit_schedule)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
             ON CONFLICT (account) DO UPDATE SET
               epoch = excluded.epoch, engine_version = excluded.engine_version, cursor = excluded.cursor,
               sync = excluded.sync, watch_expiration = excluded.watch_expiration,
               last_activity = excluded.last_activity, cooldown = excluded.cooldown,
               rng_seed = excluded.rng_seed, seq = excluded.seq, log_floor = excluded.log_floor,
               generation = excluded.generation, labels_refreshed_at = excluded.labels_refreshed_at,
               label_generation = excluded.label_generation, deleted_labels = excluded.deleted_labels,
               drafts_generation = excluded.drafts_generation, drafts_refreshed_at = excluded.drafts_refreshed_at,
               audited_at = excluded.audited_at, audit_progress = excluded.audit_progress,
               audit_schedule = excluded.audit_schedule",
        )
        .bind(account.as_str())
        .bind(int("epoch", record.epoch.0)?)
        .bind(i64::from(record.engine_version.0))
        .bind(record.cursor.map(|c| int("cursor", c.0)).transpose()?)
        .bind(json(&record.sync)?)
        .bind(record.watch_expiration.map(|t| t.0))
        .bind(record.last_activity.map(|t| t.0))
        .bind(record.cooldown.as_ref().map(json).transpose()?)
        .bind(record.rng_seed.cast_signed())
        .bind(int("seq", seq.0)?)
        .bind(int("log_floor", record.log_floor.0)?)
        .bind(int("generation", record.generation)?)
        .bind(record.labels_refreshed_at.map(|t| t.0))
        .bind(int("label_generation", record.label_generation)?)
        .bind(
            (!record.deleted_labels.is_empty())
                .then(|| {
                    json(
                        &record
                            .deleted_labels
                            .iter()
                            .map(|(id, at)| (id, at.0))
                            .collect::<BTreeMap<_, _>>(),
                    )
                })
                .transpose()?,
        )
        .bind(int("drafts_generation", record.drafts_generation)?)
        .bind(record.drafts_refreshed_at.map(|t| t.0))
        .bind(record.audited_at.map(|t| t.0))
        .bind(record.audit_progress.as_ref().map(json).transpose()?)
        .bind(
            (record.audit_schedule != mailtide::audit::AuditSchedule::default())
                .then(|| json(&record.audit_schedule))
                .transpose()?,
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?;
        Ok(())
    }

    /// Write what changed between `before` and `after`.
    pub(super) async fn write_diff(
        tx: &mut Transaction<'static, Any>,
        before: &AccountMirror,
        after: &AccountMirror,
    ) -> Result<(), StoreError> {
        let account = after.account.as_str();
        Self::write_account(tx, &after.account, &after.record, after.seq).await?;
        let ids: BTreeSet<&MessageId> = before
            .messages
            .keys()
            .chain(after.messages.keys())
            .collect();
        let mut inserted_or_content = Vec::new();
        let mut metadata_updated = Vec::new();
        let mut deleted_messages = Vec::new();
        for id in ids {
            match (before.messages.get(id), after.messages.get(id)) {
                (None, Some(record)) => {
                    inserted_or_content.push(record);
                }
                (Some(prev), Some(record)) if prev != record => {
                    if prev.content == record.content {
                        metadata_updated.push(record);
                    } else {
                        inserted_or_content.push(record);
                    }
                }
                (Some(_), None) => {
                    deleted_messages.push(id);
                }
                (Some(_), Some(_)) | (None, None) => {}
            }
        }
        delete_messages(tx, account, &deleted_messages).await?;
        update_message_metadata(tx, account, &metadata_updated).await?;
        put_messages(tx, account, &inserted_or_content).await?;
        let changed_tombstones: Vec<(&MessageId, HistoryId)> = after
            .tombstones
            .iter()
            .filter(|(id, checkpoint)| before.tombstones.get(*id) != Some(*checkpoint))
            .map(|(id, checkpoint)| (id, *checkpoint))
            .collect();
        put_tombstones(tx, account, &changed_tombstones).await?;
        let kinds: BTreeSet<&JobKind> = before.jobs.keys().chain(after.jobs.keys()).collect();
        let mut changed_jobs = Vec::new();
        let mut deleted_jobs: BTreeMap<i64, Vec<&str>> = BTreeMap::new();
        for kind in kinds {
            match (before.jobs.get(kind), after.jobs.get(kind)) {
                (_, Some(job)) if before.jobs.get(kind) != Some(job) => {
                    changed_jobs.push(job);
                }
                (Some(_), None) => {
                    let (code, message) = kind_code(kind);
                    deleted_jobs.entry(code).or_default().push(message);
                }
                (_, Some(_)) | (None, None) => {}
            }
        }
        delete_jobs(tx, account, &deleted_jobs).await?;
        put_jobs(tx, account, &changed_jobs).await?;
        write_seen(tx, account, before, after).await?;
        write_intents(tx, account, before, after).await?;
        write_drafts(tx, account, before, after).await?;
        write_submission_diff(tx, account, before, after).await?;
        if before.labels != after.labels {
            write_labels(tx, account, &before.labels, &after.labels, after.seq).await?;
        }
        put_changes(tx, account, &after.log).await
    }

    // ------------------------------------------------------------ store operations

    pub(crate) async fn track(
        &self,
        account: &AccountId,
        generation: u64,
    ) -> Result<TrackOutcome, StoreError> {
        self.track_with(account, Some(generation)).await
    }

    pub(super) async fn track_with(
        &self,
        account: &AccountId,
        generation: Option<u64>,
    ) -> Result<TrackOutcome, StoreError> {
        self.ensure_schema().await?;
        if sqlx::query("SELECT 1 FROM mailtide_accounts WHERE account = $1")
            .bind(account.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?
            .is_some()
        {
            return Ok(TrackOutcome::AlreadyTracked);
        }
        let mut tx = self.begin().await?;
        let exists = sqlx::query("SELECT 1 FROM mailtide_accounts WHERE account = $1")
            .bind(account.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?
            .is_some();
        if exists {
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(TrackOutcome::AlreadyTracked);
        }
        let generation = if let Some(generation) = generation {
            sqlx::query("UPDATE mailtide_generation SET generation = $1 WHERE singleton = 1 AND generation < $1")
                .bind(int("generation", generation)?).execute(&mut *tx).await.map_err(|e| unavailable(&e))?;
            generation
        } else {
            let sql = format!(
                "SELECT generation FROM mailtide_generation WHERE singleton = 1{}",
                self.lock_suffix()
            );
            // Only a constant lock clause is appended.
            let row = sqlx::query(AssertSqlSafe(sql))
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| unavailable(&e))?;
            let current = uint(
                "generation",
                row.try_get("generation")
                    .map_err(|e| corrupt("generation", e))?,
            )?;
            let next = current
                .checked_add(1)
                .ok_or_else(|| corrupt("generation", "overflow"))?;
            sqlx::query("UPDATE mailtide_generation SET generation = $1 WHERE singleton = 1")
                .bind(int("generation", next)?)
                .execute(&mut *tx)
                .await
                .map_err(|e| unavailable(&e))?;
            next
        };
        let initial = AccountRecord::new(account, generation);
        let inserted = sqlx::query(
            "INSERT INTO mailtide_accounts
               (account, epoch, engine_version, cursor, sync, watch_expiration, last_activity, cooldown, rng_seed, seq, log_floor, generation)
             VALUES ($1, $2, $3, NULL, $4, NULL, NULL, NULL, $5, 0, 0, $6)
             ON CONFLICT (account) DO NOTHING",
        )
        .bind(account.as_str())
        .bind(int("epoch", initial.epoch.0)?)
        .bind(i64::from(initial.engine_version.0))
        .bind(json(&initial.sync)?)
        .bind(initial.rng_seed.cast_signed())
        .bind(int("generation", generation)?)
        .execute(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?
        .rows_affected();
        if inserted == 0 {
            // A concurrent transaction inserted the account after our initial
            // existence check: roll back so `mailtide_generation` is not bumped
            // for a no-op.
            tx.rollback().await.map_err(|e| unavailable(&e))?;
            return Ok(TrackOutcome::AlreadyTracked);
        }
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(TrackOutcome::Tracked { generation })
    }

    pub(crate) async fn claim(
        &self,
        account: &AccountId,
        version: EngineVersion,
    ) -> Result<StoreSnapshot, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        // The row exists (track created it) and is locked, so two claims
        // racing get different epochs.
        let (mut record, seq) = self
            .load_account(&mut tx, account)
            .await?
            .ok_or(StoreError::NotTracked)?;
        if version < record.engine_version {
            return Err(StoreError::Rejected(Rejection::StaleVersion));
        }
        record.epoch = Epoch(
            record
                .epoch
                .0
                .checked_add(1)
                .ok_or_else(|| corrupt("epoch", "overflow"))?,
        );
        record.engine_version = version;
        Self::write_account(&mut tx, account, &record, seq).await?;
        let label_ids = load_labels(&mut *tx, account)
            .await?
            .into_iter()
            .map(|label| label.id)
            .collect();
        sqlx::query(
            "UPDATE mailtide_jobs SET state = 'ready', due_at = $2, attempt = NULL WHERE account = $1 AND state = 'running'",
        )
        .bind(account.as_str())
        .bind(i64::MIN)
        .execute(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(StoreSnapshot {
            account: account.clone(),
            epoch: record.epoch,
            engine_version: record.engine_version,
            cursor: record.cursor,
            sync: record.sync,
            watch_expiration: record.watch_expiration,
            last_activity: record.last_activity,
            cooldown: record.cooldown,
            rng_seed: record.rng_seed,
            labels_refreshed_at: record.labels_refreshed_at,
            audited_at: record.audited_at,
            audit_progress: record.audit_progress,
            audit_schedule: record.audit_schedule,
            account_generation: record.generation,
            label_ids,
            drafts_refreshed_at: record.drafts_refreshed_at,
        })
    }

    pub(crate) async fn apply(&self, commit: &Commit) -> Result<CommitOutcome, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some((record, seq)) = self.load_account(&mut tx, &commit.account).await? else {
            return Ok(CommitOutcome::Rejected(Rejection::StaleEpoch));
        };
        if record.epoch != commit.epoch || record.generation != commit.account_generation {
            return Ok(CommitOutcome::Rejected(Rejection::StaleEpoch));
        }
        let mut mirror = self
            .load_partial(&mut tx, &commit.account, record, seq, commit)
            .await?;
        let before = mirror.clone();
        let outcome = mirror.apply(commit);
        match outcome {
            CommitOutcome::Rejected(_) => {
                tx.rollback().await.map_err(|e| unavailable(&e))?;
            }
            CommitOutcome::Applied { .. } => {
                Self::write_diff(&mut tx, &before, &mirror).await?;
                tx.commit()
                    .await
                    .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
            }
        }
        Ok(outcome)
    }

    /// [`crate::Store::record_label`].
    pub(crate) async fn record_label(
        &self,
        account: &AccountId,
        op: &LabelOp,
    ) -> Result<(), StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let (record, seq) = self
            .load_account(&mut tx, account)
            .await?
            .ok_or(StoreError::NotTracked)?;
        // The rows the write touches, loaded as for a commit carrying it.
        let carrier = Commit {
            id: mailtide::ids::CommitId {
                epoch: record.epoch,
                seq: 0,
            },
            account: account.clone(),
            epoch: record.epoch,
            account_generation: record.generation,
            engine_version: record.engine_version,
            cursor: None,
            claim: None,
            sync: None,
            messages: Vec::new(),
            labels: vec![op.clone()],
            account_ops: Vec::new(),
            job_plan: mailtide::commit::JobPlan {
                priority: Priority::Foreground,
                import_due_at: Timestamp(0),
                draft_import_due_at: Timestamp(0),
                verify_due_at: Timestamp(0),
                cleanup_due_at: Timestamp(0),
                deliver_due_at: Timestamp(0),
                confirm_due_at: Timestamp(0),
                draft_refresh_due_at: Timestamp(0),
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        };
        let mut mirror = self
            .load_partial(&mut tx, account, record, seq, &carrier)
            .await?;
        let before = mirror.clone();
        mirror.record_label(op);
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))
    }

    /// [`crate::Store::label_generation`].
    pub(crate) async fn label_generation(&self, account: &AccountId) -> Result<u64, StoreError> {
        self.ensure_schema().await?;
        let row = sqlx::query("SELECT label_generation FROM mailtide_accounts WHERE account = $1")
            .bind(account.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?;
        match row {
            None => Ok(0),
            Some(row) => uint(
                "label_generation",
                row.try_get("label_generation")
                    .map_err(|e| corrupt("label_generation", e))?,
            ),
        }
    }

    pub(crate) async fn claim_jobs(
        &self,
        account: &AccountId,
        claim: (Epoch, u64),
        limit: u32,
        now: Timestamp,
        attempt: AttemptId,
        floor: mailtide::quota::Priority,
    ) -> Result<ClaimOutcome, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let record = self.load_account(&mut tx, account).await?;
        let Some((record, _)) =
            record.filter(|(record, _)| (record.epoch, record.generation) == claim)
        else {
            return Ok(ClaimOutcome::Rejected(Rejection::StaleEpoch));
        };
        let context = ClaimContext {
            drafts_generation: record.drafts_generation,
            now,
        };
        let skip_locked = match self.dialect {
            Dialect::Postgres => " FOR UPDATE SKIP LOCKED",
            Dialect::Sqlite => "",
        };
        let c = self.c_collate();
        let sql = format!(
            "SELECT kind, message, priority, failed_attempts, state, due_at, attempt, failure FROM mailtide_jobs
             WHERE account = $1 AND state IN ('ready', 'deferred') AND due_at <= $2 AND priority >= $4
             ORDER BY priority DESC, due_at ASC, kind ASC, message{c} ASC LIMIT $3{skip_locked}"
        );
        // Only a constant lock clause is appended.
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(account.as_str())
            .bind(now.0)
            .bind(i64::from(limit))
            .bind(priority_code(floor))
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?;
        let mut claimed = Vec::new();
        for row in rows {
            let job = job_from_row(&row)?;
            let (code, message) = kind_code(&job.kind);
            sqlx::query(
                "UPDATE mailtide_jobs SET state = 'running', attempt = $4 WHERE account = $1 AND kind = $2 AND message = $3",
            )
            .bind(account.as_str())
            .bind(code)
            .bind(message)
            .bind(attempt.0.cast_signed())
            .execute(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?;
            let group = match &job.kind {
                JobKind::Deliver(id) => plan_delivery(&load_intents(&mut tx, account, id).await?)
                    .into_iter()
                    .next(),
                JobKind::Import(_)
                | JobKind::Verify(_)
                | JobKind::BlobCleanup(_)
                | JobKind::RefreshDrafts
                | JobKind::SendSubmissions => None,
            };
            claimed.push(ClaimedJob {
                work: ClaimedWork::plan(job.kind, context, |_| group),
                priority: job.priority,
                failed_attempts: job.failed_attempts,
                attempt,
            });
        }
        let row = sqlx::query(
            "SELECT MIN(due_at) AS due FROM mailtide_jobs WHERE account = $1 AND state IN ('ready', 'deferred')",
        )
        .bind(account.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let next_due: Option<i64> = row.try_get("due").map_err(|e| corrupt("due_at", e))?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(ClaimOutcome::Claimed {
            jobs: claimed,
            next_due: next_due.map(Timestamp),
        })
    }

    pub(super) async fn resume_op(
        &self,
        account: &AccountId,
        now: Timestamp,
    ) -> Result<ResumeOutcome, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            return Ok(ResumeOutcome::Unknown);
        };
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        for row in sqlx::query(
            "SELECT kind, message, priority, failed_attempts, state, due_at, attempt, failure FROM mailtide_jobs WHERE account = $1 AND state = 'blocked'",
        )
        .bind(account.as_str())
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?
        {
            let job = job_from_row(&row)?;
            mirror.jobs.insert(job.kind.clone(), job);
        }
        let before = mirror.clone();
        let outcome = mirror.resume(now);
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(outcome)
    }

    pub(super) async fn forget_op(&self, account: &AccountId) -> Result<ForgetOutcome, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        if self.load_account(&mut tx, account).await?.is_none() {
            return Ok(ForgetOutcome::Unknown);
        }
        let messages = self
            .count(
                &mut tx,
                "SELECT COUNT(*) AS n FROM mailtide_messages WHERE account = $1",
                account,
            )
            .await?;
        for table in [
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
            "mailtide_accounts",
        ] {
            // Table names are constants, never input.
            sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE account = $1"
            )))
            .bind(account.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| unavailable(&e))?;
        }
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(ForgetOutcome::Forgotten { messages })
    }

    pub(super) async fn admit_op(
        &self,
        account: &AccountId,
        request: &ActionRequest,
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            // Nothing synced yet: no message can be a target.
            return Ok(0);
        };
        // The rows the action touches, loaded as for a commit carrying it.
        let carrier = Commit {
            id: mailtide::ids::CommitId {
                epoch: record.epoch,
                seq: 0,
            },
            account: account.clone(),
            epoch: record.epoch,
            account_generation: record.generation,
            engine_version: record.engine_version,
            cursor: None,
            claim: None,
            sync: None,
            messages: Vec::new(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: mailtide::commit::JobPlan {
                priority: mailtide::quota::Priority::Foreground,
                import_due_at: now,
                draft_import_due_at: now,
                verify_due_at: now,
                cleanup_due_at: now,
                deliver_due_at: now,
                confirm_due_at: now,
                draft_refresh_due_at: now,
            },
            jobs: Vec::new(),
            intents: vec![IntentOp::Request(request.clone())],
            drafts: Vec::new(),
        };
        let mut mirror = self
            .load_partial(&mut tx, account, record, seq, &carrier)
            .await?;
        let before = mirror.clone();
        let admitted = mirror.admit_action(request, now);
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(admitted)
    }

    pub(super) async fn refresh_facts_op(
        &self,
        account: &AccountId,
        updates: &[FactsUpdate],
    ) -> Result<u32, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            return Ok(0);
        };
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        let ids: Vec<MessageId> = updates.iter().map(|update| update.id.clone()).collect();
        Self::load_rows(&mut tx, account, &ids, LoadContent::Full, &mut mirror).await?;
        let before = mirror.clone();
        let applied = mirror.refresh_facts(updates);
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(applied)
    }

    pub(super) async fn prioritise_op(
        &self,
        account: &AccountId,
        ids: &[MessageId],
        now: Timestamp,
    ) -> Result<Prioritised, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        // The account row lock serializes this with commits and claims.
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            return Ok(Prioritised::unknown(ids));
        };
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        let distinct: Vec<MessageId> = ids
            .iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect();
        Self::load_rows(
            &mut tx,
            account,
            &distinct,
            LoadContent::PresenceOnly,
            &mut mirror,
        )
        .await?;
        let row = sqlx::query(
            "SELECT COUNT(*) AS n FROM mailtide_jobs WHERE account = $1 AND kind = $2
             AND priority = $3 AND state IN ('ready', 'deferred', 'running')",
        )
        .bind(account.as_str())
        .bind(kind_code(&JobKind::Import(MessageId(String::new()))).0)
        .bind(priority_code(Priority::Foreground))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| unavailable(&e))?;
        let foreground: i64 = row.try_get("n").map_err(|e| corrupt("count", e))?;
        let before = mirror.clone();
        let report =
            mirror.prioritise_counted(ids, now, usize::try_from(foreground).unwrap_or(usize::MAX));
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(report)
    }

    pub(super) async fn record_deleted_op(
        &self,
        account: &AccountId,
        deletions: &[(MessageId, DeletionEvidence)],
        now: Timestamp,
    ) -> Result<u32, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        // The account row lock serializes this with commits and claims; no
        // epoch is checked (deletion is final, see the trait).
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            return Err(StoreError::NotTracked);
        };
        let mut mirror = AccountMirror::new(account.clone(), record.generation);
        mirror.record = record;
        mirror.seq = seq;
        let ids: Vec<MessageId> = deletions
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Self::load_rows(
            &mut tx,
            account,
            &ids,
            LoadContent::PresenceOnly,
            &mut mirror,
        )
        .await?;
        let before = mirror.clone();
        let deleted = mirror.record_deleted(deletions, now);
        Self::write_diff(&mut tx, &before, &mirror).await?;
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(deleted)
    }
}

/// Append a commit's feed entries, a chunk per statement: a label removal
/// logs one per message that carried it.
pub(super) async fn put_changes(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    log: &[(StateSeq, Change)],
) -> Result<(), StoreError> {
    let entries: Vec<(i64, &(StateSeq, Change))> = (0_i64..).zip(log.iter()).collect();
    for chunk in entries.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| format!("($1, ${}, ${}, ${})", 3 * i + 2, 3 * i + 3, 3 * i + 4))
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO mailtide_changes (account, seq, idx, change) VALUES {values}"
        )))
        .bind(account);
        for (idx, (seq, change)) in chunk {
            query = query
                .bind(int("seq", seq.0)?)
                .bind(*idx)
                .bind(json(change)?);
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

async fn delete_messages(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    ids: &[&MessageId],
) -> Result<(), StoreError> {
    for chunk in ids.chunks(VIEW_CHUNK) {
        let placeholders = (2..chunk.len() + 2)
            .map(|n| format!("${n}"))
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; ids are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM mailtide_messages WHERE account = $1 AND id IN ({placeholders})"
        )))
        .bind(account);
        for id in chunk {
            query = query.bind(id.0.as_str());
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

/// Update only metadata columns on existing message rows, leaving `content`
/// untouched so PostgreSQL HOT updates work and stored JSON is never
/// re-serialized or rewritten.
async fn update_message_metadata(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    records: &[&MessageRecord],
) -> Result<(), StoreError> {
    for chunk in records.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| {
                let base = 5 * i + 2;
                format!(
                    "(${}, ${}, ${}, CAST(${} AS BIGINT), CAST(${} AS BIGINT))",
                    base,
                    base + 1,
                    base + 2,
                    base + 3,
                    base + 4,
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "WITH updates(id, thread_id, labels, checkpoint, unverified) AS (VALUES {values})
             UPDATE mailtide_messages
             SET thread_id = updates.thread_id,
                 labels = updates.labels,
                 checkpoint = updates.checkpoint,
                 unverified = updates.unverified
             FROM updates
             WHERE mailtide_messages.account = $1 AND mailtide_messages.id = updates.id"
        )))
        .bind(account);
        for record in chunk {
            query = query
                .bind(record.id.0.as_str())
                .bind(record.thread_id.0.as_str())
                .bind(json(&record.labels)?)
                .bind(
                    record
                        .checkpoint
                        .map(|c| int("checkpoint", c.0))
                        .transpose()?,
                )
                .bind(
                    record
                        .unverified
                        .map(|c| int("unverified", c.0))
                        .transpose()?,
                );
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

/// Insert or replace `records`, a chunk of rows per statement.
pub(super) async fn put_messages(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    records: &[&MessageRecord],
) -> Result<(), StoreError> {
    for chunk in records.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| {
                let first = 6 * i + 2;
                let numbered: Vec<String> = (first..first + 6).map(|n| format!("${n}")).collect();
                format!("($1, {})", numbered.join(", "))
            })
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO mailtide_messages (account, id, thread_id, labels, checkpoint, unverified, content)
             VALUES {values}
             ON CONFLICT (account, id) DO UPDATE SET thread_id = excluded.thread_id, labels = excluded.labels,
               checkpoint = excluded.checkpoint, unverified = excluded.unverified, content = excluded.content"
        )))
        .bind(account);
        for record in chunk {
            let content = match &record.content {
                Content::Pending => None,
                Content::Imported(stored) => Some(json(stored.as_ref())?),
                Content::ImportedUnloaded => {
                    return Err(corrupt(
                        "content",
                        format!("cannot rewrite unloaded content for {}", record.id.0),
                    ));
                }
            };
            query = query
                .bind(record.id.0.as_str())
                .bind(record.thread_id.0.as_str())
                .bind(json(&record.labels)?)
                .bind(
                    record
                        .checkpoint
                        .map(|c| int("checkpoint", c.0))
                        .transpose()?,
                )
                .bind(
                    record
                        .unverified
                        .map(|c| int("unverified", c.0))
                        .transpose()?,
                )
                .bind(content);
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

async fn put_tombstones(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    tombstones: &[(&MessageId, HistoryId)],
) -> Result<(), StoreError> {
    for chunk in tombstones.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| format!("($1, ${}, ${})", 2 * i + 2, 2 * i + 3))
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO mailtide_tombstones (account, id, checkpoint) VALUES {values}
             ON CONFLICT (account, id) DO UPDATE SET checkpoint = excluded.checkpoint"
        )))
        .bind(account);
        for (id, checkpoint) in chunk {
            query = query
                .bind(id.0.as_str())
                .bind(int("checkpoint", checkpoint.0)?);
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

async fn delete_jobs(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    by_kind: &BTreeMap<i64, Vec<&str>>,
) -> Result<(), StoreError> {
    for (code, messages) in by_kind {
        for chunk in messages.chunks(VIEW_CHUNK) {
            let placeholders = (3..chunk.len() + 3)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            // Only numbered placeholders are interpolated; keys are bound.
            let mut query = sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM mailtide_jobs WHERE account = $1 AND kind = $2 AND message IN ({placeholders})"
            )))
            .bind(account)
            .bind(*code);
            for message in chunk {
                query = query.bind(*message);
            }
            query
                .execute(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
    }
    Ok(())
}

pub(super) async fn put_jobs(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    jobs: &[&Job],
) -> Result<(), StoreError> {
    for chunk in jobs.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| {
                let first = 8 * i + 2;
                let numbered: Vec<String> = (first..first + 8).map(|n| format!("${n}")).collect();
                format!("($1, {})", numbered.join(", "))
            })
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO mailtide_jobs (account, kind, message, priority, failed_attempts, state, due_at, attempt, failure)
             VALUES {values}
             ON CONFLICT (account, kind, message) DO UPDATE SET priority = excluded.priority,
               failed_attempts = excluded.failed_attempts, state = excluded.state, due_at = excluded.due_at,
               attempt = excluded.attempt, failure = excluded.failure"
        )))
        .bind(account);
        for job in chunk {
            let (code, message) = kind_code(&job.kind);
            let (state, due_at, attempt, failure) = match &job.state {
                JobState::Ready { due_at } => ("ready", Some(due_at.0), None, None),
                JobState::Deferred { due_at } => ("deferred", Some(due_at.0), None, None),
                JobState::Running(attempt) => {
                    ("running", None, Some(attempt.0.cast_signed()), None)
                }
                JobState::Blocked(failure) => ("blocked", None, None, Some(json(failure)?)),
            };
            query = query
                .bind(code)
                .bind(message)
                .bind(priority_code(job.priority))
                .bind(i64::from(job.failed_attempts))
                .bind(state)
                .bind(due_at)
                .bind(attempt)
                .bind(failure);
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

pub(super) async fn write_intents(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    before: &AccountMirror,
    after: &AccountMirror,
) -> Result<(), StoreError> {
    let keys: BTreeSet<&(MessageId, LabelId)> =
        before.intents.keys().chain(after.intents.keys()).collect();
    let mut changed: Vec<&Intent> = Vec::new();
    let mut removed: Vec<(&str, &str)> = Vec::new();
    for key in keys {
        match (before.intents.get(key), after.intents.get(key)) {
            (_, Some(intent)) if before.intents.get(key) != Some(intent) => {
                changed.push(intent);
            }
            (Some(_), None) => {
                removed.push((key.0.0.as_str(), key.1.0.as_str()));
            }
            (_, Some(_)) | (None, None) => {}
        }
    }
    for chunk in changed.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| format!("($1, ${}, ${}, ${})", 3 * i + 2, 3 * i + 3, 3 * i + 4))
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO mailtide_intents (account, message, label, intent) VALUES {values}
             ON CONFLICT (account, message, label) DO UPDATE SET intent = excluded.intent"
        )))
        .bind(account);
        for intent in chunk {
            query = query
                .bind(intent.message.0.as_str())
                .bind(intent.label.0.as_str())
                .bind(json(intent)?);
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    delete_intents(tx, account, &removed).await
}

async fn delete_intents(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    removed: &[(&str, &str)],
) -> Result<(), StoreError> {
    if removed.is_empty() {
        return Ok(());
    }
    let distinct_messages: BTreeSet<&str> = removed.iter().map(|(m, _)| *m).collect();
    let distinct_labels: BTreeSet<&str> = removed.iter().map(|(_, l)| *l).collect();
    let (group_col, in_col, grouped) = if distinct_labels.len() <= distinct_messages.len() {
        let mut by_label: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (message, label) in removed {
            by_label.entry(*label).or_default().push(*message);
        }
        ("label", "message", by_label)
    } else {
        let mut by_message: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (message, label) in removed {
            by_message.entry(*message).or_default().push(*label);
        }
        ("message", "label", by_message)
    };
    for (group_key, items) in grouped {
        for chunk in items.chunks(VIEW_CHUNK) {
            let placeholders = (3..chunk.len() + 3)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            // Only constant column names and numbered placeholders are interpolated; keys are bound.
            let mut query = sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM mailtide_intents WHERE account = $1 AND {group_col} = $2 AND {in_col} IN ({placeholders})"
            )))
            .bind(account)
            .bind(group_key);
            for item in chunk {
                query = query.bind(*item);
            }
            query
                .execute(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
    }
    Ok(())
}

pub(super) async fn write_seen(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    before: &AccountMirror,
    after: &AccountMirror,
) -> Result<(), StoreError> {
    let empty = BTreeSet::new();
    let ids: BTreeSet<&MessageId> = before.seen.keys().chain(after.seen.keys()).collect();
    let mut added: Vec<(&MessageId, String)> = Vec::new();
    let mut removed: BTreeMap<&MessageId, Vec<&ListScope>> = BTreeMap::new();
    for id in ids {
        let old = before.seen.get(id).unwrap_or(&empty);
        let new = after.seen.get(id).unwrap_or(&empty);
        for scope in new.difference(old) {
            added.push((id, scope_code(scope)));
        }
        removed.entry(id).or_default().extend(old.difference(new));
    }
    for chunk in added.chunks(WRITE_CHUNK) {
        let values = (0..chunk.len())
            .map(|i| format!("($1, ${}, ${})", 2 * i + 2, 2 * i + 3))
            .collect::<Vec<_>>()
            .join(", ");
        // Only numbered placeholders are interpolated; values are bound.
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO mailtide_seen (account, id, scope) VALUES {values} ON CONFLICT DO NOTHING"
        )))
        .bind(account);
        for (id, scope) in chunk {
            query = query.bind(id.0.as_str()).bind(scope.as_str());
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    // Finishing a reconcile clears every message's marks: delete them by
    // scope in chunks, not one statement per row.
    let mut by_scope: BTreeMap<String, Vec<&MessageId>> = BTreeMap::new();
    for (id, scopes) in removed {
        for scope in scopes {
            by_scope.entry(scope_code(scope)).or_default().push(id);
        }
    }
    for (scope, ids) in by_scope {
        for chunk in ids.chunks(VIEW_CHUNK) {
            let placeholders = (3..chunk.len() + 3)
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            // Only numbered placeholders are interpolated; ids are bound.
            let sql = format!(
                "DELETE FROM mailtide_seen WHERE account = $1 AND scope = $2 AND id IN ({placeholders})"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql))
                .bind(account)
                .bind(scope.as_str());
            for id in chunk {
                query = query.bind(id.0.as_str());
            }
            query
                .execute(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
    }
    Ok(())
}

/// Write the consumer cursors that differ between `before` and `after`.
pub(super) async fn write_consumers(
    tx: &mut Transaction<'static, Any>,
    before: &AccountMirror,
    after: &AccountMirror,
) -> Result<(), StoreError> {
    let account = after.account.as_str();
    for (name, cursor) in &after.consumers {
        if before.consumers.get(name) == Some(cursor) {
            continue;
        }
        sqlx::query(
            "INSERT INTO mailtide_consumers (account, name, seq, idx, seen_at) VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (account, name) DO UPDATE SET
               seq = excluded.seq, idx = excluded.idx, seen_at = excluded.seen_at",
        )
        .bind(account)
        .bind(name.as_str())
        .bind(int("consumer seq", cursor.at.seq.0)?)
        .bind(cursor.at.entry.map(i64::from))
        .bind(cursor.seen_at.0)
        .execute(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?;
    }
    for name in before.consumers.keys() {
        if !after.consumers.contains_key(name) {
            sqlx::query("DELETE FROM mailtide_consumers WHERE account = $1 AND name = $2")
                .bind(account)
                .bind(name.as_str())
                .execute(&mut **tx)
                .await
                .map_err(|e| unavailable(&e))?;
        }
    }
    Ok(())
}

pub(super) async fn write_labels(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    before: &[Label],
    after: &[Label],
    seq: StateSeq,
) -> Result<(), StoreError> {
    let before: BTreeMap<_, _> = before.iter().map(|label| (&label.id, label)).collect();
    let after: BTreeMap<_, _> = after.iter().map(|label| (&label.id, label)).collect();
    for id in before.keys().filter(|id| !after.contains_key(*id)) {
        sqlx::query("DELETE FROM mailtide_labels WHERE account = $1 AND id = $2")
            .bind(account)
            .bind(id.0.as_str())
            .execute(&mut **tx)
            .await
            .map_err(|e| unavailable(&e))?;
    }
    for (id, label) in &after {
        if before.get(id) == Some(label) {
            continue;
        }
        let kind = match label.kind {
            LabelKind::System => "system",
            LabelKind::User => "user",
        };
        sqlx::query("INSERT INTO mailtide_labels (account, id, name, kind, attrs, defined_seq) VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (account, id) DO UPDATE SET name = excluded.name, kind = excluded.kind, attrs = excluded.attrs")
            .bind(account).bind(label.id.0.as_str()).bind(label.name.as_str()).bind(kind)
            .bind(LabelAttrs::of(label).map(|attrs| json(&attrs)).transpose()?)
            .bind(int("defined_seq", seq.0)?)
            .execute(&mut **tx).await.map_err(|e| unavailable(&e))?;
    }
    Ok(())
}
