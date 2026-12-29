//! Raw send submission persistence and queries in SQL.

use std::fmt::Write;

use mailtide::commit::MessageOp;
use mailtide::ids::{AccountId, Timestamp};
use mailtide::mirror::AccountMirror;
use mailtide::submission::{
    SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite, SubmissionWritten,
};
use sqlx::{Any, AssertSqlSafe, Row, Transaction};

use crate::StoreError;

use super::{SqlStore, corrupt, json, parse, unavailable};

pub(super) async fn load_token(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
    token: &str,
    mirror: &mut AccountMirror,
) -> Result<(), StoreError> {
    if let Some(row) = sqlx::query(
        "SELECT owner FROM mailtide_send_tokens WHERE account = $1 AND tracking_id = $2",
    )
    .bind(account.as_str())
    .bind(token)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| unavailable(&e))?
    {
        let owner: String = row.try_get("owner").map_err(|e| corrupt("owner", e))?;
        mirror
            .send_tokens
            .insert(token.to_owned(), parse("owner", &owner)?);
    }
    Ok(())
}

pub(super) fn submission_from_row(row: &sqlx::any::AnyRow) -> Result<SubmissionRow, StoreError> {
    let data: String = row
        .try_get("data")
        .map_err(|e| corrupt("submission data", e))?;
    parse("submission data", &data)
}

pub(super) async fn load_import_submissions(
    tx: &mut Transaction<'static, Any>,
    account: &AccountId,
    ops: &[MessageOp],
    mirror: &mut AccountMirror,
) -> Result<(), StoreError> {
    for token in ops.iter().filter_map(|op| match op {
        MessageOp::MarkImported {
            facts: Some(facts), ..
        } => facts.tracking_id.as_deref(),
        _ => None,
    }) {
        if let Some(row) = sqlx::query(
            "SELECT data FROM mailtide_submissions WHERE account = $1 AND tracking_id = $2",
        )
        .bind(account.as_str())
        .bind(token)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?
        {
            let row = submission_from_row(&row)?;
            mirror.submissions.insert(row.view.key.clone(), row);
        }
    }
    Ok(())
}

pub(super) async fn write_submission_diff(
    tx: &mut Transaction<'static, Any>,
    account: &str,
    before: &AccountMirror,
    after: &AccountMirror,
) -> Result<(), StoreError> {
    for (token, owner) in &after.send_tokens {
        if before.send_tokens.get(token) == Some(owner) {
            continue;
        }
        sqlx::query(
            "INSERT INTO mailtide_send_tokens (account, tracking_id, owner) VALUES ($1, $2, $3)",
        )
        .bind(account)
        .bind(token.as_str())
        .bind(json(owner)?)
        .execute(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?;
    }
    for (key, row) in &after.submissions {
        if before.submissions.get(key) == Some(row) {
            continue;
        }
        sqlx::query(
            "INSERT INTO mailtide_submissions (account, key, tracking_id, state, due_at, data)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (account, key) DO UPDATE SET state = excluded.state,
                 due_at = excluded.due_at, data = excluded.data",
        )
        .bind(account)
        .bind(key.0.as_str())
        .bind(row.view.tracking_id.as_str())
        .bind(row.view.state.as_str())
        .bind(row.due_at.map(|at| at.0))
        .bind(json(row)?)
        .execute(&mut **tx)
        .await
        .map_err(|e| unavailable(&e))?;
    }
    Ok(())
}

impl SqlStore {
    pub(super) async fn write_submission(
        &self,
        account: &AccountId,
        generation: u64,
        write: &SubmissionWrite,
        now: Timestamp,
    ) -> Result<SubmissionWritten, StoreError> {
        self.ensure_schema().await?;
        let mut tx = self.begin().await?;
        let Some((record, seq)) = self.load_account(&mut tx, account).await? else {
            return Ok(SubmissionWritten::Stale);
        };
        if record.generation != generation {
            return Ok(SubmissionWritten::Stale);
        }
        let mut mirror = AccountMirror::new(account.clone(), generation);
        mirror.record = record;
        mirror.seq = seq;
        Self::load_account_jobs(&mut tx, account, &mut mirror).await?;
        let key = match write {
            SubmissionWrite::Admit(row) => {
                load_token(&mut tx, account, &row.view.tracking_id, &mut mirror).await?;
                Some(&row.view.key)
            }
            SubmissionWrite::Cancel(key)
            | SubmissionWrite::Begin(_, key)
            | SubmissionWrite::Complete(_, key, _)
            | SubmissionWrite::Prune(_, key)
            | SubmissionWrite::DeferPrune(_, key, _) => Some(key),
            SubmissionWrite::Take(_) | SubmissionWrite::Release(_) | SubmissionWrite::Expire => {
                None
            }
        };
        let rows = if let Some(key) = key {
            sqlx::query("SELECT data FROM mailtide_submissions WHERE account = $1 AND key = $2")
                .bind(account.as_str())
                .bind(key.0.as_str())
                .fetch_all(&mut *tx)
                .await
        } else if matches!(write, SubmissionWrite::Expire) {
            sqlx::query(
                "SELECT data FROM mailtide_submissions WHERE account = $1 AND due_at <= $2
                        AND state IN ('sending', 'confirming')",
            )
            .bind(account.as_str())
            .bind(now.0)
            .fetch_all(&mut *tx)
            .await
        } else {
            let c = self.c_collate();
            let sql = format!(
                "SELECT data FROM mailtide_submissions WHERE account = $1 AND due_at IS NOT NULL
                 ORDER BY due_at, key{c} LIMIT 1"
            );
            sqlx::query(AssertSqlSafe(sql))
                .bind(account.as_str())
                .fetch_all(&mut *tx)
                .await
        }
        .map_err(|e| unavailable(&e))?;
        for row in &rows {
            let row = submission_from_row(row)?;
            mirror.submissions.insert(row.view.key.clone(), row);
        }
        let before = mirror.clone();
        let result = mirror.write_submission(generation, write, now);
        if mirror != before {
            Self::write_diff(&mut tx, &before, &mirror).await?;
        }
        tx.commit()
            .await
            .map_err(|e| StoreError::OutcomeUnknown(e.to_string()))?;
        Ok(result)
    }

    pub(super) async fn submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<SubmissionRow>, StoreError> {
        self.ensure_schema().await?;
        sqlx::query("SELECT data FROM mailtide_submissions WHERE account = $1 AND key = $2")
            .bind(account.as_str())
            .bind(key.0.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?
            .as_ref()
            .map(submission_from_row)
            .transpose()
    }

    pub(super) async fn submissions(
        &self,
        account: &AccountId,
        after: Option<&SubmissionKey>,
        states: &[SubmissionState],
        limit: u32,
    ) -> Result<Vec<SubmissionRow>, StoreError> {
        self.ensure_schema().await?;
        let c = self.c_collate();
        let mut sql = "SELECT data FROM mailtide_submissions WHERE account = $1".to_owned();
        let limit_slot = if after.is_some() {
            write!(sql, " AND key{c} > $2").expect("writing to a string");
            3
        } else {
            2
        };
        if !states.is_empty() {
            let first_state = limit_slot + 1;
            let slots = (first_state..first_state + states.len())
                .map(|n| format!("${n}"))
                .collect::<Vec<_>>()
                .join(", ");
            write!(sql, " AND state IN ({slots})").expect("writing to a string");
        }
        write!(sql, " ORDER BY key{c} LIMIT ${limit_slot}").expect("writing to a string");
        let mut query = sqlx::query(AssertSqlSafe(sql)).bind(account.as_str());
        if let Some(key) = after {
            query = query.bind(key.0.as_str());
        }
        query = query.bind(i64::from(limit));
        for state in states {
            query = query.bind(state.as_str());
        }
        query
            .fetch_all(&self.pool)
            .await
            .map_err(|e| unavailable(&e))?
            .iter()
            .map(submission_from_row)
            .collect()
    }
}
