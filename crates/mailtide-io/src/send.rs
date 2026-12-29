//! Admission and bounded delivery of raw submissions.

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use mailtide::command::GmailRequest;
use mailtide::event::EventKind;
use mailtide::ids::{AccountId, DraftId, LabelId, MessageId, ThreadId, Timestamp};
use mailtide::jobs::AttemptId;
use mailtide::quota::Priority;
use mailtide::submission::{
    Disposition, Submission, SubmissionKey, SubmissionRow, SubmissionState, SubmissionWrite,
    SubmissionWritten,
};
use mailtide_store::{Store, StoreError};
use sha2::{Digest, Sha256};

use crate::auth::TokenSource;
use crate::blobs::{BlobError, BlobStore, outbox_key};
use crate::drafts::{DraftError, SentDraft};
use crate::quota_gate::QuotaGate;
use crate::runner::{Access, CallError, RunError, RunOutcome, Runner, SyncReport};
use crate::transport::GmailTransport;

const LOCAL_RETRY: Duration = Duration::from_secs(5);
/// How long a send waits for Gmail's cooldown before it is refused instead.
const RATE_LIMIT_PATIENCE: Duration = Duration::from_mins(10);
/// Minimum delay before retrying a failed outbox blob cleanup.
const PRUNE_RETRY_BASE: Duration = Duration::from_mins(1);
/// Maximum delay between retries of a failed outbox blob cleanup.
const PRUNE_RETRY_MAX: Duration = Duration::from_hours(1);
/// Staged outbox blob retention duration after a submission becomes terminal.
const PRUNE_RETENTION: Duration = Duration::from_hours(168);

/// Settings for a raw submission.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SendOptions {
    /// A specific Gmail thread to join.
    pub thread_id: Option<ThreadId>,
    /// Resolve a live, non-draft original to its thread before admission.
    pub thread_of: Option<MessageId>,
    /// The first eligible time. Omit to allow immediate delivery.
    pub send_at: Option<Timestamp>,
}

/// Which Gmail send path to use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendSource {
    /// Durable submission of RFC 5322 bytes.
    Raw {
        /// Optional host key, defaulting to the tracking token.
        key: Option<SubmissionKey>,
        /// The bytes to stage and send.
        raw: Vec<u8>,
        /// Scheduling and thread selection.
        options: SendOptions,
    },
    /// Send the stored version through the existing draft lifecycle.
    Draft {
        /// Gmail's draft id.
        draft_id: DraftId,
        /// Refuse if this is no longer the draft's current message.
        if_message_id: Option<MessageId>,
    },
}

/// A queued raw submission and the run that attempted progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSendOutcome {
    /// The persisted submission after the run.
    pub submission: Submission,
    /// What the run did.
    pub run: RunOutcome,
}

/// A send's result according to its source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
    /// The raw submission and run.
    Raw(Box<RawSendOutcome>),
    /// The existing draft receipt.
    Draft(SentDraft),
}

/// Why a raw submission operation could not complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError {
    /// Write access is disabled.
    ReadOnly,
    /// Missing, invalid or duplicate X-Mailtide-Id.
    InvalidTrackingId,
    /// The bytes name no readable recipient.
    NoRecipients,
    /// The bytes exceed this limit.
    TooLarge {
        /// Maximum size in RFC 5322 bytes.
        limit: usize,
    },
    /// The original is absent, a draft, not yet imported, or has no stored blob.
    UnknownOriginal,
    /// Supply just one thread selector and a nonempty key.
    InvalidOptions,
    /// The row already names a different request.
    KeyConflict,
    /// Another raw submission or draft owns the token.
    DuplicateTrackingId,
    /// There is no such submission.
    UnknownSubmission,
    /// The first claim closed the cancel window.
    CannotUnsend(SubmissionState),
    /// The original's stored bytes or a carried part could not be parsed or decoded.
    OriginalUnavailable,
    /// An error from the existing draft path.
    Draft(DraftError),
    /// A store, blob or runner failure.
    Run(RunError),
}

fn digest(raw: &[u8]) -> String {
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(raw) {
        write!(hex, "{byte:02x}").expect("writing to a string");
    }
    hex
}

fn key_and_token(
    raw: &[u8],
    key: Option<SubmissionKey>,
) -> Result<(SubmissionKey, String), SendError> {
    let token = mailtide_mime::tracking_id(raw)
        .filter(|_| mailtide_mime::tracking_headers(raw) == 1)
        .ok_or(SendError::InvalidTrackingId)?;
    let key = key.unwrap_or_else(|| SubmissionKey(token.clone()));
    if key.0.is_empty() {
        return Err(SendError::InvalidOptions);
    }
    Ok((key, token))
}

fn fingerprint(content: &str, options: &SendOptions) -> String {
    // The tuple's shape distinguishes the two thread selectors and absent
    // values. Its byte digest is calculated separately for staging checks.
    let data = serde_json::to_vec(&(
        content,
        &options.thread_id,
        &options.thread_of,
        options.send_at,
    ))
    .expect("submission options serialize");
    digest(&data)
}

async fn verify_replay(
    row: SubmissionRow,
    raw: Vec<u8>,
    options: &SendOptions,
) -> Result<Submission, SendError> {
    let content_digest = tokio::task::spawn_blocking(move || digest(&raw))
        .await
        .map_err(|_| SendError::Run(RunError::Invariant("submission digest task panicked")))?;
    if row.fingerprint == fingerprint(&content_digest, options) {
        Ok(row.view)
    } else {
        Err(SendError::KeyConflict)
    }
}

async fn inspect_submission(
    raw: Vec<u8>,
    key: Option<SubmissionKey>,
) -> Result<(Vec<u8>, SubmissionKey, String, String, bool), SendError> {
    tokio::task::spawn_blocking(move || {
        let (key, tracking_id) = key_and_token(&raw, key)?;
        let content_digest = digest(&raw);
        let has_recipient = mailtide_mime::has_send_recipient(&raw);
        Ok::<_, SendError>((raw, key, tracking_id, content_digest, has_recipient))
    })
    .await
    .map_err(|_| SendError::Run(RunError::Invariant("submission inspect task panicked")))?
}

impl<S, B, T, Q, A> Runner<S, B, T, Q, A>
where
    S: Store,
    B: BlobStore,
    T: GmailTransport,
    Q: QuotaGate,
    A: TokenSource,
{
    /// Submit raw mail and run the queue, or send a stored draft.
    pub async fn send(
        &self,
        account: &AccountId,
        source: SendSource,
        budget: Duration,
    ) -> Result<SendOutcome, SendError> {
        match source {
            SendSource::Raw { key, raw, options } => {
                let submitted = self.submit(account, key, raw, options).await?;
                let run = self.run(account, budget).await.map_err(SendError::Run)?;
                let submission = self
                    .submission(account, &submitted.key)
                    .await?
                    .ok_or(SendError::UnknownSubmission)?;
                Ok(SendOutcome::Raw(Box::new(RawSendOutcome {
                    submission,
                    run,
                })))
            }
            SendSource::Draft {
                draft_id,
                if_message_id,
            } => self
                .send_draft(account, &draft_id, if_message_id, budget)
                .await
                .map(SendOutcome::Draft)
                .map_err(SendError::Draft),
        }
    }

    /// Stage and admit raw bytes without calling Gmail.
    pub async fn submit(
        &self,
        account: &AccountId,
        key: Option<SubmissionKey>,
        raw: Vec<u8>,
        options: SendOptions,
    ) -> Result<Submission, SendError> {
        if self.config.access == Access::ReadOnly {
            return Err(SendError::ReadOnly);
        }
        let generation = self.submission_generation(account).await?;
        if let Some(ref existing_key) = key
            && !existing_key.0.is_empty()
            && let Some(row) = self.fetch_submission(account, existing_key).await?
        {
            return verify_replay(row, raw, &options).await;
        }
        if key.is_none()
            && let Some(token) = mailtide_mime::tracking_id(&raw)
            && let Some(row) = self
                .fetch_submission(account, &SubmissionKey(token))
                .await?
        {
            return verify_replay(row, raw, &options).await;
        }
        let limit = self.config.writes.max_message_bytes;
        if raw.len() > limit {
            return Err(SendError::TooLarge { limit });
        }
        let send_cost = mailtide::quota::cost(&GmailRequest::MessagesSend {
            raw: Vec::new(),
            thread_id: None,
        });
        if !self.quota.can_ever_admit(send_cost, Priority::Foreground) {
            return Err(SendError::Run(RunError::Quota(
                "quota budget is too small for one send (needs at least 100 units)".into(),
            )));
        }
        let derived_key = key.is_none();
        let (raw, key, tracking_id, content_digest, has_recipient) =
            inspect_submission(raw, key).await?;
        let fingerprint = fingerprint(&content_digest, &options);
        if derived_key && let Some(row) = self.fetch_submission(account, &key).await? {
            return if row.fingerprint == fingerprint {
                Ok(row.view)
            } else {
                Err(SendError::KeyConflict)
            };
        }
        if !has_recipient {
            return Err(SendError::NoRecipients);
        }
        let target_thread = self.resolve_send_thread(account, &options).await?;
        let mut entropy = [0; 16];
        getrandom::fill(&mut entropy)
            .map_err(|error| SendError::Run(RunError::Blobs(error.to_string())))?;
        let blob = outbox_key(account, &mailtide_mime::new_tracking_id(entropy));
        self.blobs()
            .put(&blob, raw)
            .await
            .map_err(|error| SendError::Run(RunError::Blobs(format!("{error:?}"))))?;
        let now = self.clock.now();
        let send_at = options.send_at.unwrap_or(now);
        let row = SubmissionRow {
            view: Submission {
                key,
                tracking_id,
                state: SubmissionState::Pending,
                send_at,
                confirmation_deadline: None,
                message_id: None,
                thread_id: None,
                refusal: None,
                retry_at: None,
            },
            content_digest,
            fingerprint,
            target_thread,
            blob: Some(blob.clone()),
            due_at: Some(send_at),
            dispatch: None,
            terminal_at: None,
        };
        let result = self
            .store()
            .write_submission(
                account,
                generation,
                &SubmissionWrite::Admit(Box::new(row)),
                now,
            )
            .await;
        // An ambiguous commit may own this candidate. A definite loser can
        // remove only its unique candidate, even when racing another writer.
        let keep = match &result {
            Ok(SubmissionWritten::Row(row)) => row.blob.as_ref() == Some(&blob),
            Err(StoreError::OutcomeUnknown(_)) => true,
            _ => false,
        };
        if !keep && self.blobs().delete(&blob).await.is_err() {
            tracing::warn!("unused outbox candidate could not be removed");
        }
        write_result(result)
    }

    /// Cancel before the first worker claims a submission.
    pub async fn cancel_submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Submission, SendError> {
        let generation = self.submission_generation(account).await?;
        write_result(
            self.store()
                .write_submission(
                    account,
                    generation,
                    &SubmissionWrite::Cancel(key.clone()),
                    self.clock.now(),
                )
                .await,
        )
    }

    /// Read one raw submission.
    pub async fn submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<Submission>, SendError> {
        Ok(self
            .store()
            .submission(account, key)
            .await
            .map_err(RunError::Store)
            .map_err(SendError::Run)?
            .map(|row| row.view))
    }

    /// Page raw submissions in key order with an optional state filter.
    pub async fn submissions(
        &self,
        account: &AccountId,
        after: Option<&SubmissionKey>,
        states: &[SubmissionState],
        limit: u32,
    ) -> Result<Vec<Submission>, SendError> {
        Ok(self
            .store()
            .submissions(account, after, states, limit.clamp(1, 500))
            .await
            .map_err(RunError::Store)
            .map_err(SendError::Run)?
            .into_iter()
            .map(|row| row.view)
            .collect())
    }

    /// Read the staged bytes while they are retained.
    pub async fn submission_content(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<Vec<u8>>, SendError> {
        let row = self
            .store()
            .submission(account, key)
            .await
            .map_err(RunError::Store)
            .map_err(SendError::Run)?;
        let Some(blob) = row.and_then(|row| row.blob) else {
            return Ok(None);
        };
        match self.blobs().get(&blob).await {
            Ok(raw) => Ok(Some(raw)),
            Err(BlobError::NotFound) => Ok(None),
            Err(error) => Err(SendError::Run(RunError::Blobs(format!("{error:?}")))),
        }
    }

    /// Plan a reply from the mirror's immutable original bytes.
    pub async fn reply_plan(
        &self,
        account: &AccountId,
        message: &MessageId,
        own_addresses: &[&str],
        all: bool,
    ) -> Result<mailtide_mime::ReplyPlan, SendError> {
        let raw = self.original_content(account, message).await?;
        let own: Vec<String> = own_addresses.iter().map(|s| (*s).to_owned()).collect();
        tokio::task::spawn_blocking(move || {
            let refs: Vec<&str> = own.iter().map(String::as_str).collect();
            mailtide_mime::reply_plan(&raw, &refs, all)
        })
        .await
        .map_err(|_| SendError::OriginalUnavailable)?
        .map_err(|_| SendError::OriginalUnavailable)
    }

    /// Plan a forward from the mirror's immutable original bytes.
    pub async fn forward_plan(
        &self,
        account: &AccountId,
        message: &MessageId,
    ) -> Result<mailtide_mime::ForwardPlan, SendError> {
        let raw = self.original_content(account, message).await?;
        tokio::task::spawn_blocking(move || mailtide_mime::forward_plan(&raw))
            .await
            .map_err(|_| SendError::OriginalUnavailable)?
            .map_err(|_| SendError::OriginalUnavailable)
    }

    async fn original_content(
        &self,
        account: &AccountId,
        message: &MessageId,
    ) -> Result<Vec<u8>, SendError> {
        let content = self
            .store()
            .messages(account, std::slice::from_ref(message))
            .await
            .map_err(RunError::Store)
            .map_err(SendError::Run)?
            .into_iter()
            .next()
            .and_then(|message| message.content)
            .ok_or(SendError::UnknownOriginal)?;
        match self.blobs().get(&content.blob).await {
            Ok(raw) => Ok(raw),
            Err(BlobError::NotFound) => Err(SendError::UnknownOriginal),
            Err(error) => Err(SendError::Run(RunError::Blobs(format!("{error:?}")))),
        }
    }

    async fn fetch_submission(
        &self,
        account: &AccountId,
        key: &SubmissionKey,
    ) -> Result<Option<SubmissionRow>, SendError> {
        self.store()
            .submission(account, key)
            .await
            .map_err(RunError::Store)
            .map_err(SendError::Run)
    }

    async fn submission_generation(&self, account: &AccountId) -> Result<u64, SendError> {
        self.head(account)
            .await
            .map_err(SendError::Run)?
            .map(|head| head.generation)
            .ok_or(SendError::Run(RunError::Store(StoreError::NotTracked)))
    }

    async fn resolve_send_thread(
        &self,
        account: &AccountId,
        options: &SendOptions,
    ) -> Result<Option<ThreadId>, SendError> {
        let Some(original) = &options.thread_of else {
            return Ok(options.thread_id.clone());
        };
        if options.thread_id.is_some() {
            return Err(SendError::InvalidOptions);
        }
        let found = self
            .store()
            .messages(account, std::slice::from_ref(original))
            .await
            .map_err(RunError::Store)
            .map_err(SendError::Run)?;
        let view = found.into_iter().next().ok_or(SendError::UnknownOriginal)?;
        if view
            .observed_labels
            .contains(&LabelId(mailtide::labels::system::DRAFT.into()))
        {
            return Err(SendError::UnknownOriginal);
        }
        Ok(Some(view.thread_id))
    }

    /// Do at most one item under the already-held account job.
    pub(crate) async fn run_submission_work(
        &self,
        account: &AccountId,
        generation: u64,
        attempt: AttemptId,
        deadline: Instant,
        report: &mut SyncReport,
    ) -> Result<bool, RunError> {
        let send_cost = mailtide::quota::cost(&GmailRequest::MessagesSend {
            raw: Vec::new(),
            thread_id: None,
        });
        if !self.quota.can_ever_admit(send_cost, Priority::Foreground) {
            self.store()
                .write_submission(
                    account,
                    generation,
                    &SubmissionWrite::Release(attempt),
                    self.clock.now(),
                )
                .await
                .map_err(RunError::Store)?;
            return Err(RunError::Quota(
                "quota budget is too small for one send (needs at least 100 units)".into(),
            ));
        }
        let now = self.clock.now();
        let taken = self
            .store()
            .write_submission(account, generation, &SubmissionWrite::Take(attempt), now)
            .await
            .map_err(RunError::Store)?;
        let mut refresh = false;
        let mut cleanup = None;
        if let SubmissionWritten::Row(row) = taken {
            match row.view.state {
                SubmissionState::Claimed => {
                    let (refresh_history, gate_cleanup) = self
                        .deliver_submission(account, generation, attempt, &row, deadline, report)
                        .await?;
                    refresh = refresh_history;
                    cleanup = gate_cleanup;
                }
                SubmissionState::Confirming => refresh = true,
                SubmissionState::Sent
                | SubmissionState::Unknown
                | SubmissionState::Refused
                | SubmissionState::Canceled
                    if row.due_at.is_some_and(|at| at <= now) =>
                {
                    self.prune_submission(account, generation, attempt, &row, now, deadline)
                        .await?;
                }
                _ => {}
            }
        }
        self.store()
            .write_submission(
                account,
                generation,
                &SubmissionWrite::Release(attempt),
                self.clock.now(),
            )
            .await
            .map_err(RunError::Store)?;
        if let Some(error) = cleanup {
            return Err(error);
        }
        Ok(refresh)
    }

    async fn prune_submission(
        &self,
        account: &AccountId,
        generation: u64,
        attempt: AttemptId,
        row: &SubmissionRow,
        now: Timestamp,
        deadline: Instant,
    ) -> Result<(), RunError> {
        let deleted = match &row.blob {
            Some(blob) => {
                match tokio::time::timeout_at(deadline.into(), self.blobs().delete(blob)).await {
                    Ok(Ok(()) | Err(BlobError::NotFound)) => Ok(()),
                    Ok(Err(error)) => Err(format!("{error:?}")),
                    Err(_) => Err("outbox cleanup exceeded the budget".into()),
                }
            }
            None => Ok(()),
        };
        match deleted {
            Ok(()) => {
                self.store()
                    .write_submission(
                        account,
                        generation,
                        &SubmissionWrite::Prune(attempt, row.view.key.clone()),
                        now,
                    )
                    .await
                    .map_err(RunError::Store)?;
            }
            Err(reason) => {
                tracing::warn!(
                    error = %reason,
                    "outbox cleanup failed; deferring prune"
                );
                let retry_now = self.clock.now().max(now);
                let retry_at = prune_retry_at(row, retry_now);
                self.store()
                    .write_submission(
                        account,
                        generation,
                        &SubmissionWrite::DeferPrune(attempt, row.view.key.clone(), retry_at),
                        retry_now,
                    )
                    .await
                    .map_err(RunError::Store)?;
            }
        }
        Ok(())
    }

    async fn deliver_submission(
        &self,
        account: &AccountId,
        generation: u64,
        attempt: AttemptId,
        row: &SubmissionRow,
        deadline: Instant,
        report: &mut SyncReport,
    ) -> Result<(bool, Option<RunError>), RunError> {
        let now = self.clock.now();
        let raw = match self.prepare_submission(row, deadline).await {
            Ok(raw) => raw,
            Err(disposition) => {
                self.store()
                    .write_submission(
                        account,
                        generation,
                        &SubmissionWrite::Complete(attempt, row.view.key.clone(), disposition),
                        now,
                    )
                    .await
                    .map_err(RunError::Store)?;
                return Ok((false, None));
            }
        };
        let recorded = self
            .store()
            .write_submission(
                account,
                generation,
                &SubmissionWrite::Begin(attempt, row.view.key.clone()),
                self.clock.now(),
            )
            .await
            .map_err(RunError::Store)?;
        let SubmissionWritten::Row(marked) = recorded else {
            return Ok((false, None));
        };
        let Some(confirm_by) = marked.view.confirmation_deadline else {
            return Err(RunError::Invariant("submission marker has no deadline"));
        };
        let remaining = confirm_by.since(self.clock.now());
        let issue_by = crate::deadline_from_now(remaining);
        let request = GmailRequest::MessagesSend {
            raw,
            thread_id: row.target_thread.clone(),
        };
        let response = self
            .direct_call_before(account, request, Priority::Foreground, issue_by, deadline)
            .await;
        let retry = self.clock.now().plus(LOCAL_RETRY);
        let (disposition, cleanup, refresh) = match response {
            Ok(Some(response)) if response.not_sent => (
                Disposition::NotSent(response.retry_at.unwrap_or(retry)),
                response.cleanup,
                false,
            ),
            Ok(Some(response)) => {
                report.gmail_requests += 1;
                let disposition = match response.outcome {
                    Ok(EventKind::MessageSent {
                        message_id,
                        thread_id,
                        ..
                    }) => Disposition::Accepted(message_id, thread_id),
                    Err(CallError::Refused(refusal)) => Disposition::Refused {
                        reason: refusal.detail,
                        retry_at: response.retry_at,
                    },
                    // Only 401, 429 and a rate-limit 403 reach here: Gmail
                    // answered and applied nothing.
                    Err(CallError::Retryable(refusal)) => {
                        rate_limited(refusal.detail, response.retry_at, self.clock.now())
                    }
                    _ => Disposition::Unanswered,
                };
                let refresh = matches!(
                    disposition,
                    Disposition::Accepted(_, _) | Disposition::Unanswered
                );
                (disposition, response.cleanup, refresh)
            }
            Err(CallError::Deferred(deferred)) => {
                (Disposition::NotSent(deferred.until.max(retry)), None, false)
            }
            Ok(None) => (Disposition::NotSent(retry), None, false),
            Err(CallError::ReadOnly) => (local_refusal("read_only"), None, false),
            Err(CallError::OutcomeUnknown(_)) => (Disposition::Unanswered, None, true),
            Err(CallError::Run(error)) => (Disposition::NotSent(retry), Some(error), false),
            // Direct-call errors here precede transport. Any response or
            // ambiguous transport outcome is wrapped in the detailed result.
            Err(error) => (
                Disposition::NotSent(retry),
                Some(RunError::Quota(error.code().into())),
                false,
            ),
        };
        self.store()
            .write_submission(
                account,
                generation,
                &SubmissionWrite::Complete(attempt, row.view.key.clone(), disposition),
                self.clock.now(),
            )
            .await
            .map_err(RunError::Store)?;
        Ok((refresh, cleanup))
    }

    async fn prepare_submission(
        &self,
        row: &SubmissionRow,
        deadline: Instant,
    ) -> Result<Vec<u8>, Disposition> {
        if self.config.access == Access::ReadOnly {
            return Err(local_refusal("read_only"));
        }
        let Some(blob) = &row.blob else {
            return Err(local_refusal("staged content missing"));
        };
        match tokio::time::timeout_at(deadline.into(), self.blobs().get(blob)).await {
            Ok(Ok(raw)) => {
                let expected = row.content_digest.clone();
                match tokio::task::spawn_blocking(move || {
                    let matches = digest(&raw) == expected;
                    (raw, matches)
                })
                .await
                {
                    Ok((raw, true)) => Ok(raw),
                    Ok((_, false)) => Err(local_refusal("staged content fingerprint changed")),
                    Err(_) => Err(Disposition::NotSent(self.clock.now().plus(LOCAL_RETRY))),
                }
            }
            Ok(Err(BlobError::NotFound)) => Err(local_refusal("staged content missing")),
            Ok(Err(_)) | Err(_) => Err(Disposition::NotSent(self.clock.now().plus(LOCAL_RETRY))),
        }
    }
}

fn write_result(result: Result<SubmissionWritten, StoreError>) -> Result<Submission, SendError> {
    match result.map_err(RunError::Store).map_err(SendError::Run)? {
        SubmissionWritten::Row(row) => Ok(row.view),
        SubmissionWritten::KeyConflict => Err(SendError::KeyConflict),
        SubmissionWritten::DuplicateTrackingId => Err(SendError::DuplicateTrackingId),
        SubmissionWritten::CannotUnsend(state) => Err(SendError::CannotUnsend(state)),
        SubmissionWritten::Missing => Err(SendError::UnknownSubmission),
        SubmissionWritten::Stale => Err(SendError::Run(RunError::Store(StoreError::NotTracked))),
        SubmissionWritten::Done => Err(SendError::Run(RunError::Invariant(
            "submission mutation returned no row",
        ))),
    }
}

/// Gmail answered a send with a rate limit or an expired token, which sends
/// nothing. A short cooldown is waited out and the send goes again, with undo
/// still closed. A long one (a daily sending limit pauses the account for
/// hours) is refused now, so the host hears of it while it still matters.
fn rate_limited(reason: String, retry_at: Option<Timestamp>, now: Timestamp) -> Disposition {
    let at = retry_at.unwrap_or(now).max(now.plus(LOCAL_RETRY));
    if at.since(now) <= RATE_LIMIT_PATIENCE {
        Disposition::NotSent(at)
    } else {
        Disposition::Refused { reason, retry_at }
    }
}

fn local_refusal(reason: &str) -> Disposition {
    Disposition::Refused {
        reason: reason.to_owned(),
        retry_at: None,
    }
}

/// Bounded backoff for retrying a failed staged-blob deletion on an expired
/// terminal submission, so persistent blob outages neither tight-loop nor
/// permanently leak staged blobs.
fn prune_retry_at(row: &SubmissionRow, now: Timestamp) -> Timestamp {
    let retention_end = row.terminal_at.map_or(now, |at| at.plus(PRUNE_RETENTION));
    let overdue = now.since(retention_end);
    let delay = overdue.clamp(PRUNE_RETRY_BASE, PRUNE_RETRY_MAX);
    now.plus(delay)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_retry_backoff_is_bounded_and_never_tight_loops() {
        let terminal = Timestamp(1_000_000);
        let first_due = terminal.plus(PRUNE_RETENTION);
        let row = SubmissionRow {
            view: Submission {
                key: SubmissionKey("k".into()),
                tracking_id: "tok".into(),
                state: SubmissionState::Sent,
                send_at: terminal,
                confirmation_deadline: None,
                message_id: None,
                thread_id: None,
                refusal: None,
                retry_at: None,
            },
            fingerprint: String::new(),
            content_digest: String::new(),
            target_thread: None,
            blob: Some(mailtide::ids::BlobRef("b".into())),
            due_at: Some(first_due),
            dispatch: None,
            terminal_at: Some(terminal),
        };
        assert_eq!(
            prune_retry_at(&row, first_due),
            first_due.plus(PRUNE_RETRY_BASE)
        );
        assert_eq!(
            prune_retry_at(&row, first_due.plus(Duration::from_mins(10))),
            first_due.plus(Duration::from_mins(20))
        );
        assert_eq!(
            prune_retry_at(&row, first_due.plus(Duration::from_hours(5))),
            first_due
                .plus(Duration::from_hours(5))
                .plus(PRUNE_RETRY_MAX)
        );
    }

    #[test]
    fn a_short_cooldown_is_waited_out_and_a_long_one_is_refused() {
        let now = Timestamp(1_000_000);
        let soon = now.plus(Duration::from_secs(90));
        let hours = now.plus(Duration::from_hours(3));
        assert_eq!(
            rate_limited("429".into(), Some(soon), now),
            Disposition::NotSent(soon)
        );
        // An expired token carries no cooldown: try again shortly.
        assert_eq!(
            rate_limited("401".into(), None, now),
            Disposition::NotSent(now.plus(LOCAL_RETRY))
        );
        assert_eq!(
            rate_limited("429 daily limit".into(), Some(hours), now),
            Disposition::Refused {
                reason: "429 daily limit".into(),
                retry_at: Some(hours),
            }
        );
    }

    #[tokio::test]
    async fn deliver_submission_preserves_call_error_run_directly() {
        use crate::auth::{AccessToken, StaticTokens};
        use crate::blobs::ObjectBlobs;
        use crate::quota_gate::GateError;
        use crate::runner::{LogAccounts, RunnerConfig, WatchMode, WriteSettings};
        use mailtide::EngineConfig;
        use mailtide::quota::{Admission, Lease, QuotaUnits};
        use mailtide::retry::Cooldown;
        use mailtide_gmail::http::{HttpRequest, HttpResponse};
        use mailtide_store::memory::MemoryStore;

        struct FailingGate;
        impl QuotaGate for FailingGate {
            async fn admit(
                &self,
                _account: &AccountId,
                _cost: QuotaUnits,
                _priority: Priority,
                _now: Timestamp,
            ) -> Result<Admission, GateError> {
                Err(GateError("specific gate detail".into()))
            }
            async fn release(
                &self,
                _lease: Lease,
                _bytes: u64,
                _now: Timestamp,
            ) -> Result<(), GateError> {
                Ok(())
            }
            async fn cool_down(&self, _cooldown: Cooldown) -> Result<(), GateError> {
                Ok(())
            }
        }

        struct NoTransport;
        impl GmailTransport for NoTransport {
            async fn send(
                &self,
                _request: HttpRequest,
                _token: &AccessToken,
            ) -> Result<HttpResponse, crate::transport::TransportError> {
                unreachable!("gate failed before transport")
            }
        }

        let account = AccountId("alice@example.com".into());
        let runner = Runner::new(
            MemoryStore::tracking(std::slice::from_ref(&account)),
            ObjectBlobs::memory(),
            NoTransport,
            FailingGate,
            StaticTokens::default(),
            RunnerConfig {
                access: Access::ReadWrite,
                engine: EngineConfig::default(),
                watch: WatchMode::Disabled,
                log_accounts: LogAccounts::default(),
                writes: WriteSettings::default(),
            },
        );
        let raw = b"From: alice@example.com\r\nTo: bob@example.com\r\nX-Mailtide-Id: 0123456789abcdef\r\nSubject: hi\r\n\r\nhello\r\n".to_vec();
        runner
            .submit(&account, None, raw, SendOptions::default())
            .await
            .expect("submit");
        let snap = runner
            .store()
            .claim(&account, mailtide::ids::ENGINE_VERSION)
            .await
            .expect("claim");
        let mailtide::jobs::ClaimOutcome::Claimed { jobs, .. } = runner
            .store()
            .claim_jobs(
                &account,
                (snap.epoch, snap.account_generation),
                4,
                runner.clock.now(),
                AttemptId(1),
                Priority::Backfill,
            )
            .await
            .expect("claim jobs")
        else {
            panic!("expected claimed submission job");
        };
        let attempt = jobs
            .into_iter()
            .find(|j| matches!(j.work, mailtide::jobs::ClaimedWork::SendSubmissions))
            .expect("SendSubmissions job")
            .attempt;
        let mut report = SyncReport::default();
        let err = runner
            .run_submission_work(
                &account,
                snap.account_generation,
                attempt,
                crate::deadline_from_now(Duration::from_secs(5)),
                &mut report,
            )
            .await
            .expect_err("preserves exact RunError");
        assert_eq!(err, RunError::Quota("specific gate detail".into()));
    }
}
