//! Gmail request execution, decoding, import staging, and error mapping.
//!
//! Concurrent in-flight tasks (`gmail` / `attempt` / `perform` / `decode_response`
//! / `import`) must NEVER acquire connections from `self.store`: a single-connection
//! pool (such as SQLite) would deadlock if an in-flight future suspended while
//! holding a DB connection and another in-flight command finished first and triggered
//! a serialized `Commit`. Any store state needed before sending a Gmail request
//! (such as [`LabelListingContext`]) is pre-fetched synchronously via
//! [`Runner::label_listing_context`] before spawning the future into `in_flight`.

use std::time::Instant;

use bytes::Bytes;
use mailtide::command::{GmailCall, GmailRequest};
use mailtide::event::EventKind;
use mailtide::gmail::{ImportedMessage, MessageFacts};
use mailtide::ids::{AccountId, CommandId, LabelId, MessageId, Timestamp};
use mailtide::quota::Admission;
use mailtide::retry::{Blocking, BlockingFailure, Failure, Retryable, RetryableFailure};
use mailtide_gmail::errors::ClassifiedError;
use mailtide_gmail::request::{self, RequestConfig};
use mailtide_gmail::{decode, errors, headers};
use mailtide_store::Store;

use crate::auth::TokenSource;
use crate::blobs::{BlobError, BlobStore, blob_key};
use crate::quota_gate::QuotaGate;
use crate::transport::{GmailTransport, TransportError};

use super::Runner;
use super::direct::{DispatchDeadline, LeaseGuard};
use super::types::{
    Access, CommandMetrics, RunError, WatchMode, before_budget, changes_mailbox, failure_kind,
    request_kind,
};

/// Pre-fetched store snapshot required by `GmailRequest::ListLabels`.
///
/// Read synchronously before pushing the request into `in_flight` so concurrent
/// futures never acquire store connections.
#[derive(Debug, Default)]
pub(super) struct LabelListingContext {
    pub(super) generation: u64,
    pub(super) stored_user_labels: Vec<LabelId>,
}

/// One Gmail response, decoded into the engine's terms.
pub(super) enum Outcome {
    Event(EventKind),
    Failed(Failure, Option<ClassifiedError>),
    NotSent(Failure),
    DispatchExpired,
    /// The request may have reached Gmail, but no answer came back (a
    /// timeout, a dropped connection): a write may have been applied.
    Unanswered(String),
    /// Gmail answered but the content couldn't be stored.
    StoreFailed(BlobError),
}

/// What the quota gate made of one request.
pub(super) enum Attempt {
    /// Not sent: the gate admits it at `until` at the earliest.
    Deferred(Timestamp),
    /// Sent (or failed before Gmail answered).
    Done {
        outcome: Outcome,
        cleanup: Option<RunError>,
    },
}

impl<S, B, T, Q, A> Runner<S, B, T, Q, A>
where
    S: Store,
    B: BlobStore,
    T: GmailTransport,
    Q: QuotaGate,
    A: TokenSource,
{
    /// The stored catalogue and its generation before sending a listing.
    /// A local write racing either read makes the eventual listing stale.
    ///
    /// Must be called outside `FuturesUnordered` before spawning an in-flight
    /// Gmail future so `in_flight` tasks never touch `self.store`.
    pub(super) async fn label_listing_context(
        &self,
        call: &GmailCall,
    ) -> Result<LabelListingContext, RunError> {
        if call.request != GmailRequest::ListLabels {
            return Ok(LabelListingContext::default());
        }
        let generation = self
            .store
            .label_generation(&call.account)
            .await
            .map_err(RunError::Store)?;
        let stored_user_labels = self
            .store
            .user_labels_oldest_first(&call.account)
            .await
            .map_err(RunError::Store)?;
        Ok(LabelListingContext {
            generation,
            stored_user_labels,
        })
    }

    pub(super) async fn gmail(
        &self,
        command: CommandId,
        call: GmailCall,
        label_context: LabelListingContext,
        metrics: &mut CommandMetrics,
        deadline: Instant,
    ) -> Result<Option<EventKind>, RunError> {
        if matches!(call.request, GmailRequest::MessagesSend { .. }) {
            return Err(RunError::Invariant(
                "messages.send requires a fenced direct call",
            ));
        }
        if changes_mailbox(&call.request) && self.config.access == Access::ReadOnly {
            // Never sent: the intents block (shown as blocked), the job ends.
            return Ok(Some(EventKind::RequestFailed {
                command,
                failure: Failure::Blocking(BlockingFailure {
                    class: Blocking::Permanent,
                    detail: "read-only runner: action not sent".into(),
                }),
            }));
        }
        let outcome = match self
            .attempt(command, &call, label_context, metrics, None, Some(deadline))
            .await?
        {
            Attempt::Deferred(until) => {
                return Ok(Some(EventKind::RequestDeferred { command, until }));
            }
            Attempt::Done {
                cleanup: Some(error),
                ..
            } => return Err(error),
            Attempt::Done {
                outcome,
                cleanup: None,
            } => outcome,
        };
        match outcome {
            Outcome::Event(event) => Ok(Some(event)),
            Outcome::Failed(failure, _) | Outcome::NotSent(failure) => {
                Ok(Some(EventKind::RequestFailed { command, failure }))
            }
            Outcome::DispatchExpired => Ok(None),
            // Retried after backoff, as any transient failure.
            Outcome::Unanswered(detail) => Ok(Some(EventKind::RequestFailed {
                command,
                failure: transient(detail),
            })),
            Outcome::StoreFailed(error) => Ok(Some(EventKind::RequestFailed {
                command,
                failure: blob_failure(error)?,
            })),
        }
    }

    /// Admit `call` through the quota gate and, if granted, send it; the
    /// lease is released (or given back if this future is dropped). Shared
    /// by the engine's commands and direct calls.
    pub(super) async fn attempt(
        &self,
        command: CommandId,
        call: &GmailCall,
        label_context: LabelListingContext,
        metrics: &mut CommandMetrics,
        send_before: Option<DispatchDeadline>,
        run_deadline: Option<Instant>,
    ) -> Result<Attempt, RunError> {
        let topic = match (&call.request, &self.config.watch) {
            (GmailRequest::Watch, WatchMode::Disabled) => {
                return Err(RunError::Invariant(
                    "the engine asked for a watch with watches off",
                ));
            }
            (_, WatchMode::Topic(topic)) => topic.clone(),
            (_, WatchMode::Disabled) => String::new(),
        };
        let budget = send_before.map(|deadline| deadline.budget);
        let admit_deadline = budget.or(run_deadline);
        let admission = match before_budget(
            admit_deadline,
            self.quota.admit_before(
                &call.account,
                call.cost,
                call.priority,
                self.clock.now(),
                admit_deadline,
            ),
        )
        .await
        {
            Some(admission)
                if admit_deadline.is_some_and(|deadline| crate::monotonic_now() >= deadline) =>
            {
                if let Ok(Admission::Granted(lease)) = admission {
                    self.quota.abandon(lease);
                }
                return Ok(Attempt::Done {
                    outcome: Outcome::DispatchExpired,
                    cleanup: None,
                });
            }
            Some(admission) => admission,
            None => {
                return Ok(Attempt::Done {
                    outcome: Outcome::DispatchExpired,
                    cleanup: None,
                });
            }
        };
        let lease = match admission.map_err(|e| RunError::Quota(e.0))? {
            Admission::Granted(lease) => lease,
            Admission::Deferred { until } => {
                tracing::debug!(
                    request = request_kind(&call.request),
                    until = until.0,
                    "deferred by the quota gate"
                );
                return Ok(Attempt::Deferred(until));
            }
        };
        // If this future is dropped mid-request (cancellation), the guard
        // gives the lease back.
        let mut held = LeaseGuard {
            gate: &self.quota,
            lease: Some(lease),
        };
        let sent = crate::monotonic_now();
        let outcome = self
            .perform(call, command, &topic, label_context, metrics, send_before)
            .await;
        let duration_ms = u64::try_from(
            crate::monotonic_now()
                .saturating_duration_since(sent)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        record_attempt_outcome(metrics, &call.request, &outcome, duration_ms);
        let bytes = match &outcome {
            Outcome::Event(EventKind::MessageImported { message, .. }) => message.size,
            _ => 0,
        };
        // After a possible send, preserve the disposition even past the
        // budget. Otherwise an expired budget can abandon the unused lease.
        let send_request = matches!(
            call.request,
            GmailRequest::MessagesSend { .. } | GmailRequest::SendDraft { .. }
        );
        let release_budget = if send_request {
            Some(crate::deadline_from_now(self.config.writes.request_timeout))
        } else {
            budget.filter(|_| matches!(&outcome, Outcome::DispatchExpired | Outcome::NotSent(_)))
        };
        let cleanup = held.release(bytes, self.clock.now(), release_budget).await;
        let cleanup = cleanup.or_else(|| {
            (send_request && held.lease.is_some())
                .then(|| RunError::Quota("send lease release exceeded the request timeout".into()))
        });
        Ok(Attempt::Done { outcome, cleanup })
    }

    async fn perform(
        &self,
        call: &GmailCall,
        command: CommandId,
        topic: &str,
        label_context: LabelListingContext,
        metrics: &mut CommandMetrics,
        send_before: Option<DispatchDeadline>,
    ) -> Outcome {
        let account = &call.account;
        let gmail_request = &call.request;
        if send_before.is_some_and(DispatchDeadline::expired) {
            return Outcome::DispatchExpired;
        }
        let budget = send_before.map(|deadline| deadline.budget);
        let token = match before_budget(budget, self.tokens.token(account)).await {
            Some(Ok(token)) => token,
            Some(Err(error)) => return Outcome::NotSent(error.into_failure()),
            None => return Outcome::DispatchExpired,
        };
        let config = RequestConfig {
            watch_topic: topic.to_owned(),
        };
        let requests = request::build(gmail_request, &config);
        let total_requests = requests.len();
        let multi_modify = total_requests > 1 && matches!(gmail_request, GmailRequest::Modify(_));
        let mut last = None;
        let mut any_sent = false;
        let mut not_found = 0_usize;
        for http in requests {
            if !any_sent && send_before.is_some_and(DispatchDeadline::expired) {
                return Outcome::DispatchExpired;
            }
            metrics.gmail_requests += 1;
            let transport = self.transport.send(http, &token);
            let reply = if matches!(
                gmail_request,
                GmailRequest::MessagesSend { .. } | GmailRequest::SendDraft { .. }
            ) {
                tokio::time::timeout(self.config.writes.request_timeout, transport)
                    .await
                    .unwrap_or_else(|_| {
                        Err(TransportError::OutcomeUnknown(format!(
                            "{} timed out",
                            request_kind(gmail_request)
                        )))
                    })
            } else {
                transport.await
            };
            let response = match reply {
                Ok(response) => response,
                Err(TransportError::NotSent(detail)) if !any_sent => {
                    return Outcome::NotSent(transient(detail));
                }
                Err(TransportError::NotSent(detail)) => {
                    return Outcome::Failed(transient(detail), None);
                }
                Err(TransportError::OutcomeUnknown(detail)) => return Outcome::Unanswered(detail),
            };
            any_sent = true;
            if response.status == 401 {
                // The token was rejected: the next call mints a fresh one.
                self.tokens.invalidate(account);
            }
            if !response.is_success() {
                if multi_modify && response.status == 404 {
                    not_found += 1;
                    continue;
                }
                return refused(&response, gmail_request, command);
            }
            last = Some(response);
        }
        if multi_modify && not_found > 0 {
            if not_found == total_requests {
                return Outcome::Failed(Failure::NotFound, None);
            }
            return Outcome::Failed(
                Failure::Blocking(BlockingFailure {
                    class: Blocking::Permanent,
                    detail: format!(
                        "404 notFound {not_found} of {total_requests} messages not found"
                    ),
                }),
                None,
            );
        }
        let Some(response) = last else {
            return Outcome::Failed(transient("no request built".into()), None);
        };
        self.decode_response(call, command, response, label_context, metrics)
            .await
    }

    async fn decode_response(
        &self,
        call: &GmailCall,
        command: CommandId,
        response: mailtide_gmail::http::HttpResponse,
        label_context: LabelListingContext,
        metrics: &mut CommandMetrics,
    ) -> Outcome {
        let account = &call.account;
        let gmail_request = &call.request;
        if let GmailRequest::ImportMessage { id } = gmail_request {
            return self
                .decode_import(account, command, id, response.body, metrics)
                .await;
        }
        let body = response.body.as_slice();
        let decoded = match gmail_request {
            GmailRequest::GetProfile => {
                decode::profile(body).map(|history_id| EventKind::ProfileFetched {
                    command,
                    history_id,
                })
            }
            GmailRequest::ListHistory { .. } => {
                decode::history(body).map(|page| EventKind::HistoryFetched { command, page })
            }
            GmailRequest::ListMessages { .. } => {
                decode::list(body).map(|page| EventKind::MessagesListed { command, page })
            }
            GmailRequest::AuditMessages { .. } => decode::audit_page(body)
                .map(|(ids, next)| EventKind::AuditListed { command, ids, next }),
            GmailRequest::GetMessage { id } => match decode::message_minimal(body) {
                Ok(message) if message.id == *id => {
                    Ok(EventKind::MessageFetched { command, message })
                }
                Ok(message) => return Outcome::Failed(mismatch(id, &message.id), None),
                Err(error) => Err(error),
            },
            GmailRequest::ImportMessage { .. } => unreachable!("handled above"),
            GmailRequest::ListLabels => {
                decode::labels_list(body).map(|labels| EventKind::LabelsListed {
                    command,
                    labels,
                    generation: label_context.generation,
                    stored_user_labels: label_context.stored_user_labels,
                })
            }
            GmailRequest::Watch => decode::watch(body).map(|expiration| EventKind::WatchRenewed {
                command,
                expiration,
            }),
            GmailRequest::Modify(_) => Ok(EventKind::LabelsModified { command }),
            GmailRequest::Search(search) => decode::search(search.scope, body)
                .map(|listing| EventKind::Searched { command, listing }),
            GmailRequest::GetLabel { .. } if response.status == 200 => Ok(decode::label_get(body)
                .map_or(EventKind::LabelExists { command }, |label| {
                    EventKind::LabelFetched { command, label }
                })),
            GmailRequest::GetLabel { .. } => {
                return Outcome::Failed(transient("unexpected labels.get status".into()), None);
            }
            GmailRequest::CreateLabel(_) | GmailRequest::PatchLabel { .. } => {
                mailtide_gmail::labels::label(body)
                    .map(|label| EventKind::LabelSaved { command, label })
            }
            GmailRequest::DeleteLabel { .. } => Ok(EventKind::LabelDeleted { command }),
            GmailRequest::MessagesSend { .. } => return decode_send(command, body),
            GmailRequest::DeleteMessage { .. } | GmailRequest::BatchDeleteMessages { .. } => {
                Ok(EventKind::MessagesDeleted {
                    command,
                    ids: mailtide::purge::request_ids(gmail_request),
                })
            }
            GmailRequest::ListDrafts { .. }
            | GmailRequest::GetDraft { .. }
            | GmailRequest::CreateDraft { .. }
            | GmailRequest::UpdateDraft { .. }
            | GmailRequest::DeleteDraft { .. }
            | GmailRequest::SendDraft { .. } => match decode_draft(command, gmail_request, body) {
                Ok(decoded) => decoded,
                Err(failure) => return Outcome::Failed(failure, None),
            },
        };
        match decoded {
            Ok(event) => Outcome::Event(event),
            Err(_) if matches!(gmail_request, GmailRequest::AuditMessages { .. }) => {
                Outcome::Event(EventKind::AuditPageMalformed { command })
            }
            // An unusable catalogue can heal on the next listing.
            Err(error) if matches!(gmail_request, GmailRequest::ListLabels) => Outcome::Failed(
                transient(format!("unusable label listing: {error:?}")),
                None,
            ),
            // A success whose answer does not decode may still have changed
            // the mailbox: never report it as refused.
            Err(error) if changes_mailbox(gmail_request) => {
                Outcome::Unanswered(format!("undecodable answer to a write: {error:?}"))
            }
            // A malformed body won't heal by waiting: refuse it for good
            // (a job blocks; a sync request blocks the account for an
            // operator) instead of re-fetching forever.
            Err(error) => Outcome::Failed(
                Failure::Blocking(BlockingFailure {
                    class: Blocking::Permanent,
                    detail: format!("undecodable response: {error:?}"),
                }),
                None,
            ),
        }
    }

    /// Decode a raw message response off the async executor, verify its id,
    /// and store it.
    async fn decode_import(
        &self,
        account: &AccountId,
        command: CommandId,
        id: &MessageId,
        body: Vec<u8>,
        metrics: &mut CommandMetrics,
    ) -> Outcome {
        let decoded = tokio::task::spawn_blocking(move || decode::message_raw(&body))
            .await
            .map_err(|_| {
                decode::DecodeError::InvalidJson("raw message decode task panicked".into())
            });
        let error = match decoded {
            Ok(Ok(raw)) if raw.observation.id == *id => {
                return self.import(account, command, raw, metrics).await;
            }
            Ok(Ok(raw)) => return Outcome::Failed(mismatch(id, &raw.observation.id), None),
            Ok(Err(error)) | Err(error) => error,
        };
        Outcome::Failed(
            Failure::Blocking(BlockingFailure {
                class: Blocking::Permanent,
                detail: format!("undecodable response: {error:?}"),
            }),
            None,
        )
    }

    /// Store the raw content durably, then report it (review C2).
    async fn import(
        &self,
        account: &AccountId,
        command: CommandId,
        raw: decode::RawMessage,
        metrics: &mut CommandMetrics,
    ) -> Outcome {
        let key = blob_key(account, &raw.observation.id);
        let bytes = Bytes::from(raw.rfc822);
        let put_deadline = crate::deadline_from_now(self.config.writes.request_timeout);
        let stored = match tokio::time::timeout_at(
            put_deadline.into(),
            self.blobs.put_bytes(&key, bytes.clone()),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(BlobError::Unavailable("blob write timed out".into())),
        };
        if let Err(error) = stored {
            return Outcome::StoreFailed(error);
        }
        metrics.imported += 1;
        let headers = headers::facts(&bytes, raw.snippet.as_deref());
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let facts = self.extract_facts(bytes).await;
        Outcome::Event(EventKind::MessageImported {
            command,
            message: Box::new(ImportedMessage {
                headers,
                blob: key,
                size,
                internal_date: raw.internal_date,
                observation: raw.observation,
                facts,
            }),
        })
    }

    /// The facts of the bytes just stored, parsed off the async workers. An
    /// import never fails because of a message's shape: if the extractor
    /// gives up, the message is imported without facts.
    async fn extract_facts(&self, stored: Bytes) -> Option<Box<MessageFacts>> {
        let extract = self.extract;
        let extracted = tokio::task::spawn_blocking(move || extract(&stored)).await;
        if extracted.is_err() {
            tracing::warn!("facts extraction failed; the message is imported without them");
        }
        extracted.ok().map(Box::new)
    }
}

fn decode_send(command: CommandId, body: &[u8]) -> Outcome {
    match mailtide_gmail::send::receipt(body) {
        Ok((message_id, thread_id)) => Outcome::Event(EventKind::MessageSent {
            command,
            message_id,
            thread_id,
        }),
        Err(_) => Outcome::Unanswered("messages.send answered without a usable receipt".into()),
    }
}

/// A draft request's answer, decoded; `Err` for an answer naming another
/// draft than the one asked for (retried, never taken).
fn decode_draft(
    command: CommandId,
    request: &GmailRequest,
    body: &[u8],
) -> Result<Result<EventKind, decode::DecodeError>, Failure> {
    Ok(match request {
        GmailRequest::ListDrafts { .. } => mailtide_gmail::drafts::list_page(body)
            .map(|page| EventKind::DraftsListed { command, page }),
        GmailRequest::GetDraft { id, .. } => match mailtide_gmail::drafts::fetched(body) {
            // Asked for one draft, answered with another: never take it.
            Ok(Some(draft)) if draft.draft.id != *id => {
                return Err(transient(format!(
                    "response for draft {} answered request for {}",
                    draft.draft.id.0, id.0
                )));
            }
            Ok(Some(draft)) => Ok(EventKind::DraftFetched { command, draft }),
            // Not a draft (drafts-id-namespace): as Gmail's own 404.
            Ok(None) => Ok(EventKind::DraftNotFound {
                command,
                id: id.clone(),
            }),
            Err(error) => Err(error),
        },
        GmailRequest::CreateDraft { .. } | GmailRequest::UpdateDraft { .. } => {
            mailtide_gmail::drafts::written(body)
                .map(|draft| EventKind::DraftSaved { command, draft })
        }
        GmailRequest::DeleteDraft { .. } => Ok(EventKind::DraftDeleted { command }),
        GmailRequest::SendDraft { .. } => {
            mailtide_gmail::drafts::sent(body).map(|(message, thread_id)| EventKind::DraftSent {
                command,
                message,
                thread_id,
            })
        }
        GmailRequest::GetProfile
        | GmailRequest::ListHistory { .. }
        | GmailRequest::ListMessages { .. }
        | GmailRequest::AuditMessages { .. }
        | GmailRequest::GetMessage { .. }
        | GmailRequest::ImportMessage { .. }
        | GmailRequest::ListLabels
        | GmailRequest::Watch
        | GmailRequest::Modify(_)
        | GmailRequest::Search(_)
        | GmailRequest::GetLabel { .. }
        | GmailRequest::CreateLabel(_)
        | GmailRequest::PatchLabel { .. }
        | GmailRequest::DeleteLabel { .. }
        | GmailRequest::DeleteMessage { .. }
        | GmailRequest::MessagesSend { .. }
        | GmailRequest::BatchDeleteMessages { .. } => Err(decode::DecodeError::InvalidJson(
            "not a draft request".into(),
        )),
    })
}

/// What Gmail's refusal of `request` means: an event for the answers that
/// are facts (an expired cursor, a missing message, a taken label name),
/// otherwise the classified failure.
fn refused(
    response: &mailtide_gmail::http::HttpResponse,
    request: &GmailRequest,
    command: CommandId,
) -> Outcome {
    if matches!(request, GmailRequest::MessagesSend { .. }) {
        return match errors::classify_send_detailed(response) {
            Some(classified) => Outcome::Failed(classified.failure.clone(), Some(classified)),
            None => Outcome::Unanswered(format!("messages.send returned HTTP {}", response.status)),
        };
    }
    let classified = errors::classify_detailed(response);
    match (&classified.failure, request) {
        (Failure::NotFound, GmailRequest::ListHistory { .. }) => {
            Outcome::Event(EventKind::HistoryExpired { command })
        }
        (
            Failure::NotFound,
            GmailRequest::GetMessage { id } | GmailRequest::ImportMessage { id },
        ) => Outcome::Event(EventKind::MessageNotFound {
            command,
            message_id: id.clone(),
        }),
        (
            Failure::NotFound,
            GmailRequest::GetDraft { id, .. }
            | GmailRequest::UpdateDraft { id, .. }
            | GmailRequest::DeleteDraft { id }
            | GmailRequest::SendDraft { id },
        ) => Outcome::Event(EventKind::DraftNotFound {
            command,
            id: id.clone(),
        }),
        // Gmail returns HTTP 400 `invalidArgument` "Message not a draft" on
        // draft-by-id calls when the id refers to a message that is no longer
        // (or never was) a draft: treat it like 404.
        (
            Failure::Blocking(_),
            GmailRequest::GetDraft { id, .. }
            | GmailRequest::UpdateDraft { id, .. }
            | GmailRequest::DeleteDraft { id }
            | GmailRequest::SendDraft { id },
        ) if classified.is_message_not_a_draft() => Outcome::Event(EventKind::DraftNotFound {
            command,
            id: id.clone(),
        }),
        // `Label name exists or conflicts`: the caller's to resolve, with
        // the label that holds the name.
        (Failure::Blocking(_), GmailRequest::CreateLabel(_) | GmailRequest::PatchLabel { .. })
            if response.status == 409 =>
        {
            Outcome::Event(EventKind::LabelNameTaken { command })
        }
        _ => Outcome::Failed(classified.failure.clone(), Some(classified)),
    }
}

/// Gmail answered for a different message than requested: retry (never
/// store it under the requested id).
fn mismatch(requested: &MessageId, answered: &MessageId) -> Failure {
    transient(format!(
        "response for message {} answered request for {}",
        answered.0, requested.0
    ))
}

fn transient(detail: String) -> Failure {
    Failure::Retryable(RetryableFailure {
        class: Retryable::Transient,
        retry_after: None,
        detail,
    })
}

/// A blob write that failed after Gmail answered. A store that can't work
/// as configured fails the run: retrying each import can't fix it, and the
/// host must hear about it. Otherwise the request is retried after backoff
/// (a write can't miss an object or a range: those count as unavailable).
pub(super) fn blob_failure(error: BlobError) -> Result<Failure, RunError> {
    match error {
        BlobError::Misconfigured(detail) => Err(RunError::Blobs(detail)),
        BlobError::Unavailable(detail) => Ok(transient(format!("blob write failed: {detail}"))),
        BlobError::NotFound | BlobError::OutOfRange { .. } => {
            Ok(transient("blob write failed: not found".to_owned()))
        }
    }
}

/// Count and log a failed request (its class only: Gmail's error text can
/// quote data).
fn request_failed(
    metrics: &mut CommandMetrics,
    request: &GmailRequest,
    failure: &'static str,
    duration_ms: u64,
) {
    metrics.failed_requests += 1;
    metrics.last_failure = Some(failure);
    tracing::warn!(
        request = request_kind(request),
        failure,
        duration_ms,
        "gmail request failed"
    );
}

fn record_attempt_outcome(
    metrics: &mut CommandMetrics,
    request: &GmailRequest,
    outcome: &Outcome,
    duration_ms: u64,
) {
    match outcome {
        Outcome::Event(EventKind::AuditPageMalformed { .. }) => {
            request_failed(metrics, request, "malformed_page", duration_ms);
        }
        Outcome::Event(_) => tracing::debug!(
            request = request_kind(request),
            cost = mailtide::quota::cost(request).0,
            duration_ms,
            "gmail request"
        ),
        Outcome::Failed(Failure::NotFound, _)
            if matches!(request, GmailRequest::GetLabel { .. }) => {}
        Outcome::Failed(failure, _) | Outcome::NotSent(failure) => {
            request_failed(metrics, request, failure_kind(failure), duration_ms);
        }
        // For retrying, an unanswered request is a transient failure.
        Outcome::Unanswered(_) => {
            request_failed(metrics, request, "transient", duration_ms);
        }
        // No error text: it can carry the object path.
        Outcome::StoreFailed(error) => {
            metrics.failed_requests += 1;
            metrics.last_failure = Some("blob_store");
            tracing::warn!(
                request = request_kind(request),
                error = if matches!(error, BlobError::Misconfigured(_)) {
                    "misconfigured"
                } else {
                    "unavailable"
                },
                "blob write failed"
            );
        }
        Outcome::DispatchExpired => {}
    }
}
