//! Direct Gmail calls outside the engine loop (`call_gmail`, `direct_call*`)
//! and quota lease management.

use std::time::Instant;

use mailtide::command::{GmailCall, GmailRequest};
use mailtide::event::EventKind;
use mailtide::ids::{AccountId, CommandId, Timestamp};
use mailtide::quota::Priority;
use mailtide::retry::{Backoff, Blocking, BlockingFailure, Failure};
use mailtide_gmail::errors::ClassifiedError;
use mailtide_store::Store;

use crate::auth::TokenSource;
use crate::blobs::BlobStore;
use crate::quota_gate::QuotaGate;
use crate::transport::GmailTransport;

use super::Runner;
use super::gmail::{Attempt, Outcome, blob_failure};
use super::types::{
    Access, CallError, CommandMetrics, RunError, before_budget, changes_mailbox, request_kind,
};

/// The quota gate would make a direct call wait past its budget: nothing
/// was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaDeferred {
    /// When the gate would admit it, at the earliest.
    pub until: Timestamp,
}

/// The command id of a direct call: epoch 0 never matches a live engine.
pub(super) const DIRECT_CALL: CommandId = CommandId {
    epoch: mailtide::ids::Epoch(0),
    seq: 0,
};

#[derive(Debug)]
pub(crate) struct DirectCallResponse {
    pub(crate) outcome: Result<EventKind, CallError>,
    pub(crate) cleanup: Option<RunError>,
    pub(crate) retry_at: Option<Timestamp>,
    pub(crate) not_sent: bool,
    pub(crate) classified: Option<ClassifiedError>,
}

#[derive(Clone, Copy)]
enum DirectTiming {
    WaitUntil(Instant),
    SendBefore(DispatchDeadline),
}

#[derive(Clone, Copy)]
pub(super) struct DispatchDeadline {
    pub(super) fresh_until: Instant,
    pub(super) budget: Instant,
}

impl DispatchDeadline {
    pub(super) fn expired(self) -> bool {
        crate::monotonic_now() >= self.fresh_until.min(self.budget)
    }
}

/// Gives a quota lease back if the request holding it is abandoned.
pub(super) struct LeaseGuard<'a, Q: QuotaGate> {
    pub(super) gate: &'a Q,
    pub(super) lease: Option<mailtide::quota::Lease>,
}

impl<Q: QuotaGate> LeaseGuard<'_, Q> {
    pub(super) async fn release(
        &mut self,
        bytes: u64,
        now: Timestamp,
        budget: Option<Instant>,
    ) -> Option<RunError> {
        let lease = self.lease?;
        let released = before_budget(budget, self.gate.release(lease, bytes, now)).await?;
        self.lease = None;
        released.err().map(|error| RunError::Quota(error.0))
    }
}

impl<Q: QuotaGate> Drop for LeaseGuard<'_, Q> {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            self.gate.abandon(lease);
        }
    }
}

impl<S, B, T, Q, A> Runner<S, B, T, Q, A>
where
    S: Store,
    B: BlobStore,
    T: GmailTransport,
    Q: QuotaGate,
    A: TokenSource,
{
    /// One Gmail read outside the engine: the shared path of every call
    /// whose answer a host needs at once (drift checks, searches; the
    /// features' writes take the same path through `direct_call`). It
    ///
    /// - admits the request through the quota gate at `priority` with its
    ///   declared cost ([`mailtide::quota::cost`]), waits out deferrals while
    ///   that ends before `deadline`, and otherwise returns
    ///   [`CallError::Deferred`] without sending it;
    /// - sends it with the account's token (a 401 drops the token, so the
    ///   next call mints another) and decodes the answer as the engine's
    ///   commands are decoded;
    /// - cools the gate down after a rate limit, as the engine would, so
    ///   later calls and syncs wait instead of being refused too.
    ///
    /// It claims nothing and commits nothing: its command id has epoch 0,
    /// which no engine has, so it can neither supersede a sync nor be
    /// fenced by one, and it never moves the history cursor. A refusal is
    /// the caller's, never the account's: a 400, a 403 (a scope the token
    /// lacks is [`AccountProblem::ApiAccessDenied`]) or an account problem
    /// comes back as [`CallError::Refused`] and blocks nothing; a real
    /// account problem is recorded by the account's next run.
    ///
    /// A caller that keeps Gmail's answer in the mirror records it after
    /// this returns, with an unfenced store method (no epoch, as
    /// [`Store::admit`]): the answer only, never the cursor. A crash between
    /// the answer and the record loses nothing the next sync does not bring
    /// back.
    ///
    /// It only reads: a request that changes the mailbox is refused
    /// ([`CallError::Refused`]) before any credential or quota is spent, so
    /// a host cannot bypass the checks of the features that write (label
    /// edits, drafts, purges), which go through the crate's `direct_call`.
    ///
    /// [`AccountProblem::ApiAccessDenied`]: mailtide::retry::AccountProblem::ApiAccessDenied
    pub async fn call_gmail(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        deadline: Instant,
    ) -> Result<EventKind, CallError> {
        if changes_mailbox(&request) {
            return Err(CallError::Refused(BlockingFailure {
                class: Blocking::Permanent,
                detail: format!(
                    "Runner::call_gmail only reads: {} changes the mailbox",
                    request_kind(&request)
                ),
            }));
        }
        self.direct_call(account, request, priority, deadline).await
    }

    /// [`Self::call_gmail`] for any request, writes included: the features
    /// inside this crate send their writes through it, after their own
    /// checks. Read-only mode still refuses a write before any credential
    /// or quota is spent.
    pub(crate) async fn direct_call(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        deadline: Instant,
    ) -> Result<EventKind, CallError> {
        let response = self
            .direct_call_with_cleanup(account, request, priority, deadline)
            .await?;
        match response.cleanup {
            Some(error) => Err(error.into()),
            None => response.outcome,
        }
    }

    /// Preserve the request disposition and any later quota error. A write
    /// that needs to report what happened to Gmail uses both fields.
    pub(crate) async fn direct_call_with_cleanup(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        deadline: Instant,
    ) -> Result<DirectCallResponse, CallError> {
        self.direct_call_timed(
            account,
            request,
            priority,
            DirectTiming::WaitUntil(deadline),
        )
        .await?
        .ok_or(CallError::Run(RunError::Invariant(
            "a waiting direct call has no dispatch deadline",
        )))
    }

    /// Send one request without waiting on quota. `None` means the dispatch
    /// deadline elapsed before any request reached the transport.
    pub(crate) async fn direct_call_before(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        fresh_until: Instant,
        budget: Instant,
    ) -> Result<Option<DirectCallResponse>, CallError> {
        self.direct_call_timed(
            account,
            request,
            priority,
            DirectTiming::SendBefore(DispatchDeadline {
                fresh_until,
                budget,
            }),
        )
        .await
    }

    async fn direct_call_timed(
        &self,
        account: &AccountId,
        request: GmailRequest,
        priority: Priority,
        timing: DirectTiming,
    ) -> Result<Option<DirectCallResponse>, CallError> {
        if changes_mailbox(&request) && self.config.access == Access::ReadOnly {
            return Err(CallError::ReadOnly);
        }
        let send_before = match timing {
            DirectTiming::WaitUntil(_) => None,
            DirectTiming::SendBefore(deadline) if deadline.expired() => return Ok(None),
            DirectTiming::SendBefore(deadline) => Some(deadline),
        };
        let call = GmailCall {
            account: account.clone(),
            cost: mailtide::quota::cost(&request),
            request,
            priority,
        };
        let mut metrics = CommandMetrics::default();
        let (outcome, mut cleanup) = loop {
            let label_context = self.label_listing_context(&call).await?;
            match self
                .attempt(
                    DIRECT_CALL,
                    &call,
                    label_context,
                    &mut metrics,
                    send_before,
                    None,
                )
                .await?
            {
                Attempt::Done { outcome, cleanup } => break (outcome, cleanup),
                Attempt::Deferred(until) => {
                    let wait = crate::duration_until(until, self.clock.now());
                    if !matches!(timing, DirectTiming::WaitUntil(deadline)
                        if self.clock.can_wait()
                            && crate::fits_before_deadline(crate::monotonic_now(), wait, deadline))
                    {
                        return Err(CallError::Deferred(QuotaDeferred { until }));
                    }
                    tokio::time::sleep(wait).await;
                }
            }
        };
        let mut retry_at = None;
        let not_sent = matches!(outcome, Outcome::NotSent(_));
        let mut classified = None;
        let outcome = match outcome {
            Outcome::Event(event) => Ok(event),
            Outcome::Unanswered(detail) => Err(CallError::OutcomeUnknown(detail)),
            Outcome::DispatchExpired => return cleanup.map_or(Ok(None), |error| Err(error.into())),
            Outcome::Failed(failure, details) => {
                classified = details;
                Err(self
                    .direct_failure(account, failure, &mut cleanup, &mut retry_at)
                    .await)
            }
            Outcome::NotSent(failure) => Err(self
                .direct_failure(account, failure, &mut cleanup, &mut retry_at)
                .await),
            Outcome::StoreFailed(error) => match blob_failure(error) {
                Ok(failure) => Err(self
                    .direct_failure(account, failure, &mut cleanup, &mut retry_at)
                    .await),
                Err(error) => Err(error.into()),
            },
        };
        Ok(Some(DirectCallResponse {
            outcome,
            cleanup,
            retry_at,
            not_sent,
            classified,
        }))
    }

    async fn direct_failure(
        &self,
        account: &AccountId,
        failure: Failure,
        cleanup: &mut Option<RunError>,
        retry_at: &mut Option<Timestamp>,
    ) -> CallError {
        match failure {
            Failure::NotFound => CallError::NotFound,
            Failure::Blocking(refusal) => CallError::Refused(refusal),
            Failure::Retryable(failure) => {
                let now = self.clock.now();
                let seed = mailtide::ids::stable_hash(account.as_str().as_bytes())
                    ^ u64::try_from(now.0).unwrap_or(0);
                if let Some(cooldown) = Backoff::DEFAULT.cooldown(&failure, account, now, seed) {
                    let deadline =
                        Some(crate::deadline_from_now(self.config.writes.request_timeout));
                    match before_budget(deadline, self.quota.cool_down_until(cooldown)).await {
                        None => {
                            cleanup.get_or_insert(RunError::Quota(
                                "cooldown exceeded the request timeout".into(),
                            ));
                        }
                        Some(Ok(until)) => *retry_at = Some(until),
                        Some(Err(error)) => {
                            cleanup.get_or_insert(RunError::Quota(error.0));
                        }
                    }
                }
                CallError::Retryable(failure)
            }
        }
    }
}
