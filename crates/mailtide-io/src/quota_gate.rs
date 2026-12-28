//! The quota gate: wraps the core [`mailtide::quota::Ledger`] for the
//! processes sharing a Gmail project.

use std::future::Future;
use std::sync::Mutex;
use std::time::Instant;

use mailtide::ids::{AccountId, Timestamp};
use mailtide::quota::{Admission, Budget, Lease, Ledger, Priority, QuotaUnits};
use mailtide::retry::Cooldown;

/// A gate failure, distinct from a deferral.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateError(pub String);

/// Admits Gmail requests across accounts.
pub trait QuotaGate: Send + Sync {
    /// Admit a request, or defer it.
    fn admit(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
    ) -> impl Future<Output = Result<Admission, GateError>> + Send;
    /// Admit a request before `deadline`, or defer it.
    ///
    /// Gates that acquire leases across an async boundary should override this
    /// so any lease granted after `deadline` or cancellation is immediately
    /// abandoned. The default delegates to [`Self::admit`].
    fn admit_before(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
        deadline: Option<Instant>,
    ) -> impl Future<Output = Result<Admission, GateError>> + Send {
        let _ = deadline;
        self.admit(account, cost, priority, now)
    }
    /// Release a lease and record downloaded bytes.
    fn release(
        &self,
        lease: Lease,
        bytes: u64,
        now: Timestamp,
    ) -> impl Future<Output = Result<(), GateError>> + Send;
    /// Record that Gmail pushed back, for an account or the whole project.
    fn cool_down(&self, cooldown: Cooldown) -> impl Future<Output = Result<(), GateError>> + Send;

    /// Install a cooldown and return its effective deadline. Gates that
    /// can retain a later deadline override this method to report it.
    fn cool_down_until(
        &self,
        cooldown: Cooldown,
    ) -> impl Future<Output = Result<Timestamp, GateError>> + Send {
        async move {
            let until = cooldown.until;
            self.cool_down(cooldown).await?;
            Ok(until)
        }
    }

    /// Whether a request of `cost` in `priority` can ever be admitted by this
    /// gate's budget (on an empty window). Gates without a local budget answer
    /// `true`.
    fn can_ever_admit(&self, cost: QuotaUnits, priority: Priority) -> bool {
        let _ = (cost, priority);
        true
    }

    /// Give back a lease whose request was abandoned (the run was cancelled
    /// or dropped mid-request), without knowing what it downloaded. Runs from
    /// `Drop`, so it is synchronous and must not block for long; gates that
    /// can't release synchronously should rely on lease expiry instead.
    fn abandon(&self, lease: Lease) {
        let _ = lease;
    }
}

/// Leases held longer than this are presumed abandoned (a request never takes
/// this long: the HTTP timeout is far shorter).
pub const LEASE_MAX_AGE: std::time::Duration = std::time::Duration::from_mins(10);

/// A gate held in this process (single-process hosts and tests).
#[derive(Debug)]
pub struct LocalGate {
    budget: Budget,
    ledger: Mutex<Ledger>,
    clock: crate::Clock,
}

impl LocalGate {
    /// A gate with `budget`.
    #[must_use]
    pub fn new(budget: Budget) -> Self {
        Self {
            budget,
            ledger: Mutex::new(Ledger::default()),
            clock: crate::Clock::system(),
        }
    }

    /// Read abandonment timestamps from `clock` instead of the system clock.
    #[must_use]
    pub fn with_clock(mut self, clock: crate::Clock) -> Self {
        self.clock = clock;
        self
    }

    fn ledger(&self) -> Result<std::sync::MutexGuard<'_, Ledger>, GateError> {
        self.ledger
            .lock()
            .map_err(|_| GateError("quota ledger poisoned".into()))
    }
}

impl QuotaGate for LocalGate {
    async fn admit(
        &self,
        account: &AccountId,
        cost: QuotaUnits,
        priority: Priority,
        now: Timestamp,
    ) -> Result<Admission, GateError> {
        let mut ledger = self.ledger()?;
        ledger.expire_leases(now, LEASE_MAX_AGE);
        Ok(ledger.admit(&self.budget, account, cost, priority, now))
    }

    async fn release(&self, lease: Lease, bytes: u64, now: Timestamp) -> Result<(), GateError> {
        self.ledger()?.release(lease, bytes, now);
        Ok(())
    }

    async fn cool_down(&self, cooldown: Cooldown) -> Result<(), GateError> {
        self.ledger()?.cool_down(cooldown);
        Ok(())
    }

    async fn cool_down_until(&self, cooldown: Cooldown) -> Result<Timestamp, GateError> {
        Ok(self.ledger()?.cool_down(cooldown))
    }

    fn can_ever_admit(&self, cost: QuotaUnits, priority: Priority) -> bool {
        self.budget.can_admit(cost, priority)
    }

    fn abandon(&self, lease: Lease) {
        let now = self.clock.now();
        if let Ok(mut ledger) = self.ledger() {
            ledger.release(lease, 0, now);
        }
    }
}
