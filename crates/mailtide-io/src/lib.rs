//! Async driver: runs the [`mailtide`] engine against the real world.
//!
//! Executes engine commands over HTTP via [`mailtide_gmail`], admits them
//! through the shared quota gate, writes raw content to blob storage at a
//! deterministic key before reporting it, applies commits through
//! [`mailtide_store`], and feeds results back as events stamped with the
//! time. Credentials come from a [`auth::TokenSource`] the host provides.
//!
//! SPEC §3, §6.2, §8. Zero counterpart: `routes/agent/index.ts`,
//! `lib/gmail-quota-store.ts`, `lib/gmail-quota-client.ts`,
//! `lib/mail-asset-cache.ts`.

pub mod auth;
pub mod blobs;
pub mod drafts;
pub mod labels;
pub mod parts;
pub mod purge;
pub mod quota_gate;
pub mod runner;
pub mod search;
pub mod send;
pub mod transport;

/// The host's clock, as the engine's time type.
#[must_use]
pub fn now() -> mailtide::Timestamp {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    mailtide::Timestamp(i64::try_from(millis).unwrap_or(i64::MAX))
}

/// Upper bound for deadlines derived from caller budgets so `Instant` addition
/// and Tokio timer registration never overflow.
const MAX_DEADLINE_SPAN: std::time::Duration = std::time::Duration::from_hours(8_760);

/// Monotonic instant aligned with Tokio's virtual clock when running inside
/// a Tokio runtime (so `#[tokio::test(start_paused = true)]` advances budgets
/// and dispatch deadlines deterministically), falling back to
/// [`std::time::Instant::now`] outside a runtime.
#[must_use]
pub(crate) fn monotonic_now() -> std::time::Instant {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::time::Instant::now().into_std()
    } else {
        std::time::Instant::now()
    }
}

/// `base + budget`, clamped so extreme budgets never overflow `Instant` or
/// Tokio's timer wheel.
#[must_use]
pub(crate) fn checked_deadline(
    base: std::time::Instant,
    budget: std::time::Duration,
) -> std::time::Instant {
    let clamped = budget.min(MAX_DEADLINE_SPAN);
    base.checked_add(clamped)
        .or_else(|| base.checked_add(std::time::Duration::from_hours(24)))
        .unwrap_or(base)
}

/// `monotonic_now() + budget`, clamped against overflow.
#[must_use]
pub(crate) fn deadline_from_now(budget: std::time::Duration) -> std::time::Instant {
    checked_deadline(monotonic_now(), budget)
}

/// Duration from `now` until `until`, saturating at zero if `until <= now`.
#[must_use]
pub(crate) fn duration_until(
    until: mailtide::Timestamp,
    now: mailtide::Timestamp,
) -> std::time::Duration {
    until.since(now)
}

/// Whether waiting `wait` from `now` finishes strictly before `deadline`,
/// without risking `Instant` addition overflow.
#[must_use]
pub(crate) fn fits_before_deadline(
    now: std::time::Instant,
    wait: std::time::Duration,
    deadline: std::time::Instant,
) -> bool {
    deadline
        .checked_duration_since(now)
        .is_some_and(|remaining| wait < remaining)
}

/// Where the driver reads the time: the system clock, or a host-supplied one
/// (tests advance it to reach retries, cleanups and confirmations without
/// sleeping). Budgets still use real elapsed time.
#[derive(Clone)]
pub struct Clock(Option<std::sync::Arc<dyn Fn() -> mailtide::Timestamp + Send + Sync>>);

impl Clock {
    /// The system clock.
    #[must_use]
    pub fn system() -> Self {
        Self(None)
    }

    /// A clock that asks `now`.
    pub fn from_fn(now: impl Fn() -> mailtide::Timestamp + Send + Sync + 'static) -> Self {
        Self(Some(std::sync::Arc::new(now)))
    }

    /// Whether the runner may sleep on this clock: only the system clock
    /// passes by itself; a host clock (tests) moves when the host moves it.
    #[must_use]
    pub fn can_wait(&self) -> bool {
        self.0.is_none()
    }

    /// The current time.
    #[must_use]
    pub fn now(&self) -> mailtide::Timestamp {
        match &self.0 {
            Some(now) => now(),
            None => now(),
        }
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.0 {
            Some(_) => "Clock(host)",
            None => "Clock(system)",
        })
    }
}
