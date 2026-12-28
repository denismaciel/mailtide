//! Access tokens per account, supplied by the host (e.g. Google domain-wide
//! delegation; tokens last at most an hour and are minted, not refreshed).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use mailtide::ids::{AccountId, Timestamp};
use mailtide::retry::{
    AccountProblem, Blocking, BlockingFailure, Failure, Retryable, RetryableFailure,
};

/// A bearer token for one account.
#[derive(Clone, PartialEq, Eq)]
pub struct AccessToken {
    /// The secret. Never logged.
    pub secret: String,
    /// When it expires.
    pub expires_at: Timestamp,
}

impl std::fmt::Debug for AccessToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccessToken")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// Why a token couldn't be minted. Narrower than a Gmail [`Failure`] on
/// purpose: a token source knows nothing about messages, so it can't claim
/// one is missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    /// Try again later (network, the identity service).
    Transient(String),
    /// The account can't be accessed until an operator acts.
    Account(AccountProblem, String),
}

impl TokenError {
    /// The engine's view of it.
    #[must_use]
    pub fn into_failure(self) -> Failure {
        match self {
            Self::Transient(detail) => Failure::Retryable(RetryableFailure {
                class: Retryable::Transient,
                retry_after: None,
                detail,
            }),
            Self::Account(problem, detail) => Failure::Blocking(BlockingFailure {
                class: Blocking::Account(problem),
                detail,
            }),
        }
    }
}

/// Mints access tokens.
pub trait TokenSource: Send + Sync {
    /// A valid token for `account`, or a classified failure (delegation
    /// revoked, user deleted, …).
    fn token(
        &self,
        account: &AccountId,
    ) -> impl Future<Output = Result<AccessToken, TokenError>> + Send;

    /// Gmail rejected `account`'s current token (401): drop any cached copy
    /// so the next call mints a fresh one.
    fn invalidate(&self, account: &AccountId) {
        let _ = account;
    }
}

#[derive(Debug)]
struct CachedEntry {
    generation: u64,
    token: Option<AccessToken>,
    flight: Arc<tokio::sync::Mutex<()>>,
}

impl Default for CachedEntry {
    fn default() -> Self {
        Self {
            generation: 0,
            token: None,
            flight: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

/// Reuse each account's token until shortly before it expires, so the host's
/// source is asked once per token, not once per request. Concurrent misses for
/// the same account coalesce behind one mint, and an invalidation racing an
/// in-flight mint prevents the stale token from populating the cache.
#[derive(Debug)]
pub struct CachedTokens<A> {
    source: A,
    margin: std::time::Duration,
    clock: crate::Clock,
    entries: std::sync::Mutex<BTreeMap<AccountId, CachedEntry>>,
}

impl<A> CachedTokens<A> {
    /// Cache `source`'s tokens until `margin` before they expire.
    pub fn new(source: A, margin: std::time::Duration) -> Self {
        Self {
            source,
            margin,
            clock: crate::Clock::system(),
            entries: std::sync::Mutex::new(BTreeMap::new()),
        }
    }

    /// Read expiry time from `clock` instead of the system clock.
    #[must_use]
    pub fn with_clock(mut self, clock: crate::Clock) -> Self {
        self.clock = clock;
        self
    }

    fn is_fresh(&self, token: &AccessToken, now: Timestamp) -> bool {
        token.expires_at > now.plus(self.margin)
    }

    fn lookup_or_flight(
        &self,
        account: &AccountId,
    ) -> Result<AccessToken, Arc<tokio::sync::Mutex<()>>> {
        let now = self.clock.now();
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = entries.entry(account.clone()).or_default();
        if let Some(token) = entry.token.as_ref().filter(|t| self.is_fresh(t, now)) {
            return Ok(token.clone());
        }
        Err(Arc::clone(&entry.flight))
    }

    fn lookup_or_generation(&self, account: &AccountId) -> Result<AccessToken, u64> {
        let now = self.clock.now();
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = entries.entry(account.clone()).or_default();
        if let Some(token) = entry.token.as_ref().filter(|t| self.is_fresh(t, now)) {
            return Ok(token.clone());
        }
        Err(entry.generation)
    }
}

impl<A: TokenSource> TokenSource for CachedTokens<A> {
    async fn token(&self, account: &AccountId) -> Result<AccessToken, TokenError> {
        let flight = match self.lookup_or_flight(account) {
            Ok(token) => return Ok(token),
            Err(flight) => flight,
        };
        let _guard = flight.lock().await;
        let generation = match self.lookup_or_generation(account) {
            Ok(token) => return Ok(token),
            Err(generation) => generation,
        };
        let token = self.source.token(account).await?;
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = entries.entry(account.clone()).or_default();
        if entry.generation == generation {
            entry.token = Some(token.clone());
        }
        Ok(token)
    }

    fn invalidate(&self, account: &AccountId) {
        {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = entries.entry(account.clone()).or_default();
            entry.generation = entry.generation.wrapping_add(1);
            entry.token = None;
        }
        self.source.invalidate(account);
    }
}

/// Fixed tokens per account (tests and development).
#[derive(Debug, Clone, Default)]
pub struct StaticTokens(pub BTreeMap<AccountId, AccessToken>);

impl TokenSource for StaticTokens {
    async fn token(&self, account: &AccountId) -> Result<AccessToken, TokenError> {
        self.0.get(account).cloned().ok_or_else(|| {
            TokenError::Account(
                AccountProblem::DelegationRevoked,
                "no token configured".into(),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
    use std::time::Duration;

    use tokio::sync::Notify;

    use super::*;

    struct GatedSource {
        mints: AtomicU32,
        started: Notify,
        release: Notify,
        gate_first: std::sync::atomic::AtomicBool,
        now: Arc<AtomicI64>,
    }

    impl TokenSource for GatedSource {
        async fn token(&self, _account: &AccountId) -> Result<AccessToken, TokenError> {
            let n = self.mints.fetch_add(1, Ordering::SeqCst) + 1;
            if self.gate_first.swap(false, Ordering::SeqCst) {
                self.started.notify_one();
                self.release.notified().await;
            }
            Ok(AccessToken {
                secret: format!("tok-{n}"),
                expires_at: Timestamp(self.now.load(Ordering::SeqCst))
                    .plus(Duration::from_secs(600)),
            })
        }
    }

    struct ArcSource(Arc<GatedSource>);

    impl TokenSource for ArcSource {
        async fn token(&self, account: &AccountId) -> Result<AccessToken, TokenError> {
            self.0.token(account).await
        }
    }

    fn account() -> AccountId {
        AccountId("alice@example.com".into())
    }

    #[tokio::test]
    async fn concurrent_misses_coalesce_into_one_mint() {
        let now = Arc::new(AtomicI64::new(1_000_000));
        let source = Arc::new(GatedSource {
            mints: AtomicU32::new(0),
            started: Notify::new(),
            release: Notify::new(),
            gate_first: std::sync::atomic::AtomicBool::new(true),
            now: Arc::clone(&now),
        });
        let clock_now = Arc::clone(&now);
        let cached = Arc::new(
            CachedTokens::new(ArcSource(Arc::clone(&source)), Duration::from_secs(60)).with_clock(
                crate::Clock::from_fn(move || Timestamp(clock_now.load(Ordering::SeqCst))),
            ),
        );

        let c1 = Arc::clone(&cached);
        let t1 = tokio::spawn(async move { c1.token(&account()).await });
        source.started.notified().await;

        let c2 = Arc::clone(&cached);
        let t2 = tokio::spawn(async move { c2.token(&account()).await });
        let c3 = Arc::clone(&cached);
        let t3 = tokio::spawn(async move { c3.token(&account()).await });
        tokio::task::yield_now().await;

        source.release.notify_one();
        let r1 = t1.await.expect("t1").expect("tok");
        let r2 = t2.await.expect("t2").expect("tok");
        let r3 = t3.await.expect("t3").expect("tok");
        assert_eq!(r1.secret, "tok-1");
        assert_eq!(r2.secret, "tok-1");
        assert_eq!(r3.secret, "tok-1");
        assert_eq!(source.mints.load(Ordering::SeqCst), 1);

        // Advancing the clock into the expiry margin triggers a fresh mint.
        now.fetch_add(550_000, Ordering::SeqCst);
        let r4 = cached.token(&account()).await.expect("refreshed");
        assert_eq!(r4.secret, "tok-2");
        assert_eq!(source.mints.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn invalidation_during_in_flight_mint_prevents_caching_stale_token() {
        let now = Arc::new(AtomicI64::new(1_000_000));
        let source = Arc::new(GatedSource {
            mints: AtomicU32::new(0),
            started: Notify::new(),
            release: Notify::new(),
            gate_first: std::sync::atomic::AtomicBool::new(true),
            now: Arc::clone(&now),
        });
        let clock_now = Arc::clone(&now);
        let cached = Arc::new(
            CachedTokens::new(ArcSource(Arc::clone(&source)), Duration::from_secs(60)).with_clock(
                crate::Clock::from_fn(move || Timestamp(clock_now.load(Ordering::SeqCst))),
            ),
        );

        let c1 = Arc::clone(&cached);
        let t1 = tokio::spawn(async move { c1.token(&account()).await });
        source.started.notified().await;

        // Invalidate while the first mint is still in flight.
        cached.invalidate(&account());
        source.release.notify_one();

        let first = t1.await.expect("t1").expect("first");
        assert_eq!(first.secret, "tok-1");

        // The next call must NOT see tok-1 cached; it must mint tok-2.
        let second = cached.token(&account()).await.expect("second");
        assert_eq!(second.secret, "tok-2");
        assert_eq!(source.mints.load(Ordering::SeqCst), 2);
    }
}
