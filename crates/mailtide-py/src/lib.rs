//! Python bindings for mailtide, exposed as `mailtide._core`.
//!
//! The Python surface is deliberately small and typed (review #17): a
//! `Runner` the host calls from its scheduler, the change feed, blob reads,
//! push verification and MIME parsing. Everything else stays in Rust. Calls
//! release the GIL while Rust works.

use pyo3::prelude::*;

mod errors;
mod fake;
mod logbridge;
mod mime;
mod runner;
mod settings;
mod types;

// Safe without the GIL: every class is frozen (immutable after creation, and
// Sync, which PyO3 checks), Rust state shared across threads is behind
// Mutexes or a connection pool, and calls release the GIL/attachment while
// Rust works. On free-threaded CPython the module keeps the GIL disabled.
#[pymodule(gil_used = false)]
mod _core {
    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;

    use mailtide::ids::Timestamp;
    use mailtide_gmail::push::{self, Jwks, PushExpectations};

    use crate::errors::{self, InvalidPush};
    use crate::types::{Migration, Notification};

    #[pymodule_init]
    fn init(m: &Bound<'_, PyModule>) -> PyResult<()> {
        errors::register_exceptions(m)?;
        crate::types::register(m)?;
        crate::mime::register(m)?;
        crate::runner::register(m)?;
        crate::fake::register(m)?;
        m.add("SCHEMA_VERSION", mailtide_store::sql::SCHEMA_VERSION)?;
        crate::logbridge::register_atexit(m)?;
        Ok(())
    }

    /// The version of the compiled engine.
    #[pyfunction]
    fn version() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    /// `text` as one Gmail search value that matches it literally and cannot
    /// add operators or groups (for `from:`, `subject:` or a bare term).
    /// `ValueError` when no word is left.
    #[pyfunction]
    fn search_literal(text: &str) -> PyResult<String> {
        mailtide_gmail::search::literal(text)
            .ok_or_else(|| PyValueError::new_err("the text holds no word Gmail could match"))
    }

    /// The search term finding a message by the `Message-ID` Gmail stored
    /// (`rfc822msgid:`). Gmail replaces the one a client writes on an API
    /// send or draft save, so it cannot find a message mailtide just sent.
    /// `ValueError` for an id Gmail's syntax cannot carry.
    #[pyfunction]
    fn search_by_message_id(message_id: &str) -> PyResult<String> {
        mailtide_gmail::search::by_message_id(message_id).ok_or_else(|| {
            PyValueError::new_err(format!(
                "Gmail's search cannot carry the Message-ID {message_id:?}"
            ))
        })
    }

    /// mailtide's schema migrations as SQL, in order, for hosts that run
    /// migrations with their own tool (e.g. Alembic): execute each
    /// migration's statements in order, skipping versions already in
    /// `mailtide_schema`. Each records itself there. Pass `dialect="postgres"`
    /// to include Postgres-only storage parameters and `COLLATE "C"` indexes;
    /// omitting `dialect` (or `"sqlite"`) returns portable SQLite-compatible
    /// statements. `Runner.migrate()` does the same natively.
    #[pyfunction]
    #[pyo3(signature = (dialect=None))]
    fn migrations(dialect: Option<&str>) -> PyResult<Vec<Migration>> {
        let dialect = match dialect {
            None | Some("sqlite") => mailtide_store::sql::Dialect::Sqlite,
            Some("postgres") => mailtide_store::sql::Dialect::Postgres,
            Some(other) => {
                return Err(PyValueError::new_err(format!(
                    "unknown migration dialect {other:?} (expected 'sqlite' or 'postgres')"
                )));
            }
        };
        Ok(mailtide_store::sql::migrations_for(dialect)
            .into_iter()
            .map(|m| Migration {
                version: m.version,
                statements: m.statements,
            })
            .collect())
    }

    /// Verify a Gmail push request (Pub/Sub OIDC token) and parse it.
    /// `jwks` is Google's certificate document (JSON bytes).
    #[pyfunction]
    #[pyo3(signature = (authorization, body, jwks, audience, service_account, now_ms=None))]
    fn verify_push(
        py: Python<'_>,
        authorization: &str,
        body: &[u8],
        jwks: &[u8],
        audience: &str,
        service_account: &str,
        now_ms: Option<i64>,
    ) -> PyResult<Notification> {
        let expect = PushExpectations {
            audience: audience.to_owned(),
            service_account: service_account.to_owned(),
        };
        let now = now_ms.map_or_else(mailtide_io::now, Timestamp);
        let notification = py
            .detach(|| {
                let jwks = Jwks::parse(jwks)?;
                push::verify(authorization, body, &jwks, &expect, now)
            })
            .map_err(|e| InvalidPush::new_err(format!("{e:?}")))?;
        Ok(Notification {
            account: notification.account.as_str().to_owned(),
            history_id: notification.history_id.0,
        })
    }
}
