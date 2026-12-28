//! mailtide's `tracing` events into the host's Python `logging`.
//!
//! Each runner gets its own dispatcher (never a process-global subscriber):
//! events are filtered by level in Rust, so disabled ones cost nothing; the
//! rest go into a bounded queue and a drain thread hands them to
//! `logging.getLogger(<logger>)` with their fields under
//! `extra={"mailtide": {...}}`, where the host's handlers and JSON
//! formatters pick them up. A full queue drops events (counted and reported)
//! rather than ever slowing a commit. Dependencies' events (sqlx, hyper) are
//! not forwarded.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::types::PyDict;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{FilterExt as _, LevelFilter, filter_fn};
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::registry::{LookupSpan, Registry};

/// Events waiting for the drain thread at most.
const QUEUE: usize = 4096;
/// Maximum events emitted per `Python::try_attach` batch so the GIL isn't held
/// indefinitely under heavy logging.
const BATCH_CAP: usize = 64;
/// Bounded wait in `atexit` for in-flight detached Python attaches to finish.
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

struct AttachGate {
    shutting_down: AtomicBool,
    state: Mutex<(bool, usize)>,
    cvar: Condvar,
}

struct AttachGuard<'a> {
    gate: &'a AttachGate,
}

impl Drop for AttachGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.1 = state.1.saturating_sub(1);
        if state.1 == 0 && state.0 {
            self.gate.cvar.notify_all();
        }
    }
}

impl AttachGate {
    const fn new() -> Self {
        Self {
            shutting_down: AtomicBool::new(false),
            state: Mutex::new((false, 0)),
            cvar: Condvar::new(),
        }
    }

    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    fn enter(&self) -> Option<AttachGuard<'_>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.0 {
            return None;
        }
        state.1 += 1;
        Some(AttachGuard { gate: self })
    }

    fn shutdown(&self, timeout: Duration) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.0 = true;
        self.shutting_down.store(true, Ordering::Release);
        let deadline = Instant::now() + timeout;
        while state.1 > 0 {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (guard, wait_result) = self
                .cvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state = guard;
            if wait_result.timed_out() {
                break;
            }
        }
    }
}

static ATTACH_GATE: AttachGate = AttachGate::new();

/// Whether interpreter shutdown has begun.
pub fn is_shutting_down() -> bool {
    ATTACH_GATE.is_shutting_down()
}

/// Attach to Python from a detached thread while coordinated with interpreter
/// shutdown. Returns `None` if shutdown has started or `PyO3` refuses to attach.
pub fn try_attach<F, R>(f: F) -> Option<R>
where
    F: for<'py> FnOnce(Python<'py>) -> R,
{
    let _guard = ATTACH_GATE.enter()?;
    Python::try_attach(f)
}

#[pyfunction]
fn shutdown_logbridge(py: Python<'_>) {
    py.detach(|| ATTACH_GATE.shutdown(SHUTDOWN_DRAIN_TIMEOUT));
}

/// Register an `atexit` hook so detached threads stop attaching before
/// `Py_FinalizeEx` (needed on `abi3-py312` builds where `Py_IsFinalizing` is
/// not available in the limited API).
pub fn register_atexit(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Import stdlib `logging` first so its `atexit.register(logging.shutdown)`
    // is registered before ours; LIFO atexit order guarantees
    // `shutdown_logbridge` runs before `logging.shutdown` even if the host
    // imports `mailtide` before `logging`.
    m.py().import("logging")?;
    let callback = wrap_pyfunction!(shutdown_logbridge, m)?;
    m.py()
        .import("atexit")?
        .getattr("register")?
        .call1((callback,))?;
    Ok(())
}

/// A field value, kept typed so JSON handlers emit numbers as numbers.
#[derive(Debug, Clone)]
enum Value {
    Str(String),
    I64(i64),
    U64(u64),
    F64(f64),
    Bool(bool),
}

#[derive(Default)]
struct Fields(BTreeMap<String, Value>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_owned(), Value::Str(format!("{value:?}")));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0
            .insert(field.name().to_owned(), Value::Str(value.to_owned()));
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_owned(), Value::I64(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_owned(), Value::U64(value));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().to_owned(), Value::F64(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_owned(), Value::Bool(value));
    }
}

/// One event on its way to Python.
struct Record {
    level: Level,
    message: String,
    fields: BTreeMap<String, Value>,
}

struct PyLogLayer {
    queue: SyncSender<Record>,
    dropped: Arc<AtomicU64>,
}

impl<S> Layer<S> for PyLogLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(fields);
        }
    }

    fn on_record(&self, id: &Id, values: &tracing::span::Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut extensions = span.extensions_mut();
            if let Some(fields) = extensions.get_mut::<Fields>() {
                values.record(fields);
            } else {
                let mut fields = Fields::default();
                values.record(&mut fields);
                extensions.insert(fields);
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        // Span fields first (outermost first), so the event's own win.
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope.from_root() {
                if let Some(span_fields) = span.extensions().get::<Fields>() {
                    for (k, v) in &span_fields.0 {
                        fields.0.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        event.record(&mut fields);
        let message = match fields.0.remove("message") {
            Some(Value::Str(message)) => message,
            Some(other) => format!("{other:?}"),
            None => String::new(),
        };
        let record = Record {
            level: *event.metadata().level(),
            message,
            fields: fields.0,
        };
        match self.queue.try_send(record) {
            Ok(()) => {}
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// How verbose the bridge is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verbosity {
    /// Nothing is logged.
    Off,
    /// Up to this level.
    Up(Level),
}

fn python_level(level: Level) -> i32 {
    match level {
        Level::ERROR => 40,
        Level::WARN => 30,
        Level::INFO => 20,
        Level::DEBUG => 10,
        Level::TRACE => 5,
    }
}

fn to_python<'py>(py: Python<'py>, value: &Value) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        Value::Str(s) => s.into_pyobject(py)?.into_any(),
        Value::I64(n) => n.into_pyobject(py)?.into_any(),
        Value::U64(n) => n.into_pyobject(py)?.into_any(),
        Value::F64(n) => n.into_pyobject(py)?.into_any(),
        Value::Bool(b) => pyo3::types::PyBool::new(py, *b).to_owned().into_any(),
    })
}

fn emit(py: Python<'_>, logger: &Bound<'_, PyAny>, record: &Record) -> PyResult<()> {
    let level = python_level(record.level);
    if !logger.call_method1("isEnabledFor", (level,))?.is_truthy()? {
        return Ok(());
    }
    let fields = PyDict::new(py);
    for (k, v) in &record.fields {
        fields.set_item(k, to_python(py, v)?)?;
    }
    let extra = PyDict::new(py);
    extra.set_item("mailtide", fields)?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("extra", extra)?;
    logger.call_method("log", (level, record.message.as_str()), Some(&kwargs))?;
    Ok(())
}

fn get_logger<'py>(
    py: Python<'py>,
    name: &str,
    cached: &mut Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    if let Some(logger) = cached.as_ref() {
        return Ok(logger.bind(py).clone());
    }
    let logger = py.import("logging")?.getattr("getLogger")?.call1((name,))?;
    *cached = Some(logger.clone().unbind());
    Ok(logger)
}

fn drain(records: &Receiver<Record>, logger_name: &str, dropped: &AtomicU64) {
    let mut cached_logger: Option<Py<PyAny>> = None;
    let mut batch = Vec::with_capacity(BATCH_CAP);
    while let Ok(first) = records.recv() {
        if is_shutting_down() {
            break;
        }
        batch.clear();
        batch.push(first);
        while batch.len() < BATCH_CAP {
            match records.try_recv() {
                Ok(record) => batch.push(record),
                Err(_) => break,
            }
        }
        if is_shutting_down() {
            break;
        }
        let attached = try_attach(|py| {
            if is_shutting_down() {
                cached_logger = None;
                return false;
            }
            let Ok(logger) = get_logger(py, logger_name, &mut cached_logger) else {
                cached_logger = None;
                return !is_shutting_down();
            };
            for record in batch.drain(..) {
                if is_shutting_down() {
                    cached_logger = None;
                    return false;
                }
                // A broken handler must not stop the bridge.
                let _ = emit(py, &logger, &record);
            }
            if is_shutting_down() {
                cached_logger = None;
                return false;
            }
            let lost = dropped.swap(0, Ordering::Relaxed);
            if lost > 0 {
                let note = Record {
                    level: Level::WARN,
                    message: format!("mailtide dropped {lost} log events (queue full)"),
                    fields: BTreeMap::new(),
                };
                let _ = emit(py, &logger, &note);
                if is_shutting_down() {
                    cached_logger = None;
                    return false;
                }
            }
            true
        });
        if !matches!(attached, Some(true)) {
            break;
        }
    }
}

/// A dispatcher sending this runner's events to Python `logger`.
pub fn dispatch(verbosity: Verbosity, logger: String) -> tracing::Dispatch {
    let filter = match verbosity {
        Verbosity::Off => LevelFilter::OFF,
        Verbosity::Up(level) => LevelFilter::from_level(level),
    };
    let (queue, records) = sync_channel(QUEUE);
    let dropped = Arc::new(AtomicU64::new(0));
    let layer = PyLogLayer {
        queue,
        dropped: dropped.clone(),
    };
    if verbosity != Verbosity::Off && !is_shutting_down() {
        // Ends when the runner (and with it the sender) is dropped, or when
        // the Python interpreter starts shutting down.
        let spawned = std::thread::Builder::new()
            .name("mailtide-log".into())
            .spawn(move || drain(&records, &logger, &dropped));
        drop(spawned);
    }
    // Only mailtide's own events: its dependencies (sqlx, hyper) log every
    // query and connection, which is noise for the host (and query text).
    let ours = filter_fn(|meta| meta.target().starts_with("mailtide"));
    tracing::Dispatch::new(Registry::default().with(layer.with_filter(filter.and(ours))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_record_captures_dynamic_span_fields() {
        let (queue, records) = sync_channel(16);
        let dropped = Arc::new(AtomicU64::new(0));
        let layer = PyLogLayer { queue, dropped };
        let dispatch = tracing::Dispatch::new(Registry::default().with(layer));

        tracing::dispatcher::with_default(&dispatch, || {
            let span = tracing::info_span!(
                target: "mailtide::test",
                "run",
                account = "acct1",
                stop = tracing::field::Empty,
                commits = 0u64,
            );
            let _guard = span.enter();
            span.record("stop", "idle");
            span.record("commits", 3u64);
            tracing::info!(target: "mailtide::test", commits = 4u64, "run finished");
        });

        let record = records.try_recv().expect("event recorded");
        assert_eq!(record.message, "run finished");
        assert!(matches!(
            record.fields.get("account"),
            Some(Value::Str(s)) if s == "acct1"
        ));
        assert!(matches!(
            record.fields.get("stop"),
            Some(Value::Str(s)) if s == "idle"
        ));
        // Event's own field overrides the span field.
        assert!(matches!(record.fields.get("commits"), Some(Value::U64(4))));
    }

    #[test]
    fn attach_gate_waits_for_active_scope_and_rejects_new_ones() {
        let gate = Arc::new(AttachGate::new());
        let guard = gate.enter().expect("active before shutdown");
        let gate_for_thread = Arc::clone(&gate);
        let (done_tx, done_rx) = sync_channel(1);
        let waiter = std::thread::spawn(move || {
            gate_for_thread.shutdown(Duration::from_secs(2));
            let _ = done_tx.send(());
        });

        // Wait until shutdown has flipped the flag while the guard is still held.
        let deadline = Instant::now() + Duration::from_secs(1);
        while !gate.is_shutting_down() && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(gate.is_shutting_down());
        assert!(
            gate.enter().is_none(),
            "new attaches refused once shutdown starts"
        );
        assert!(
            done_rx.try_recv().is_err(),
            "shutdown waits while an attach guard is held"
        );

        drop(guard);
        done_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("shutdown wakes once active guard drops");
        waiter.join().expect("shutdown thread joins");
    }

    #[test]
    fn attach_gate_shutdown_respects_timeout() {
        let gate = AttachGate::new();
        let _leaked_guard = gate.enter().expect("active before shutdown");
        let start = Instant::now();
        gate.shutdown(Duration::from_millis(30));
        assert!(start.elapsed() >= Duration::from_millis(20));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(gate.is_shutting_down());
        assert!(gate.enter().is_none());
    }
}
