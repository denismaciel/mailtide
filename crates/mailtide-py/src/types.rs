//! Frozen Python value, view, feed, result, and stream classes.

use std::collections::BTreeMap;
use std::sync::Arc;

use pyo3::exceptions::{PyStopAsyncIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};

use mailtide::ids::{LabelId, MessageId};
use mailtide::revision::{FeedCursor, FeedPosition, StateSeq, StateString};
use mailtide::search::HitState;
use mailtide::state::SyncPhase;
use mailtide_io::runner::{self, StopReason};
use mailtide_io::search as runner_search;

use crate::errors::{MailtideError, describe, part_error};
use crate::runner::{Shared, block, future};

/// An account's sync status.
#[pyclass(frozen, get_all, module = "mailtide._core")]
#[derive(Clone)]
pub(crate) struct Status {
    pub(crate) account: String,
    /// `bootstrapping`, `live`, `reconciling` or `blocked`.
    pub(crate) phase: &'static str,
    pub(crate) blocked: Option<String>,
    pub(crate) cursor: Option<u64>,
    pub(crate) cursor_advanced_at_ms: Option<i64>,
    pub(crate) cooldown_until_ms: Option<i64>,
    pub(crate) label_listing_failures: u32,
    pub(crate) audit_found_missing: u32,
    pub(crate) audit_found_unlisted: u32,
    pub(crate) audit_abandoned: Option<&'static str>,
    pub(crate) discovered: Option<u64>,
    pub(crate) imported: Option<u64>,
    pub(crate) discovery_complete: Option<bool>,
}

impl From<mailtide::status::Status> for Status {
    fn from(status: mailtide::status::Status) -> Self {
        Self {
            account: status.account.as_str().to_owned(),
            phase: phase_name(status.phase),
            blocked: status.blocked.as_ref().map(describe),
            cursor: status.cursor.map(|c| c.0),
            cursor_advanced_at_ms: status.cursor_advanced_at.map(|t| t.0),
            cooldown_until_ms: status.cooldown.map(|c| c.until.0),
            label_listing_failures: status.label_listing_failures,
            audit_found_missing: status.audit.found_missing,
            audit_found_unlisted: status.audit.found_unlisted,
            audit_abandoned: status
                .audit
                .abandoned
                .map(mailtide::audit::AuditAbandonment::as_str),
            discovered: status.import.map(|i| i.discovered),
            imported: status.import.map(|i| i.imported),
            discovery_complete: status.import.map(|i| i.discovery_complete),
        }
    }
}

/// What a `Runner.run` call did and why it stopped.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct RunOutcome {
    /// `idle`, `budget_exhausted`, `cooling_down`, `blocked` or `superseded`.
    pub(crate) stop: &'static str,
    /// When to run next: scheduled work (idle) or the end of a cooldown.
    pub(crate) next_run_at_ms: Option<i64>,
    /// Why the account is blocked, when `stop == "blocked"`.
    pub(crate) blocked: Option<String>,
    pub(crate) cursor_before: Option<u64>,
    pub(crate) cursor_after: Option<u64>,
    pub(crate) commits: u32,
    pub(crate) imported: u32,
    pub(crate) gmail_requests: u32,
    /// For `act`: how many messages the action admitted changes for.
    pub(crate) admitted: u32,
    /// Requests that failed and will be retried after backoff (token
    /// source, Gmail or blob store). Nonzero with `stop == "idle"` means
    /// the run isn't caught up: it is waiting to retry.
    pub(crate) failed_requests: u32,
    /// The last failure's class, e.g. `transient` or `blob_store`.
    pub(crate) last_failure: Option<&'static str>,
    pub(crate) status: Option<Status>,
}

impl From<runner::RunOutcome> for RunOutcome {
    fn from(outcome: runner::RunOutcome) -> Self {
        let (stop, next_run_at_ms, blocked) = match &outcome.stop {
            StopReason::Idle { next } => ("idle", next.map(|t| t.0), None),
            StopReason::BudgetExhausted => ("budget_exhausted", None, None),
            StopReason::CoolingDown { until } => ("cooling_down", Some(until.0), None),
            StopReason::Blocked(failure) => ("blocked", None, Some(describe(failure))),
            StopReason::Superseded => ("superseded", None, None),
        };
        let report = outcome.report;
        Self {
            stop,
            next_run_at_ms,
            blocked,
            cursor_before: report.cursor_before.map(|c| c.0),
            cursor_after: report.cursor_after.map(|c| c.0),
            commits: report.commits,
            imported: report.imported,
            gmail_requests: report.gmail_requests,
            admitted: report.admitted,
            failed_requests: report.failed_requests,
            last_failure: report.last_failure,
            status: report.status.map(Status::from),
        }
    }
}

/// Changes to the mirror after a state string: at most the call's
/// `limit`, whole commits unless one commit alone is larger.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ChangePage {
    /// The changes, oldest first: `MessageDiscovered`, `MessageImported`,
    /// `LabelsChanged`, `OverlayChanged`, `MessageDeleted`,
    /// `LabelDefinitionsChanged`, `FactsRefreshed`, `DraftSaved`,
    /// `DraftRemoved` or `DraftSent` (match on the class or on `kind`).
    pub(crate) changes: Vec<Py<PyAny>>,
    /// The state string to ask from next (opaque; it may point inside a
    /// commit).
    pub(crate) next: String,
    pub(crate) has_more: bool,
}

/// The requested state was compacted away; rebuild from `message_ids` +
/// `messages`, then follow the feed from `status().state`.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct StateTooOld {
    pub(crate) kind: &'static str,
    /// The oldest state the feed can still continue from.
    pub(crate) oldest: String,
}

/// A named consumer's acknowledged position in an account's feed.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ConsumerCursor {
    pub(crate) name: String,
    /// The position, as `changes()` takes it.
    pub(crate) state: String,
    /// When it last acknowledged, or a compaction last found it caught
    /// up.
    pub(crate) seen_at_ms: i64,
    /// Behind the feed's floor: its next read is `StateTooOld`; rebuild,
    /// then `ack` the position the rebuild started from.
    pub(crate) lost: bool,
}

pub(crate) fn consumer_cursor(
    generation: u64,
    floor: StateSeq,
    cursor: &mailtide::revision::ConsumerCursor,
) -> ConsumerCursor {
    ConsumerCursor {
        name: cursor.name.as_str().to_owned(),
        state: position(generation, cursor.at),
        seen_at_ms: cursor.seen_at.0,
        lost: cursor.is_lost(floor),
    }
}

pub(crate) fn names(labels: &mailtide::labels::LabelSet) -> Vec<String> {
    labels.iter().map(|l| l.0.clone()).collect()
}

/// A message row appeared, with the labels Gmail showed then.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct MessageDiscovered {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) id: String,
    pub(crate) thread_id: String,
    pub(crate) labels: Vec<String>,
}

/// The message's raw content was stored for the first time (once per
/// message): drive new-mail processing from this.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct MessageImported {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) id: String,
    pub(crate) thread_id: String,
    /// Labels as of the import (`SENT` marks outgoing mail).
    pub(crate) labels: Vec<String>,
    pub(crate) internal_date_ms: i64,
    pub(crate) blob: String,
    pub(crate) size: u64,
    /// What the mirror stores for the message (its envelope), read with
    /// the feed; `None` once the message is deleted.
    pub(crate) content: Option<Py<MessageContent>>,
}

/// Gmail's labels for the message changed.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct LabelsChanged {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) id: String,
    pub(crate) thread_id: String,
    pub(crate) added: Vec<String>,
    pub(crate) removed: Vec<String>,
}

/// Pending user actions changed how the message should look.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct OverlayChanged {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) id: String,
    pub(crate) thread_id: String,
    /// The labels users should see now.
    pub(crate) labels: Vec<String>,
}

/// The message was deleted in Gmail.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct MessageDeleted {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) id: String,
    /// Its thread and last labels, if the mirror held the message.
    pub(crate) thread_id: Option<String>,
    pub(crate) labels: Option<Vec<String>>,
}

/// The account's label definitions were replaced.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct LabelDefinitionsChanged {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
}

/// The message's facts were brought up to date by `refresh_facts`.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct FactsRefreshed {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) id: String,
    pub(crate) thread_id: String,
    /// What the mirror stores for the message now, facts included;
    /// `None` once the message is deleted.
    pub(crate) content: Option<Py<MessageContent>>,
}

/// A draft was created or now holds another message.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DraftSaved {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) draft_id: String,
    pub(crate) message_id: String,
    pub(crate) thread_id: String,
    /// `local` (saved through mailtide) or `remote` (another client).
    pub(crate) origin: &'static str,
}

/// A draft left the index.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DraftRemoved {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) draft_id: String,
    pub(crate) last_message_id: String,
    /// `deleted` (through mailtide), `gone` (deleted or sent elsewhere)
    /// or `send_unconfirmed` (a lost send no sent message confirmed).
    pub(crate) reason: &'static str,
}

/// A draft was sent: the message that left (a new id).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DraftSent {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) draft_id: String,
    pub(crate) message_id: String,
    pub(crate) thread_id: String,
}

/// A raw submission changed state in the same commit as its feed entry.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct SubmissionChanged {
    pub(crate) kind: &'static str,
    pub(crate) state: String,
    pub(crate) index: u32,
    pub(crate) submission: Py<Submission>,
}

/// One feed entry as its Python class (exhaustive: a new change kind is a
/// compile error here).
#[allow(clippy::too_many_lines)] // one flat arm per change kind
pub(crate) fn change_object(
    py: Python<'_>,
    generation: u64,
    entry: &mailtide::revision::ChangeEntry,
) -> PyResult<Py<PyAny>> {
    use mailtide::revision::Change;
    let state = position(generation, entry.state);
    let index = entry.index;
    Ok(match &entry.change {
        Change::MessageDiscovered {
            id,
            thread_id,
            labels,
        } => Py::new(
            py,
            MessageDiscovered {
                kind: "message_discovered",
                state,
                index,
                id: id.0.clone(),
                thread_id: thread_id.0.clone(),
                labels: names(labels),
            },
        )?
        .into_any(),
        Change::MessageImported {
            id,
            thread_id,
            labels,
            internal_date,
            blob,
            size,
        } => Py::new(
            py,
            MessageImported {
                kind: "message_imported",
                state,
                index,
                id: id.0.clone(),
                thread_id: thread_id.0.clone(),
                labels: names(labels),
                internal_date_ms: internal_date.0,
                blob: blob.0.clone(),
                size: *size,
                content: entry
                    .content
                    .clone()
                    .map(|stored| message_content(py, stored))
                    .transpose()?,
            },
        )?
        .into_any(),
        Change::LabelsChanged {
            id,
            thread_id,
            added,
            removed,
        } => Py::new(
            py,
            LabelsChanged {
                kind: "labels_changed",
                state,
                index,
                id: id.0.clone(),
                thread_id: thread_id.0.clone(),
                added: names(added),
                removed: names(removed),
            },
        )?
        .into_any(),
        Change::OverlayChanged {
            id,
            thread_id,
            labels,
        } => Py::new(
            py,
            OverlayChanged {
                kind: "overlay_changed",
                state,
                index,
                id: id.0.clone(),
                thread_id: thread_id.0.clone(),
                labels: names(labels),
            },
        )?
        .into_any(),
        Change::MessageDeleted {
            id,
            thread_id,
            labels,
        } => Py::new(
            py,
            MessageDeleted {
                kind: "message_deleted",
                state,
                index,
                id: id.0.clone(),
                thread_id: thread_id.as_ref().map(|t| t.0.clone()),
                labels: labels.as_ref().map(names),
            },
        )?
        .into_any(),
        Change::LabelDefinitionsChanged => Py::new(
            py,
            LabelDefinitionsChanged {
                kind: "label_definitions_changed",
                state,
                index,
            },
        )?
        .into_any(),
        Change::FactsRefreshed { id, thread_id } => Py::new(
            py,
            FactsRefreshed {
                kind: "facts_refreshed",
                state,
                index,
                id: id.0.clone(),
                thread_id: thread_id.0.clone(),
                content: entry
                    .content
                    .clone()
                    .map(|stored| message_content(py, stored))
                    .transpose()?,
            },
        )?
        .into_any(),
        Change::DraftSaved {
            draft_id,
            message_id,
            thread_id,
            origin,
        } => Py::new(
            py,
            DraftSaved {
                kind: "draft_saved",
                state,
                index,
                draft_id: draft_id.0.clone(),
                message_id: message_id.0.clone(),
                thread_id: thread_id.0.clone(),
                origin: match origin {
                    mailtide::drafts::DraftOrigin::Local => "local",
                    mailtide::drafts::DraftOrigin::Remote => "remote",
                },
            },
        )?
        .into_any(),
        Change::DraftRemoved {
            draft_id,
            last_message_id,
            reason,
        } => Py::new(
            py,
            DraftRemoved {
                kind: "draft_removed",
                state,
                index,
                draft_id: draft_id.0.clone(),
                last_message_id: last_message_id.0.clone(),
                reason: match reason {
                    mailtide::drafts::RemovedReason::Deleted => "deleted",
                    mailtide::drafts::RemovedReason::Gone => "gone",
                    mailtide::drafts::RemovedReason::SendUnconfirmed => "send_unconfirmed",
                },
            },
        )?
        .into_any(),
        Change::SubmissionChanged { submission } => Py::new(
            py,
            SubmissionChanged {
                kind: "submission_changed",
                state,
                index,
                submission: Py::new(py, Submission::from(submission.clone()))?,
            },
        )?
        .into_any(),
        Change::DraftSent {
            draft_id,
            message_id,
            thread_id,
        } => Py::new(
            py,
            DraftSent {
                kind: "draft_sent",
                state,
                index,
                draft_id: draft_id.0.clone(),
                message_id: message_id.0.clone(),
                thread_id: thread_id.0.clone(),
            },
        )?
        .into_any(),
    })
}

/// Raw content of an imported message: where it is, its header facts,
/// and the facts extracted from it (envelope and attachment summary).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct MessageContent {
    /// The blob key (`{account}/{id}.eml` under the blob URL's prefix).
    pub(crate) blob: String,
    pub(crate) size: u64,
    pub(crate) internal_date_ms: i64,
    pub(crate) rfc822_message_id: Option<String>,
    pub(crate) in_reply_to: Option<String>,
    pub(crate) references: Vec<String>,
    pub(crate) sender: Option<String>,
    pub(crate) to: Vec<String>,
    pub(crate) cc: Vec<String>,
    pub(crate) subject: Option<String>,
    pub(crate) snippet: Option<String>,
    /// The extractor version that wrote the facts below; 0 when they
    /// were not extracted (imported before they existed): then the
    /// attachment fields are `None`, never "no attachments".
    pub(crate) facts_version: u32,
    pub(crate) bcc: Vec<String>,
    pub(crate) reply_to: Vec<String>,
    /// The `Date` header as an instant, and the sender's UTC offset.
    pub(crate) sent_at_ms: Option<i64>,
    pub(crate) sent_at_offset_min: Option<i32>,
    /// The first `From` mailbox: decoded display name and address.
    pub(crate) sender_name: Option<String>,
    pub(crate) sender_email: Option<String>,
    pub(crate) list_id: Option<String>,
    pub(crate) list_unsubscribe: Vec<String>,
    pub(crate) one_click_unsubscribe: bool,
    pub(crate) auto_submitted: Option<String>,
    pub(crate) precedence: Option<String>,
    /// The `X-Mailtide-Id` token of a message mailtide wrote.
    pub(crate) tracking_id: Option<String>,
    /// Unfolded `X-Mailer` value, bounded to 256 bytes.
    pub(crate) mailer: Option<String>,
    /// Unfolded `User-Agent` value, bounded to 256 bytes.
    pub(crate) user_agent: Option<String>,
    /// Sorted, deduplicated lowercase `x-*` header names on the root message.
    pub(crate) custom_header_names: Vec<String>,
    /// The first 32 listed parts, in document order.
    pub(crate) attachments: Option<Vec<Py<AttachmentInfo>>>,
    /// Attached parts, counted beyond the list.
    pub(crate) attachment_count: Option<u32>,
    /// Inline parts, counted beyond the list.
    pub(crate) inline_count: Option<u32>,
    /// Signature and encryption parts, counted, never listed. Gmail's
    /// `has:attachment` matches when `attachment_count + inline_count +
    /// protocol_count > 0`; `has_attachment` is the narrower paperclip.
    pub(crate) protocol_count: Option<u32>,
    /// Whether to show a paperclip.
    pub(crate) has_attachment: Option<bool>,
}

/// One part of a message's attachment summary.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct AttachmentInfo {
    /// The part reference: read it with `read_part` or `open_part`.
    pub(crate) part: String,
    /// The decoded filename, as the sender wrote it: untrusted.
    pub(crate) filename: Option<String>,
    pub(crate) content_type: String,
    /// Bytes after transfer decoding: exactly what a read returns.
    pub(crate) size: u64,
    /// Shown inside the message rather than attached.
    pub(crate) inline: bool,
    /// The declared `Content-Disposition`, lowercased.
    pub(crate) disposition: Option<String>,
    pub(crate) content_id: Option<String>,
}

/// One leaf part of a stored message (`Runner.parts`).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct PartInfo {
    /// Its reference; `None` inside a transfer-encoded attached message.
    pub(crate) part: Option<String>,
    /// `text`, `html`, `attached`, `inline` or `protocol` (a signature
    /// or encryption part).
    pub(crate) role: &'static str,
    pub(crate) content_type: String,
    pub(crate) filename: Option<String>,
    pub(crate) size: u64,
    pub(crate) content_id: Option<String>,
    pub(crate) charset: Option<String>,
    /// The reference of the attached message it is in, if any.
    pub(crate) container: Option<String>,
    /// How many attached messages deep it is (0: the message itself).
    pub(crate) depth: u32,
}

impl From<mailtide_mime::PartInfo> for PartInfo {
    fn from(info: mailtide_mime::PartInfo) -> Self {
        use mailtide_mime::PartRole;
        Self {
            part: info.part.map(|part| part.to_string()),
            role: match info.role {
                PartRole::Text => "text",
                PartRole::Html => "html",
                PartRole::Attached => "attached",
                PartRole::Inline => "inline",
                PartRole::Protocol => "protocol",
            },
            content_type: info.content_type,
            filename: info.filename,
            size: info.size,
            content_id: info.content_id,
            charset: info.charset,
            container: info.container.map(|part| part.to_string()),
            depth: info.depth,
        }
    }
}

/// What one `refresh_facts` call did.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct FactsRefresh {
    /// Messages looked at.
    pub(crate) examined: u32,
    /// Messages whose facts were brought up to date.
    pub(crate) refreshed: u32,
    /// Imported messages whose stored content is gone (left as they are).
    pub(crate) unreadable: Vec<String>,
    /// The message id to continue from; `None` when the pass is complete.
    pub(crate) next: Option<String>,
}

/// One part's decoded bytes, pulled one chunk at a time from a streamed
/// ranged read (`Runner.open_part`). An async iterator (`async for`) and a
/// plain iterator (`for`, blocking), and a context manager of both kinds
/// that closes it. Closing it, an error, or cancelling a read in flight
/// drops the read.
#[pyclass(frozen, module = "mailtide._core")]
pub(crate) struct PartStream {
    pub(crate) shared: Arc<Shared>,
    pub(crate) slot: Arc<StreamSlot>,
    /// The part's decoded size: what the chunks add up to.
    #[pyo3(get)]
    pub(crate) size: u64,
    /// Its reference.
    #[pyo3(get)]
    pub(crate) part: String,
}

struct StreamState {
    stream: Option<mailtide_io::parts::PartStream>,
    closed: bool,
}

enum TakeResult {
    Stream(mailtide_io::parts::PartStream),
    Closed,
    InProgress,
}

/// Where a Python `PartStream` keeps its Rust stream. The stream is
/// taken out for each read, so no lock is held across an await, and
/// `close` never waits: it marks the slot closed and drops the stream if
/// it is there; a read in flight drops it when it returns.
pub(crate) struct StreamSlot {
    state: std::sync::Mutex<StreamState>,
}

impl StreamSlot {
    pub(crate) fn new(stream: mailtide_io::parts::PartStream) -> Self {
        Self {
            state: std::sync::Mutex::new(StreamState {
                stream: Some(stream),
                closed: false,
            }),
        }
    }

    fn is_closed(&self) -> bool {
        match self.state.lock() {
            Ok(state) => state.closed,
            Err(_) => true,
        }
    }

    /// Mark it closed and drop the stream, if no read holds it.
    fn close(&self) {
        let taken = self.state.lock().ok().and_then(|mut state| {
            state.closed = true;
            state.stream.take()
        });
        drop(taken);
    }

    fn take(&self) -> TakeResult {
        let Ok(mut state) = self.state.lock() else {
            return TakeResult::Closed;
        };
        if state.closed {
            return TakeResult::Closed;
        }
        match state.stream.take() {
            Some(stream) => TakeResult::Stream(stream),
            None => TakeResult::InProgress,
        }
    }

    /// Give the stream back after a read, unless it was closed meanwhile.
    fn give_back(&self, stream: mailtide_io::parts::PartStream) {
        let discarded = match self.state.lock() {
            Ok(mut state) if !state.closed => {
                state.stream = Some(stream);
                None
            }
            _ => Some(stream),
        };
        drop(discarded);
    }
}

/// A read holding the stream: dropped before it gives the stream back
/// (its task was cancelled), it closes the slot, so the read is dropped.
struct Reading {
    slot: Arc<StreamSlot>,
    stream: Option<mailtide_io::parts::PartStream>,
}

impl Drop for Reading {
    fn drop(&mut self) {
        if self.stream.take().is_some() {
            self.slot.close();
        }
    }
}

/// The next chunk of the stream in `slot`; `None` at its end or once it
/// is closed. The read is dropped at the end and on an error.
async fn next_chunk(slot: Arc<StreamSlot>) -> PyResult<Option<Py<PyBytes>>> {
    let stream = match slot.take() {
        TakeResult::Stream(stream) => stream,
        TakeResult::Closed => return Ok(None),
        TakeResult::InProgress => {
            return Err(MailtideError::new_err(
                "another read of this part stream is in progress",
            ));
        }
    };
    let mut reading = Reading {
        slot,
        stream: Some(stream),
    };
    let item = match reading.stream.as_mut() {
        Some(stream) => stream.next_chunk().await,
        None => None,
    };
    match item {
        Some(Ok(chunk)) => {
            if let Some(stream) = reading.stream.take() {
                reading.slot.give_back(stream);
            }
            Ok(Some(Python::attach(|py| PyBytes::new(py, &chunk).unbind())))
        }
        // Dropping `reading` with its stream closes the slot.
        Some(Err(error)) => Err(part_error(error)),
        None => Ok(None),
    }
}

#[pymethods]
impl PartStream {
    /// Whether the read is over: ended, failed or closed.
    #[getter]
    fn closed(&self) -> bool {
        self.slot.is_closed()
    }

    /// Stop the read and drop it. Never waits, from any thread or event
    /// loop; a read in flight drops it when it returns.
    fn close(&self) {
        self.slot.close();
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let slot = Arc::clone(&self.slot);
        future(py, &self.shared, async move {
            next_chunk(slot)
                .await?
                .ok_or_else(|| PyStopAsyncIteration::new_err(()))
        })
    }

    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyBytes>>> {
        let slot = Arc::clone(&self.slot);
        block(py, &self.shared, next_chunk(slot))
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (*_exc))]
    fn __exit__(&self, _exc: &Bound<'_, PyTuple>) -> bool {
        self.close();
        false
    }

    fn __aenter__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let this = slf.clone().unbind();
        future(slf.py(), &slf.get().shared, async move { Ok(this) })
    }

    #[pyo3(signature = (*_exc))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc: &Bound<'_, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.close();
        future(py, &self.shared, async move { Ok(false) })
    }
}

/// A message as the host should show it.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct MessageView {
    pub(crate) id: String,
    pub(crate) thread_id: String,
    /// Labels with pending actions applied: show these.
    pub(crate) labels: Vec<String>,
    /// What Gmail last showed.
    pub(crate) observed_labels: Vec<String>,
    pub(crate) checkpoint: Option<u64>,
    /// The labels await verification after history was lost.
    pub(crate) unverified: bool,
    pub(crate) pending_actions: u32,
    pub(crate) blocked_actions: u32,
    /// `None` until the raw content is imported.
    pub(crate) content: Option<Py<MessageContent>>,
}

pub(crate) fn message_content(
    py: Python<'_>,
    stored: mailtide::mirror::StoredContent,
) -> PyResult<Py<MessageContent>> {
    let extracted = stored.facts.is_some();
    let facts = stored.facts.unwrap_or_default();
    let attachments = if extracted {
        Some(
            facts
                .parts
                .iter()
                .map(|part| {
                    Py::new(
                        py,
                        AttachmentInfo {
                            part: part.part.to_string(),
                            filename: part.filename.clone(),
                            content_type: part.content_type.clone(),
                            size: part.part.size,
                            inline: part.is_inline(),
                            disposition: part.disposition.clone(),
                            content_id: part.content_id.clone(),
                        },
                    )
                })
                .collect::<PyResult<Vec<_>>>()?,
        )
    } else {
        None
    };
    Py::new(
        py,
        MessageContent {
            blob: stored.blob.0,
            size: stored.size,
            internal_date_ms: stored.internal_date.0,
            rfc822_message_id: stored.headers.rfc822_message_id,
            in_reply_to: stored.headers.in_reply_to,
            references: stored.headers.references,
            sender: stored.headers.from,
            to: stored.headers.to,
            cc: stored.headers.cc,
            subject: stored.headers.subject,
            snippet: stored.headers.snippet,
            facts_version: facts.version,
            attachments,
            attachment_count: extracted.then_some(facts.attached),
            inline_count: extracted.then_some(facts.inline),
            protocol_count: extracted.then_some(facts.protocol),
            has_attachment: extracted.then(|| facts.has_attachment()),
            bcc: facts.bcc,
            reply_to: facts.reply_to,
            sent_at_ms: facts.sent_at.map(|sent| sent.at.0),
            sent_at_offset_min: facts.sent_at.map(|sent| sent.offset_minutes),
            sender_name: facts.sender_name,
            sender_email: facts.sender_email,
            list_id: facts.list_id,
            list_unsubscribe: facts.list_unsubscribe,
            one_click_unsubscribe: facts.one_click_unsubscribe,
            auto_submitted: facts.auto_submitted,
            precedence: facts.precedence,
            tracking_id: facts.tracking_id,
            mailer: facts.mailer,
            user_agent: facts.user_agent,
            custom_header_names: facts.custom_header_names,
        },
    )
}

pub(crate) fn message_view(
    py: Python<'_>,
    view: mailtide::mirror::MessageView,
) -> PyResult<MessageView> {
    let content = view
        .content
        .map(|stored| message_content(py, stored))
        .transpose()?;
    Ok(MessageView {
        labels: names(&view.labels),
        observed_labels: names(&view.observed_labels),
        id: view.id.0,
        thread_id: view.thread_id.0,
        checkpoint: view.checkpoint.map(|c| c.0),
        unverified: view.unverified,
        pending_actions: view.pending_actions,
        blocked_actions: view.blocked_actions,
        content,
    })
}

/// A thread as the host should show it, folded from its messages.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ThreadView {
    pub(crate) id: String,
    /// Every member, drafts included: imported ones oldest first by
    /// `internal_date_ms` then id, then those awaiting import, by id.
    pub(crate) messages: Vec<Py<MessageView>>,
    /// The union of the non-draft members' labels, pending actions applied
    /// (Gmail's `threads.list` also counts a draft's labels; those are in
    /// `messages`).
    pub(crate) labels: Vec<String>,
    /// Some non-draft member is unread.
    pub(crate) unread: bool,
    /// The newest imported non-draft member: the same object as in
    /// `messages`. `None` until one is imported.
    pub(crate) latest: Option<Py<MessageView>>,
    pub(crate) message_count: u32,
    pub(crate) draft_count: u32,
    /// Non-draft members not imported yet: their place is provisional.
    pub(crate) awaiting_import: u32,
    /// `From`, `To` and `Cc` of the imported non-draft members, as
    /// written, one per address, in order of first appearance.
    pub(crate) participants: Vec<String>,
}

pub(crate) fn thread_view(
    py: Python<'_>,
    view: mailtide::thread::ThreadView,
) -> PyResult<ThreadView> {
    let mut latest = None;
    let mut messages = Vec::with_capacity(view.messages.len());
    for member in view.messages {
        let is_latest = view.latest.as_ref() == Some(&member.id);
        let member = Py::new(py, message_view(py, member)?)?;
        if is_latest {
            latest = Some(member.clone_ref(py));
        }
        messages.push(member);
    }
    Ok(ThreadView {
        id: view.id.0,
        messages,
        labels: names(&view.labels),
        unread: view.unread,
        latest,
        message_count: view.message_count,
        draft_count: view.draft_count,
        awaiting_import: view.awaiting_import,
        participants: view.participants,
    })
}

/// A label definition: what a label id on a message is called, and how
/// Gmail shows it.
#[pyclass(frozen, get_all, module = "mailtide._core")]
#[derive(Clone)]
pub(crate) struct Label {
    pub(crate) id: String,
    pub(crate) name: String,
    /// `system` (`INBOX`, `UNREAD`, …) or `user`.
    pub(crate) kind: &'static str,
    /// `show`, `show_if_unread`, `hide`, or `None` when Gmail gave none.
    pub(crate) list_visibility: Option<&'static str>,
    /// `show`, `hide`, or `None` when Gmail gave none.
    pub(crate) message_visibility: Option<&'static str>,
    pub(crate) color: Option<LabelColor>,
    /// The nearest label above it by name (`Work` for `Work/2026`).
    pub(crate) parent_id: Option<String>,
}

impl Label {
    /// `label`, its parent taken from `parents`.
    pub(crate) fn new(label: mailtide::gmail::Label, parents: &BTreeMap<LabelId, LabelId>) -> Self {
        use mailtide::gmail::{LabelListVisibility, MessageListVisibility};
        Self {
            parent_id: parents.get(&label.id).map(|parent| parent.0.clone()),
            id: label.id.0,
            name: label.name,
            kind: match label.kind {
                mailtide::gmail::LabelKind::System => "system",
                mailtide::gmail::LabelKind::User => "user",
            },
            list_visibility: label.list_visibility.map(|v| match v {
                LabelListVisibility::Show => "show",
                LabelListVisibility::ShowIfUnread => "show_if_unread",
                LabelListVisibility::Hide => "hide",
            }),
            message_visibility: label.message_visibility.map(|v| match v {
                MessageListVisibility::Show => "show",
                MessageListVisibility::Hide => "hide",
            }),
            color: label.color.map(|color| LabelColor {
                text: color.text,
                background: color.background,
            }),
        }
    }
}

/// What `update_label` changed: the label, and the sublabels moved with
/// it.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct LabelUpdate {
    pub(crate) label: Label,
    pub(crate) sublabels: Vec<Label>,
}

/// What `delete_label` removed: the labels Gmail deleted (sublabels
/// first), and those already gone.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct LabelDeletion {
    pub(crate) deleted: Vec<String>,
    pub(crate) already_gone: Vec<String>,
}

/// A label's colour: Gmail's text and background pair (`#rrggbb`).
#[pyclass(frozen, get_all, eq, module = "mailtide._core")]
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct LabelColor {
    pub(crate) text: String,
    pub(crate) background: String,
}

#[pymethods]
impl LabelColor {
    #[new]
    fn new(text: String, background: String) -> Self {
        Self { text, background }
    }

    fn __repr__(&self) -> String {
        format!("LabelColor({:?}, {:?})", self.text, self.background)
    }
}

/// A verified Gmail push notification.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct Notification {
    pub(crate) account: String,
    pub(crate) history_id: u64,
}

/// Lightweight per-account head state (read without claiming it or counting rows).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct AccountHead {
    pub(crate) account: String,
    /// `bootstrapping`, `live`, `reconciling` or `blocked`.
    pub(crate) phase: &'static str,
    /// Why it is blocked, when `phase == "blocked"`.
    pub(crate) blocked: Option<String>,
    pub(crate) epoch: u64,
    pub(crate) cursor: Option<u64>,
    pub(crate) watch_expiration_ms: Option<i64>,
    pub(crate) last_activity_ms: Option<i64>,
    pub(crate) cooldown_until_ms: Option<i64>,
    /// The change-feed position; pass to `changes` to read from here.
    pub(crate) state: String,
    pub(crate) generation: u64,
    pub(crate) has_pending_imports: bool,
}

impl From<mailtide::status::AccountHead> for AccountHead {
    fn from(h: mailtide::status::AccountHead) -> Self {
        let blocked = match &h.sync {
            mailtide::state::SyncState::Blocked { reason, .. } => Some(describe(reason)),
            mailtide::state::SyncState::Bootstrapping(_)
            | mailtide::state::SyncState::Live
            | mailtide::state::SyncState::Reconciling(_) => None,
        };
        Self {
            account: h.account.as_str().to_owned(),
            phase: phase_name(h.sync.phase()),
            blocked,
            epoch: h.epoch.0,
            cursor: h.cursor.map(|c| c.0),
            watch_expiration_ms: h.watch_expiration.map(|t| t.0),
            last_activity_ms: h.last_activity.map(|t| t.0),
            cooldown_until_ms: h.cooldown.map(|c| c.until.0),
            state: position(h.generation, h.state),
            generation: h.generation,
            has_pending_imports: h.has_pending_imports,
        }
    }
}

/// What the store holds about an account (read without claiming it).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct AccountStatus {
    pub(crate) account: String,
    /// `bootstrapping`, `live`, `reconciling` or `blocked`.
    pub(crate) phase: &'static str,
    /// Why it is blocked, when `phase == "blocked"`.
    pub(crate) blocked: Option<String>,
    pub(crate) epoch: u64,
    pub(crate) cursor: Option<u64>,
    pub(crate) watch_expiration_ms: Option<i64>,
    pub(crate) last_activity_ms: Option<i64>,
    pub(crate) cooldown_until_ms: Option<i64>,
    /// The change-feed position; pass to `changes` to read from here.
    pub(crate) state: String,
    pub(crate) messages: u64,
    pub(crate) pending_imports: u64,
    pub(crate) unverified: u64,
    pub(crate) jobs_ready: u64,
    pub(crate) jobs_running: u64,
    pub(crate) jobs_blocked: u64,
    pub(crate) actions_pending: u64,
    pub(crate) actions_delivered: u64,
    pub(crate) actions_blocked: u64,
}

pub(crate) fn phase_name(phase: SyncPhase) -> &'static str {
    match phase {
        SyncPhase::Bootstrapping => "bootstrapping",
        SyncPhase::Live => "live",
        SyncPhase::Reconciling => "reconciling",
        SyncPhase::Blocked => "blocked",
    }
}

impl From<mailtide::status::AccountStatus> for AccountStatus {
    fn from(s: mailtide::status::AccountStatus) -> Self {
        let blocked = match &s.sync {
            mailtide::state::SyncState::Blocked { reason, .. } => Some(describe(reason)),
            mailtide::state::SyncState::Bootstrapping(_)
            | mailtide::state::SyncState::Live
            | mailtide::state::SyncState::Reconciling(_) => None,
        };
        Self {
            account: s.account.as_str().to_owned(),
            phase: phase_name(s.sync.phase()),
            blocked,
            epoch: s.epoch.0,
            cursor: s.cursor.map(|c| c.0),
            watch_expiration_ms: s.watch_expiration.map(|t| t.0),
            last_activity_ms: s.last_activity.map(|t| t.0),
            cooldown_until_ms: s.cooldown.map(|c| c.until.0),
            state: position(s.generation, s.state),
            messages: s.messages,
            pending_imports: s.pending_imports,
            unverified: s.unverified,
            jobs_ready: s.jobs.ready,
            jobs_running: s.jobs.running,
            jobs_blocked: s.jobs.blocked,
            actions_pending: s.actions.pending,
            actions_delivered: s.actions.delivered,
            actions_blocked: s.actions.blocked,
        }
    }
}

/// A running sync's progress, for heartbeats.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct Progress {
    pub(crate) commits: u32,
    pub(crate) imported: u32,
    pub(crate) gmail_requests: u32,
    pub(crate) elapsed_ms: u64,
}

/// What `track` did.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct TrackResult {
    /// `tracked` (mirroring starts on the next run) or `already_tracked`.
    pub(crate) outcome: &'static str,
    /// The feed generation, when newly tracked.
    pub(crate) generation: Option<u64>,
}

/// One message of a drift check.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DriftResult {
    pub(crate) message_id: String,
    /// `matches`, `explained` (a reason the mirror differs for now),
    /// `differs` (drift), `missing_in_gmail`, `deferred` (quota: check
    /// later) or `failed` (Gmail failed the fetch).
    pub(crate) verdict: &'static str,
    /// For `explained`: `pending_actions`, `unverified` or `mirror_behind`.
    pub(crate) reason: Option<&'static str>,
    /// For `differs`: what each side shows.
    pub(crate) mirror_labels: Option<Vec<String>>,
    pub(crate) gmail_labels: Option<Vec<String>>,
    /// For `failed`: the failure class.
    pub(crate) failure: Option<&'static str>,
}

impl DriftResult {
    pub(crate) fn new(id: MessageId, checked: runner::Checked) -> Self {
        use mailtide::drift::{Reason, Verdict};
        let mut result = Self {
            message_id: id.0,
            verdict: "",
            reason: None,
            mirror_labels: None,
            gmail_labels: None,
            failure: None,
        };
        match checked {
            runner::Checked::Compared(Verdict::Matches) => result.verdict = "matches",
            runner::Checked::Compared(Verdict::Explained(reason)) => {
                result.verdict = "explained";
                result.reason = Some(match reason {
                    Reason::PendingActions => "pending_actions",
                    Reason::Unverified => "unverified",
                    Reason::MirrorBehind => "mirror_behind",
                });
            }
            runner::Checked::Compared(Verdict::Differs { mirror, gmail }) => {
                result.verdict = "differs";
                result.mirror_labels = Some(names(&mirror));
                result.gmail_labels = Some(names(&gmail));
            }
            runner::Checked::Compared(Verdict::MissingInGmail) => {
                result.verdict = "missing_in_gmail";
            }
            runner::Checked::Deferred => result.verdict = "deferred",
            runner::Checked::Failed(kind) => {
                result.verdict = "failed";
                result.failure = Some(kind);
            }
        }
        result
    }
}

/// What a push did.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct NotifyResult {
    /// `current` (already synced past it), `ran` or `unknown_account`.
    pub(crate) outcome: &'static str,
    /// The sync, when one ran.
    pub(crate) run: Option<Py<RunOutcome>>,
}

/// A message Gmail's search matched, with what the mirror holds for it.
#[pyclass(frozen, get_all, module = "mailtide._core")]
#[derive(Clone)]
pub(crate) struct SearchHit {
    pub(crate) message_id: String,
    pub(crate) thread_id: String,
    /// `imported` (`messages()` has all of it), `not_imported` (its
    /// labels, not its content yet) or `unknown` (no row yet: the next
    /// sync brings it).
    pub(crate) state: &'static str,
}

/// One page of a message search.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct SearchPage {
    /// In Gmail's order; hits the mirror deleted are left out.
    pub(crate) hits: Vec<SearchHit>,
    /// Pass as `page_token` with the same search for the next page;
    /// `None` ends the paging run.
    pub(crate) next_page_token: Option<String>,
    /// Gmail's `resultSizeEstimate`: a hint, not a count.
    pub(crate) estimate: u64,
    /// Hits left out because the mirror deleted them.
    pub(crate) deleted: u32,
    /// The feed state read before Gmail was asked: `changes(account,
    /// since=mirror_state)` returning entries means the page may be
    /// stale.
    pub(crate) mirror_state: String,
    pub(crate) cursor: Option<u64>,
    pub(crate) phase: &'static str,
}

impl From<runner_search::SearchPage> for SearchPage {
    fn from(page: runner_search::SearchPage) -> Self {
        Self {
            hits: page
                .hits
                .into_iter()
                .map(|hit| SearchHit {
                    message_id: hit.message_id.0,
                    thread_id: hit.thread_id.0,
                    state: match hit.state {
                        HitState::Imported => "imported",
                        HitState::NotImported => "not_imported",
                        HitState::Unknown => "unknown",
                    },
                })
                .collect(),
            next_page_token: page.next_page_token.map(|token| token.0),
            estimate: page.estimate,
            deleted: page.deleted,
            mirror_state: page.mirror_state.encode().0,
            cursor: page.cursor.map(|c| c.0),
            phase: phase_name(page.phase),
        }
    }
}

/// A thread Gmail's search matched.
#[pyclass(frozen, get_all, module = "mailtide._core")]
#[derive(Clone)]
pub(crate) struct ThreadHit {
    pub(crate) thread_id: String,
    /// Gmail's history id for the thread: past the page's `cursor`, the
    /// mirror has not caught up with it yet.
    pub(crate) history_id: Option<u64>,
}

/// One page of a thread search.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ThreadSearchPage {
    pub(crate) hits: Vec<ThreadHit>,
    pub(crate) next_page_token: Option<String>,
    pub(crate) estimate: u64,
    pub(crate) mirror_state: String,
    pub(crate) cursor: Option<u64>,
    pub(crate) phase: &'static str,
}

impl From<runner_search::ThreadSearchPage> for ThreadSearchPage {
    fn from(page: runner_search::ThreadSearchPage) -> Self {
        Self {
            hits: page
                .hits
                .into_iter()
                .map(|hit| ThreadHit {
                    thread_id: hit.thread_id.0,
                    history_id: hit.history_id.map(|h| h.0),
                })
                .collect(),
            next_page_token: page.next_page_token.map(|token| token.0),
            estimate: page.estimate,
            mirror_state: page.mirror_state.encode().0,
            cursor: page.cursor.map(|c| c.0),
            phase: phase_name(page.phase),
        }
    }
}

/// What `resume` did.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ResumeResult {
    /// `resumed`, `not_blocked` or `unknown` (never synced).
    pub(crate) outcome: &'static str,
    /// The phase it resumes in, when resumed.
    pub(crate) phase: Option<&'static str>,
    /// Jobs made ready again.
    pub(crate) jobs: u64,
}

impl From<mailtide::status::ResumeOutcome> for ResumeResult {
    fn from(outcome: mailtide::status::ResumeOutcome) -> Self {
        match outcome {
            mailtide::status::ResumeOutcome::Resumed { phase, jobs } => Self {
                outcome: "resumed",
                phase: Some(phase_name(phase)),
                jobs,
            },
            mailtide::status::ResumeOutcome::NotBlocked => Self {
                outcome: "not_blocked",
                phase: None,
                jobs: 0,
            },
            mailtide::status::ResumeOutcome::Unknown => Self {
                outcome: "unknown",
                phase: None,
                jobs: 0,
            },
        }
    }
}

/// What `prioritise` did with each distinct id, in request order.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct PrioritiseResult {
    /// Fetched ahead of the backlog (raised now, or already).
    pub(crate) queued: Vec<String>,
    /// Already stored: read them now.
    pub(crate) imported: Vec<String>,
    /// The mirror has no row for them (not yet discovered, or deleted).
    pub(crate) unknown: Vec<String>,
    /// Their import is blocked; `resume` is the operator's tool.
    pub(crate) blocked: Vec<String>,
    /// The account already has the most Foreground imports; still
    /// queued in their own class. Ask again as imports land.
    pub(crate) over_limit: Vec<String>,
}

impl From<mailtide::jobs::Prioritised> for PrioritiseResult {
    fn from(report: mailtide::jobs::Prioritised) -> Self {
        let strings = |ids: Vec<MessageId>| ids.into_iter().map(|id| id.0).collect();
        Self {
            queued: strings(report.queued),
            imported: strings(report.imported),
            unknown: strings(report.unknown),
            blocked: strings(report.blocked),
            over_limit: strings(report.over_limit),
        }
    }
}

/// What `purge` did, per message id (each distinct id in one list).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct PurgeOutcome {
    /// Deleted for good, with Gmail's evidence: the tombstone is written
    /// and `MessageDeleted` is in the feed.
    pub(crate) purged: Vec<String>,
    /// Deletion may have happened, with no confirmation that a
    /// history-backed tombstone was recorded.
    pub(crate) sent: Vec<String>,
    /// Definitively refused, by id: `not_in_mirror`, `draft`, `unverified`,
    /// `not_in_trash_or_spam` or `gmail_refused`.
    pub(crate) refused: BTreeMap<String, &'static str>,
    /// Definitely not applied by this call. Includes undispatched
    /// deletes and 401, 429 or rate-limit 403 rejections.
    pub(crate) not_applied: Vec<String>,
    /// When a deferred or rate-limited delete could go, at the earliest.
    pub(crate) retry_at_ms: Option<i64>,
    /// Why sending stopped, such as an expired check, an ambiguous
    /// answer, an unread confirmation or a resource failure.
    pub(crate) interrupted: Option<String>,
}

impl From<mailtide::purge::PurgeOutcome> for PurgeOutcome {
    fn from(outcome: mailtide::purge::PurgeOutcome) -> Self {
        let strings = |ids: Vec<MessageId>| ids.into_iter().map(|id| id.0).collect();
        Self {
            purged: strings(outcome.purged),
            sent: strings(outcome.sent),
            refused: outcome
                .refused
                .into_iter()
                .map(|(id, refusal)| (id.0, refusal.code()))
                .collect(),
            not_applied: strings(outcome.not_applied),
            retry_at_ms: outcome.retry_at.map(|at| at.0),
            interrupted: outcome.interrupted,
        }
    }
}

/// What `empty` did, in counts.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct EmptyOutcome {
    /// Deleted for good, with Gmail's evidence recorded.
    pub(crate) purged: u64,
    /// Deletion may have happened, with no confirmation that a
    /// history-backed tombstone was recorded.
    pub(crate) sent: u64,
    /// In the bin as the mirror held it, but not deleted (restored
    /// since, drafts, unverified, refused by Gmail).
    pub(crate) skipped: u64,
    /// Deletes known not to have applied, like `PurgeOutcome.not_applied`.
    pub(crate) remaining: u64,
    /// When a deferred or rate-limited delete could go, at the earliest.
    pub(crate) retry_at_ms: Option<i64>,
    /// Why sending stopped, such as an expired check, an ambiguous
    /// answer, an unread confirmation or a resource failure.
    pub(crate) interrupted: Option<String>,
}

impl From<mailtide::purge::EmptyOutcome> for EmptyOutcome {
    fn from(outcome: mailtide::purge::EmptyOutcome) -> Self {
        Self {
            purged: outcome.purged,
            sent: outcome.sent,
            skipped: outcome.skipped,
            remaining: outcome.remaining,
            retry_at_ms: outcome.retry_at.map(|at| at.0),
            interrupted: outcome.interrupted,
        }
    }
}

/// What `forget` removed.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ForgetResult {
    /// `forgotten`, or `unknown` (the store never held it).
    pub(crate) outcome: &'static str,
    pub(crate) messages: u64,
    pub(crate) blobs: u64,
}

impl From<runner::Forgotten> for ForgetResult {
    fn from(f: runner::Forgotten) -> Self {
        match f.store {
            mailtide::status::ForgetOutcome::Forgotten { messages } => Self {
                outcome: "forgotten",
                messages,
                blobs: f.blobs,
            },
            mailtide::status::ForgetOutcome::Unknown => Self {
                outcome: "unknown",
                messages: 0,
                blobs: f.blobs,
            },
        }
    }
}

/// Whether the runner's dependencies answer.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct Health {
    /// `ok` or `unavailable`.
    pub(crate) database: &'static str,
    /// Why, when not ok.
    pub(crate) detail: Option<String>,
}

/// A draft and the message it holds after a save: the draft id is
/// stable, the message id changes with every save.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DraftRef {
    #[pyo3(name = "draft_id")]
    pub(crate) draft: String,
    #[pyo3(name = "message_id")]
    pub(crate) message: String,
    pub(crate) thread_id: String,
}

impl From<mailtide::drafts::ListedDraft> for DraftRef {
    fn from(draft: mailtide::drafts::ListedDraft) -> Self {
        Self {
            draft: draft.id.0,
            message: draft.message.0,
            thread_id: draft.thread_id.0,
        }
    }
}

/// A draft of the mirror's draft index.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DraftView {
    pub(crate) draft_id: String,
    /// Its current message.
    pub(crate) message_id: String,
    pub(crate) thread_id: String,
    /// The `X-Mailtide-Id` of the bytes mailtide saved in it (`None` for
    /// a draft only another client saved).
    pub(crate) tracking_id: Option<String>,
    /// The Message-ID Gmail's copy carries, once the current message is
    /// imported (Gmail assigns a new one on every save and on send).
    pub(crate) rfc822_message_id: Option<String>,
    /// `saved`, `stale` (its message was deleted in Gmail and the next
    /// listing settles it), `sending` or `send_unconfirmed`.
    pub(crate) state: &'static str,
    /// While `sending`: when another send may read the draft.
    pub(crate) retry_after_ms: Option<i64>,
}

impl From<mailtide::drafts::DraftView> for DraftView {
    fn from(view: mailtide::drafts::DraftView) -> Self {
        use mailtide::drafts::DraftStatus;
        let (state, retry_after_ms) = match view.state {
            DraftStatus::Saved => ("saved", None),
            DraftStatus::Stale => ("stale", None),
            DraftStatus::Sending { retry_at, .. } => ("sending", Some(retry_at.0)),
            DraftStatus::SendUnconfirmed => ("send_unconfirmed", None),
        };
        Self {
            draft_id: view.draft_id.0,
            message_id: view.message_id.0,
            thread_id: view.thread_id.0,
            tracking_id: view.tracking_id,
            rfc822_message_id: view.rfc822_message_id,
            state,
            retry_after_ms,
        }
    }
}

/// The message a draft became when it was sent.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct SentDraft {
    /// The sent message: a new id, labelled `SENT`.
    pub(crate) message_id: String,
    pub(crate) thread_id: String,
}

/// A draft's message as Gmail stores it.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct DraftContent {
    pub(crate) draft_id: String,
    pub(crate) message_id: String,
    pub(crate) thread_id: String,
    /// The RFC 5322 bytes (Gmail's copy: its own Message-ID and Date).
    pub(crate) raw: Py<PyBytes>,
}

/// One durable raw submission.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct Submission {
    pub(crate) key: String,
    pub(crate) tracking_id: String,
    pub(crate) state: &'static str,
    pub(crate) send_at_ms: i64,
    pub(crate) confirmation_deadline_ms: Option<i64>,
    pub(crate) message_id: Option<String>,
    pub(crate) thread_id: Option<String>,
    pub(crate) refusal: Option<String>,
    pub(crate) retry_at_ms: Option<i64>,
}

impl From<mailtide::submission::Submission> for Submission {
    fn from(value: mailtide::submission::Submission) -> Self {
        Self {
            key: value.key.0,
            tracking_id: value.tracking_id,
            state: value.state.as_str(),
            send_at_ms: value.send_at.0,
            confirmation_deadline_ms: value.confirmation_deadline.map(|time| time.0),
            message_id: value.message_id.map(|id| id.0),
            thread_id: value.thread_id.map(|id| id.0),
            refusal: value.refusal,
            retry_at_ms: value.retry_at.map(|time| time.0),
        }
    }
}

/// What a raw send's run did and the persisted result so far.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct SendOutcome {
    pub(crate) submission: Py<Submission>,
    pub(crate) run: Py<RunOutcome>,
}

/// Where the database's schema stands against this build.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct SchemaStatus {
    /// `current`, `behind` (run migrations) or `ahead` (a newer mailtide
    /// migrated it; this build must not write).
    pub(crate) state: &'static str,
    pub(crate) applied: u32,
    pub(crate) expected: u32,
}

/// One schema migration as SQL (see `migrations`).
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct Migration {
    pub(crate) version: u32,
    pub(crate) statements: Vec<String>,
}

/// A state string: a position in one generation of an account's feed,
/// `mt2-<generation>.<seq>` for a whole commit or
/// `mt2-<generation>.<seq>.<entry>` inside one.
pub(crate) fn position(generation: u64, at: impl Into<FeedCursor>) -> String {
    FeedPosition {
        generation,
        at: at.into(),
    }
    .encode()
    .0
}

pub(crate) fn parse_state(state: &str) -> PyResult<FeedPosition> {
    FeedPosition::decode(&StateString(state.to_owned()))
        .map_err(|_| PyValueError::new_err(format!("invalid state string {state:?}")))
}

pub(crate) fn parse_since(since: Option<&str>) -> PyResult<Option<FeedPosition>> {
    since.map(parse_state).transpose()
}

pub(crate) fn change_page(page: &mailtide::revision::ChangePage) -> PyResult<ChangePage> {
    Python::attach(|py| {
        let changes = page
            .changes
            .iter()
            .map(|entry| change_object(py, page.generation, entry))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(ChangePage {
            changes,
            next: position(page.generation, page.next),
            has_more: page.has_more,
        })
    })
}

pub(crate) fn too_old(generation: u64, oldest: StateSeq) -> PyResult<Py<PyAny>> {
    Python::attach(|py| {
        Ok(Py::new(
            py,
            StateTooOld {
                kind: "too_old",
                oldest: position(generation, oldest),
            },
        )?
        .into_any())
    })
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Status>()?;
    m.add_class::<RunOutcome>()?;
    m.add_class::<ChangePage>()?;
    m.add_class::<StateTooOld>()?;
    m.add_class::<ConsumerCursor>()?;
    m.add_class::<MessageDiscovered>()?;
    m.add_class::<MessageImported>()?;
    m.add_class::<LabelsChanged>()?;
    m.add_class::<OverlayChanged>()?;
    m.add_class::<MessageDeleted>()?;
    m.add_class::<LabelDefinitionsChanged>()?;
    m.add_class::<FactsRefreshed>()?;
    m.add_class::<DraftSaved>()?;
    m.add_class::<DraftRemoved>()?;
    m.add_class::<DraftSent>()?;
    m.add_class::<SubmissionChanged>()?;
    m.add_class::<MessageContent>()?;
    m.add_class::<AttachmentInfo>()?;
    m.add_class::<PartInfo>()?;
    m.add_class::<FactsRefresh>()?;
    m.add_class::<PartStream>()?;
    m.add_class::<MessageView>()?;
    m.add_class::<ThreadView>()?;
    m.add_class::<Label>()?;
    m.add_class::<LabelUpdate>()?;
    m.add_class::<LabelDeletion>()?;
    m.add_class::<LabelColor>()?;
    m.add_class::<Notification>()?;
    m.add_class::<AccountHead>()?;
    m.add_class::<AccountStatus>()?;
    m.add_class::<Progress>()?;
    m.add_class::<TrackResult>()?;
    m.add_class::<DriftResult>()?;
    m.add_class::<NotifyResult>()?;
    m.add_class::<SearchHit>()?;
    m.add_class::<SearchPage>()?;
    m.add_class::<ThreadHit>()?;
    m.add_class::<ThreadSearchPage>()?;
    m.add_class::<ResumeResult>()?;
    m.add_class::<PrioritiseResult>()?;
    m.add_class::<PurgeOutcome>()?;
    m.add_class::<EmptyOutcome>()?;
    m.add_class::<ForgetResult>()?;
    m.add_class::<Health>()?;
    m.add_class::<DraftRef>()?;
    m.add_class::<DraftView>()?;
    m.add_class::<SentDraft>()?;
    m.add_class::<DraftContent>()?;
    m.add_class::<Submission>()?;
    m.add_class::<SendOutcome>()?;
    m.add_class::<SchemaStatus>()?;
    m.add_class::<Migration>()?;
    Ok(())
}
