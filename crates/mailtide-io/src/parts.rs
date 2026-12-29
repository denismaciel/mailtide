//! Reading one part of a stored message by its part reference (SPEC §11):
//! a ranged read of the blob and a transfer decode, whole or streamed. No
//! parse, no store read, no Gmail call.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{BoxStream, Stream, StreamExt as _};
use mailtide::gmail::{FACTS_VERSION, PartRef, TransferEncoding};
use mailtide::ids::{AccountId, MessageId};
use mailtide::mirror::{FactsUpdate, MessageView};
use mailtide_mime::{PartDecoder, PartInfo};
use mailtide_store::Store;

use crate::auth::TokenSource;
use crate::blobs::{BlobError, BlobStore, blob_key};
use crate::quota_gate::QuotaGate;
use crate::runner::{RunError, Runner};
use crate::transport::GmailTransport;

/// Why a part could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartError {
    /// The message has no stored content (never imported, or deleted).
    BlobNotFound,
    /// The blob store failed; retry.
    BlobUnavailable(String),
    /// The reference names no part of this message: unreadable, outside
    /// the blob, made for a blob of another length, or the bytes there do
    /// not decode to the size it names.
    InvalidPart(String),
    /// The part is larger than allowed; refused before any read. Stream it
    /// instead.
    TooLarge {
        /// Its decoded size.
        size: u64,
        /// The limit it exceeds.
        limit: u64,
    },
}

impl PartError {
    /// A stable name for logs.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::BlobNotFound => "blob_not_found",
            Self::BlobUnavailable(_) => "blob_unavailable",
            Self::InvalidPart(_) => "invalid_part",
            Self::TooLarge { .. } => "too_large",
        }
    }
}

impl From<BlobError> for PartError {
    fn from(error: BlobError) -> Self {
        match error {
            BlobError::NotFound => Self::BlobNotFound,
            BlobError::Unavailable(detail) | BlobError::Misconfigured(detail) => {
                Self::BlobUnavailable(detail)
            }
            BlobError::OutOfRange { total } => Self::InvalidPart(format!(
                "the range is outside the stored message ({total} bytes)"
            )),
        }
    }
}

/// What one `refresh_facts` call did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FactsRefresh {
    /// Messages looked at.
    pub examined: u32,
    /// Messages whose facts were brought up to date.
    pub refreshed: u32,
    /// Imported messages whose stored content is gone; their rows are left
    /// as they are.
    pub unreadable: Vec<MessageId>,
    /// Where to continue from; `None` when the pass is complete.
    pub next: Option<MessageId>,
}

/// Messages examined, and updates written, per batch (one transaction).
const REFRESH_BATCH: u32 = 50;
/// Blobs read at once by a refresh.
const REFRESH_READS: usize = 8;

/// Upper bound on encoded byte length for a part whose decoded length is at
/// most `max_bytes`, preventing forged or whitespace-bloated ranges from
/// pulling huge slices into memory before decoding.
fn max_encoded_length(encoding: TransferEncoding, max_bytes: u64) -> u64 {
    match encoding {
        TransferEncoding::Identity => max_bytes,
        TransferEncoding::Base64 => max_bytes.saturating_mul(2).saturating_add(4_096),
        TransferEncoding::QuotedPrintable => max_bytes
            .saturating_mul(3)
            .saturating_add(max_bytes / 8)
            .saturating_add(4_096),
    }
}

/// Reject message IDs containing `/` before constructing any blob key.
fn check_message_id(message: &MessageId) -> Result<(), PartError> {
    if message.0.contains('/') {
        return Err(PartError::InvalidPart(
            "message id must not contain '/'".into(),
        ));
    }
    Ok(())
}

/// The blob holds the bytes `part` was computed against, as far as its
/// length tells.
pub(crate) fn check_length(part: &PartRef, total: u64) -> Result<(), PartError> {
    if total == part.total {
        Ok(())
    } else {
        Err(PartError::InvalidPart(format!(
            "the reference is for a message of {} bytes; the stored one has {total}",
            part.total
        )))
    }
}

/// The decoded part has the size its reference names.
pub(crate) fn check_size(part: &PartRef, decoded: u64) -> Result<(), PartError> {
    if decoded == part.size {
        Ok(())
    } else {
        Err(PartError::InvalidPart(format!(
            "the bytes decode to {decoded} bytes, not the {} the reference names",
            part.size
        )))
    }
}

/// The decoded bytes of one part, in chunks of at most a chosen size, as the
/// blob store delivers the encoded range. Memory stays near one chunk (a
/// part malformed for its encoding is decoded whole, at the end). An error
/// item ends the stream: a failing store or a part whose bytes do not
/// decode to its size never yields a short part silently. Dropping it stops
/// the read.
pub struct PartStream {
    part: PartRef,
    chunk_size: usize,
    source: BoxStream<'static, Result<Bytes, BlobError>>,
    /// The store chunk being decoded, and how far.
    current: Bytes,
    at: usize,
    decoder: Option<PartDecoder>,
    /// Decoded bytes not yet yielded (slice `out[out_pos..]`).
    out: Vec<u8>,
    out_pos: usize,
    yielded: u64,
    done: bool,
}

impl std::fmt::Debug for PartStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartStream")
            .field("part", &self.part)
            .field("chunk_size", &self.chunk_size)
            .field("yielded", &self.yielded)
            .finish_non_exhaustive()
    }
}

impl PartStream {
    /// The part's decoded size: what the chunks add up to.
    #[must_use]
    pub fn size(&self) -> u64 {
        self.part.size
    }

    /// The next chunk, `None` at the end.
    pub async fn next_chunk(&mut self) -> Option<Result<Vec<u8>, PartError>> {
        self.next().await
    }

    /// Unyielded decoded bytes currently buffered.
    fn buffered_len(&self) -> usize {
        self.out.len().saturating_sub(self.out_pos)
    }

    /// Shift any unyielded tail back to index 0 before appending more decoded
    /// bytes. Called only when `buffered_len() < chunk_size`, so at most
    /// `chunk_size - 1` bytes are ever moved.
    fn compact_out(&mut self) {
        if self.out_pos == 0 {
            return;
        }
        let remaining = self.buffered_len();
        if remaining == 0 {
            self.out.clear();
        } else {
            self.out.copy_within(self.out_pos.., 0);
            self.out.truncate(remaining);
        }
        self.out_pos = 0;
    }

    /// End the stream with `error`.
    fn fail(&mut self, error: PartError) -> Poll<Option<Result<Vec<u8>, PartError>>> {
        self.done = true;
        self.out = Vec::new();
        self.out_pos = 0;
        self.decoder = None;
        Poll::Ready(Some(Err(error)))
    }

    /// Yield up to `chunk_size` decoded bytes in `O(chunk_size)` time.
    fn emit(&mut self) -> Poll<Option<Result<Vec<u8>, PartError>>> {
        let end = self.out.len().min(self.out_pos + self.chunk_size);
        let chunk = if self.out_pos == 0 && end == self.out.len() {
            std::mem::take(&mut self.out)
        } else {
            let chunk = self.out[self.out_pos..end].to_vec();
            self.out_pos = end;
            if self.out_pos == self.out.len() {
                if self.decoder.is_none() {
                    self.out = Vec::new();
                } else {
                    self.out.clear();
                }
                self.out_pos = 0;
            }
            chunk
        };
        self.yielded += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        Poll::Ready(Some(Ok(chunk)))
    }
}

impl Stream for PartStream {
    type Item = Result<Vec<u8>, PartError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            let decoded = this.yielded + u64::try_from(this.buffered_len()).unwrap_or(u64::MAX);
            if decoded > this.part.size {
                return this.fail(PartError::InvalidPart(
                    "the bytes decode to more than the size the reference names".into(),
                ));
            }
            if this.buffered_len() >= this.chunk_size
                || (this.decoder.is_none() && this.buffered_len() > 0)
            {
                return this.emit();
            }
            if this.done || this.decoder.is_none() {
                this.done = true;
                return Poll::Ready(None);
            }
            // Decode the store's chunk a bounded slice at a time, so the
            // decoded bytes waiting never exceed about one chunk.
            if this.at < this.current.len() {
                this.compact_out();
                let end = this.current.len().min(this.at + this.chunk_size);
                let needed = this.chunk_size.saturating_sub(this.buffered_len()).max(1);
                if let (Some(decoder), Some(slice)) =
                    (this.decoder.as_mut(), this.current.get(this.at..end))
                {
                    let consumed = decoder.feed_bounded(slice, &mut this.out, needed);
                    this.at += consumed;
                }
                continue;
            }
            match this.source.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => {
                    this.current = chunk;
                    this.at = 0;
                }
                Poll::Ready(Some(Err(error))) => return this.fail(error.into()),
                Poll::Ready(None) => {
                    this.compact_out();
                    if let Some(decoder) = this.decoder.take() {
                        decoder.finish(&mut this.out);
                    }
                    let decoded =
                        this.yielded + u64::try_from(this.buffered_len()).unwrap_or(u64::MAX);
                    if let Err(error) = check_size(&this.part, decoded) {
                        return this.fail(error);
                    }
                }
            }
        }
    }
}

/// What a refresh does with one message.
enum Refreshed {
    /// Nothing to do.
    Current,
    /// Its stored content is gone.
    Gone(MessageId),
    /// Its facts, extracted again.
    Update(Box<FactsUpdate>),
}

impl<S, B, T, Q, A> Runner<S, B, T, Q, A>
where
    S: Store,
    B: BlobStore,
    T: GmailTransport,
    Q: QuotaGate,
    A: TokenSource,
{
    /// Every leaf part of a stored message, nested messages included, with
    /// its reference and role: the blob is read whole and parsed here, off
    /// the async workers; only the metadata is returned.
    pub async fn parts(
        &self,
        account: &AccountId,
        message: &MessageId,
    ) -> Result<Vec<PartInfo>, PartError> {
        check_message_id(message)?;
        let raw = self.blobs().get(&blob_key(account, message)).await?;
        tokio::task::spawn_blocking(move || mailtide_mime::parts(&raw))
            .await
            .map_err(|_| PartError::InvalidPart("the stored message could not be parsed".into()))
    }

    /// The transfer-decoded bytes of one part, with one ranged read of its
    /// encoded body. A part larger than `max_bytes` is refused from its
    /// reference, before any read; read it with `open_part` instead.
    pub async fn read_part(
        &self,
        account: &AccountId,
        message: &MessageId,
        part: &PartRef,
        max_bytes: u64,
    ) -> Result<Vec<u8>, PartError> {
        check_message_id(message)?;
        if part.size > max_bytes {
            return Err(PartError::TooLarge {
                size: part.size,
                limit: max_bytes,
            });
        }
        let encoded_limit = max_encoded_length(part.encoding, max_bytes);
        if part.length > encoded_limit {
            return Err(PartError::InvalidPart(format!(
                "the encoded range ({} bytes) exceeds the bound ({encoded_limit} bytes) for a part of at most {max_bytes} decoded bytes",
                part.length
            )));
        }
        let Some(end) = part.offset.checked_add(part.length) else {
            return Err(PartError::InvalidPart(
                "the part range overflows u64".into(),
            ));
        };
        let read = self
            .blobs()
            .get_range(&blob_key(account, message), part.offset..end)
            .await?;
        check_length(part, read.total)?;
        let part_copy = *part;
        let out = tokio::task::spawn_blocking(move || {
            let mut decoder = PartDecoder::new(&part_copy);
            let mut out = Vec::new();
            decoder.feed(&read.bytes, &mut out);
            decoder.finish(&mut out);
            out
        })
        .await
        .map_err(|_| PartError::InvalidPart("the part could not be decoded".into()))?;
        check_size(part, u64::try_from(out.len()).unwrap_or(u64::MAX))?;
        Ok(out)
    }

    /// Bring the facts of messages imported before the current extractor up
    /// to date, without a Gmail call: a maintenance call the host schedules,
    /// like `drift` and `compact`. Pages through the account's messages
    /// from `after` (exclusive) in batches of 50; for each imported row whose
    /// facts are missing or older than [`FACTS_VERSION`], or whose blob's
    /// length differs from the size the row holds, reads the blob (8 at a
    /// time), extracts, and writes the batch with
    /// [`Store::refresh_facts`](mailtide_store::Store::refresh_facts) in one
    /// transaction. Stops between batches once `limit` messages were
    /// examined or `budget` is spent, and returns where to continue; a
    /// second pass reads no blob. A message whose content is gone is named
    /// in `unreadable` and the pass goes on; a store failure stops it (call
    /// again from the same `after`).
    pub async fn refresh_facts(
        &self,
        account: &AccountId,
        after: Option<&MessageId>,
        limit: u32,
        budget: Duration,
    ) -> Result<FactsRefresh, RunError> {
        let deadline = crate::deadline_from_now(budget);
        let mut done = FactsRefresh {
            next: after.cloned(),
            ..FactsRefresh::default()
        };
        while done.examined < limit {
            let page = REFRESH_BATCH.min(limit - done.examined);
            let ids = self
                .store()
                .message_ids(account, done.next.as_ref(), page)
                .await
                .map_err(RunError::Store)?;
            let Some(last) = ids.last().cloned() else {
                done.next = None;
                return Ok(done);
            };
            let views = self
                .store()
                .messages(account, &ids)
                .await
                .map_err(RunError::Store)?;
            let reads = futures_util::stream::iter(views)
                .map(|view| self.refreshed(view))
                .buffered(REFRESH_READS)
                .collect::<Vec<_>>()
                .await;
            let mut updates = Vec::new();
            for read in reads {
                match read? {
                    Refreshed::Current => {}
                    Refreshed::Gone(id) => done.unreadable.push(id),
                    Refreshed::Update(update) => updates.push(*update),
                }
            }
            if !updates.is_empty() {
                done.refreshed += self
                    .store()
                    .refresh_facts(account, &updates)
                    .await
                    .map_err(RunError::Store)?;
            }
            done.examined += u32::try_from(ids.len()).unwrap_or(u32::MAX);
            done.next = Some(last);
            if ids.len() < usize::try_from(page).unwrap_or(usize::MAX) {
                done.next = None;
                return Ok(done);
            }
            if crate::monotonic_now() >= deadline {
                break;
            }
        }
        Ok(done)
    }

    /// What a refresh does with one message: nothing when its facts are
    /// current and its blob the length it holds, else the facts of its blob.
    async fn refreshed(&self, view: MessageView) -> Result<Refreshed, RunError> {
        let Some(content) = view.content else {
            return Ok(Refreshed::Current);
        };
        let current = content
            .facts
            .as_ref()
            .is_some_and(|facts| facts.version >= FACTS_VERSION);
        if current {
            // An empty range is the blob's length: no read where the store
            // serves ranges.
            match self.blobs().get_range(&content.blob, 0..0).await {
                Ok(read) if read.total == content.size => return Ok(Refreshed::Current),
                Ok(_) => {}
                Err(BlobError::NotFound) => return Ok(Refreshed::Gone(view.id)),
                Err(error) => return Err(RunError::Blobs(format!("{error:?}"))),
            }
        }
        let raw = match self.blobs().get(&content.blob).await {
            Ok(raw) => raw,
            Err(BlobError::NotFound) => return Ok(Refreshed::Gone(view.id)),
            Err(error) => return Err(RunError::Blobs(format!("{error:?}"))),
        };
        let size = u64::try_from(raw.len()).unwrap_or(u64::MAX);
        let extract = self.facts_extractor();
        let Ok(facts) = tokio::task::spawn_blocking(move || extract(&raw)).await else {
            tracing::warn!("facts extraction failed; the message keeps the facts it has");
            return Ok(Refreshed::Current);
        };
        Ok(Refreshed::Update(Box::new(FactsUpdate {
            id: view.id,
            blob: content.blob,
            read_size: content.size,
            size,
            facts,
        })))
    }

    /// Stream one part's decoded bytes in chunks of at most `chunk_size`
    /// (at least 1), from a streamed ranged read of its encoded body. The
    /// blob's length is checked against the reference before the first
    /// chunk.
    pub async fn open_part(
        &self,
        account: &AccountId,
        message: &MessageId,
        part: &PartRef,
        chunk_size: usize,
    ) -> Result<PartStream, PartError> {
        check_message_id(message)?;
        let read = self
            .blobs()
            .get_chunks(&blob_key(account, message), part.range())
            .await?;
        check_length(part, read.total)?;
        Ok(PartStream {
            part: *part,
            chunk_size: chunk_size.max(1),
            source: read.chunks,
            current: Bytes::new(),
            at: 0,
            decoder: Some(PartDecoder::new(part)),
            out: Vec::new(),
            out_pos: 0,
            yielded: 0,
            done: false,
        })
    }
}
