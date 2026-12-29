from collections.abc import Awaitable, Callable, Sequence
from typing import Literal, final

from mailtide.config import Config

class MailtideError(Exception):
    done: list[str]

class DelegationRevoked(MailtideError): ...
class InvalidPush(MailtideError): ...
class StoreUnavailable(MailtideError): ...
class OutcomeUnknown(MailtideError): ...
class CorruptState(MailtideError): ...
class BlobUnavailable(MailtideError): ...
class QuotaGateError(MailtideError): ...

class QuotaDeferred(MailtideError):
    until_ms: int

class WriteOutcomeUnknown(MailtideError): ...
class DraftNotFound(MailtideError): ...

class DraftConflict(MailtideError):
    current_message_id: str

class DraftTooLarge(MailtideError):
    limit: int

class DraftRefused(MailtideError): ...
class DraftRetryable(MailtideError): ...

class SendInProgress(MailtideError):
    retry_after_ms: int

class SendUnconfirmed(MailtideError): ...
class Superseded(MailtideError): ...
class SchemaOutOfDate(MailtideError): ...
class ReadOnlyMode(MailtideError): ...
class AccountNotTracked(MailtideError): ...
class BlobNotFound(MailtideError): ...
class SearchRefused(MailtideError): ...

class UnknownLabel(SearchRefused):
    label_id: str

class InvalidPageToken(MailtideError): ...
class PageTokenRejected(InvalidPageToken): ...
class GmailUnavailable(MailtideError): ...
class AccountBlocked(MailtideError): ...
class PartNotFound(MailtideError): ...
class PartTooLarge(MailtideError): ...
class PurgeDisabled(MailtideError): ...
class PurgeScopeRequired(MailtideError): ...
class MirrorStale(MailtideError): ...
class TooManyMessages(ValueError): ...

class ComposeError(ValueError):
    """compose_message refused its input; the message never holds the value."""

    field: str
    index: int | None
    reason: str

class LabelNotFound(MailtideError):
    done: list[str]

class LabelNameTaken(MailtideError):
    existing: Label | None
    done: list[str]

class InvalidLabel(MailtideError):
    done: list[str]

class LabelHasSublabels(MailtideError):
    ids: list[str]
    done: list[str]

class LabelRefused(MailtideError):
    done: list[str]

SCHEMA_VERSION: int

@final
class Status:
    account: str
    phase: Literal["bootstrapping", "live", "reconciling", "blocked"]
    blocked: str | None
    cursor: int | None
    cursor_advanced_at_ms: int | None
    cooldown_until_ms: int | None
    label_listing_failures: int
    audit_found_missing: int
    audit_found_unlisted: int
    audit_abandoned: str | None
    discovered: int | None
    imported: int | None
    discovery_complete: bool | None

@final
class RunOutcome:
    stop: Literal["idle", "budget_exhausted", "cooling_down", "blocked", "superseded"]
    next_run_at_ms: int | None
    blocked: str | None
    cursor_before: int | None
    cursor_after: int | None
    commits: int
    imported: int
    gmail_requests: int
    admitted: int
    failed_requests: int
    last_failure: str | None
    status: Status | None

@final
class MessageDiscovered:
    kind: Literal["message_discovered"]
    state: str
    index: int
    id: str
    thread_id: str
    labels: list[str]

@final
class MessageImported:
    kind: Literal["message_imported"]
    state: str
    index: int
    id: str
    thread_id: str
    labels: list[str]
    internal_date_ms: int
    blob: str
    size: int
    content: MessageContent | None

@final
class LabelsChanged:
    kind: Literal["labels_changed"]
    state: str
    index: int
    id: str
    thread_id: str
    added: list[str]
    removed: list[str]

@final
class OverlayChanged:
    kind: Literal["overlay_changed"]
    state: str
    index: int
    id: str
    thread_id: str
    labels: list[str]

@final
class MessageDeleted:
    kind: Literal["message_deleted"]
    state: str
    index: int
    id: str
    thread_id: str | None
    labels: list[str] | None

@final
class LabelDefinitionsChanged:
    kind: Literal["label_definitions_changed"]
    state: str
    index: int

@final
class FactsRefreshed:
    kind: Literal["facts_refreshed"]
    state: str
    index: int
    id: str
    thread_id: str
    content: MessageContent | None

@final
class DraftSaved:
    kind: Literal["draft_saved"]
    state: str
    index: int
    draft_id: str
    message_id: str
    thread_id: str
    origin: Literal["local", "remote"]

@final
class DraftRemoved:
    kind: Literal["draft_removed"]
    state: str
    index: int
    draft_id: str
    last_message_id: str
    reason: Literal["deleted", "gone", "send_unconfirmed"]

@final
class DraftSent:
    kind: Literal["draft_sent"]
    state: str
    index: int
    draft_id: str
    message_id: str
    thread_id: str

class Submission:
    key: str
    tracking_id: str
    state: Literal[
        "pending", "claimed", "sending", "confirming", "sent", "unknown", "refused", "canceled"
    ]
    send_at_ms: int
    confirmation_deadline_ms: int | None
    message_id: str | None
    thread_id: str | None
    refusal: str | None
    retry_at_ms: int | None

class SubmissionChanged:
    kind: Literal["submission_changed"]
    state: str
    index: int
    submission: Submission

class SendOutcome:
    submission: Submission
    run: RunOutcome

class ReplyPlan:
    subject: str
    to: list[Address]
    cc: list[Address]
    in_reply_to: str | None
    references: list[str]
    quote_text: str | None

class ForwardHeaders:
    from_: list[Address]
    date: str | None
    subject: str | None
    to: list[Address]
    cc: list[Address]

class ForwardPart:
    attachment: Attachment
    content_type_parameters: list[tuple[str, str]]
    part: str
    inline: bool

class ForwardPlan:
    subject: str
    references: list[str]
    original: ForwardHeaders
    quote_text: str | None
    html: str | None
    parts: list[ForwardPart]

def reply_plan(
    raw: bytes, own_addresses: Sequence[str] | None = None, *, all: bool = False
) -> ReplyPlan: ...
def forward_plan(raw: bytes) -> ForwardPlan: ...
def quote_plain(text: str) -> str: ...

class CannotUnsend(MailtideError):
    state: str

class SubmissionConflict(MailtideError): ...
class DuplicateTrackingId(MailtideError): ...
class SubmissionNotFound(MailtideError): ...

class OriginalUnavailable(MailtideError):
    reason: Literal["missing_original", "unreadable_part"]

class SendTooLarge(MailtideError):
    limit: int

Change = (
    MessageDiscovered
    | MessageImported
    | LabelsChanged
    | OverlayChanged
    | MessageDeleted
    | LabelDefinitionsChanged
    | FactsRefreshed
    | DraftSaved
    | DraftRemoved
    | DraftSent
    | SubmissionChanged
)

@final
class StateTooOld:
    kind: Literal["too_old"]
    oldest: str

@final
class ChangePage:
    """At most ``limit`` entries: whole commits, unless one alone is larger."""

    changes: list[Change]
    next: str  # opaque; inside a commit only when that commit is larger than limit
    has_more: bool

@final
class ConsumerCursor:
    """How far a named consumer acknowledged the feed."""

    name: str
    state: str  # the position, as changes() takes it
    seen_at_ms: int  # last ack, or the last compaction that found it caught up
    lost: bool  # behind the feed's floor: rebuild, then ack again

@final
class MessageContent:
    blob: str
    size: int
    internal_date_ms: int
    rfc822_message_id: str | None
    in_reply_to: str | None
    references: list[str]
    sender: str | None
    to: list[str]
    cc: list[str]
    subject: str | None
    snippet: str | None
    facts_version: int
    bcc: list[str]
    reply_to: list[str]
    sent_at_ms: int | None
    sent_at_offset_min: int | None
    sender_name: str | None
    sender_email: str | None
    list_id: str | None
    list_unsubscribe: list[str]
    one_click_unsubscribe: bool
    auto_submitted: str | None
    precedence: str | None
    tracking_id: str | None
    mailer: str | None
    user_agent: str | None
    custom_header_names: list[str]
    attachments: list[AttachmentInfo] | None
    attachment_count: int | None
    inline_count: int | None
    protocol_count: int | None
    has_attachment: bool | None

@final
class AttachmentInfo:
    part: str
    filename: str | None
    content_type: str
    size: int
    inline: bool
    disposition: str | None
    content_id: str | None

@final
class PartInfo:
    part: str | None
    role: Literal["text", "html", "attached", "inline", "protocol"]
    content_type: str
    filename: str | None
    size: int
    content_id: str | None
    charset: str | None
    container: str | None
    depth: int

@final
class FactsRefresh:
    examined: int
    refreshed: int
    unreadable: list[str]
    next: str | None

@final
class PartStream:
    size: int
    part: str
    @property
    def closed(self) -> bool: ...
    def close(self) -> None: ...
    def __aiter__(self) -> PartStream: ...
    def __anext__(self) -> Awaitable[bytes]: ...
    def __iter__(self) -> PartStream: ...
    def __next__(self) -> bytes: ...
    def __enter__(self) -> PartStream: ...
    def __exit__(self, *exc: object) -> Literal[False]: ...
    def __aenter__(self) -> Awaitable[PartStream]: ...
    def __aexit__(self, *exc: object) -> Awaitable[Literal[False]]: ...

@final
class MessageView:
    id: str
    thread_id: str
    labels: list[str]
    observed_labels: list[str]
    checkpoint: int | None
    unverified: bool
    pending_actions: int
    blocked_actions: int
    content: MessageContent | None

@final
class ThreadView:
    id: str
    messages: list[MessageView]
    labels: list[str]
    unread: bool
    latest: MessageView | None
    message_count: int
    draft_count: int
    awaiting_import: int
    participants: list[str]

@final
class LabelColor:
    """A label's colour: Gmail's text and background pair (``#rrggbb``)."""

    text: str
    background: str
    def __init__(self, text: str, background: str) -> None: ...

@final
class Label:
    id: str
    name: str
    kind: Literal["system", "user"]
    list_visibility: Literal["show", "show_if_unread", "hide"] | None
    message_visibility: Literal["show", "hide"] | None
    color: LabelColor | None
    parent_id: str | None

@final
class LabelUpdate:
    label: Label
    sublabels: list[Label]

@final
class LabelDeletion:
    deleted: list[str]
    already_gone: list[str]

ListVisibility = Literal["show", "show_if_unread", "hide"]
MessageVisibility = Literal["show", "hide"]

Action = Literal[
    "mark_read",
    "mark_unread",
    "star",
    "unstar",
    "mark_important",
    "mark_not_important",
    "archive",
    "move_to_inbox",
    "trash",
    "restore",
    "spam",
    "not_spam",
    "change_labels",
]
Priority = Literal["foreground", "live", "backfill"]

@final
class Notification:
    account: str
    history_id: int

@final
class Attachment:
    filename: str | None
    content_type: str
    content_id: str | None
    part: str | None
    data: bytes
    def __init__(
        self,
        content_type: str,
        data: bytes,
        *,
        filename: str | None = None,
        content_id: str | None = None,
    ) -> None: ...

@final
class Address:
    name: str | None
    email: str
    def __init__(self, email: str, name: str | None = None) -> None: ...

@final
class OutgoingMessage:
    """A message to compose. ``message_id`` and ``tracking_id`` left ``None``
    are minted at each compose and ``sent_at_ms`` left ``None`` is the time of
    the compose. Gmail replaces Message-ID and Date on every draft save and
    send; ``tracking_id`` (the ``X-Mailtide-Id`` header) survives both."""

    from_: Address
    sender: Address | None
    reply_to: list[Address]
    to: list[Address]
    cc: list[Address]
    bcc: list[Address]
    subject: str | None
    sent_at_ms: int | None
    message_id: str | None
    tracking_id: str | None
    in_reply_to: str | None
    references: list[str]
    headers: list[tuple[str, str]]
    text: str | None
    html: str | None
    inline: list[Attachment]
    attachments: list[Attachment]
    def __init__(
        self,
        from_: Address | str,
        *,
        sender: Address | str | None = None,
        reply_to: Sequence[Address | str] = (),
        to: Sequence[Address | str] = (),
        cc: Sequence[Address | str] = (),
        bcc: Sequence[Address | str] = (),
        subject: str | None = None,
        sent_at_ms: int | None = None,
        message_id: str | None = None,
        tracking_id: str | None = None,
        in_reply_to: str | None = None,
        references: Sequence[str] = (),
        headers: Sequence[tuple[str, str]] = (),
        text: str | None = None,
        html: str | None = None,
        inline: Sequence[Attachment] = (),
        attachments: Sequence[Attachment] = (),
    ) -> None: ...

@final
class ComposedMessage:
    raw: bytes
    message_id: str | None
    tracking_id: str | None
    recipients: list[str]

@final
class ParsedMessage:
    headers: list[tuple[str, str]]
    text: str | None
    html: str | None
    attachments: list[Attachment]

@final
class AccountHead:
    account: str
    phase: Literal["bootstrapping", "live", "reconciling", "blocked"]
    blocked: str | None
    epoch: int
    cursor: int | None
    watch_expiration_ms: int | None
    last_activity_ms: int | None
    cooldown_until_ms: int | None
    state: str
    generation: int
    has_pending_imports: bool

@final
class AccountStatus:
    account: str
    phase: Literal["bootstrapping", "live", "reconciling", "blocked"]
    blocked: str | None
    epoch: int
    cursor: int | None
    watch_expiration_ms: int | None
    last_activity_ms: int | None
    cooldown_until_ms: int | None
    state: str
    messages: int
    pending_imports: int
    unverified: int
    jobs_ready: int
    jobs_running: int
    jobs_blocked: int
    actions_pending: int
    actions_delivered: int
    actions_blocked: int

@final
class Progress:
    commits: int
    imported: int
    gmail_requests: int
    elapsed_ms: int

@final
class SchemaStatus:
    state: Literal["current", "behind", "ahead"]
    applied: int
    expected: int

@final
class Migration:
    version: int
    statements: list[str]

@final
class TrackResult:
    outcome: Literal["tracked", "already_tracked"]
    generation: int | None

@final
class DriftResult:
    message_id: str
    verdict: Literal["matches", "explained", "differs", "missing_in_gmail", "deferred", "failed"]
    reason: Literal["pending_actions", "unverified", "mirror_behind"] | None
    mirror_labels: list[str] | None
    gmail_labels: list[str] | None
    failure: str | None

@final
class NotifyResult:
    outcome: Literal["current", "ran", "unknown_account"]
    run: RunOutcome | None

@final
class ResumeResult:
    outcome: Literal["resumed", "not_blocked", "unknown"]
    phase: Literal["bootstrapping", "live", "reconciling"] | None
    jobs: int

@final
class PrioritiseResult:
    """What ``prioritise`` did with each distinct id, in request order."""

    queued: list[str]
    imported: list[str]
    unknown: list[str]
    blocked: list[str]
    over_limit: list[str]

@final
class PurgeOutcome:
    """One disposition per id. ``not_applied`` ids can be checked again."""

    purged: list[str]
    sent: list[str]
    refused: dict[
        str,
        Literal["not_in_mirror", "draft", "unverified", "not_in_trash_or_spam", "gmail_refused"],
    ]
    not_applied: list[str]
    retry_at_ms: int | None
    interrupted: str | None

@final
class EmptyOutcome:
    """Counts by disposition. ``remaining`` corresponds to ``not_applied``."""

    purged: int
    sent: int
    skipped: int
    remaining: int
    retry_at_ms: int | None
    interrupted: str | None

@final
class SearchHit:
    """A message Gmail's search matched, and what the mirror holds for it."""

    message_id: str
    thread_id: str
    state: Literal["imported", "not_imported", "unknown"]

@final
class SearchPage:
    """One page of ``search``: hits in Gmail's order, deleted ones left out."""

    hits: list[SearchHit]
    next_page_token: str | None
    estimate: int
    deleted: int
    mirror_state: str
    cursor: int | None
    phase: Literal["bootstrapping", "live", "reconciling", "blocked"]

@final
class ThreadHit:
    thread_id: str
    history_id: int | None

@final
class ThreadSearchPage:
    """One page of ``search_threads``."""

    hits: list[ThreadHit]
    next_page_token: str | None
    estimate: int
    mirror_state: str
    cursor: int | None
    phase: Literal["bootstrapping", "live", "reconciling", "blocked"]

@final
class ForgetResult:
    outcome: Literal["forgotten", "unknown"]
    messages: int
    blobs: int

@final
class Health:
    database: Literal["ok", "unavailable"]
    detail: str | None

@final
class DraftRef:
    draft_id: str
    message_id: str
    thread_id: str

@final
class DraftView:
    draft_id: str
    message_id: str
    thread_id: str
    tracking_id: str | None
    rfc822_message_id: str | None
    state: Literal["saved", "stale", "sending", "send_unconfirmed"]
    retry_after_ms: int | None

@final
class SentDraft:
    message_id: str
    thread_id: str

@final
class DraftContent:
    draft_id: str
    message_id: str
    thread_id: str
    raw: bytes

TokenSource = Callable[[str], tuple[str, int] | Awaitable[tuple[str, int]]]

@final
class Runner:
    """Internal: methods return asyncio futures; use ``mailtide.Runner``."""

    def __init__(
        self,
        config: Config,
        token_source: TokenSource,
        *,
        clock: Callable[[], int] | None = None,
    ) -> None: ...
    def migrate(self) -> Awaitable[None]: ...
    def schema(self) -> Awaitable[SchemaStatus]: ...
    def track(self, account: str) -> Awaitable[TrackResult]: ...
    def run(
        self,
        account: str,
        budget_s: float = 60.0,
        on_progress: Callable[[Progress], object] | None = None,
    ) -> Awaitable[RunOutcome]: ...
    def act(
        self,
        account: str,
        action: Action,
        *,
        message_ids: list[str] | None = None,
        thread_id: str | None = None,
        add_labels: list[str] = ...,
        remove_labels: list[str] = ...,
        destination: Literal["inbox", "archive"] = "inbox",
        budget_s: float = 30.0,
    ) -> Awaitable[RunOutcome]: ...
    def admit(
        self,
        account: str,
        action: Action,
        *,
        message_ids: list[str] | None = None,
        thread_id: str | None = None,
        add_labels: list[str] = ...,
        remove_labels: list[str] = ...,
        destination: Literal["inbox", "archive"] = "inbox",
    ) -> Awaitable[int]: ...
    def prioritise(self, account: str, message_ids: list[str]) -> Awaitable[PrioritiseResult]: ...
    def head(self, account: str) -> Awaitable[AccountHead | None]: ...
    def status(self, account: str) -> Awaitable[AccountStatus | None]: ...
    def accounts(self) -> Awaitable[list[str]]: ...
    def drift(
        self,
        account: str,
        message_ids: list[str] | None = None,
        budget_s: float = 120.0,
        *,
        sample: int = 50,
    ) -> Awaitable[list[DriftResult]]: ...
    def notify(
        self, account: str, history_id: int, budget_s: float = 60.0
    ) -> Awaitable[NotifyResult]: ...
    def resume(self, account: str) -> Awaitable[ResumeResult]: ...
    def forget(self, account: str) -> Awaitable[ForgetResult]: ...
    def health(self) -> Awaitable[Health]: ...
    def search(
        self,
        account: str,
        query: str,
        *,
        label_ids: Sequence[str] = ...,
        include_spam_trash: bool = False,
        limit: int = 100,
        page_token: str | None = None,
        priority: Priority = "foreground",
        budget_s: float = 10.0,
    ) -> Awaitable[SearchPage]: ...
    def search_threads(
        self,
        account: str,
        query: str,
        *,
        label_ids: Sequence[str] = ...,
        include_spam_trash: bool = False,
        limit: int = 100,
        page_token: str | None = None,
        priority: Priority = "foreground",
        budget_s: float = 10.0,
    ) -> Awaitable[ThreadSearchPage]: ...
    def purge(
        self,
        account: str,
        *,
        message_ids: list[str] | None = None,
        thread_id: str | None = None,
        anywhere: bool = False,
        budget_s: float = 30.0,
    ) -> Awaitable[PurgeOutcome]: ...
    def empty(
        self, account: str, bin: Literal["trash", "spam"], *, budget_s: float = 60.0
    ) -> Awaitable[EmptyOutcome]: ...
    def labels(self, account: str) -> Awaitable[list[Label]]: ...
    def create_label(
        self,
        account: str,
        name: str,
        *,
        list_visibility: ListVisibility = "show",
        message_visibility: MessageVisibility = "show",
        color: LabelColor | None = None,
        budget_s: float = 30.0,
    ) -> Awaitable[Label]: ...
    def update_label(
        self,
        account: str,
        label_id: str,
        *,
        name: str | None = None,
        list_visibility: ListVisibility | None = None,
        message_visibility: MessageVisibility | None = None,
        color: LabelColor | Literal["keep"] | None = "keep",
        sublabels: Literal["follow", "leave"] = "follow",
        budget_s: float = 30.0,
    ) -> Awaitable[LabelUpdate]: ...
    def delete_label(
        self,
        account: str,
        label_id: str,
        *,
        sublabels: Literal["refuse", "delete"] = "refuse",
        budget_s: float = 30.0,
    ) -> Awaitable[LabelDeletion]: ...
    def messages(self, account: str, message_ids: list[str]) -> Awaitable[list[MessageView]]: ...
    def threads(self, account: str, thread_ids: list[str]) -> Awaitable[list[ThreadView]]: ...
    def create_draft(
        self,
        account: str,
        raw: bytes,
        *,
        thread_id: str | None = None,
        budget_s: float = 60.0,
    ) -> Awaitable[DraftRef]: ...
    def update_draft(
        self,
        account: str,
        draft_id: str,
        raw: bytes,
        *,
        thread_id: str | None = None,
        if_message_id: str | None = None,
        budget_s: float = 60.0,
    ) -> Awaitable[DraftRef]: ...
    def delete_draft(
        self, account: str, draft_id: str, *, budget_s: float = 60.0
    ) -> Awaitable[Literal["deleted", "already_gone"]]: ...
    def submit(
        self,
        account: str,
        raw: bytes,
        *,
        key: str | None = None,
        thread_id: str | None = None,
        thread_of: str | None = None,
        send_at_ms: int | None = None,
    ) -> Awaitable[Submission]: ...
    def send(
        self,
        account: str,
        raw: bytes | None = None,
        *,
        draft_id: str | None = None,
        if_message_id: str | None = None,
        key: str | None = None,
        thread_id: str | None = None,
        thread_of: str | None = None,
        send_at_ms: int | None = None,
        budget_s: float = 60.0,
    ) -> Awaitable[SendOutcome | SentDraft]: ...
    def cancel_submission(self, account: str, key: str) -> Awaitable[Submission]: ...
    def submission(self, account: str, key: str) -> Awaitable[Submission | None]: ...
    def submissions(
        self,
        account: str,
        *,
        after: str | None = None,
        states: Sequence[str] = (),
        limit: int = 100,
    ) -> Awaitable[list[Submission]]: ...
    def submission_content(self, account: str, key: str) -> Awaitable[bytes | None]: ...
    def reply_plan(
        self, account: str, message_id: str, *, own_addresses: Sequence[str] = (), all: bool = False
    ) -> Awaitable[ReplyPlan]: ...
    def forward_plan(self, account: str, message_id: str) -> Awaitable[ForwardPlan]: ...
    def send_draft(
        self,
        account: str,
        draft_id: str,
        *,
        if_message_id: str | None = None,
        budget_s: float = 60.0,
    ) -> Awaitable[SentDraft]: ...
    def drafts(
        self, account: str, *, after: str | None = None, limit: int = 100
    ) -> Awaitable[list[DraftView]]: ...
    def draft(self, account: str, draft_id: str) -> Awaitable[DraftView | None]: ...
    def drafts_for_threads(
        self, account: str, thread_ids: list[str]
    ) -> Awaitable[list[DraftView]]: ...
    def read_draft(
        self,
        account: str,
        draft_id: str,
        *,
        fresh: bool = False,
        budget_s: float = 60.0,
    ) -> Awaitable[DraftContent]: ...
    def changes(
        self, account: str, since: str | None = None, limit: int = 500
    ) -> Awaitable[ChangePage | StateTooOld]: ...
    def compact(
        self, account: str, through: str | None = None, max_idle_s: float = 604_800.0
    ) -> Awaitable[int]: ...
    def ack(
        self, account: str, consumer: str, through: str
    ) -> Awaitable[ConsumerCursor | StateTooOld]: ...
    def consumers(self, account: str) -> Awaitable[list[ConsumerCursor]]: ...
    def drop_consumer(self, account: str, consumer: str) -> Awaitable[bool]: ...
    def message_ids(
        self, account: str, after: str | None = None, limit: int = 1000
    ) -> Awaitable[list[str]]: ...
    def read_blob(self, account: str, message_id: str) -> Awaitable[bytes]: ...
    def parts(self, account: str, message_id: str) -> Awaitable[list[PartInfo]]: ...
    def refresh_facts(
        self, account: str, after: str | None = None, limit: int = 1_000, budget_s: float = 60.0
    ) -> Awaitable[FactsRefresh]: ...
    def open_part(
        self, account: str, message_id: str, part: str, chunk_size: int = 262_144
    ) -> Awaitable[PartStream]: ...
    def read_part(
        self, account: str, message_id: str, part: str, max_bytes: int = 26_214_400
    ) -> Awaitable[bytes]: ...

@final
class BlockingRunner:
    def __init__(
        self,
        config: Config,
        token_source: TokenSource,
        *,
        clock: Callable[[], int] | None = None,
    ) -> None: ...
    def migrate(self) -> None: ...
    def schema(self) -> SchemaStatus: ...
    def track(self, account: str) -> TrackResult: ...
    def run(
        self,
        account: str,
        budget_s: float = 60.0,
        on_progress: Callable[[Progress], object] | None = None,
    ) -> RunOutcome: ...
    def act(
        self,
        account: str,
        action: Action,
        *,
        message_ids: list[str] | None = None,
        thread_id: str | None = None,
        add_labels: list[str] = ...,
        remove_labels: list[str] = ...,
        destination: Literal["inbox", "archive"] = "inbox",
        budget_s: float = 30.0,
    ) -> RunOutcome: ...
    def admit(
        self,
        account: str,
        action: Action,
        *,
        message_ids: list[str] | None = None,
        thread_id: str | None = None,
        add_labels: list[str] = ...,
        remove_labels: list[str] = ...,
        destination: Literal["inbox", "archive"] = "inbox",
    ) -> int: ...
    def prioritise(self, account: str, message_ids: list[str]) -> PrioritiseResult: ...
    def head(self, account: str) -> AccountHead | None: ...
    def status(self, account: str) -> AccountStatus | None: ...
    def accounts(self) -> list[str]: ...
    def drift(
        self,
        account: str,
        message_ids: list[str] | None = None,
        budget_s: float = 120.0,
        *,
        sample: int = 50,
    ) -> list[DriftResult]: ...
    def notify(self, account: str, history_id: int, budget_s: float = 60.0) -> NotifyResult: ...
    def resume(self, account: str) -> ResumeResult: ...
    def forget(self, account: str) -> ForgetResult: ...
    def health(self) -> Health: ...
    def search(
        self,
        account: str,
        query: str,
        *,
        label_ids: Sequence[str] = ...,
        include_spam_trash: bool = False,
        limit: int = 100,
        page_token: str | None = None,
        priority: Priority = "foreground",
        budget_s: float = 10.0,
    ) -> SearchPage: ...
    def search_threads(
        self,
        account: str,
        query: str,
        *,
        label_ids: Sequence[str] = ...,
        include_spam_trash: bool = False,
        limit: int = 100,
        page_token: str | None = None,
        priority: Priority = "foreground",
        budget_s: float = 10.0,
    ) -> ThreadSearchPage: ...
    def purge(
        self,
        account: str,
        *,
        message_ids: list[str] | None = None,
        thread_id: str | None = None,
        anywhere: bool = False,
        budget_s: float = 30.0,
    ) -> PurgeOutcome: ...
    def empty(
        self, account: str, bin: Literal["trash", "spam"], *, budget_s: float = 60.0
    ) -> EmptyOutcome: ...
    def labels(self, account: str) -> list[Label]: ...
    def create_label(
        self,
        account: str,
        name: str,
        *,
        list_visibility: ListVisibility = "show",
        message_visibility: MessageVisibility = "show",
        color: LabelColor | None = None,
        budget_s: float = 30.0,
    ) -> Label: ...
    def update_label(
        self,
        account: str,
        label_id: str,
        *,
        name: str | None = None,
        list_visibility: ListVisibility | None = None,
        message_visibility: MessageVisibility | None = None,
        color: LabelColor | Literal["keep"] | None = "keep",
        sublabels: Literal["follow", "leave"] = "follow",
        budget_s: float = 30.0,
    ) -> LabelUpdate: ...
    def delete_label(
        self,
        account: str,
        label_id: str,
        *,
        sublabels: Literal["refuse", "delete"] = "refuse",
        budget_s: float = 30.0,
    ) -> LabelDeletion: ...
    def messages(self, account: str, message_ids: list[str]) -> list[MessageView]: ...
    def threads(self, account: str, thread_ids: list[str]) -> list[ThreadView]: ...
    def create_draft(
        self,
        account: str,
        raw: bytes,
        *,
        thread_id: str | None = None,
        budget_s: float = 60.0,
    ) -> DraftRef: ...
    def update_draft(
        self,
        account: str,
        draft_id: str,
        raw: bytes,
        *,
        thread_id: str | None = None,
        if_message_id: str | None = None,
        budget_s: float = 60.0,
    ) -> DraftRef: ...
    def delete_draft(
        self, account: str, draft_id: str, *, budget_s: float = 60.0
    ) -> Literal["deleted", "already_gone"]: ...
    def submit(
        self,
        account: str,
        raw: bytes,
        *,
        key: str | None = None,
        thread_id: str | None = None,
        thread_of: str | None = None,
        send_at_ms: int | None = None,
    ) -> Submission: ...
    def send(
        self,
        account: str,
        raw: bytes | None = None,
        *,
        draft_id: str | None = None,
        if_message_id: str | None = None,
        key: str | None = None,
        thread_id: str | None = None,
        thread_of: str | None = None,
        send_at_ms: int | None = None,
        budget_s: float = 60.0,
    ) -> SendOutcome | SentDraft: ...
    def cancel_submission(self, account: str, key: str) -> Submission: ...
    def submission(self, account: str, key: str) -> Submission | None: ...
    def submissions(
        self,
        account: str,
        *,
        after: str | None = None,
        states: Sequence[str] = (),
        limit: int = 100,
    ) -> list[Submission]: ...
    def submission_content(self, account: str, key: str) -> bytes | None: ...
    def reply_plan(
        self, account: str, message_id: str, *, own_addresses: Sequence[str] = (), all: bool = False
    ) -> ReplyPlan: ...
    def forward_plan(self, account: str, message_id: str) -> ForwardPlan: ...
    def send_draft(
        self,
        account: str,
        draft_id: str,
        *,
        if_message_id: str | None = None,
        budget_s: float = 60.0,
    ) -> SentDraft: ...
    def drafts(
        self, account: str, *, after: str | None = None, limit: int = 100
    ) -> list[DraftView]: ...
    def draft(self, account: str, draft_id: str) -> DraftView | None: ...
    def drafts_for_threads(self, account: str, thread_ids: list[str]) -> list[DraftView]: ...
    def read_draft(
        self,
        account: str,
        draft_id: str,
        *,
        fresh: bool = False,
        budget_s: float = 60.0,
    ) -> DraftContent: ...
    def changes(
        self, account: str, since: str | None = None, limit: int = 500
    ) -> ChangePage | StateTooOld: ...
    def compact(
        self, account: str, through: str | None = None, max_idle_s: float = 604_800.0
    ) -> int: ...
    def ack(self, account: str, consumer: str, through: str) -> ConsumerCursor | StateTooOld: ...
    def consumers(self, account: str) -> list[ConsumerCursor]: ...
    def drop_consumer(self, account: str, consumer: str) -> bool: ...
    def message_ids(
        self, account: str, after: str | None = None, limit: int = 1000
    ) -> list[str]: ...
    def read_blob(self, account: str, message_id: str) -> bytes: ...
    def parts(self, account: str, message_id: str) -> list[PartInfo]: ...
    def refresh_facts(
        self, account: str, after: str | None = None, limit: int = 1_000, budget_s: float = 60.0
    ) -> FactsRefresh: ...
    def open_part(
        self, account: str, message_id: str, part: str, chunk_size: int = 262_144
    ) -> PartStream: ...
    def read_part(
        self, account: str, message_id: str, part: str, max_bytes: int = 26_214_400
    ) -> bytes: ...

def version() -> str: ...
def migrations(dialect: Literal["sqlite", "postgres"] | None = None) -> list[Migration]: ...
def verify_push(
    authorization: str,
    body: bytes,
    jwks: bytes,
    audience: str,
    service_account: str,
    now_ms: int | None = None,
) -> Notification: ...
def parse_message(raw: bytes) -> ParsedMessage: ...
def compose_message(
    message: OutgoingMessage,
    *,
    purpose: Literal["send", "draft"] = "send",
    max_bytes: int | None = None,
) -> ComposedMessage: ...
def new_message_id(sender: str) -> str: ...
def new_tracking_id() -> str: ...
def tracking_id(raw: bytes) -> str | None: ...
def parse_addresses(value: str) -> list[Address]: ...
def search_literal(text: str) -> str: ...
def search_by_message_id(message_id: str) -> str: ...
def decode_header(value: str) -> str: ...

class FakeGmailServer:
    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        state_path: str | None = None,
        push_url: str | None = None,
        push_debounce_ms: int = 150,
    ) -> None: ...
    @property
    def origin(self) -> str: ...
    @property
    def port(self) -> int: ...
    def close(self) -> None: ...
    def __enter__(self) -> FakeGmailServer: ...
    def __exit__(
        self,
        exc_type: object | None,
        exc: object | None,
        tb: object | None,
    ) -> None: ...
