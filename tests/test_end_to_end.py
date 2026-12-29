"""BlockingRunner (reqwest, SQLite, blob store) against a fake Gmail over HTTP."""

import base64
import dataclasses
import logging
import sys
import sysconfig
import threading
from concurrent.futures import ThreadPoolExecutor

import mailtide
import pytest
from conftest import make_config, tokens
from fake_gmail import Mailbox
from mailtide.config import Log
from mailtide.testing import ManualClock

ACCOUNT = "alice@example.com"
PREFIX = "/gmail/v1/users/me/"


def test_bootstrap_import_and_follow(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX", "UNREAD"])
    mailbox.add("m2", [])
    runner = mailtide.BlockingRunner(make_config(origin), tokens)
    runner.migrate()
    runner.track("alice@example.com")

    outcome = runner.run(ACCOUNT, budget_s=30)
    assert outcome.stop == "idle", outcome.blocked
    assert outcome.status is not None and outcome.status.phase == "live"
    assert outcome.imported == 2
    raw = runner.read_blob(ACCOUNT, "m2")
    parsed = mailtide.parse_message(raw)
    assert parsed.text is not None and parsed.text.strip() == "Body of m2"

    page = runner.changes(ACCOUNT)
    assert isinstance(page, mailtide.ChangePage)
    assert page.changes
    mailbox.add("m3", ["INBOX"])
    outcome = runner.run(ACCOUNT, budget_s=30)
    assert outcome.stop == "idle"
    assert outcome.cursor_after == 3
    assert outcome.imported == 1
    later = runner.changes(ACCOUNT, since=page.next)
    assert isinstance(later, mailtide.ChangePage)
    imported = [c for c in later.changes if isinstance(c, mailtide.MessageImported)]
    assert [c.id for c in imported] == ["m3"]


def test_actions_overlay_deliver_and_settle(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX", "UNREAD"])
    runner = mailtide.BlockingRunner(make_config(origin, confirm_timeout_s=0), tokens)
    runner.migrate()
    runner.track("alice@example.com")
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"

    outcome = runner.act(ACCOUNT, "archive", message_ids=["m1"])
    assert outcome.stop == "idle", outcome.blocked
    assert mailbox.messages["m1"]["labels"] == ["UNREAD"]
    [view] = runner.messages(ACCOUNT, ["m1"])
    assert view.labels == ["UNREAD"]
    assert view.content is not None and view.content.subject == "Message m1"

    runner.act(ACCOUNT, "mark_read", thread_id="t-m1")
    assert mailbox.messages["m1"]["labels"] == []
    runner.run(ACCOUNT, budget_s=30)
    [view] = runner.messages(ACCOUNT, ["m1"])
    assert view.labels == [] and view.observed_labels == []
    assert view.pending_actions == 0

    with pytest.raises(ValueError):
        runner.act(ACCOUNT, "explode", message_ids=["m1"])  # ty: ignore[invalid-argument-type]


def gil_disabled_build() -> bool:
    return bool(sysconfig.get_config_var("Py_GIL_DISABLED"))


def test_free_threaded_import_keeps_the_gil_disabled() -> None:
    if not gil_disabled_build():
        pytest.skip("GIL build")
    is_gil_enabled = getattr(sys, "_is_gil_enabled", None)
    assert is_gil_enabled is not None and not is_gil_enabled()


def test_concurrent_use_from_many_threads(gmail: tuple[Mailbox, str]) -> None:
    """Hammer one Runner from many threads (no GIL on free-threaded builds)."""
    mailbox, origin = gmail
    ids = [f"m{i}" for i in range(24)]
    for mid in ids:
        mailbox.add(mid, ["INBOX", "UNREAD"])
    runner = mailtide.BlockingRunner(make_config(origin, confirm_timeout_s=0), tokens)
    runner.migrate()
    runner.track("alice@example.com")

    # Racing runs of one account: the store fences them; the newest wins.
    with ThreadPoolExecutor(max_workers=8) as pool:
        stops = list(pool.map(lambda _: runner.run(ACCOUNT, budget_s=30).stop, range(8)))
    assert set(stops) <= {"idle", "superseded"}, stops
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"
    assert len(runner.messages(ACCOUNT, ids)) == len(ids)

    archived = ids[:12]

    def act(mid: str) -> str:
        return runner.act(ACCOUNT, "archive", message_ids=[mid], budget_s=30).stop

    def read(mid: str) -> int:
        views = runner.messages(ACCOUNT, ids)
        runner.changes(ACCOUNT)
        parsed = mailtide.parse_message(runner.read_blob(ACCOUNT, mid))
        assert parsed.text is not None and mid in parsed.text
        return len(views)

    with ThreadPoolExecutor(max_workers=12) as pool:
        acts = [pool.submit(act, mid) for mid in archived]
        reads = [pool.submit(read, mid) for mid in ids[12:]]
        assert all(f.result() in {"idle", "superseded"} for f in acts)
        assert all(f.result() == len(ids) for f in reads)

    # Superseded runs left work for the next one: run until settled.
    views: dict[str, mailtide.MessageView] = {}
    for _ in range(5):
        assert runner.run(ACCOUNT, budget_s=30).stop == "idle"
        views = {v.id: v for v in runner.messages(ACCOUNT, ids)}
        if all(v.pending_actions == 0 for v in views.values()):
            break
    assert all(v.pending_actions == 0 for v in views.values())
    for mid in archived:
        assert "INBOX" not in mailbox.messages[mid]["labels"], mid
        assert "INBOX" not in views[mid].labels, mid
    for mid in ids[12:]:
        assert views[mid].labels == ["INBOX", "UNREAD"], mid
    _assert_gil_stays_disabled()


def _assert_gil_stays_disabled() -> None:
    if gil_disabled_build():
        is_gil_enabled = getattr(sys, "_is_gil_enabled", None)
        assert is_gil_enabled is not None and not is_gil_enabled()


def _outgoing(token: str | None = None, body: str = "Hello\r\n") -> bytes:
    return (
        f"From: {ACCOUNT}\r\nTo: Bob <bob@example.com>\r\nSubject: Thread test\r\n"
        f"X-Mailtide-Id: {token or mailtide.new_tracking_id()}\r\n"
        "Message-ID: <client@example.com>\r\n\r\n"
        f"{body}"
    ).encode()


def test_concurrent_submit_and_cancel_submission(gmail: tuple[Mailbox, str]) -> None:
    """Concurrent submit, idempotent replay, cancel_submission, and queue reads."""
    mailbox, origin = gmail
    clock = ManualClock()
    runner = mailtide.BlockingRunner(make_config(origin), tokens, clock=clock)
    runner.migrate()
    runner.track(ACCOUNT)
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"

    due_ms = clock() + 60_000
    distinct = [(f"sub-{i}", _outgoing(body=f"Body {i}\r\n")) for i in range(8)]
    shared_raw = _outgoing(body="Shared\r\n")

    submit_barrier = threading.Barrier(len(distinct) + 4)

    def do_submit(key: str, raw: bytes) -> mailtide.Submission:
        submit_barrier.wait(timeout=5.0)
        return runner.submit(ACCOUNT, raw, key=key, send_at_ms=due_ms)

    with ThreadPoolExecutor(max_workers=12) as pool:
        distinct_futs = [pool.submit(do_submit, key, raw) for key, raw in distinct]
        shared_futs = [pool.submit(do_submit, "shared-key", shared_raw) for _ in range(4)]
        distinct_rows = [f.result() for f in distinct_futs]
        shared_rows = [f.result() for f in shared_futs]

    assert all(row.state == "pending" for row in distinct_rows)
    assert len({row.tracking_id for row in shared_rows}) == 1
    assert all(row.key == "shared-key" and row.state == "pending" for row in shared_rows)

    # Race two cancellations per key against concurrent queue/content reads.
    cancel_keys = [key for key, _ in distinct[:4]]
    cancel_barrier = threading.Barrier(len(cancel_keys) * 2 + 2)

    def do_cancel(key: str) -> mailtide.Submission:
        cancel_barrier.wait(timeout=5.0)
        return runner.cancel_submission(ACCOUNT, key)

    def do_reads(_idx: int) -> int:
        cancel_barrier.wait(timeout=5.0)
        listed = runner.submissions(ACCOUNT)
        assert runner.submission_content(ACCOUNT, "shared-key") == shared_raw
        return len(listed)

    with ThreadPoolExecutor(max_workers=10) as pool:
        cancel_futs = [pool.submit(do_cancel, key) for key in cancel_keys for _ in range(2)]
        read_futs = [pool.submit(do_reads, i) for i in range(2)]
        canceled = [f.result() for f in cancel_futs]
        read_counts = [f.result() for f in read_futs]

    assert all(row.state == "canceled" for row in canceled)
    assert all(count == len(distinct) + 1 for count in read_counts)

    # Advance past send_at_ms: only the uncanceled submissions are sent.
    clock.advance(61)
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"
    assert mailbox.send_calls == len(distinct) - len(cancel_keys) + 1
    for key in cancel_keys:
        row = runner.submission(ACCOUNT, key)
        assert row is not None and row.state == "canceled"
    for key, _ in distinct[4:]:
        row = runner.submission(ACCOUNT, key)
        assert row is not None and row.state == "sent"
    _assert_gil_stays_disabled()


def test_concurrent_draft_create_and_send(gmail: tuple[Mailbox, str]) -> None:
    """Concurrent create_draft and racing send_draft maintain at-most-once delivery."""
    mailbox, origin = gmail
    clock = ManualClock()
    runner = mailtide.BlockingRunner(make_config(origin), tokens, clock=clock)
    runner.migrate()
    runner.track(ACCOUNT)
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"

    create_barrier = threading.Barrier(8)

    def do_create(idx: int) -> mailtide.DraftRef:
        create_barrier.wait(timeout=5.0)
        return runner.create_draft(ACCOUNT, _outgoing(body=f"Draft {idx}\r\n"))

    with ThreadPoolExecutor(max_workers=8) as pool:
        created = list(pool.map(do_create, range(8)))

    assert len({d.draft_id for d in created}) == 8
    assert len(runner.drafts(ACCOUNT)) == 8

    # 6 threads race send_draft on created[0] while 4 threads send distinct drafts
    # and 2 threads read the draft list concurrently.
    contested = created[0]
    solo = created[1:5]
    send_barrier = threading.Barrier(6 + len(solo) + 2)

    def race_contested(_idx: int) -> mailtide.SentDraft | str:
        send_barrier.wait(timeout=5.0)
        try:
            return runner.send_draft(ACCOUNT, contested.draft_id)
        except mailtide.SendInProgress:
            return "in_progress"
        except mailtide.DraftNotFound:
            return "not_found"

    def send_solo(draft_id: str) -> mailtide.SentDraft:
        send_barrier.wait(timeout=5.0)
        return runner.send_draft(ACCOUNT, draft_id)

    def read_drafts(_idx: int) -> int:
        send_barrier.wait(timeout=5.0)
        return len(runner.drafts(ACCOUNT))

    with ThreadPoolExecutor(max_workers=12) as pool:
        contested_futs = [pool.submit(race_contested, i) for i in range(6)]
        solo_futs = [pool.submit(send_solo, d.draft_id) for d in solo]
        read_futs = [pool.submit(read_drafts, i) for i in range(2)]
        contested_results = [f.result() for f in contested_futs]
        solo_results = [f.result() for f in solo_futs]
        assert all(isinstance(f.result(), int) for f in read_futs)

    winners = [r for r in contested_results if isinstance(r, mailtide.SentDraft)]
    assert len(winners) == 1, contested_results
    assert all(isinstance(r, mailtide.SentDraft) for r in solo_results)
    assert len(runner.drafts(ACCOUNT)) == 3
    sent_messages = [mid for mid, msg in mailbox.messages.items() if "SENT" in msg["labels"]]
    assert len(sent_messages) == 1 + len(solo)
    _assert_gil_stays_disabled()


def test_concurrent_purge(gmail: tuple[Mailbox, str]) -> None:
    """Overlapping multi-threaded purge calls permanently delete trash without
    touching inbox mail or crashing on concurrent deletion races."""
    mailbox, origin = gmail
    trash_ids = [f"t{i}" for i in range(16)]
    for mid in trash_ids:
        mailbox.add(mid, ["TRASH"])
    mailbox.add("i0", ["INBOX"])
    mailbox.add("i1", ["INBOX"])

    config = dataclasses.replace(make_config(origin), purge="trash_and_spam")
    runner = mailtide.BlockingRunner(config, tokens)
    runner.migrate()
    runner.track(ACCOUNT)
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"

    # Build 8 overlapping slices covering all trash_ids plus non-trash i0.
    batches = [trash_ids[i : i + 4] + ["i0"] for i in range(0, 16, 2)]
    barrier = threading.Barrier(len(batches))

    def do_purge(ids: list[str]) -> mailtide.PurgeOutcome:
        barrier.wait(timeout=5.0)
        return runner.purge(ACCOUNT, message_ids=ids)

    with ThreadPoolExecutor(max_workers=len(batches)) as pool:
        outcomes = list(pool.map(do_purge, batches))

    purged_union = {mid for outcome in outcomes for mid in outcome.purged}
    assert purged_union == set(trash_ids)
    for outcome in outcomes:
        assert outcome.refused.get("i0") == "not_in_trash_or_spam"
        assert set(outcome.refused.values()) <= {"not_in_trash_or_spam", "not_in_mirror"}
        assert outcome.not_applied == []
    assert sorted(mailbox.messages) == ["i0", "i1"]
    assert sorted(runner.message_ids(ACCOUNT)) == ["i0", "i1"]
    _assert_gil_stays_disabled()


def test_concurrent_part_stream_next_racing_close(gmail: tuple[Mailbox, str]) -> None:
    """PartStream next() racing close() from multiple threads never deadlocks or
    corrupts stream state."""
    mailbox, origin = gmail
    payload = bytes(range(256)) * 128  # 32 KiB
    encoded = base64.b64encode(payload)
    raw = (
        f"From: {ACCOUNT}\r\nSubject: Big attachment\r\n"
        'Content-Type: multipart/mixed; boundary="b"\r\n\r\n'
        "--b\r\nContent-Type: text/plain\r\n\r\nBody\r\n"
        '--b\r\nContent-Type: application/octet-stream; name="blob.bin"\r\n'
        'Content-Disposition: attachment; filename="blob.bin"\r\n'
        "Content-Transfer-Encoding: base64\r\n\r\n" + encoded.decode() + "\r\n--b--\r\n"
    ).encode()
    mailbox.add("m1", ["INBOX"], raw=raw)
    runner = mailtide.BlockingRunner(make_config(origin), tokens)
    runner.migrate()
    runner.track(ACCOUNT)
    assert runner.run(ACCOUNT, budget_s=30).stop == "idle"
    [view] = runner.messages(ACCOUNT, ["m1"])
    assert view.content is not None and view.content.attachments is not None
    part = view.content.attachments[0].part

    for _ in range(16):
        stream = runner.open_part(ACCOUNT, "m1", part, chunk_size=128)
        barrier = threading.Barrier(3)

        def read_loop(s: mailtide.PartStream = stream, b: threading.Barrier = barrier) -> bytes:
            b.wait(timeout=5.0)
            chunks: list[bytes] = []
            while True:
                try:
                    chunks.append(next(s))
                except StopIteration:
                    break
                except mailtide.MailtideError as exc:
                    assert "another read of this part stream is in progress" in str(exc)
            return b"".join(chunks)

        def close_soon(s: mailtide.PartStream = stream, b: threading.Barrier = barrier) -> None:
            b.wait(timeout=5.0)
            s.close()

        with ThreadPoolExecutor(max_workers=3) as pool:
            r1 = pool.submit(read_loop)
            r2 = pool.submit(read_loop)
            closer = pool.submit(close_soon)
            b1, b2 = r1.result(), r2.result()
            closer.result()

        assert stream.closed
        assert len(b1) + len(b2) <= len(payload)
        with pytest.raises(StopIteration):
            next(stream)
    _assert_gil_stays_disabled()


def test_concurrent_logbridge_burst_and_drop_overflow(gmail: tuple[Mailbox, str]) -> None:
    """Multi-threaded log bursts overfill the bounded logbridge queue without
    blocking callers, and the drain thread reports the dropped event count."""
    _, origin = gmail
    entered = threading.Event()
    release = threading.Event()
    dropped_seen = threading.Event()
    records: list[logging.LogRecord] = []
    records_lock = threading.Lock()

    class GateHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if not entered.is_set():
                entered.set()
                release.wait(timeout=30.0)
            with records_lock:
                records.append(record)
            if "mailtide dropped" in record.getMessage():
                dropped_seen.set()

    logger = logging.getLogger("mailtide.burst_overflow")
    handler = GateHandler(level=logging.DEBUG)
    null_handler = logging.NullHandler()
    logger.addHandler(null_handler)
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    try:
        fail_clock = threading.Event()

        def flaky_clock() -> int:
            if fail_clock.is_set():
                raise RuntimeError("burst")
            return 1_700_000_000_000

        config = dataclasses.replace(
            make_config(origin),
            log=Log(level="warning", logger="mailtide.burst_overflow"),
        )
        runner = mailtide.BlockingRunner(config, tokens, clock=flaky_clock)
        runner.migrate()
        runner.track(ACCOUNT)
        assert runner.run(ACCOUNT, budget_s=30).stop == "idle"

        # First warning parks the drain thread inside GateHandler.emit so the
        # 4096-entry channel fills cleanly under concurrent load.
        fail_clock.set()
        runner.compact(ACCOUNT, max_idle_s=0)
        assert entered.wait(timeout=5.0), "drain thread never entered handler"

        barrier = threading.Barrier(8)

        def flood(_idx: int) -> None:
            barrier.wait(timeout=5.0)
            for _ in range(700):
                runner.compact(ACCOUNT, max_idle_s=0)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(flood, range(8)))

        release.set()
        assert dropped_seen.wait(timeout=5.0), "logbridge never reported dropped events"
        with records_lock:
            drop_records = [r for r in records if "mailtide dropped" in r.getMessage()]
        assert drop_records and all(r.levelno == logging.WARNING for r in drop_records)
        _assert_gil_stays_disabled()
    finally:
        release.set()
        logger.removeHandler(handler)
