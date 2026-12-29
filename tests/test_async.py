"""The async Runner: awaitables on asyncio, cancellation, async token sources."""

import asyncio
import dataclasses
import sys
import sysconfig
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any

import mailtide
import pytest
from conftest import make_config
from fake_gmail import Mailbox
from mailtide.config import Quota
from mailtide.testing import ManualClock, _LoopbackHTTPServer, handler_for

ACCOUNT = "alice@example.com"


def tokens(account: str) -> tuple[str, int]:
    return ("test-token", 2**62)


def runner(origin: str, token_source=tokens) -> mailtide.Runner:
    return mailtide.Runner(make_config(origin, confirm_timeout_s=0), token_source)


def _outgoing(token: str | None = None, body: str = "Hello\r\n") -> bytes:
    return (
        f"From: {ACCOUNT}\r\nTo: Bob <bob@example.com>\r\nSubject: Async test\r\n"
        f"X-Mailtide-Id: {token or mailtide.new_tracking_id()}\r\n"
        "Message-ID: <client@example.com>\r\n\r\n"
        f"{body}"
    ).encode()


class _RequestHold:
    """Explicit server-side synchronization for one matching HTTP request."""

    def __init__(
        self, predicate: Callable[[str, str], bool], *, abort_after_release: bool = True
    ) -> None:
        self._predicate = predicate
        self._abort_after_release = abort_after_release
        self._lock = threading.Lock()
        self._triggered = False
        self.arrived = threading.Event()
        self.release = threading.Event()

    def intercept(self, method: str, path: str) -> bool:
        with self._lock:
            if self._triggered or not self._predicate(method, path):
                return False
            self._triggered = True
        self.arrived.set()
        self.release.wait(timeout=10.0)
        return self._abort_after_release


@contextmanager
def _gated_gmail(hold: _RequestHold) -> Generator[tuple[Mailbox, str], None, None]:
    """Fake Gmail HTTP server that pauses the first request matching `hold`."""
    mailbox = Mailbox()
    handler_cls = handler_for(mailbox)
    handler_any: Any = handler_cls
    orig_dispatch = handler_any._dispatch

    def gated_dispatch(self: Any, method: str, *, has_body: bool) -> None:
        if hold.intercept(method, self.path):
            self.close_connection = True
            return
        orig_dispatch(self, method, has_body=has_body)

    handler_any._dispatch = gated_dispatch
    server = _LoopbackHTTPServer(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield mailbox, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        hold.release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_methods_are_awaitable(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX", "UNREAD"])
    mailbox.add("m2", [])

    async def main() -> None:
        r = runner(origin)
        await r.migrate()
        await r.track("alice@example.com")
        outcome = await r.run(ACCOUNT, budget_s=30)
        assert outcome.stop == "idle", outcome.blocked
        assert outcome.imported == 2
        raw = await r.read_blob(ACCOUNT, "m2")
        assert isinstance(raw, bytes)
        parsed = mailtide.parse_message(raw)
        assert parsed.text is not None and parsed.text.strip() == "Body of m2"
        page = await r.changes(ACCOUNT)
        assert isinstance(page, mailtide.ChangePage)
        assert page.changes and not page.has_more

        acted = await r.act(ACCOUNT, "archive", message_ids=["m1"])
        assert acted.admitted == 1
        assert mailbox.messages["m1"]["labels"] == ["UNREAD"]
        await r.run(ACCOUNT, budget_s=30)
        [view] = await r.messages(ACCOUNT, ["m1"])
        assert view.labels == ["UNREAD"] and view.pending_actions == 0

    asyncio.run(main())


def test_cancelling_a_run_stops_it_and_releases_its_quota(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])

    async def main() -> None:
        r = runner(origin)
        await r.migrate()
        await r.track("alice@example.com")
        mailbox.delay_s = 3.0  # Gmail hangs: the run is stuck in a request
        task = asyncio.create_task(r.run(ACCOUNT, budget_s=60))
        await asyncio.sleep(0.5)
        started = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert time.monotonic() - started < 1.0, "cancellation must not wait for Gmail"

        # The abandoned request gave its quota lease back, and nothing is
        # half-done: a later run completes normally.
        mailbox.delay_s = 0.0
        outcome = await r.run(ACCOUNT, budget_s=30)
        assert outcome.stop == "idle", outcome.blocked
        assert len(await r.messages(ACCOUNT, ["m1"])) == 1

    asyncio.run(main())


def test_timeouts_compose_with_asyncio(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])

    async def main() -> None:
        r = runner(origin)
        await r.migrate()
        await r.track("alice@example.com")
        mailbox.delay_s = 3.0
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):
                await r.run(ACCOUNT, budget_s=60)

    asyncio.run(main())


def test_async_token_sources_are_awaited_on_the_callers_loop(
    gmail: tuple[Mailbox, str],
) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])
    seen_loops: list[asyncio.AbstractEventLoop] = []

    async def mint(account: str) -> tuple[str, int]:
        seen_loops.append(asyncio.get_running_loop())
        await asyncio.sleep(0)
        return ("test-token", 2**62)

    async def main() -> None:
        r = runner(origin, mint)
        await r.migrate()
        await r.track("alice@example.com")
        outcome = await r.run(ACCOUNT, budget_s=30)
        assert outcome.stop == "idle", outcome.blocked
        assert seen_loops and all(loop is asyncio.get_running_loop() for loop in seen_loops)

    asyncio.run(main())


def test_a_block_is_durable_and_stops_calling_the_token_source() -> None:
    calls: list[str] = []

    def revoked(account: str) -> tuple[str, int]:
        calls.append(account)
        raise mailtide.DelegationRevoked(f"{account} revoked")

    async def main() -> None:
        r = mailtide.Runner(make_config(), revoked)
        await r.migrate()
        await r.track("alice@example.com")
        first = await r.run(ACCOUNT, budget_s=10)
        assert first.stop == "blocked"
        assert first.commits >= 1, "the block itself must be committed"
        before = len(calls)
        second = await r.run(ACCOUNT, budget_s=10)
        assert second.stop == "blocked"
        assert len(calls) == before, "a blocked account must not mint tokens"

    asyncio.run(main())


def test_many_concurrent_awaits_on_one_loop(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    ids = [f"m{i}" for i in range(16)]
    for mid in ids:
        mailbox.add(mid, ["INBOX", "UNREAD"])

    async def main() -> None:
        r = runner(origin)
        await r.migrate()
        await r.track("alice@example.com")
        stops = await asyncio.gather(*(r.run(ACCOUNT, budget_s=30) for _ in range(6)))
        assert {o.stop for o in stops} <= {"idle", "superseded"}
        assert (await r.run(ACCOUNT, budget_s=30)).stop == "idle"
        results = await asyncio.gather(
            *(r.act(ACCOUNT, "mark_read", message_ids=[mid]) for mid in ids[:8]),
            *(r.messages(ACCOUNT, ids) for _ in range(8)),
            *(r.read_blob(ACCOUNT, mid) for mid in ids),
        )
        assert all(isinstance(blob, bytes) for blob in results[16:])
        views: dict[str, mailtide.MessageView] = {}
        for _ in range(5):
            assert (await r.run(ACCOUNT, budget_s=30)).stop == "idle"
            views = {v.id: v for v in await r.messages(ACCOUNT, ids)}
            if all(v.pending_actions == 0 for v in views.values()):
                break
        assert all(v.pending_actions == 0 for v in views.values())
        for mid in ids[:8]:
            assert views[mid].labels == ["INBOX"], mid
            assert mailbox.messages[mid]["labels"] == ["INBOX"], mid
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            is_gil_enabled = getattr(sys, "_is_gil_enabled", None)
            assert is_gil_enabled is not None and not is_gil_enabled()

    asyncio.run(main())


class _CountingClock:
    """ManualClock wrapper that notifies when its call count reaches a target."""

    def __init__(self, inner: ManualClock) -> None:
        self._inner = inner
        self._lock = threading.Lock()
        self._calls = 0
        self._waiter: tuple[int, asyncio.AbstractEventLoop, asyncio.Event] | None = None

    def count(self) -> int:
        with self._lock:
            return self._calls

    def __call__(self) -> int:
        with self._lock:
            self._calls += 1
            calls = self._calls
            waiter = self._waiter
            if waiter is not None and calls >= waiter[0]:
                self._waiter = None
                waiter[1].call_soon_threadsafe(waiter[2].set)
        return self._inner()

    async def wait_for_calls(self, target: int, *, timeout: float = 5.0) -> None:
        event = asyncio.Event()
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._calls >= target:
                return
            self._waiter = (target, loop, event)
        await asyncio.wait_for(event.wait(), timeout=timeout)


def test_cancelling_in_flight_send_releases_quota_and_avoids_duplicate() -> None:
    hold = _RequestHold(lambda method, path: method == "POST" and path.endswith("/messages/send"))
    with _gated_gmail(hold) as (mailbox, origin):
        clock = ManualClock()

        async def main() -> None:
            config = dataclasses.replace(
                make_config(origin),
                quota=Quota(account_concurrency=1, project_concurrency=1),
            )
            r = mailtide.Runner(config, tokens, clock=clock)
            await r.migrate()
            await r.track(ACCOUNT)
            assert (await r.run(ACCOUNT, budget_s=30)).stop == "idle"

            task = asyncio.create_task(
                r.send(ACCOUNT, _outgoing(body="First\r\n"), key="k-cancel", budget_s=30)
            )
            assert await asyncio.to_thread(hold.arrived.wait, 5.0), "send never reached Gmail"
            started = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert time.monotonic() - started < 1.0, "cancellation must not wait for Gmail"
            hold.release.set()

            canceled_sub = await r.submission(ACCOUNT, "k-cancel")
            assert canceled_sub is not None and canceled_sub.state == "sending"
            assert canceled_sub.confirmation_deadline_ms is not None
            assert mailbox.send_calls == 0

            # With concurrency=1, the follow-up send can succeed only after the
            # cancelled task abandons its sole concurrency lease.
            second_raw = _outgoing(body="Second\r\n")
            other: mailtide.SendOutcome | None = None
            for _ in range(100):
                try:
                    result = await r.send(ACCOUNT, second_raw, key="k-other", budget_s=30)
                except mailtide.QuotaDeferred:
                    await asyncio.sleep(0.01)
                    continue
                assert isinstance(result, mailtide.SendOutcome)
                if result.submission.state == "sent":
                    other = result
                    break
                assert result.run.stop == "cooling_down", result.run
                await asyncio.sleep(0.01)
            assert other is not None and other.submission.state == "sent"
            assert mailbox.send_calls == 1

            # Advancing past confirmation_deadline settles k-cancel to unknown without duplicate.
            wait_s = (canceled_sub.confirmation_deadline_ms - clock()) / 1000.0 + 1.0
            clock.advance(wait_s)
            assert (await r.run(ACCOUNT, budget_s=30)).stop == "idle"
            settled = await r.submission(ACCOUNT, "k-cancel")
            assert settled is not None and settled.state == "unknown"
            assert mailbox.send_calls == 1

        asyncio.run(main())


def test_cancelling_in_flight_send_draft_preserves_sending_state() -> None:
    hold = _RequestHold(lambda method, path: method == "POST" and path.endswith("/drafts/send"))
    with _gated_gmail(hold) as (mailbox, origin):
        clock = ManualClock()

        async def main() -> None:
            r = mailtide.Runner(make_config(origin), tokens, clock=clock)
            await r.migrate()
            await r.track(ACCOUNT)
            assert (await r.run(ACCOUNT, budget_s=30)).stop == "idle"
            saved = await r.create_draft(ACCOUNT, _outgoing(body="Draft body\r\n"))

            task = asyncio.create_task(r.send_draft(ACCOUNT, saved.draft_id, budget_s=30))
            assert await asyncio.to_thread(hold.arrived.wait, 5.0), "send_draft never reached Gmail"
            started = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert time.monotonic() - started < 1.0, "cancellation must not wait for Gmail"
            hold.release.set()

            view = await r.draft(ACCOUNT, saved.draft_id)
            assert view is not None and view.state == "sending"
            assert view.retry_after_ms is not None
            with pytest.raises(mailtide.SendInProgress):
                await r.send_draft(ACCOUNT, saved.draft_id, budget_s=30)

            # Once past retry_after_ms, send_draft re-checks Gmail, finds the
            # draft still present, and sends it cleanly once.
            clock.advance((view.retry_after_ms - clock()) / 1000.0 + 1.0)
            sent = await r.send_draft(ACCOUNT, saved.draft_id, budget_s=30)
            assert isinstance(sent, mailtide.SentDraft)
            assert mailbox.drafts == {}
            assert mailbox.messages[sent.message_id]["labels"] == ["SENT"]

        asyncio.run(main())


def test_cancelling_in_flight_purge_releases_quota() -> None:
    hold = _RequestHold(lambda method, path: method == "DELETE" and path.endswith("/messages/t1"))
    with _gated_gmail(hold) as (mailbox, origin):
        mailbox.add("t1", ["TRASH"])
        mailbox.add("t2", ["TRASH"])

        async def main() -> None:
            config = dataclasses.replace(
                make_config(origin),
                purge="trash_and_spam",
                quota=Quota(account_concurrency=1, project_concurrency=1),
            )
            r = mailtide.Runner(config, tokens)
            await r.migrate()
            await r.track(ACCOUNT)
            assert (await r.run(ACCOUNT, budget_s=30)).stop == "idle"

            task = asyncio.create_task(r.purge(ACCOUNT, message_ids=["t1", "t2"], budget_s=30))
            assert await asyncio.to_thread(hold.arrived.wait, 5.0), "purge never reached Gmail"
            started = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert time.monotonic() - started < 1.0, "cancellation must not wait for Gmail"
            hold.release.set()

            # With concurrency=1, the follow-up purge can succeed only after the
            # cancelled task abandons its sole concurrency lease.
            assert sorted(mailbox.messages) == ["t1", "t2"]
            outcome: mailtide.PurgeOutcome | None = None
            for _ in range(100):
                try:
                    attempt = await r.purge(ACCOUNT, message_ids=["t1", "t2"], budget_s=30)
                except mailtide.QuotaDeferred:
                    await asyncio.sleep(0.01)
                    continue
                if attempt.purged == ["t1", "t2"]:
                    outcome = attempt
                    break
                assert attempt.retry_at_ms is not None, attempt
                await asyncio.sleep(0.01)
            assert outcome is not None and outcome.purged == ["t1", "t2"]
            assert mailbox.messages == {}

        asyncio.run(main())


def test_cancelling_coalesced_async_token_source_tasks(gmail: tuple[Mailbox, str]) -> None:
    """Cancelling either the follower or the leader of two tasks coalesced
    behind CachedTokens<PyTokens> leaves the surviving task and token cache
    consistent."""
    mailbox, origin = gmail
    mailbox.search_results["q1"] = ["m1"]
    mailbox.search_results["q2"] = ["m2"]

    async def main() -> None:
        # Case 1: cancel the coalesced follower; leader completes the single mint.
        clock = ManualClock()
        counting_clock = _CountingClock(clock)
        mints = 0
        mint_started = asyncio.Event()
        release_mint = asyncio.Event()

        async def follower_cancel_mint(_account: str) -> tuple[str, int]:
            nonlocal mints
            mints += 1
            if mints == 1:
                mint_started.set()
                await release_mint.wait()
            return ("test-token", clock() + 3_600_000)

        r1 = mailtide.Runner(make_config(origin), follower_cancel_mint, clock=counting_clock)
        await r1.migrate()
        await r1.track(ACCOUNT)

        leader = asyncio.create_task(r1.search_threads(ACCOUNT, "q1"))
        await asyncio.wait_for(mint_started.wait(), timeout=5.0)
        before_follower = counting_clock.count()
        follower = asyncio.create_task(r1.search_threads(ACCOUNT, "q2"))
        # search_threads invokes clock() in before_budget and again in
        # CachedTokens::lookup_or_flight immediately before flight.lock().await.
        await counting_clock.wait_for_calls(before_follower + 2)
        await asyncio.sleep(0)

        follower.cancel()
        with pytest.raises(asyncio.CancelledError):
            await follower

        release_mint.set()
        page1 = await asyncio.wait_for(leader, timeout=5.0)
        assert [h.thread_id for h in page1.hits] == ["t-m1"]
        assert mints == 1

        # Cached token is reused on a subsequent call.
        page2 = await r1.search_threads(ACCOUNT, "q2")
        assert [h.thread_id for h in page2.hits] == ["t-m2"]
        assert mints == 1

        # Case 2: cancel the coalesced leader; follower takes over the flight
        # lock, mints a fresh token, and populates the cache.
        counting_clock2 = _CountingClock(clock)
        mints2 = 0
        first_started = asyncio.Event()
        second_started = asyncio.Event()
        never_released = asyncio.Event()

        async def leader_cancel_mint(_account: str) -> tuple[str, int]:
            nonlocal mints2
            mints2 += 1
            if mints2 == 1:
                first_started.set()
                await never_released.wait()
            second_started.set()
            return ("test-token", clock() + 3_600_000)

        r2 = mailtide.Runner(make_config(origin), leader_cancel_mint, clock=counting_clock2)
        await r2.migrate()
        await r2.track(ACCOUNT)

        leader2 = asyncio.create_task(r2.search_threads(ACCOUNT, "q1"))
        await asyncio.wait_for(first_started.wait(), timeout=5.0)
        before_follower2 = counting_clock2.count()
        follower2 = asyncio.create_task(r2.search_threads(ACCOUNT, "q2"))
        await counting_clock2.wait_for_calls(before_follower2 + 2)
        await asyncio.sleep(0)

        leader2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await leader2

        await asyncio.wait_for(second_started.wait(), timeout=5.0)
        page3 = await asyncio.wait_for(follower2, timeout=5.0)
        assert [h.thread_id for h in page3.hits] == ["t-m2"]
        assert mints2 == 2

        page4 = await r2.search_threads(ACCOUNT, "q1")
        assert [h.thread_id for h in page4.hits] == ["t-m1"]
        assert mints2 == 2

    asyncio.run(main())
