import asyncio
import base64
import gc
import importlib.metadata
import threading
import warnings
from collections.abc import Callable
from typing import TypeVar

import mailtide
import pytest
from conftest import make_config
from mailtide.testing import FakeGmail

T = TypeVar("T")

ACCOUNT = "alice@example.com"


def tokens(account: str) -> tuple[str, int]:
    return ("test-token", 2**62)


def test_version_matches_package() -> None:
    assert mailtide.version() == importlib.metadata.version("mailtide")


def test_parse_message() -> None:
    raw = (
        b"From: Ann <ann@example.com>\r\nSubject: Quote\r\n"
        b"Content-Type: text/plain; charset=utf-8\r\n\r\nHello\r\n"
    )
    parsed = mailtide.parse_message(raw)
    assert parsed.headers[1] == ("Subject", "Quote")
    assert parsed.text is not None and parsed.text.strip() == "Hello"
    assert parsed.attachments == []


def test_verify_push_rejects_missing_token() -> None:
    with pytest.raises(mailtide.InvalidPush):
        mailtide.verify_push("", b"{}", b'{"keys": []}', "aud", "sa@example.com")


def test_empty_account_has_no_changes() -> None:
    runner = mailtide.BlockingRunner(make_config(), tokens)
    runner.migrate()
    runner.track("alice@example.com")
    page = runner.changes(ACCOUNT)
    assert isinstance(page, mailtide.ChangePage)
    assert page.changes == []
    assert not page.has_more


def test_revoked_delegation_blocks_the_account() -> None:
    def revoked(account: str) -> tuple[str, int]:
        raise mailtide.DelegationRevoked(f"{account} revoked")

    runner = mailtide.BlockingRunner(make_config(), revoked)
    runner.migrate()
    runner.track("alice@example.com")
    outcome = runner.run(ACCOUNT, budget_s=10)
    assert outcome.stop == "blocked"
    assert outcome.blocked is not None and "delegation_revoked" in outcome.blocked


def test_invalid_account_is_a_value_error() -> None:
    runner = mailtide.BlockingRunner(make_config(), tokens)
    with pytest.raises(ValueError):
        runner.run("not-an-address")


def test_quota_deferred_is_a_mailtide_error() -> None:
    """A direct call the quota gate would hold past its budget raises it."""
    assert issubclass(mailtide.QuotaDeferred, mailtide.MailtideError)
    assert "QuotaDeferred" in mailtide.__all__


def test_write_outcome_unknown_is_a_mailtide_error() -> None:
    """A direct write whose answer was lost raises it."""
    assert issubclass(mailtide.WriteOutcomeUnknown, mailtide.MailtideError)
    assert "WriteOutcomeUnknown" in mailtide.__all__


@pytest.mark.parametrize(
    "bad_origin",
    [
        "http://localhost.evil.com",
        "http://127.0.0.1.evil.com",
        "http://127.0.0.1@evil.com",
    ],
)
def test_origin_rejects_plaintext_non_loopback_lookalikes(bad_origin: str) -> None:
    with pytest.raises(ValueError, match=r"http\.gmail_origin"):
        mailtide.BlockingRunner(make_config(bad_origin), tokens)


def test_async_token_source_on_blocking_runner_closes_coroutine() -> None:
    async def async_tokens(account: str) -> tuple[str, int]:
        return ("test-token", 2**62)

    with FakeGmail() as gmail:
        gmail.add("m1", ["INBOX"])
        runner = mailtide.BlockingRunner(make_config(gmail.origin), async_tokens)
        runner.migrate()
        runner.track(ACCOUNT)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            outcome = runner.run(ACCOUNT, budget_s=2)
            gc.collect()
        assert outcome.failed_requests >= 1
        unawaited = [
            w
            for w in caught
            if issubclass(w.category, RuntimeWarning) and "never awaited" in str(w.message)
        ]
        assert unawaited == []


def test_blocking_runner_drift_samples_mirrored_messages() -> None:
    with FakeGmail() as gmail:
        for mid in ["a", "b", "c", "d"]:
            gmail.add(mid, ["INBOX"])
        runner = mailtide.BlockingRunner(make_config(gmail.origin), tokens)
        runner.migrate()
        runner.track(ACCOUNT)
        runner.run(ACCOUNT, budget_s=30)

        sampled = runner.drift(ACCOUNT, sample=2)
        assert len(sampled) == 2
        assert len({r.message_id for r in sampled}) == 2
        assert {r.verdict for r in sampled} == {"matches"}
        assert runner.drift(ACCOUNT, sample=0) == []


def test_blocking_runner_drift_accepts_positional_budget_s_and_keyword_sample() -> None:
    with FakeGmail() as gmail:
        for mid in ["a", "b", "c"]:
            gmail.add(mid, ["INBOX"])
        runner = mailtide.BlockingRunner(make_config(gmail.origin), tokens)
        runner.migrate()
        runner.track(ACCOUNT)
        runner.run(ACCOUNT, budget_s=30)

        results = runner.drift(ACCOUNT, ["a", "b"], 5.0)
        assert [r.message_id for r in results] == ["a", "b"]
        assert {r.verdict for r in results} == {"matches"}

        with pytest.raises(ValueError, match="budget_s"):
            runner.drift(ACCOUNT, ["a"], -1.0)

        sampled = runner.drift(ACCOUNT, sample=2)
        assert len(sampled) == 2
        assert {r.verdict for r in sampled} == {"matches"}


def test_async_runner_sample_handles_non_positive_and_bounds_size() -> None:
    with FakeGmail() as gmail:
        for mid in ["m1", "m2", "m3", "m4", "m5"]:
            gmail.add(mid, ["INBOX"])

        async def main() -> tuple[list[str], list[str], list[str]]:
            runner = mailtide.Runner(make_config(gmail.origin), tokens)
            await runner.migrate()
            await runner.track(ACCOUNT)
            await runner.run(ACCOUNT, budget_s=30)
            zero = await runner._sample(ACCOUNT, 0)
            negative = await runner._sample(ACCOUNT, -3)
            three = await runner._sample(ACCOUNT, 3)
            return zero, negative, three

        zero, negative, three = asyncio.run(main())
        assert zero == []
        assert negative == []
        assert len(three) == 3
        assert len(set(three)) == 3


def test_head_matches_status_for_blocking_and_async_runners() -> None:
    with FakeGmail() as gmail:
        gmail.add("m1", ["INBOX"])
        blocking = mailtide.BlockingRunner(make_config(gmail.origin), tokens)
        blocking.migrate()
        assert blocking.head(ACCOUNT) is None

        tracked = blocking.track(ACCOUNT)
        empty_head = blocking.head(ACCOUNT)
        empty_status = blocking.status(ACCOUNT)
        assert isinstance(empty_head, mailtide.AccountHead)
        assert empty_status is not None
        assert empty_head.account == empty_status.account == ACCOUNT
        assert empty_head.phase == empty_status.phase == "bootstrapping"
        assert empty_head.blocked is None
        assert empty_head.epoch == empty_status.epoch
        assert empty_head.cursor == empty_status.cursor is None
        assert empty_head.watch_expiration_ms == empty_status.watch_expiration_ms
        assert empty_head.last_activity_ms == empty_status.last_activity_ms
        assert empty_head.cooldown_until_ms == empty_status.cooldown_until_ms
        assert empty_head.state == empty_status.state
        assert empty_head.generation == tracked.generation
        assert empty_head.has_pending_imports is False

        blocking.run(ACCOUNT, budget_s=30)
        live_head = blocking.head(ACCOUNT)
        live_status = blocking.status(ACCOUNT)
        assert live_head is not None and live_status is not None
        assert live_head.phase == live_status.phase == "live"
        assert live_head.cursor == live_status.cursor
        assert live_head.state == live_status.state
        assert live_head.epoch == live_status.epoch
        assert live_head.has_pending_imports is False

        async def check_async() -> tuple[mailtide.AccountHead | None, mailtide.AccountHead | None]:
            runner = mailtide.Runner(make_config(gmail.origin), tokens)
            await runner.migrate()
            before = await runner.head(ACCOUNT)
            await runner.track(ACCOUNT)
            await runner.run(ACCOUNT, budget_s=30)
            after = await runner.head(ACCOUNT)
            return before, after

        before, after = asyncio.run(check_async())
        assert before is None
        assert isinstance(after, mailtide.AccountHead)
        assert after.account == ACCOUNT
        assert after.phase == "live"
        assert after.has_pending_imports is False


def test_reply_plan_and_forward_plan_return_expected_results() -> None:
    raw = (
        b"From: Ann <ann@example.com>\r\n"
        b"To: Alice <alice@example.com>, Bob <bob@example.com>\r\n"
        b"Cc: Carol <carol@example.com>\r\n"
        b"Subject: Quarterly update\r\n"
        b"Message-ID: <msg-1@example.com>\r\n"
        b"References: <root@example.com>\r\n"
        b'Content-Type: multipart/mixed; boundary="mix"\r\n'
        b"\r\n"
        b"--mix\r\n"
        b"Content-Type: text/plain; charset=utf-8\r\n"
        b"\r\n"
        b"Hello team!\r\n"
        b"--mix\r\n"
        b'Content-Type: application/octet-stream; name="report.bin"\r\n'
        b'Content-Disposition: attachment; filename="report.bin"\r\n'
        b"Content-Transfer-Encoding: base64\r\n"
        b"\r\n"
        b"AQIDBA==\r\n"
        b"--mix--\r\n"
    )

    single = mailtide.reply_plan(raw, own_addresses=["alice@example.com"], all=False)
    assert single.subject == "Re: Quarterly update"
    assert [addr.email for addr in single.to] == ["ann@example.com"]
    assert single.cc == []
    assert single.in_reply_to == "<msg-1@example.com>"
    assert single.references == ["<root@example.com>", "<msg-1@example.com>"]
    assert single.quote_text is not None and "Hello team!" in single.quote_text

    reply_all = mailtide.reply_plan(raw, own_addresses=["alice@example.com"], all=True)
    assert [addr.email for addr in reply_all.to] == ["ann@example.com", "bob@example.com"]
    assert [addr.email for addr in reply_all.cc] == ["carol@example.com"]

    fwd = mailtide.forward_plan(raw)
    assert fwd.subject == "Fwd: Quarterly update"
    assert fwd.references == ["<root@example.com>", "<msg-1@example.com>"]
    assert [addr.email for addr in fwd.original.from_] == ["ann@example.com"]
    assert fwd.quote_text is not None and "Hello team!" in fwd.quote_text
    assert len(fwd.parts) == 1
    assert fwd.parts[0].attachment.filename == "report.bin"
    assert fwd.parts[0].attachment.data == b"\x01\x02\x03\x04"


def test_verify_push_reply_plan_and_forward_plan_release_gil() -> None:
    """Heavy verify_push, reply_plan, and forward_plan calls do not stall the event loop."""
    payload = bytes(range(251)) * 60_000  # ~15 MiB raw -> ~20 MiB base64
    encoded = base64.b64encode(payload)
    # Large plain-text body so reply_plan (which decodes and quotes text/plain
    # without decoding binary attachments) also does substantial Rust work.
    large_text = b"See attached line for quoting.\r\n" * 800_000  # ~25.6 MiB
    raw = (
        b"From: Ann <ann@example.com>\r\n"
        b"To: Alice <alice@example.com>\r\n"
        b"Subject: Large attachment\r\n"
        b"Message-ID: <big-1@example.com>\r\n"
        b'Content-Type: multipart/mixed; boundary="big"\r\n'
        b"\r\n"
        b"--big\r\n"
        b"Content-Type: text/plain; charset=utf-8\r\n"
        b"\r\n" + large_text + b"\r\n"
        b"--big\r\n"
        b'Content-Type: application/octet-stream; name="big.bin"\r\n'
        b'Content-Disposition: attachment; filename="big.bin"\r\n'
        b"Content-Transfer-Encoding: base64\r\n"
        b"\r\n" + encoded + b"\r\n--big--\r\n"
    )
    jwks_entries = ",".join(
        f'{{"kty":"RSA","kid":"k{i}","n":"AQAB","e":"AQAB"}}' for i in range(40_000)
    )
    large_jwks = f'{{"keys":[{jwks_entries}]}}'.encode()

    async def measure(work: Callable[[], T]) -> tuple[T, int]:
        started = threading.Event()
        finished = threading.Event()
        ticks = 0

        def run() -> T:
            started.set()
            try:
                return work()
            finally:
                finished.set()

        task = asyncio.create_task(asyncio.to_thread(run))
        while not started.is_set() and not finished.is_set():
            await asyncio.sleep(0)
        while not finished.is_set():
            await asyncio.sleep(0.001)
            if not finished.is_set():
                ticks += 1
        return await task, ticks

    async def main() -> None:
        reply, reply_ticks = await measure(
            lambda: mailtide.reply_plan(raw, own_addresses=["alice@example.com"])
        )
        assert reply.subject == "Re: Large attachment"
        assert [addr.email for addr in reply.to] == ["ann@example.com"]
        assert reply_ticks > 0

        fwd, fwd_ticks = await measure(lambda: mailtide.forward_plan(raw))
        assert fwd.subject == "Fwd: Large attachment"
        assert len(fwd.parts) == 1
        assert fwd.parts[0].attachment.data == payload
        assert fwd_ticks > 0

        def bad_push() -> bool:
            try:
                mailtide.verify_push("", b"{}", large_jwks, "aud", "sa@example.com")
            except mailtide.InvalidPush:
                return True
            return False

        rejected, push_ticks = await measure(bad_push)
        assert rejected is True
        assert push_ticks > 0

    asyncio.run(main())
