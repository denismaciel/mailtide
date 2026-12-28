import asyncio
import gc
import importlib.metadata
import warnings

import mailtide
import pytest
from conftest import make_config
from mailtide.testing import FakeGmail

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
