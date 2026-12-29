"""Migrations a host's tool can run, the schema check, and the test kit."""

import asyncio
import sqlite3
from collections.abc import Callable
from contextlib import closing
from pathlib import Path

import mailtide
import pytest
from conftest import make_config, tokens
from mailtide.config import Blobs, Config, Database, Engine, Http, Quota
from mailtide.testing import FakeGmail, ManualClock

ACCOUNT = "alice@example.com"


def test_host_applied_migrations_are_current(tmp_path: Path) -> None:
    path = tmp_path / "mail.db"
    # What an Alembic revision would do: execute each statement in order.
    with closing(sqlite3.connect(path)) as db, db:
        for migration in mailtide.migrations():
            for statement in migration.statements:
                db.execute(statement)
    assert mailtide.SCHEMA_VERSION == 17  # Postgres COLLATE "C" indexes
    assert [m.version for m in mailtide.migrations()] == list(range(1, mailtide.SCHEMA_VERSION + 1))
    config = Config(Database(f"sqlite:{path}"), Blobs("memory:///"))
    runner = mailtide.BlockingRunner(config, tokens)
    status = runner.schema()
    assert (status.state, status.applied) == ("current", mailtide.SCHEMA_VERSION)
    runner.migrate()  # a no-op now
    runner.track("alice@example.com")
    assert runner.schema().state == "current"


def test_postgres_dialect_migrations_include_pg_only_statements() -> None:
    sqlite_by_v = {m.version: m.statements for m in mailtide.migrations("sqlite")}
    pg_by_v = {m.version: m.statements for m in mailtide.migrations("postgres")}
    assert list(pg_by_v) == list(range(1, mailtide.SCHEMA_VERSION + 1))
    assert any("fillfactor = 70" in s for s in pg_by_v[15])
    assert not any("fillfactor = 70" in s for s in sqlite_by_v[15])
    assert any('COLLATE "C"' in s for s in pg_by_v[17])
    assert not any('COLLATE "C"' in s for s in sqlite_by_v[17])
    with pytest.raises(ValueError, match="unknown migration dialect"):
        mailtide.migrations("mysql")  # ty: ignore[invalid-argument-type]


def test_an_unmigrated_database_refuses_to_sync() -> None:
    runner = mailtide.BlockingRunner(make_config(), tokens)
    assert runner.schema().state == "behind"
    with pytest.raises(mailtide.SchemaOutOfDate, match="migrate"):
        runner.run(ACCOUNT)
    runner.migrate()
    runner.track("alice@example.com")
    assert runner.schema().state == "current"


NON_DATABASE_METHODS = frozenset(
    {
        "migrate",
        "schema",
        "health",
        "read_blob",
        "parts",
        "open_part",
        "read_part",
    }
)


def _valid_outgoing_raw() -> bytes:
    """RFC 5322 bytes with a valid X-Mailtide-Id and recipient so send/draft
    calls pass input validation and reach ensure_schema()."""
    return (
        f"From: {ACCOUNT}\r\nTo: bob@example.com\r\nSubject: Schema check\r\n"
        f"X-Mailtide-Id: {mailtide.new_tracking_id()}\r\n"
        "Message-ID: <schema-check@example.com>\r\n\r\nBody\r\n"
    ).encode()


def every_database_call(
    runner: mailtide.BlockingRunner, state: str
) -> dict[str, Callable[[], object]]:
    """Every runner method that reads or writes the database."""
    raw = _valid_outgoing_raw()
    return {
        "track": lambda: runner.track(ACCOUNT),
        "run": lambda: runner.run(ACCOUNT),
        "act": lambda: runner.act(ACCOUNT, "archive", message_ids=["m1"]),
        "admit": lambda: runner.admit(ACCOUNT, "archive", message_ids=["m1"]),
        "prioritise": lambda: runner.prioritise(ACCOUNT, ["m1"]),
        "drift": lambda: runner.drift(ACCOUNT, ["m1"]),
        "search": lambda: runner.search(ACCOUNT, "x"),
        "search_threads": lambda: runner.search_threads(ACCOUNT, "x"),
        "purge": lambda: runner.purge(ACCOUNT, message_ids=["m1"]),
        "empty": lambda: runner.empty(ACCOUNT, "trash"),
        "notify": lambda: runner.notify(ACCOUNT, 7),
        "head": lambda: runner.head(ACCOUNT),
        "status": lambda: runner.status(ACCOUNT),
        "accounts": runner.accounts,
        "resume": lambda: runner.resume(ACCOUNT),
        "forget": lambda: runner.forget(ACCOUNT),
        "labels": lambda: runner.labels(ACCOUNT),
        "create_label": lambda: runner.create_label(ACCOUNT, "Work"),
        "update_label": lambda: runner.update_label(ACCOUNT, "Label_1", name="Job"),
        "delete_label": lambda: runner.delete_label(ACCOUNT, "Label_1"),
        "messages": lambda: runner.messages(ACCOUNT, ["m1"]),
        "threads": lambda: runner.threads(ACCOUNT, ["t-m1"]),
        "create_draft": lambda: runner.create_draft(ACCOUNT, raw),
        "update_draft": lambda: runner.update_draft(ACCOUNT, "r1", raw),
        "delete_draft": lambda: runner.delete_draft(ACCOUNT, "r1"),
        "send_draft": lambda: runner.send_draft(ACCOUNT, "r1"),
        "drafts": lambda: runner.drafts(ACCOUNT),
        "draft": lambda: runner.draft(ACCOUNT, "r1"),
        "drafts_for_threads": lambda: runner.drafts_for_threads(ACCOUNT, ["t-m1"]),
        "read_draft": lambda: runner.read_draft(ACCOUNT, "r1"),
        "submit": lambda: runner.submit(ACCOUNT, raw),
        "send": lambda: runner.send(ACCOUNT, raw),
        "cancel_submission": lambda: runner.cancel_submission(ACCOUNT, "k1"),
        "submission": lambda: runner.submission(ACCOUNT, "k1"),
        "submissions": lambda: runner.submissions(ACCOUNT),
        "submission_content": lambda: runner.submission_content(ACCOUNT, "k1"),
        "reply_plan": lambda: runner.reply_plan(ACCOUNT, "m1"),
        "forward_plan": lambda: runner.forward_plan(ACCOUNT, "m1"),
        "changes": lambda: runner.changes(ACCOUNT),
        "compact": lambda: runner.compact(ACCOUNT, state),
        "ack": lambda: runner.ack(ACCOUNT, "indexer", state),
        "consumers": lambda: runner.consumers(ACCOUNT),
        "drop_consumer": lambda: runner.drop_consumer(ACCOUNT, "indexer"),
        "message_ids": lambda: runner.message_ids(ACCOUNT),
        "refresh_facts": lambda: runner.refresh_facts(ACCOUNT),
    }


def _assert_all_blocking_runner_methods_accounted_for(
    calls: dict[str, Callable[[], object]],
) -> None:
    db_methods = set(calls)
    public_methods = {
        name
        for name in dir(mailtide.BlockingRunner)
        if not name.startswith("_") and callable(getattr(mailtide.BlockingRunner, name))
    }
    assert db_methods.isdisjoint(NON_DATABASE_METHODS), db_methods & NON_DATABASE_METHODS
    assert db_methods | NON_DATABASE_METHODS == public_methods, (
        f"uncovered={sorted(public_methods - db_methods - NON_DATABASE_METHODS)}, "
        f"extra={sorted((db_methods | NON_DATABASE_METHODS) - public_methods)}"
    )


def a_state_string() -> str:
    runner = mailtide.BlockingRunner(make_config(), tokens)
    runner.migrate()
    runner.track(ACCOUNT)
    page = runner.changes(ACCOUNT)
    assert isinstance(page, mailtide.ChangePage)
    return page.next


def test_reads_refuse_an_unmigrated_database_as_writes_do() -> None:
    config = Config(Database("sqlite::memory:"), Blobs("memory:///"), purge="trash_and_spam")
    runner = mailtide.BlockingRunner(config, tokens)
    calls = every_database_call(runner, a_state_string())
    _assert_all_blocking_runner_methods_accounted_for(calls)
    for name, call in calls.items():
        with pytest.raises(mailtide.SchemaOutOfDate, match="migrate"):
            call()
            pytest.fail(name)
    assert runner.schema().state == "behind"


def test_reads_refuse_a_database_a_newer_build_migrated(tmp_path: Path) -> None:
    """A build that is too old refuses instead of misreading rows it does not
    know; only the schema status, health and blob reads still answer."""
    path = tmp_path / "mail.db"
    config = Config(
        Database(f"sqlite:{path}?mode=rwc"), Blobs("memory:///"), purge="trash_and_spam"
    )
    newer = mailtide.BlockingRunner(config, tokens)
    newer.migrate()
    newer.track(ACCOUNT)
    del newer
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(
            "INSERT INTO mailtide_schema (version) VALUES (?)", (mailtide.SCHEMA_VERSION + 1,)
        )
    older = mailtide.BlockingRunner(config, tokens)
    calls = every_database_call(older, a_state_string())
    _assert_all_blocking_runner_methods_accounted_for(calls)
    for name, call in calls.items():
        with pytest.raises(mailtide.SchemaOutOfDate, match="upgrade"):
            call()
            pytest.fail(name)
    assert older.schema().state == "ahead"
    assert older.health().database == "ok"
    with pytest.raises(mailtide.BlobNotFound):
        older.read_blob(ACCOUNT, "m1")


def test_a_manual_clock_reaches_confirmation_without_sleeping() -> None:
    clock = ManualClock()
    with FakeGmail() as gmail:
        gmail.add("m1", ["INBOX", "UNREAD"])
        config = Config(
            Database("sqlite::memory:"),
            Blobs("memory:///"),
            http=Http(gmail_origin=gmail.origin),
        )  # default confirm_timeout_s: 60
        runner = mailtide.BlockingRunner(config, tokens, clock=clock)
        runner.migrate()
        runner.track("alice@example.com")
        runner.run(ACCOUNT, budget_s=30)
        runner.act(ACCOUNT, "archive", message_ids=["m1"])
        assert gmail.mailbox.messages["m1"]["labels"] == ["UNREAD"]
        [view] = runner.messages(ACCOUNT, ["m1"])
        assert view.pending_actions == 1, "delivered, awaiting its confirmation fetch"
        runner.run(ACCOUNT, budget_s=30)
        assert runner.messages(ACCOUNT, ["m1"])[0].pending_actions == 1, "not due yet"
        clock.advance(61)
        runner.run(ACCOUNT, budget_s=30)
        [view] = runner.messages(ACCOUNT, ["m1"])
        assert view.pending_actions == 0 and view.labels == ["UNREAD"]


def test_a_fresh_runner_wakes_for_a_pending_confirmation() -> None:
    """A delivered action's confirmation is queued in the store; a new runner
    (no timers of its own) must still ask to be woken for it, not at the
    next poll."""
    clock = ManualClock()
    with FakeGmail() as gmail:
        gmail.add("m1", ["INBOX"])
        config = Config(
            Database("sqlite::memory:"),
            Blobs("memory:///"),
            http=Http(gmail_origin=gmail.origin),
            engine=Engine(confirm_timeout_s=5, poll_active_s=600, poll_idle_s=600),
        )
        runner = mailtide.BlockingRunner(config, tokens, clock=clock)
        runner.migrate()
        runner.track("alice@example.com")
        runner.run(ACCOUNT, budget_s=30)
        delivered = runner.act(ACCOUNT, "archive", message_ids=["m1"])
        assert delivered.stop == "idle"
        start = clock()
        assert delivered.next_run_at_ms is not None
        assert delivered.next_run_at_ms <= start + 5_000
        again = runner.run(ACCOUNT, budget_s=30)  # a new engine, same store
        assert again.next_run_at_ms is not None
        assert again.next_run_at_ms <= start + 5_000, again.next_run_at_ms - start


@pytest.mark.parametrize("start_ms", [1_700_000_000_000, 0])
def test_token_cache_uses_custom_clock(start_ms: int) -> None:
    """CachedTokens reads expiry time from the custom clock, so tokens minted
    relative to a ManualClock (including start_ms=0) are reused until the clock
    advances into the refresh margin."""
    clock = ManualClock(start_ms=start_ms)
    mints = 0

    def counting_tokens(_account: str) -> tuple[str, int]:
        nonlocal mints
        mints += 1
        return ("test-token", clock() + 3_600_000)

    with FakeGmail() as gmail:
        gmail.add("m1", ["INBOX"])
        gmail.add("m2", ["INBOX"])
        config = Config(
            Database("sqlite::memory:"),
            Blobs("memory:///"),
            http=Http(gmail_origin=gmail.origin),
        )  # default token_cache_margin_s: 60, poll_active_s: 60
        runner = mailtide.BlockingRunner(config, counting_tokens, clock=clock)
        runner.migrate()
        runner.track(ACCOUNT)

        runner.run(ACCOUNT, budget_s=30)
        first_requests = gmail.mailbox.requests
        assert first_requests >= 2
        assert mints == 1, "one token reused across all requests in the first run"

        # Advancing slightly keeps the token fresh and reuses the cached copy.
        clock.advance(61)
        gmail.add("m3", ["INBOX"])
        runner.run(ACCOUNT, budget_s=30)
        second_requests = gmail.mailbox.requests
        assert second_requests > first_requests
        assert mints == 1, "cached token reused before expiry margin"

        # Advancing into the 60s expiry margin triggers a single refresh.
        clock.advance(3_490)
        gmail.add("m4", ["INBOX"])
        runner.run(ACCOUNT, budget_s=30)
        third_requests = gmail.mailbox.requests
        assert third_requests > second_requests
        assert mints == 2, "token refreshed once clock enters expiry margin"

        # The refreshed token is cached and reused again.
        clock.advance(61)
        gmail.add("m5", ["INBOX"])
        runner.run(ACCOUNT, budget_s=30)
        assert gmail.mailbox.requests > third_requests
        assert mints == 2, "refreshed token reused on subsequent run"


def test_quota_gate_abandon_uses_custom_clock() -> None:
    """LocalGate reads abandonment timestamps from the custom clock, so
    cancelling an in-flight request does not roll the quota ledger forward to
    wall-clock time and wipe out spent daily quota."""
    clock = ManualClock(start_ms=0)

    async def main() -> None:
        calls = 0
        in_flight = asyncio.Event()

        async def gated_tokens(_account: str) -> tuple[str, int]:
            nonlocal calls
            calls += 1
            if calls == 6:
                in_flight.set()
                await asyncio.Future()
            return ("test-token", clock())

        with FakeGmail() as gmail:
            gmail.script_search("q", ["m1"])
            config = Config(
                Database("sqlite::memory:"),
                Blobs("memory:///"),
                http=Http(gmail_origin=gmail.origin),
                quota=Quota(
                    account_per_minute=86,
                    project_per_minute=86,
                    project_per_day=70,
                    account_concurrency=1,
                    project_concurrency=1,
                ),
            )
            runner = mailtide.Runner(config, gated_tokens, clock=clock)
            await runner.migrate()
            await runner.track(ACCOUNT)

            # 5 thread searches spend 50 of 70 daily units at day 0.
            for _ in range(5):
                await runner.search_threads(ACCOUNT, "q")

            # 6th search admits the 60th unit and holds the sole concurrency slot;
            # cancelling it mid-flight triggers LocalGate::abandon.
            task = asyncio.create_task(runner.search_threads(ACCOUNT, "q"))
            await asyncio.wait_for(in_flight.wait(), timeout=5.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            # Wait until LocalGate::abandon releases the concurrency slot; this
            # 7th search spends the final 10 units (70 / 70).
            for _ in range(50):
                try:
                    await runner.search_threads(ACCOUNT, "q")
                    break
                except mailtide.QuotaDeferred:
                    await asyncio.sleep(0.01)
            else:
                pytest.fail("abandoned lease was not released")

            # Without LocalGate::with_clock, abandon() would have rolled the
            # ledger to wall-clock day and reset day_units to 0, letting this
            # 8th search pass instead of deferring until day 1.
            with pytest.raises(mailtide.QuotaDeferred) as deferred:
                await runner.search_threads(ACCOUNT, "q")
            assert deferred.value.until_ms == 86_400_000

            # Advancing ManualClock by one day rolls the ledger cleanly to day 1.
            clock.advance(86_400)
            await runner.search_threads(ACCOUNT, "q")

    asyncio.run(main())
