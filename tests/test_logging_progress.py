"""Logging reaches the host's logger with structured fields and no addresses;
progress reaches the caller's event loop and context."""

import asyncio
import contextvars
import dataclasses
import logging
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path

import mailtide
from conftest import make_config, tokens
from fake_gmail import Mailbox
from mailtide.config import Log

ACCOUNT = "alice@example.com"


class Collect(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []
        self._cond = threading.Condition()

    def emit(self, record: logging.LogRecord) -> None:
        with self._cond:
            self.records.append(record)
            self._cond.notify_all()

    def wait_for(self, predicate, timeout_s: float = 3.0) -> None:
        deadline = time.monotonic() + timeout_s
        with self._cond:
            while not predicate(self.records):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                self._cond.wait(timeout=remaining)


def test_events_reach_the_host_logger_without_addresses(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])
    handler = Collect()
    logger = logging.getLogger("mailtide.test")
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        config = dataclasses.replace(
            make_config(origin), log=Log(level="debug", logger="mailtide.test")
        )
        runner = mailtide.BlockingRunner(config, tokens)
        runner.migrate()
        runner.track("alice@example.com")
        runner.run(ACCOUNT, budget_s=30)
        handler.wait_for(lambda records: any(r.getMessage() == "run finished" for r in records))

        finished = next(r for r in handler.records if r.getMessage() == "run finished")
        assert finished.levelno == logging.INFO
        fields = getattr(finished, "mailtide", {})
        assert fields["stop"] == "idle" and fields["commits"] >= 1 and fields["imported"] == 1
        assert isinstance(fields["duration_ms"], int)
        assert len(fields["account"]) == 16 and "@" not in fields["account"]
        requests = [r for r in handler.records if r.getMessage() == "gmail request"]
        assert {getattr(r, "mailtide", {})["request"] for r in requests} >= {
            "list_labels",
            "import_message",
        }
        for record in handler.records:
            assert "alice" not in record.getMessage() + repr(getattr(record, "mailtide", {}))
        assert all(r.getMessage() for r in handler.records), "no dependency (sqlx) events"
    finally:
        logger.removeHandler(handler)


def test_off_logs_nothing(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])
    handler = Collect()
    logger = logging.getLogger("mailtide.quiet")
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        config = dataclasses.replace(
            make_config(origin), log=Log(level="off", logger="mailtide.quiet")
        )
        runner = mailtide.BlockingRunner(config, tokens)
        runner.migrate()
        runner.track("alice@example.com")
        runner.run(ACCOUNT, budget_s=30)
        del runner
        # level="off" installs LevelFilter::OFF and spawns no mailtide-log drain thread.
        assert handler.records == []
    finally:
        logger.removeHandler(handler)


def test_progress_reaches_the_callers_loop_and_context(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    for i in range(3):
        mailbox.add(f"m{i}", ["INBOX"])
    activity: contextvars.ContextVar[str | None] = contextvars.ContextVar("activity", default=None)
    seen: list[tuple[int, object, bool]] = []

    async def main() -> None:
        loop_thread = threading.get_ident()
        activity.set("heartbeat-me")
        progress_reported = asyncio.Event()
        gated = False

        async def gated_tokens(_account: str) -> tuple[str, int]:
            nonlocal gated
            if not gated:
                gated = True
                # Hold the first Gmail call only until ProgressTracker fires its
                # first heartbeat, avoiding per-request wall-clock delays.
                await asyncio.wait_for(progress_reported.wait(), timeout=5.0)
            return ("test-token", 2**62)

        def on_progress(progress: mailtide.Progress) -> None:
            seen.append(
                (progress.gmail_requests, activity.get(), threading.get_ident() == loop_thread)
            )
            progress_reported.set()

        runner = mailtide.Runner(make_config(origin), gated_tokens)
        await runner.migrate()
        await runner.track("alice@example.com")
        outcome = await runner.run(ACCOUNT, budget_s=60, on_progress=on_progress)
        assert outcome.stop == "idle"
        await asyncio.sleep(0)  # let the last scheduled callbacks run

    asyncio.run(main())
    assert seen, "progress was reported"
    assert all(context == "heartbeat-me" and on_loop for _, context, on_loop in seen)
    assert [n for n, _, _ in seen] == sorted(n for n, _, _ in seen)


def test_failing_clock_logs_warning_and_falls_back(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])
    handler = Collect()
    logger = logging.getLogger("mailtide.clock_test")
    logger.addHandler(handler)
    logger.setLevel(logging.WARNING)
    calls = 0

    def broken_clock() -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("secret-clock-detail")
        return int(time.time() * 1000)

    try:
        config = dataclasses.replace(
            make_config(origin), log=Log(level="warning", logger="mailtide.clock_test")
        )
        runner = mailtide.BlockingRunner(config, tokens, clock=broken_clock)
        runner.migrate()
        runner.track(ACCOUNT)
        outcome = runner.run(ACCOUNT, budget_s=30)
        assert outcome.stop == "idle"
        handler.wait_for(
            lambda records: any("clock callback failed" in r.getMessage() for r in records)
        )
        warning = next(r for r in handler.records if "clock callback failed" in r.getMessage())
        assert warning.levelno == logging.WARNING
        assert "secret-clock-detail" not in (
            warning.getMessage() + repr(getattr(warning, "mailtide", {}))
        )
    finally:
        logger.removeHandler(handler)


def test_process_exits_cleanly_while_slow_log_handler_drains() -> None:
    """Exiting Python while the detached mailtide-log thread still has debug
    events queued behind a slow handler must not panic or crash."""
    script = textwrap.dedent(
        """
        import faulthandler
        import logging
        import threading
        import time

        faulthandler.dump_traceback_later(15)

        import mailtide
        from mailtide.config import Blobs, Config, Database, Http, Log
        from mailtide.testing import FakeGmail

        started = threading.Event()


        class SlowHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                started.set()
                time.sleep(0.05)


        logger = logging.getLogger("mailtide.shutdown_test")
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        logger.addHandler(SlowHandler(level=logging.DEBUG))

        with FakeGmail() as gmail:
            for i in range(25):
                gmail.add(f"m{i}", ["INBOX"])
            config = Config(
                Database("sqlite::memory:"),
                Blobs("memory:///"),
                http=Http(gmail_origin=gmail.origin),
                log=Log(level="debug", logger="mailtide.shutdown_test"),
            )
            runner = mailtide.BlockingRunner(
                config, lambda _account: ("test-token", 2**62)
            )
            runner.migrate()
            runner.track("alice@example.com")
            runner.run("alice@example.com", budget_s=30)
            assert started.wait(timeout=3.0), "slow handler never received a log record"
        """
    )
    for _ in range(3):
        try:
            proc = subprocess.run(
                [sys.executable, "-c", script],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise AssertionError(
                f"subprocess hung; stdout={exc.stdout!r} stderr={exc.stderr!r}"
            ) from exc
        assert proc.returncode == 0, f"stderr: {proc.stderr!r}"
        assert proc.stderr == "", f"unexpected stderr: {proc.stderr!r}"


def test_process_exits_cleanly_when_mailtide_imported_before_logging(tmp_path: Path) -> None:
    """Importing mailtide before stdlib logging must still drain the log bridge
    before logging.shutdown closes handlers, even with an unlocked slow
    FileHandler."""
    script = textwrap.dedent(
        """
        import faulthandler
        import sys

        faulthandler.dump_traceback_later(15)

        import mailtide

        assert "logging" in sys.modules, "mailtide must import logging before atexit.register"

        import logging
        import threading
        import time

        from mailtide.config import Blobs, Config, Database, Http, Log
        from mailtide.testing import FakeGmail

        log_path = sys.argv[1]
        started = threading.Event()


        class SlowUnlockedFileHandler(logging.FileHandler):
            def handle(self, record: logging.LogRecord) -> bool:
                # Bypass Handler.lock during emit so logging.shutdown() would
                # close the stream mid-emit if it ran before shutdown_logbridge().
                rv = self.filter(record)
                if rv:
                    self.emit(record)
                return bool(rv)

            def emit(self, record: logging.LogRecord) -> None:
                started.set()
                stream = self.stream
                time.sleep(0.05)
                try:
                    assert stream is not None
                    stream.write(self.format(record) + self.terminator)
                    stream.flush()
                except Exception:
                    self.handleError(record)


        handler = SlowUnlockedFileHandler(log_path, encoding="utf-8")
        handler.setLevel(logging.DEBUG)
        logger = logging.getLogger("mailtide.import_order_test")
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        logger.addHandler(handler)

        with FakeGmail() as gmail:
            for i in range(25):
                gmail.add(f"m{i}", ["INBOX"])
            config = Config(
                Database("sqlite::memory:"),
                Blobs("memory:///"),
                http=Http(gmail_origin=gmail.origin),
                log=Log(level="debug", logger="mailtide.import_order_test"),
            )
            runner = mailtide.BlockingRunner(
                config, lambda _account: ("test-token", 2**62)
            )
            runner.migrate()
            runner.track("alice@example.com")
            runner.run("alice@example.com", budget_s=30)
            assert started.wait(timeout=3.0), "slow handler never received a log record"
        """
    )
    for i in range(3):
        log_path = tmp_path / f"import-order-{i}.log"
        try:
            proc = subprocess.run(
                [sys.executable, "-c", script, str(log_path)],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise AssertionError(
                f"subprocess hung; stdout={exc.stdout!r} stderr={exc.stderr!r}"
            ) from exc
        assert proc.returncode == 0, f"stderr: {proc.stderr!r}"
        assert proc.stderr == "", f"unexpected stderr: {proc.stderr!r}"
        assert log_path.read_text(encoding="utf-8").strip() != ""
