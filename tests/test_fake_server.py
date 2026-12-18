"""Tests for the Rust-backed multi-account FakeGmailServer Python API, CLI, and testing helpers."""

from __future__ import annotations

import asyncio
import json
import urllib.error
from urllib.parse import quote
from urllib.request import Request, urlopen

import mailtide
import pytest
from mailtide.config import Blobs, Config, Database, Http, Poll
from mailtide.fake import FakeGmailServer, _build_parser, fake_token_source
from mailtide.testing import FakeGmail


def _post(url: str, payload: dict[str, object]) -> dict[str, object]:
    req = Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"content-type": "application/json"},
        method="POST",
    )
    with urlopen(req, timeout=10) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def test_fake_gmail_server_roundtrip_and_ui() -> None:
    async def run() -> None:
        with FakeGmailServer() as server:
            # Web inspector UI serves HTML cleanly.
            with urlopen(f"{server.origin}/_ui", timeout=5) as resp:  # noqa: S310
                html = resp.read().decode("utf-8")
            assert "mailtide-fake" in html

            # Seed alice@example.com and sync with real mailtide.Runner.
            seeded = _post(
                f"{server.origin}/_control/accounts/alice@example.com/seed",
                {"threads": 6, "max_messages_per_thread": 2, "draft_count": 1},
            )
            assert seeded["threads_created"] == 6

            runner = mailtide.Runner(
                Config(
                    database=Database("sqlite::memory:"),
                    blobs=Blobs("memory:///"),
                    watch=Poll(),
                    http=Http(gmail_origin=server.origin),
                ),
                fake_token_source(),
            )
            await runner.migrate()
            await runner.track("alice@example.com")
            outcome = await runner.run("alice@example.com", budget_s=15)
            assert outcome.imported >= 6
            assert not outcome.blocked

            drafts = await runner.drafts("alice@example.com")
            assert len(drafts) == 1

    asyncio.run(run())


def test_fake_cli_argument_validation() -> None:
    parser = _build_parser()

    parsed = parser.parse_args(
        ["--port", "0", "--push-debounce-ms", "0", "--seed-account", "alice@example.com"]
    )
    assert parsed.port == 0
    assert parsed.push_debounce_ms == 0
    assert parsed.seed_account == ["alice@example.com"]

    with pytest.raises(SystemExit):
        parser.parse_args(["--port", "-1"])
    with pytest.raises(SystemExit):
        parser.parse_args(["--port", "70000"])
    with pytest.raises(SystemExit):
        parser.parse_args(["--push-debounce-ms", "-5"])
    with pytest.raises(SystemExit):
        parser.parse_args(["--seed-account", "   "])


def test_testing_fake_gmail_shutdown_and_protocol_helpers() -> None:
    origin = ""
    with pytest.raises(RuntimeError, match="boom"):
        with FakeGmail() as gmail:
            origin = gmail.origin
            labels = ["INBOX", "UNREAD"]
            gmail.add("msg/1", labels)
            # Mutating caller's list must not alias stored labels.
            labels.append("MUTATED")
            assert gmail.mailbox.messages["msg/1"]["labels"] == ["INBOX", "UNREAD"]

            # Missing/wrong auth returns 401 instead of crashing handler thread.
            req_unauth = Request(f"{origin}/gmail/v1/users/me/profile")
            with pytest.raises(urllib.error.HTTPError) as unauth_err:
                urlopen(req_unauth, timeout=5)  # noqa: S310
            assert unauth_err.value.code == 401

            auth = {"authorization": "Bearer test-token", "content-type": "application/json"}

            # URL-encoded message ID is unquoted on GET.
            req_get = Request(
                f"{origin}/gmail/v1/users/me/messages/{quote('msg/1', safe='')}",
                headers={"authorization": "Bearer test-token"},
            )
            with urlopen(req_get, timeout=5) as resp:  # noqa: S310
                msg = json.loads(resp.read().decode("utf-8"))
            assert msg["id"] == "msg/1"

            # Missing message on modify returns 404 (not KeyError / 500).
            req_mod = Request(
                f"{origin}/gmail/v1/users/me/messages/does-not-exist/modify",
                data=b'{"addLabelIds": ["INBOX"]}',
                headers=auth,
                method="POST",
            )
            with pytest.raises(urllib.error.HTTPError) as mod_err:
                urlopen(req_mod, timeout=5)  # noqa: S310
            assert mod_err.value.code == 404

            # POST /messages/batchModify works.
            req_bm = Request(
                f"{origin}/gmail/v1/users/me/messages/batchModify",
                data=json.dumps({"ids": ["msg/1"], "removeLabelIds": ["UNREAD"]}).encode(),
                headers=auth,
                method="POST",
            )
            with urlopen(req_bm, timeout=5) as resp:  # noqa: S310
                assert resp.status == 204
            assert "UNREAD" not in gmail.mailbox.messages["msg/1"]["labels"]

            # POST /watch works.
            req_watch = Request(
                f"{origin}/gmail/v1/users/me/watch",
                data=json.dumps({"topicName": "projects/p/topics/t"}).encode(),
                headers=auth,
                method="POST",
            )
            with urlopen(req_watch, timeout=5) as resp:  # noqa: S310
                watch = json.loads(resp.read().decode("utf-8"))
            assert "historyId" in watch
            assert "expiration" in watch

            raise RuntimeError("boom")

    # After exiting the context manager (even via exception), the HTTP server must be closed.
    with pytest.raises(urllib.error.URLError):
        urlopen(f"{origin}/gmail/v1/users/me/profile", timeout=2)  # noqa: S310
