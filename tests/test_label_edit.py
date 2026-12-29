"""Label editing: create, rename, restyle and delete labels in Gmail through
the runner; Gmail's answer is in the mirror at once."""

import asyncio
import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import mailtide
import pytest
from conftest import make_config, tokens
from fake_gmail import Mailbox
from mailtide.config import Blobs, Config, Database, Engine, Http, Quota
from mailtide.testing import FakeGmail, ManualClock

ACCOUNT = "alice@example.com"


def names(labels: list[mailtide.Label]) -> dict[str, str]:
    return {label.id: label.name for label in labels if label.kind == "user"}


def test_label_lifecycle(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    mailbox.add("m1", ["INBOX"])

    async def main() -> None:
        r = mailtide.Runner(make_config(origin), tokens)
        await r.migrate()
        await r.track(ACCOUNT)
        await r.run(ACCOUNT, budget_s=30)
        page = await r.changes(ACCOUNT)
        assert isinstance(page, mailtide.ChangePage)

        green = mailtide.LabelColor("#FFFFFF", "#16a766")
        work = await r.create_label(ACCOUNT, "Work", color=green, list_visibility="show_if_unread")
        assert (work.name, work.kind, work.parent_id) == ("Work", "user", None)
        assert work.color == mailtide.LabelColor("#ffffff", "#16a766"), "sent lower-cased"
        assert work.list_visibility == "show_if_unread"
        child = await r.create_label(ACCOUNT, "Work/2026")
        assert child.parent_id == work.id
        assert names(await r.labels(ACCOUNT)) == {work.id: "Work", child.id: "Work/2026"}

        await r.act(ACCOUNT, "change_labels", message_ids=["m1"], add_labels=[child.id])
        assert mailbox.messages["m1"]["labels"] == ["INBOX", child.id]

        update = await r.update_label(ACCOUNT, work.id, name="Job")
        assert isinstance(update, mailtide.LabelUpdate)
        assert update.label.name == "Job"
        assert update.label.color == work.color, "a rename keeps the style"
        assert [label.name for label in update.sublabels] == ["Job/2026"]
        restyled = await r.update_label(ACCOUNT, work.id, color=None, message_visibility="hide")
        assert (restyled.label.name, restyled.label.color) == ("Job", None)
        assert restyled.label.message_visibility == "hide"

        with pytest.raises(mailtide.LabelHasSublabels) as refused:
            await r.delete_label(ACCOUNT, work.id)
        assert refused.value.ids == [child.id]
        deletion = await r.delete_label(ACCOUNT, work.id, sublabels="delete")
        assert isinstance(deletion, mailtide.LabelDeletion)
        assert (deletion.deleted, deletion.already_gone) == ([child.id, work.id], [])
        assert names(await r.labels(ACCOUNT)) == {}
        [view] = await r.messages(ACCOUNT, ["m1"])
        assert view.labels == ["INBOX"], "a deleted label leaves the message at once"
        with pytest.raises(mailtide.LabelNotFound) as gone:
            await r.delete_label(ACCOUNT, work.id)  # nobody holds it any more
        assert gone.value.done == []

        later = await r.changes(ACCOUNT, since=page.next)
        assert isinstance(later, mailtide.ChangePage)
        assert any(isinstance(c, mailtide.LabelDefinitionsChanged) for c in later.changes)

        with pytest.raises(mailtide.InvalidLabel, match="blank"):
            await r.create_label(ACCOUNT, "  ")
        with pytest.raises(mailtide.InvalidLabel, match="palette"):
            await r.create_label(ACCOUNT, "X", color=mailtide.LabelColor("#123456", "#ffffff"))
        with pytest.raises(mailtide.InvalidLabel, match="system label"):
            await r.update_label(ACCOUNT, "INBOX", name="Mine")
        with pytest.raises(mailtide.LabelNotFound) as missing:
            await r.update_label(ACCOUNT, "Label_99", list_visibility="hide")
        assert missing.value.done == []
        top = await r.create_label(ACCOUNT, "Top")
        with pytest.raises(mailtide.InvalidLabel, match="under the label"):
            await r.update_label(ACCOUNT, top.id, name="Top/sub")

    asyncio.run(main())


def test_a_taken_name_raises_label_name_taken(gmail: tuple[Mailbox, str]) -> None:
    mailbox, origin = gmail
    lid = mailbox.create_label("Receipts")
    runner = mailtide.BlockingRunner(make_config(origin), tokens)
    runner.migrate()
    runner.track(ACCOUNT)
    runner.run(ACCOUNT, budget_s=30)
    with pytest.raises(mailtide.LabelNameTaken) as taken:
        runner.create_label(ACCOUNT, "receipts")
    existing = taken.value.existing
    assert existing is not None
    assert (existing.id, existing.name) == (lid, "Receipts")


def test_a_label_deleted_elsewhere_reaches_the_feed() -> None:
    clock = ManualClock()
    with FakeGmail() as gmail:
        lid = gmail.mailbox.create_label("Old")
        gmail.add("m1", ["INBOX", lid])
        gmail.add("m2", [lid])
        config = Config(
            Database("sqlite::memory:"),
            Blobs("memory:///"),
            http=Http(gmail_origin=gmail.origin),
            engine=Engine(label_refresh_s=600),
        )
        runner = mailtide.BlockingRunner(config, tokens, clock=clock)
        runner.migrate()
        runner.track(ACCOUNT)
        runner.run(ACCOUNT, budget_s=30)
        page = runner.changes(ACCOUNT)
        assert isinstance(page, mailtide.ChangePage)

        with gmail.mailbox.lock:
            gmail.mailbox.delete_label(lid, history=False)
        clock.advance(601)
        runner.run(ACCOUNT, budget_s=30)
        later = runner.changes(ACCOUNT, since=page.next)
        assert isinstance(later, mailtide.ChangePage)
        assert any(isinstance(c, mailtide.LabelDefinitionsChanged) for c in later.changes)
        removed = {c.id: c.removed for c in later.changes if isinstance(c, mailtide.LabelsChanged)}
        assert removed == {"m1": [lid], "m2": [lid]}
        assert [view.labels for view in runner.messages(ACCOUNT, ["m1", "m2"])] == [["INBOX"], []]


def test_blocking_runner_has_the_label_methods(gmail: tuple[Mailbox, str]) -> None:
    _, origin = gmail
    runner = mailtide.BlockingRunner(make_config(origin), tokens)
    runner.migrate()
    runner.track(ACCOUNT)
    runner.run(ACCOUNT, budget_s=30)
    label = runner.create_label(ACCOUNT, "Inbox zero", message_visibility="hide")
    assert isinstance(label, mailtide.Label)
    update = runner.update_label(ACCOUNT, label.id, name="Done", sublabels="leave")
    assert update.label.name == "Done"
    deletion = runner.delete_label(ACCOUNT, label.id)
    assert deletion.deleted == [label.id]
    read_only = mailtide.BlockingRunner(
        Config(Database("sqlite::memory:"), Blobs("memory:///"), access="read_only"), tokens
    )
    read_only.migrate()
    read_only.track(ACCOUNT)
    with pytest.raises(mailtide.ReadOnlyMode) as ro:
        read_only.create_label(ACCOUNT, "New")
    ro_done: list[str] = ro.value.done
    assert ro_done == []


def test_partial_update_label_preserves_name_taken_and_done_on_store_read_failure(
    tmp_path: Path,
) -> None:
    """A store read failure inside label_failure must not drop LabelNameTaken or .done."""
    db_path = tmp_path / "labels.sqlite"
    labels: dict[str, dict[str, str]] = {
        "INBOX": {"id": "INBOX", "name": "INBOX", "type": "system"},
        "UNREAD": {"id": "UNREAD", "name": "UNREAD", "type": "system"},
        "Label_work": {"id": "Label_work", "name": "Work", "type": "user"},
        "Label_a": {"id": "Label_a", "name": "Work/a", "type": "user"},
        "Label_b": {"id": "Label_b", "name": "Work/b", "type": "user"},
    }
    state: dict[str, object] = {"patched": [], "conflict_triggered": False, "conflict_name": ""}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            return

        def send_json(self, code: int, payload: object) -> None:
            raw = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path.endswith("/profile"):
                self.send_json(200, {"emailAddress": ACCOUNT, "historyId": "10"})
            elif path.endswith("/messages"):
                self.send_json(200, {"messages": []})
            elif path.endswith("/drafts"):
                self.send_json(200, {"drafts": []})
            elif path.endswith("/labels"):
                if state["conflict_triggered"]:
                    # Break mailtide_labels right before returning the conflict
                    # listing so label_failure's store read hits StoreUnavailable.
                    subprocess.run(
                        [
                            sys.executable,
                            "-c",
                            (
                                "import sqlite3, sys; "
                                "c = sqlite3.connect(sys.argv[1]); "
                                "c.execute('DROP TABLE mailtide_labels'); "
                                "c.commit(); c.close()"
                            ),
                            str(db_path),
                        ],
                        check=True,
                    )
                self.send_json(200, {"labels": list(labels.values())})
            else:
                self.send_json(404, {"error": {"code": 404, "message": "not found"}})

        def do_PATCH(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode())
            lid = self.path.split("?", 1)[0].rsplit("/", 1)[-1]
            patched = state["patched"]
            assert isinstance(patched, list)
            if not patched:
                labels[lid]["name"] = body["name"]
                patched.append(lid)
                self.send_json(200, labels[lid])
            else:
                state["conflict_triggered"] = True
                state["conflict_name"] = body["name"]
                labels["Label_conflict"] = {
                    "id": "Label_conflict",
                    "name": body["name"],
                    "type": "user",
                }
                self.send_json(
                    409,
                    {
                        "error": {
                            "code": 409,
                            "message": "Label name exists or conflicts",
                            "errors": [
                                {
                                    "reason": "alreadyExists",
                                    "message": "Label name exists or conflicts",
                                }
                            ],
                        }
                    },
                )

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        origin = f"http://127.0.0.1:{server.server_address[1]}"
        config = Config(
            Database(f"sqlite://{db_path}?mode=rwc"),
            Blobs("memory:///"),
            http=Http(gmail_origin=origin),
        )
        runner = mailtide.BlockingRunner(config, tokens)
        runner.migrate()
        runner.track(ACCOUNT)
        runner.run(ACCOUNT, budget_s=30)

        with pytest.raises(mailtide.LabelNameTaken) as exc_info:
            runner.update_label(ACCOUNT, "Label_work", name="Job")

        exc = exc_info.value
        assert exc.existing is not None
        assert exc.existing.id == "Label_conflict"
        assert exc.existing.name == state["conflict_name"]
        patched = state["patched"]
        assert isinstance(patched, list) and len(patched) == 1
        assert exc.done == patched
    finally:
        server.shutdown()
        server.server_close()


def test_shared_exceptions_carry_done_on_label_and_non_label_calls() -> None:
    """Shared exceptions typed with .done work on both label writes and other calls."""
    # Direct / non-label instances return an independent empty list (no AttributeError).
    g1 = mailtide.GmailUnavailable("down")
    g2 = mailtide.GmailUnavailable("down")
    g1_done: list[str] = g1.done
    assert g1_done == []
    g1_done.append("mutated")
    assert g2.done == []

    q_done: list[str] = mailtide.QuotaDeferred("deferred").done
    w_done: list[str] = mailtide.WriteOutcomeUnknown("lost").done
    r_done: list[str] = mailtide.ReadOnlyMode("ro").done
    s_done: list[str] = mailtide.StoreUnavailable("db").done
    assert (q_done, w_done, r_done, s_done) == ([], [], [], [])

    # Non-label runner call raising ReadOnlyMode still exposes .done == [].
    read_only = mailtide.BlockingRunner(
        Config(Database("sqlite::memory:"), Blobs("memory:///"), access="read_only"),
        tokens,
    )
    read_only.migrate()
    read_only.track(ACCOUNT)
    with pytest.raises(mailtide.ReadOnlyMode) as non_label_ro:
        read_only.admit(ACCOUNT, "star", message_ids=["m1"])
    non_label_done: list[str] = non_label_ro.value.done
    assert non_label_done == []

    # Label writes raising GmailUnavailable, WriteOutcomeUnknown, and QuotaDeferred
    # populate .done with the sublabel ids already changed and satisfy ty check.
    def make_server(
        second_patch_mode: str, sublabel_count: int = 2
    ) -> tuple[ThreadingHTTPServer, list[str]]:
        labels: dict[str, dict[str, str]] = {
            "INBOX": {"id": "INBOX", "name": "INBOX", "type": "system"},
            "UNREAD": {"id": "UNREAD", "name": "UNREAD", "type": "system"},
            "Label_work": {"id": "Label_work", "name": "Work", "type": "user"},
        }
        for idx in range(sublabel_count):
            lid = f"Label_s{idx:02d}"
            labels[lid] = {"id": lid, "name": f"Work/s{idx:02d}", "type": "user"}
        patched: list[str] = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def send_json(self, code: int, payload: object) -> None:
                raw = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                path = self.path.split("?", 1)[0]
                if path.endswith("/profile"):
                    self.send_json(200, {"emailAddress": ACCOUNT, "historyId": "10"})
                elif path.endswith("/messages"):
                    self.send_json(200, {"messages": []})
                elif path.endswith("/drafts"):
                    self.send_json(200, {"drafts": []})
                elif path.endswith("/labels"):
                    self.send_json(200, {"labels": list(labels.values())})
                else:
                    self.send_json(404, {"error": {"code": 404, "message": "not found"}})

            def do_PATCH(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode())
                lid = self.path.split("?", 1)[0].rsplit("/", 1)[-1]
                if second_patch_mode == "ok" or not patched:
                    labels[lid]["name"] = body["name"]
                    patched.append(lid)
                    self.send_json(200, labels[lid])
                    return
                if second_patch_mode == "503":
                    self.send_json(
                        503,
                        {
                            "error": {
                                "code": 503,
                                "message": "backend error",
                                "errors": [{"reason": "backendError"}],
                            }
                        },
                    )
                elif second_patch_mode == "drop":
                    self.close_connection = True
                    self.connection.close()

        srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        return srv, patched

    # 1. GmailUnavailable on second sublabel patch.
    srv, patched = make_server("503")
    try:
        origin = f"http://127.0.0.1:{srv.server_address[1]}"
        runner = mailtide.BlockingRunner(make_config(origin), tokens)
        runner.migrate()
        runner.track(ACCOUNT)
        runner.run(ACCOUNT, budget_s=30)
        with pytest.raises(mailtide.GmailUnavailable) as exc_unavail:
            runner.update_label(ACCOUNT, "Label_work", name="Job")
        unavail_done: list[str] = exc_unavail.value.done
        assert unavail_done == patched and len(unavail_done) == 1
    finally:
        srv.shutdown()
        srv.server_close()

    # 2. WriteOutcomeUnknown on second sublabel patch (dropped connection).
    srv, patched = make_server("drop")
    try:
        origin = f"http://127.0.0.1:{srv.server_address[1]}"
        runner = mailtide.BlockingRunner(make_config(origin), tokens)
        runner.migrate()
        runner.track(ACCOUNT)
        runner.run(ACCOUNT, budget_s=30)
        with pytest.raises(mailtide.WriteOutcomeUnknown) as exc_unknown:
            runner.update_label(ACCOUNT, "Label_work", name="Job")
        unknown_done: list[str] = exc_unknown.value.done
        assert unknown_done == patched and len(unknown_done) == 1
    finally:
        srv.shutdown()
        srv.server_close()

    # 3. QuotaDeferred mid-rename: account_per_minute=86 admits labels.list (1)
    # plus 17 sublabel patches (85), then defers the 18th patch immediately.
    srv, patched = make_server("ok", sublabel_count=18)
    try:
        origin = f"http://127.0.0.1:{srv.server_address[1]}"
        clock = ManualClock(start_ms=1_700_000_000_000)
        config = Config(
            Database("sqlite::memory:"),
            Blobs("memory:///"),
            http=Http(gmail_origin=origin),
            quota=Quota(account_per_minute=86),
        )
        runner = mailtide.BlockingRunner(config, tokens, clock=clock)
        runner.migrate()
        runner.track(ACCOUNT)
        with pytest.raises(mailtide.QuotaDeferred) as exc_deferred:
            runner.update_label(ACCOUNT, "Label_work", name="Job", budget_s=10.0)
        deferred_done: list[str] = exc_deferred.value.done
        assert deferred_done == patched and len(deferred_done) == 17
        assert isinstance(exc_deferred.value.until_ms, int)
    finally:
        srv.shutdown()
        srv.server_close()
