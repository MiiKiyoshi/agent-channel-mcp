"""End-to-end delivery tests for the local agent channel."""

from __future__ import annotations

import json
import os
from pathlib import Path
import selectors
import shutil
import sqlite3
import subprocess
import sys
import threading
import time

import pytest

from agent_channel_mcp import waiter
from agent_channel_mcp.store import PRESENCE_LEASE_SECONDS, Store
from agent_channel_mcp.server import Channel
from agent_channel_mcp.waiter import PART_CHARS, PART_PAUSE_SECONDS, render_codex, render_message, render_parts
from fake_app_server import FakeCodex


def wait_for(predicate, timeout: float = 4.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.03)
    pytest.fail("timed out waiting for delivery state")


def make_store(tmp_path: Path) -> Store:
    return Store(tmp_path / "channel.sqlite3")


def send_one(store: Store, sender_id: str, recipient: str, text: str) -> int:
    return store.send(sender_id, text, to=recipient)[0]["message_id"]


def test_pending_replays_until_ack_and_ack_is_receiver_scoped(tmp_path):
    store = make_store(tmp_path)
    alice = store.participant("room", "alice")
    bob = store.participant("room", "bob")
    message_id = send_one(store, alice["id"], bob["name"], "hello")

    assert store.pending(bob["id"]) == {
        "id": message_id,
        "room": "room",
        "sender": alice["name"],
        "recipient": bob["name"],
        "text": "hello",
    }
    assert store.pending(bob["id"])["id"] == message_id
    store.ack(alice["id"], message_id)
    assert store.pending(bob["id"])["id"] == message_id
    store.ack(bob["id"], message_id)
    assert store.pending(bob["id"]) is None
    store.close()


def test_messages_are_persistent_ordered_and_isolated_by_room(tmp_path):
    db = tmp_path / "channel.sqlite3"
    first = Store(db)
    sender = first.participant("one", "sender")
    receiver = first.participant("one", "receiver")
    other_receiver = first.participant("two", "receiver")
    first_id = send_one(first, sender["id"], receiver["name"], "first")
    second_id = send_one(first, sender["id"], receiver["name"], "second")
    assert first.participant("one", "receiver") == receiver
    assert first.participants("two") == [other_receiver]
    first.close()

    reopened = Store(db)
    assert reopened.pending(receiver["id"])["id"] == first_id
    reopened.ack(receiver["id"], first_id)
    assert reopened.pending(receiver["id"])["id"] == second_id
    assert reopened.pending(other_receiver["id"]) is None
    reopened.close()


def test_send_rejects_unknown_recipient_and_cross_room_target(tmp_path):
    store = make_store(tmp_path)
    sender = store.participant("one", "sender")
    other = store.participant("two", "other")
    with pytest.raises(ValueError):
        store.send(sender["id"], "message", to="missing")
    with pytest.raises(ValueError):
        store.send(sender["id"], "message", to=other["name"])
    store.close()


def test_broadcast_to_an_empty_room_is_refused(tmp_path):
    store = make_store(tmp_path)
    plan = store.participant("room", "plan")
    with pytest.raises(ValueError, match="No one else is in this room"):
        store.send(plan["id"], "hello")
    store.close()


def test_broadcast_targets_every_other_registered_participant(tmp_path):
    store = make_store(tmp_path)
    plan = store.participant("room", "plan")
    execute = store.participant("room", "exec")
    review = store.participant("room", "review")
    other = store.participant("other", "exec")

    deliveries = store.send(plan["id"], "all")
    assert [delivery["to"] for delivery in deliveries] == ["exec", "review"]
    assert store.pending(execute["id"])["text"] == "all"
    assert store.pending(review["id"])["text"] == "all"
    assert store.pending(plan["id"]) is None
    assert store.pending(other["id"]) is None
    store.close()


def test_rename_leave_and_rejoin_preserve_pending_messages(tmp_path):
    store = make_store(tmp_path)
    sender = store.participant("room", "plan")
    receiver = store.participant("room", "exec")
    message_id = send_one(store, sender["id"], receiver["name"], "pending")
    token = "session-token"
    store.activate(receiver["id"], token)

    renamed = store.rename(receiver["id"], "run")
    assert renamed == {**receiver, "name": "run"}
    assert [p["name"] for p in store.participants("room")] == ["plan", "run"]
    assert store.leave(receiver["id"], token) == renamed
    assert [p["name"] for p in store.participants("room")] == ["plan"]
    with pytest.raises(ValueError, match="Recipient"):
        store.send(sender["id"], "after leave", to="run")

    rejoined = store.participant("room", "run")
    assert rejoined == renamed
    assert store.pending(rejoined["id"])["id"] == message_id
    store.close()


def test_join_collects_inactive_rooms_without_pending_messages(tmp_path):
    store = make_store(tmp_path)
    store.participant("empty", "plan")

    used_sender = store.participant("used", "plan")
    used_receiver = store.participant("used", "exec")
    used_message = send_one(store, used_sender["id"], used_receiver["name"], "done")
    store.ack(used_receiver["id"], used_message)

    pending_sender = store.participant("pending", "plan")
    pending_receiver = store.participant("pending", "exec")
    send_one(store, pending_sender["id"], pending_receiver["name"], "keep")

    active = store.participant("active", "plan")
    store.activate(active["id"], "active-token")
    with store.db:
        store.db.execute(
            "UPDATE rooms SET last_activity=?", (int(time.time()) - 12 * 60 * 60 - 1,)
        )

    store.participant("trigger", "plan")
    rooms = {row["name"] for row in store.db.execute("SELECT name FROM rooms")}
    assert rooms == {"active", "pending", "trigger"}
    assert store.pending(pending_receiver["id"])["text"] == "keep"
    assert store.db.execute(
        "SELECT 1 FROM messages WHERE id=?", (used_message,)
    ).fetchone() is None
    store.close()


def test_existing_database_is_migrated_without_losing_participants(tmp_path):
    path = tmp_path / "channel.sqlite3"
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE participants (
            id TEXT PRIMARY KEY, room TEXT NOT NULL, name TEXT NOT NULL,
            token TEXT, UNIQUE(room, name)
        );
        INSERT INTO participants(id, room, name, token)
            VALUES ('participant-id', 'room', 'plan', 'session-token');
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender_id TEXT NOT NULL REFERENCES participants(id),
            recipient_id TEXT NOT NULL REFERENCES participants(id),
            text TEXT NOT NULL, acknowledged INTEGER NOT NULL DEFAULT 0
        );
        INSERT INTO messages(sender_id, recipient_id, text)
            VALUES ('participant-id', 'participant-id', 'kept');
        CREATE TABLE waiter_requests (
            participant_id TEXT PRIMARY KEY REFERENCES participants(id) ON DELETE CASCADE,
            token TEXT NOT NULL, codex_thread TEXT NOT NULL, requested_at INTEGER NOT NULL
        );
        INSERT INTO waiter_requests VALUES ('participant-id', 'session-token', 'thread-7', 5);
    """)
    db.close()

    store = Store(path)
    columns = {row["name"] for row in store.db.execute("PRAGMA table_info(participants)")}
    assert {"left_at", "connection_heartbeat_at"} <= columns
    assert store.participants("room") == [
        {"id": "participant-id", "room": "room", "name": "plan"}
    ]
    assert store.pending("participant-id")["text"] == "kept"
    assert store.db.execute("SELECT 1 FROM rooms WHERE name='room'").fetchone() is not None
    waiter_columns = {
        row["name"] for row in store.db.execute("PRAGMA table_info(waiter_runs)")
    }
    assert {"pid", "heartbeat_at", "exit_kind", "last_error"} <= waiter_columns
    request_columns = [
        row["name"] for row in store.db.execute("PRAGMA table_info(waiter_requests)")
    ]
    assert request_columns == ["token", "codex_thread", "requested_at", "request_id"]
    assert store.waiter_request("session-token") == {
        "codex_thread": "thread-7", "requested_at": 5, "request_id": None
    }
    store.close()


def test_stale_registered_roles_are_reported_offline(tmp_path):
    store = make_store(tmp_path)
    active = store.participant("room", "active")
    research = store.participant("room", "research")
    write = store.participant("room", "write")
    store.activate(active["id"], "active-token")
    store.activate(research["id"], "research-token")
    store.activate(write["id"], "write-token")
    active_run = store.waiter_started(active["id"], "active-token", 1001)
    write_run = store.waiter_started(write["id"], "write-token", 1002)
    now = int(time.time())
    stale = now - PRESENCE_LEASE_SECONDS - 1
    with store.db:
        store.db.execute(
            "UPDATE participants SET connection_heartbeat_at=? WHERE id IN (?, ?)",
            (stale, research["id"], write["id"]),
        )
        store.db.execute(
            "UPDATE waiter_runs SET heartbeat_at=? WHERE id=?", (stale, write_run)
        )
    # Presence also lives in files beside the database; age those the same way.
    for token in ("research-token", "write-token"):
        os.utime(store._presence_path("connection", token), (stale, stale))
    store._presence_touch("waiter", "write-token")
    os.utime(store._presence_path("waiter", "write-token"), (stale, stale))

    assert store.registered_roles("room") == ["active", "research", "write"]
    assert store.role_statuses("room", now=now) == [
        {"name": "active", "connection": "active", "waiter": "active"},
        {"name": "research", "connection": "offline", "waiter": "offline"},
        {"name": "write", "connection": "offline", "waiter": "offline"},
    ]
    store.waiter_finished("active-token", "normal", 0, "test complete")
    assert store.last_waiter(active["id"], "active-token")["id"] == active_run
    store.close()


def _waiter_command(db: Path, token: str):
    return [
        sys.executable,
        "-m",
        "agent_channel_mcp.waiter",
        "--db",
        str(db),
        "--token",
        token,
    ]


def _active(store: Store, participant: dict, token: str):
    store.activate(participant["id"], token)


def _stop_waiter(process: subprocess.Popen, store: Store, token: str):
    store.deactivate(token)
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.terminate()
        process.wait(timeout=2)
    if process.stdout:
        process.stdout.close()
    if process.stderr:
        process.stderr.close()


def test_a_codex_delivery_says_how_a_reply_reaches_the_room():
    """On a Codex thread a message sits in the user's turn. What it is handed ends with how
    a reply reaches the room, kept apart from the sender's text and built from the delivery.
    A Claude session reads the same message as a monitor event, and gets it unchanged."""
    message = {"id": 42, "room": "deck-edit-postmortem", "sender": "claude", "text": "Please review.\nThanks"}
    assert render_codex(message) == (
        "42 deck-edit-postmortem claude\nPlease review.\nThanks\n\n"
        '[agent-channel] If a reply is needed, call send with room="deck-edit-postmortem" and to="claude". '
        "An answer in your own chat is not sent to this room.")
    assert render_parts(message) == ["42 deck-edit-postmortem claude\nPlease review.\nThanks"]


def test_a_waiter_whose_connection_closed_says_to_join_again(tmp_path):
    """A waiter is re-armed by running the same command again, without join. Once the
    connection behind it has closed, that command can only end, and it says so where the
    agent reads, so the agent joins again instead of believing a waiter runs."""
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    store.deactivate(token)
    try:
        ended = subprocess.run(_waiter_command(db, token), capture_output=True, text=True, timeout=10)
    finally:
        store.close()
    assert ended.returncode == 0, ended.stderr
    assert ended.stdout == "The waiter ended because this connection closed. Call join again and follow its result.\n"


def test_waiter_delivers_text_and_acks_after_stdout_success(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(
        _waiter_command(db, token),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        message_id = send_one(store, sender["id"], receiver["name"], "hello")
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        ready = selector.select(timeout=4)
        assert ready, process.stderr.read()
        header = process.stdout.readline()
        body = process.stdout.readline()
        selector.close()
        assert header == f"{message_id} room sender\n"
        assert body == "hello\n"
        wait_for(lambda: store.pending(receiver["id"]) is None)
    finally:
        _stop_waiter(process, store, token)
        store.close()


def test_waiter_preserves_pending_when_stdout_is_unwritable(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    send_one(store, sender["id"], receiver["name"], "hello")
    token = "session-token"
    _active(store, receiver, token)
    with open(os.devnull, "w", encoding="utf-8") as stdin, open("/dev/full", "w") as full:
        process = subprocess.Popen(
            _waiter_command(db, token), stdin=stdin, stdout=full, stderr=subprocess.PIPE, text=True
        )
        wait_for(lambda: process.poll() is not None)
    assert store.pending(receiver["id"]) is not None
    store.close()


def test_waiter_retries_refused_codex_queue_add_without_ack(tmp_path):
    db = tmp_path / "channel.sqlite3"
    codex = FakeCodex(tmp_path / "bin", add_error="thread not found")
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    send_one(store, sender["id"], receiver["name"], "hello")
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(_waiter_command(db, token) + ["--codex", "thread-42"], env=codex.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_for(lambda: "thread/queue/add" in codex.requests())
    time.sleep(0.1)
    assert store.pending(receiver["id"]) is not None
    run = wait_for(lambda: store.last_waiter(receiver["id"], token))
    wait_for(lambda: store.last_waiter(receiver["id"], token)["last_error"])
    assert store.last_waiter(receiver["id"], token)["last_error"] == (
        f"codex app-server thread not found for message {store.pending(receiver['id'])['id']}"
    )
    assert run["ended_at"] is None
    assert codex.texts("thread-42") == []
    codex.set(add_error=None)                                  # the refusal was answered: it may add
    wait_for(lambda: store.pending(receiver["id"]) is None, timeout=10)
    assert len(codex.texts("thread-42")) == 1
    _stop_waiter(process, store, token)
    store.close()


def test_waiter_codex_queue_acks_and_preserves_message_text(tmp_path):
    db = tmp_path / "channel.sqlite3"
    codex = FakeCodex(tmp_path / "bin")
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    text = "$(touch " + str(tmp_path / "pwned") + ") ' \" café ☕"
    message_id = send_one(store, sender["id"], receiver["name"], text)
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(
        _waiter_command(db, token) + ["--codex", "thread-42"],
        env=codex.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        wait_for(lambda: store.pending(receiver["id"]) is None)
        assert codex.texts("thread-42") == [render_codex(
            {"id": message_id, "room": "room", "sender": "sender", "text": text})]
        [item] = codex.items("thread-42")
        assert item["clientId"] == f"agent-channel:{store.channel_id}:{message_id}"
        assert not (tmp_path / "pwned").exists()
        assert message_id > 0
    finally:
        _stop_waiter(process, store, token)
        store.close()


def _fake_agentapi(directory: Path) -> tuple[dict, Path, Path]:
    """An Antigravity executable whose agentapi writes each call's arguments to a log and,
    while the refusal file exists, answers as one that cannot reach its session."""
    directory.mkdir()
    log, refusal = directory / "calls.jsonl", directory / "refuse"
    executable = directory / "agy"
    executable.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"with open({str(log)!r}, 'a', encoding='utf-8') as file:\n"
        "    file.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        f"if os.path.exists({str(refusal)!r}):\n"
        "    print(json.dumps({'response': {}, 'error': 'connection refused'}))\n"
        "    sys.exit(1)\n"
        "print(json.dumps({'response': {}}))\n",
        encoding="utf-8",
    )
    executable.chmod(0o700)
    return {**os.environ, "ANTIGRAVITY_AGENTAPI_EXE": str(executable)}, log, refusal


def _agentapi_calls(log: Path) -> list[list[str]]:
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]


def test_waiter_hands_a_message_to_the_antigravity_conversation_and_acks(tmp_path):
    """An Antigravity agent reads nothing a background command prints until it looks, so the
    waiter it started puts each message in its conversation through agentapi, with the note
    on how a reply reaches the room, and acknowledges it only once agentapi took it."""
    db = tmp_path / "channel.sqlite3"
    env, log, _ = _fake_agentapi(tmp_path / "bin")
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    text = "-$(touch " + str(tmp_path / "pwned") + ") ' \" café ☕"
    message_id = send_one(store, sender["id"], receiver["name"], text)
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                               env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_for(lambda: store.pending(receiver["id"]) is None)
        assert _agentapi_calls(log) == [["agentapi", "send-message", "--", "conversation-7", render_codex(
            {"id": message_id, "room": "room", "sender": "sender", "text": text})]]
        assert not (tmp_path / "pwned").exists()
    finally:
        _stop_waiter(process, store, token)
        store.close()


def test_waiter_keeps_a_message_agentapi_refused_and_sends_it_again(tmp_path):
    db = tmp_path / "channel.sqlite3"
    env, log, refusal = _fake_agentapi(tmp_path / "bin")
    refusal.touch()
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    message_id = send_one(store, sender["id"], receiver["name"], "hello")
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                               env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_for(lambda: store.last_waiter(receiver["id"], token)
                 and store.last_waiter(receiver["id"], token)["last_error"])
        assert store.last_waiter(receiver["id"], token)["last_error"] == (
            'antigravity agentapi exit status 1: {"response": {}, "error": "connection refused"} '
            f"for message {message_id}")
        assert store.pending(receiver["id"])["id"] == message_id
        refusal.unlink()                                   # the session is reachable again
        wait_for(lambda: store.pending(receiver["id"]) is None, timeout=10)
        assert len(_agentapi_calls(log)) == 2
    finally:
        _stop_waiter(process, store, token)
        store.close()


def test_a_message_too_long_for_one_argument_goes_to_antigravity_as_parts(tmp_path, monkeypatch):
    env, log, _ = _fake_agentapi(tmp_path / "bin")
    monkeypatch.setattr(waiter, "ANTIGRAVITY_PART_CHARS", 300)
    message = {"id": 42, "room": "room", "sender": "claude", "text": "\n".join(["x" * 120] * 6)}
    waiter.deliver_to_antigravity(env["ANTIGRAVITY_AGENTAPI_EXE"], "conversation-7", message)
    parts = [call[-1] for call in _agentapi_calls(log)]
    assert len(parts) > 1 and all(len(part) <= 300 for part in parts)
    assert parts[0].startswith(f"42 room claude 1/{len(parts)}\n")
    assert parts[-1].endswith(waiter.reply_note(message))


def test_an_antigravity_waiter_started_outside_antigravity_ends_with_why(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    env = {key: value for key, value in os.environ.items() if key != "ANTIGRAVITY_AGENTAPI_EXE"}
    ended = subprocess.run(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                           env=env, capture_output=True, text=True, timeout=10)
    try:
        assert ended.returncode != 0
        assert store.last_waiter(receiver["id"], token)["detail"] == (
            "ValueError: ANTIGRAVITY_AGENTAPI_EXE is not set: the waiter must be started by the "
            "Antigravity agent it delivers to")
    finally:
        store.close()



@pytest.mark.skipif(not Path("/proc/self/exe").exists(), reason="Linux keeps a running program under /proc")
def test_agentapi_runs_from_the_session_that_runs_an_executable_an_update_removed(tmp_path):
    """An update of Antigravity removes the executable a running session was started from, and
    the session still names it to the commands it runs. The waiter, a child of that session,
    runs agentapi from the session's own program."""
    (tmp_path / "bin").mkdir()
    agy = tmp_path / "bin" / "agy"
    shutil.copy("/bin/sh", agy)                  # a program that runs, standing in for agy
    log = tmp_path / "calls"
    # Run as `agy agentapi send-message -- ...`, the shell reads ./agentapi and logs its arguments.
    (tmp_path / "agentapi").write_text(f'printf "%s\\n" "$@" >> {log}\n', encoding="utf-8")
    message = {"id": 5, "room": "room", "sender": "author", "text": "hello"}
    deliver = ("import json, os, sys; from agent_channel_mcp import waiter; "
               "waiter.deliver_to_antigravity(os.environ['ANTIGRAVITY_AGENTAPI_EXE'], 'conversation-7', "
               "json.loads(sys.argv[1]))")
    # The session removes its own file, then runs the command that delivers, and waits for it.
    session = subprocess.run(
        [str(agy), "-c", 'rm "$ANTIGRAVITY_AGENTAPI_EXE"; "$PY" -c "$DELIVER" "$MESSAGE"; status=$?; exit $status'],
        cwd=tmp_path, capture_output=True, text=True, timeout=30,
        env={**os.environ, "ANTIGRAVITY_AGENTAPI_EXE": str(agy), "PY": sys.executable, "DELIVER": deliver,
             "MESSAGE": json.dumps(message)})
    assert session.returncode == 0, session.stderr
    assert not agy.exists()
    noted = {**message, "text": f"hello\n\n{waiter.reply_note(message)}"}
    assert log.read_text(encoding="utf-8").split("\n", 3)[:3] == ["send-message", "--", "conversation-7"]
    assert log.read_text(encoding="utf-8").split("\n", 3)[3] == render_parts(noted, waiter.ANTIGRAVITY_PART_CHARS)[0] + "\n"


def test_an_antigravity_waiter_whose_executable_is_gone_ends_with_why(tmp_path):
    """With the executable removed and no process left that runs it, no attempt can deliver:
    the waiter ends with the reason instead of trying again, at its start or once it runs."""
    db = tmp_path / "channel.sqlite3"
    env, log, _ = _fake_agentapi(tmp_path / "bin")
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    gone = f"AntigravityGone: {env['ANTIGRAVITY_AGENTAPI_EXE']} is gone, as an update of Antigravity " \
           "removes the executable a running session was started from, and no process of this " \
           "waiter's runs it: restart Antigravity and join again"
    try:
        process = subprocess.Popen(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                                   env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        wait_for(lambda: store.last_waiter(receiver["id"], token))
        Path(env["ANTIGRAVITY_AGENTAPI_EXE"]).unlink()            # an update while it runs
        message_id = send_one(store, sender["id"], receiver["name"], "hello")
        assert process.wait(timeout=15) != 0
        assert store.last_waiter(receiver["id"], token)["detail"] == gone
        assert store.pending(receiver["id"])["id"] == message_id
        assert _agentapi_calls(log) == []
        again = subprocess.run(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                               env=env, capture_output=True, text=True, timeout=10)
        assert again.returncode != 0
        assert store.last_waiter(receiver["id"], token)["detail"] == gone
    finally:
        store.close()

@pytest.mark.parametrize("body,expected", [
    ("a" * 499, "a" * 499),
    ("a" * 500, "a" * 500),
    ("a" * 501, "a" * 500 + "\na"),
    ("a" * 1001, "a" * 500 + "\n" + "a" * 500 + "\na"),
    ("  a\t\n\n b \n", "  a\t\n\n b \n"),
    ("a" * 499 + "😀Z", "a" * 499 + "\n😀Z"),
    ("😀" * 251, "😀" * 250 + "\n😀"),
])
def test_forced_wrap_preserves_text_and_existing_newlines(body, expected):
    actual = render_message({"id": 42, "room": "room", "sender": "claude", "text": body})
    assert actual == "42 room claude\n" + expected
    assert all(len(line.encode("utf-16-le")) <= 1000 for line in actual.split("\n"))


def test_wrap_breaks_after_a_space_and_keeps_every_character():
    body = "word " * 150 + "x" * 520 + " tail"
    rendered = render_message({"id": 42, "room": "room", "sender": "claude", "text": body})
    lines = rendered.split("\n")[1:]
    assert "".join(lines) == body
    assert all(len(line.encode("utf-16-le")) // 2 <= 500 for line in lines)
    # A segment with a space ends after it, so no word is cut. The run of x has none.
    assert lines[0].endswith(" ") and lines[0] == "word " * 100
    assert lines[1] == "word " * 50
    assert lines[2] == "x" * 500


def test_a_short_message_is_one_part():
    message = {"id": 7, "room": "room", "sender": "codex", "text": "hello\nthere"}
    assert render_parts(message) == [render_message(message)]


def test_a_long_message_is_split_between_lines_into_numbered_parts():
    body = "\n".join(f"{n:03d} " + "y" * 95 for n in range(80))    # 80 lines, 8,000 characters
    message = {"id": 7, "room": "room", "sender": "codex", "text": body}
    parts = render_parts(message)
    assert len(parts) == 4
    assert all(len(part) <= PART_CHARS for part in parts)
    assert [part.split("\n")[0] for part in parts] == [f"7 room codex {k}/4" for k in range(1, 5)]
    assert "\n".join(part.split("\n", 1)[1] for part in parts) == body


def test_waiter_prints_a_long_message_as_parts_far_enough_apart(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(_waiter_command(db, token), stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    body = "\n".join("z" * 99 for _ in range(60))                    # 6,000 characters
    try:
        message_id = send_one(store, sender["id"], receiver["name"], body)
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=4), process.stderr.read()
        selector.close()
        headers, arrivals, lines = [], [], []
        while len(headers) < 3:
            line = process.stdout.readline()
            assert line, process.stderr.read()
            if line.startswith(f"{message_id} room sender"):
                headers.append(line.rstrip("\n"))
                arrivals.append(time.monotonic())
            else:
                lines.append(line.rstrip("\n"))
        while len(lines) < 60:
            lines.append(process.stdout.readline().rstrip("\n"))
        assert headers == [f"{message_id} room sender {k}/3" for k in (1, 2, 3)]
        assert lines == ["z" * 99] * 60
        # Lines printed within 200 ms of each other would reach Claude Code as one event.
        assert all(later - earlier >= PART_PAUSE_SECONDS * 0.8
                   for earlier, later in zip(arrivals, arrivals[1:]))
        wait_for(lambda: store.pending(receiver["id"]) is None)
    finally:
        _stop_waiter(process, store, token)
        store.close()


def test_waiter_keeps_back_to_back_messages_apart(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    # Both are pending before the waiter starts, so it prints them one right after the other.
    # Each fits in one part, but together they pass what one Monitor event shows.
    first = send_one(store, sender["id"], receiver["name"], "\n".join("a" * 99 for _ in range(17)))
    second = send_one(store, sender["id"], receiver["name"], "\n".join("b" * 99 for _ in range(24)))
    process = subprocess.Popen(_waiter_command(db, token), stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    try:
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=4), process.stderr.read()
        selector.close()
        arrivals = {}
        while len(arrivals) < 2:
            line = process.stdout.readline()
            assert line, process.stderr.read()
            for message_id in (first, second):
                if line == f"{message_id} room sender\n":
                    arrivals[message_id] = time.monotonic()
        # Lines printed within 200 ms of each other would reach Claude Code as one event.
        assert arrivals[second] - arrivals[first] >= PART_PAUSE_SECONDS * 0.8
        wait_for(lambda: store.pending(receiver["id"]) is None)
    finally:
        _stop_waiter(process, store, token)
        store.close()


def test_only_one_waiter_holds_participant_lock(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    first = subprocess.Popen(_waiter_command(db, token), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    selector = selectors.DefaultSelector()
    try:
        message_id = send_one(store, sender["id"], receiver["name"], "lock held")
        selector.register(first.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=3)
        assert first.stdout.readline() == f"{message_id} room sender\n"
        assert first.stdout.readline() == "lock held\n"
        second = subprocess.run(_waiter_command(db, token), capture_output=True,
                                text=True, timeout=3)
        assert second.returncode != 0
        assert "Already running" in second.stderr
        assert first.poll() is None
    finally:
        selector.close()
        _stop_waiter(first, store, token)
        store.close()


def test_new_session_waiter_takes_over_after_token_change(tmp_path):
    db = tmp_path / "channel.sqlite3"
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    old_token = "old-session-token"
    new_token = "new-session-token"
    _active(store, receiver, old_token)
    old = subprocess.Popen(
        _waiter_command(db, old_token),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    new = None
    old_lock = db.with_name(f"{db.name}.{old_token}.wait.lock")
    new_lock = db.with_name(f"{db.name}.{new_token}.wait.lock")
    try:
        wait_for(lambda: old_lock.exists() and old_lock.read_text() == old_token)
        _active(store, receiver, new_token)
        new = subprocess.Popen(
            _waiter_command(db, new_token),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        wait_for(lambda: old.poll() is not None)
        wait_for(lambda: new_lock.exists() and new_lock.read_text() == new_token)
        message_id = send_one(store, sender["id"], receiver["name"], "after takeover")
        selector = selectors.DefaultSelector()
        selector.register(new.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=3)
        assert new.stdout.readline() == f"{message_id} room sender\n"
        assert new.stdout.readline() == "after takeover\n"
        selector.close()
    finally:
        if old.poll() is None:
            old.terminate()
            old.wait(timeout=2)
        if new is not None:
            _stop_waiter(new, store, new_token)
        if old.stdout:
            old.stdout.close()
        if old.stderr:
            old.stderr.close()
        store.close()


def test_waiter_records_signal_exit_and_join_reports_abrupt_loss(tmp_path):
    channel = Channel(tmp_path / "channel.sqlite3")
    joined = channel.join("room", "plan")
    participant = joined["participant"]
    process = subprocess.Popen(
        _waiter_command(channel.store.path, channel.token),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_for(lambda: channel.store.last_waiter(participant["id"], channel.token))
        process.terminate()
        assert process.wait(timeout=2) == 128 + 15
        run = channel.store.last_waiter(participant["id"], channel.token)
        assert run["exit_kind"] == "signal"
        assert run["exit_code"] == 128 + 15
        assert run["detail"] == "SIGTERM"
        signaled = channel.join("room", "plan")
        assert signaled["waiter"] == "offline"
        assert signaled["waiter_detail"]["reason"] == "SIGTERM"
        assert signaled["waiter_detail"]["exit_kind"] == "signal"

        replacement = subprocess.Popen(
            _waiter_command(channel.store.path, channel.token),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        wait_for(
            lambda: channel.store.last_waiter(participant["id"], channel.token)["id"]
            > run["id"]
        )
        replacement.kill()
        replacement.wait(timeout=2)
        replacement_run = channel.store.last_waiter(participant["id"], channel.token)
        stale_heartbeat = int(time.time()) - PRESENCE_LEASE_SECONDS - 1
        with channel.store.db:
            channel.store.db.execute(
                "UPDATE waiter_runs SET heartbeat_at=? WHERE id=?",
                (stale_heartbeat, replacement_run["id"]),
            )
        os.utime(channel.store._presence_path("waiter", channel.token),
                 (stale_heartbeat, stale_heartbeat))     # the lock file the waiter touched
        status = channel.join("room", "plan")
        assert status["waiter"] == "offline"
        assert status["waiter_detail"]["reason"] == "heartbeat lease expired"
        assert status["waiter_detail"]["last_seen_at"] == stale_heartbeat
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=2)
        if "replacement" in locals() and replacement.poll() is None:
            replacement.kill()
            replacement.wait(timeout=2)
        for candidate in (process, locals().get("replacement")):
            if candidate is not None and candidate.stdout:
                candidate.stdout.close()
            if candidate is not None and candidate.stderr:
                candidate.stderr.close()
        channel.close()


def test_mcp_managed_codex_waiter_outlives_launcher_and_delivers(
    tmp_path, monkeypatch
):
    db = tmp_path / "channel.sqlite3"
    codex = FakeCodex(tmp_path / "bin").apply(monkeypatch)
    channel = Channel(db)
    sender = channel.store.participant("room", "sender")
    joined = channel.join("room", "receiver", "codex")
    receiver = joined["participant"]
    token = channel.token
    try:
        launcher = subprocess.run(
            _waiter_command(db, token)
            + ["--register", "--codex", "thread-42"],
            env=os.environ.copy(),
            capture_output=True,
            text=True,
            timeout=4,
        )
        assert launcher.returncode == 0, launcher.stderr
        run = wait_for(lambda: channel.store.last_waiter(receiver["id"], token))
        assert run["ended_at"] is None
        assert channel.join("room", "receiver", "codex")["waiter"] == "active"

        message_id = send_one(
            channel.store, sender["id"], receiver["name"], "managed"
        )
        wait_for(lambda: channel.store.pending(receiver["id"]) is None)
        assert codex.texts("thread-42") == [render_codex(
            {"id": message_id, "room": "room", "sender": "sender", "text": "managed"})]
    finally:
        channel.store.deactivate(token)
        wait_for(
            lambda: (
                channel.store.last_waiter(receiver["id"], token) is not None
                and channel.store.last_waiter(receiver["id"], token)["ended_at"]
                is not None
            )
        )
        run = channel.store.last_waiter(receiver["id"], token)
        assert run["exit_kind"] == "normal"
        assert run["detail"] == "token inactive"
        channel.close()


def test_the_conversation_that_already_receives_runs_the_waiter_again_and_it_ends_at_once(tmp_path):
    """Joining again in the conversation that receives gives the command again. It ends at once
    and the running waiter goes on, as it also does after a start from another conversation
    that could not deliver."""
    db = tmp_path / "channel.sqlite3"
    env, log, _ = _fake_agentapi(tmp_path / "bin")
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    token = "session-token"
    _active(store, receiver, token)
    process = subprocess.Popen(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                               env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_for(lambda: store.last_waiter(receiver["id"], token))
        again = subprocess.run(_waiter_command(db, token) + ["--antigravity", "conversation-7"],
                               env=env, capture_output=True, text=True, timeout=10)
        assert again.returncode == 0
        assert "This conversation already receives the room's messages" in again.stdout
        outside = {key: value for key, value in env.items() if key != "ANTIGRAVITY_AGENTAPI_EXE"}
        refused = subprocess.run(_waiter_command(db, token) + ["--antigravity", "conversation-8"],
                                 env=outside, capture_output=True, text=True, timeout=10)
        assert refused.returncode != 0
        assert "ANTIGRAVITY_AGENTAPI_EXE is not set" in refused.stderr
        send_one(store, sender["id"], receiver["name"], "hello")
        wait_for(lambda: store.pending(receiver["id"]) is None)
        assert [call[3] for call in _agentapi_calls(log)] == ["conversation-7"]
        assert process.poll() is None
    finally:
        _stop_waiter(process, store, token)
        store.close()


def test_the_conversation_that_runs_the_waiter_last_receives(tmp_path):
    """Antigravity keeps one MCP connection for every conversation its agent opens. A waiter
    started in another conversation takes delivery over: the running one ends between
    messages and says so on stdout, and a message it could not deliver stays unacknowledged
    until the new one delivers it."""
    db = tmp_path / "channel.sqlite3"
    old_env, old_log, refusal = _fake_agentapi(tmp_path / "old")
    new_env, new_log, _ = _fake_agentapi(tmp_path / "new")
    refusal.touch()
    store = Store(db)
    sender = store.participant("room", "sender")
    receiver = store.participant("room", "receiver")
    send_one(store, sender["id"], receiver["name"], "hello")
    token = "session-token"
    _active(store, receiver, token)
    old = subprocess.Popen(_waiter_command(db, token) + ["--antigravity", "conversation-old"],
                           env=old_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    new = None
    try:
        wait_for(lambda: _agentapi_calls(old_log))
        new = subprocess.Popen(_waiter_command(db, token) + ["--antigravity", "conversation-new"],
                               env=new_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        assert old.wait(timeout=15) == 0
        assert old.stdout.read().strip() == waiter.MOVED
        wait_for(lambda: store.pending(receiver["id"]) is None, timeout=10)
        assert [call[3] for call in _agentapi_calls(new_log)] == ["conversation-new"]
        assert {call[3] for call in _agentapi_calls(old_log)} == {"conversation-old"}
        run = store.last_waiter(receiver["id"], token)
        assert run["pid"] == new.pid and run["ended_at"] is None
        assert new.poll() is None
    finally:
        for process in (new, old):
            if process is not None:
                _stop_waiter(process, store, token)
        store.close()


def test_a_waiter_waiting_for_the_lock_gives_way_to_a_later_conversation(tmp_path, monkeypatch):
    db = tmp_path / "channel.sqlite3"
    monkeypatch.setenv("ANTIGRAVITY_AGENTAPI_EXE", "agy")
    target = waiter.target_path(db, "token")
    held = waiter.lock(waiter.lock_path(db, "token"), owner="token")
    outcome = []

    def take_over():
        try:
            outcome.append(waiter.take_over(db, "token", "conversation-b"))
        except waiter.Moved:
            outcome.append("moved")

    thread = threading.Thread(target=take_over)
    thread.start()
    try:
        wait_for(lambda: waiter._target(target) == "conversation-b")
        waiter._set_target(target, "conversation-c")
        thread.join(timeout=5)
        assert outcome == ["moved"]
    finally:
        held.close()
        thread.join(timeout=5)
