import asyncio
import json
import os
import shlex
from pathlib import Path
import subprocess
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import Implementation
import pytest

from agent_channel_mcp import waiter as waiter_module
from agent_channel_mcp.server import Channel, create_server
from agent_channel_mcp.store import PRESENCE_LEASE_SECONDS, Store
from fake_app_server import FakeCodex


def test_identity_takeover_invalidates_old_session(tmp_path):
    path = tmp_path / "db"
    first, second = Channel(path), Channel(path)
    try:
        identity = first.join("room", "claude")["participant"]
        joined = second.join("room", "claude")
        assert joined["participant"] == identity
        assert not first.store.is_active(identity["id"], first.token)
        assert second.store.is_active(identity["id"], second.token)
        with pytest.raises(ValueError, match="no longer owns"):
            first.join("room", "claude")
        with pytest.raises(ValueError, match="no longer owns"):
            first.send("stale", to="claude")
        old_token = first.token
        # Every room was taken over: joining elsewhere starts a fresh connection identity.
        assert first.join("other", "claude")["rooms"] == ["other"]
        assert first.token != old_token
        first.close()
        first = None
        assert second.store.is_active(identity["id"], second.token)
    finally:
        if first is not None:
            first.close()
        second.close()


def test_reconnect_reports_previous_waiter_without_exit_record(tmp_path):
    path = tmp_path / "db"
    first = Channel(path)
    identity = first.join("room", "plan")["participant"]
    first.store.waiter_started(identity["id"], first.token, 12345)
    first.close()

    second = Channel(path)
    try:
        status = second.join("room", "plan")
        assert status["waiter"] == "offline"
        assert status["waiter_detail"]["reason"] == (
            "not started for this connection; previous waiter process disappeared "
            "without an exit record"
        )
        assert status["waiter_detail"]["previous_connection"] is True
        assert status["waiter_detail"]["pid"] == 12345
    finally:
        second.close()


def test_broadcast_rename_leave_and_rejoin(tmp_path):
    path = tmp_path / "db"
    plan, execute, review = Channel(path), Channel(path), Channel(path)
    try:
        plan.join("room", "plan")
        execute_identity = execute.join("room", "exec")["participant"]
        review.join("room", "review")

        directed = plan.send("one", to="exec")
        assert [delivery["to"] for delivery in directed["deliveries"]] == ["exec"]
        broadcast = plan.send("all")
        assert [delivery["to"] for delivery in broadcast["deliveries"]] == ["exec", "review"]

        renamed = execute.rename("run")
        assert renamed["participant"] == {**execute_identity, "name": "run"}
        assert renamed["registered_roles"] == ["plan", "review", "run"]
        with pytest.raises(ValueError, match="Recipient"):
            plan.send("old name", to="exec")
        assert plan.send("new name", to="run")["deliveries"][0]["to"] == "run"
        with pytest.raises(ValueError, match="already in use"):
            execute.rename("plan")

        old_token = review.token
        assert review.leave()["left"]["name"] == "review"
        assert [p["name"] for p in plan.store.participants("room")] == ["plan", "run"]
        assert plan.store.registered_roles("room") == ["plan", "run"]
        assert all(
            status["name"] != "review"
            for status in plan.store.role_statuses("room")
        )
        assert review.join("other", "review")["participant"]["room"] == "other"
        assert review.token != old_token
    finally:
        plan.close()
        execute.close()
        review.close()


def test_join_returns_waiter_command_and_old_token_is_invalidated(tmp_path):
    first = Channel(tmp_path / "db")
    try:
        result = first.join("room", "claude", "claude-code")
        identity = result["participant"]
        assert result["waiter"] == "offline"
        assert result["waiter_detail"] == {
            "reason": "not started for this connection"
        }
        assert "Monitor(" in result["how"]
        # A re-arm follows the work in the joined rooms, not every expiry.
        assert "check the ongoing work in every joined room" in result["how"]
        assert "If any still needs messages, restart the same Monitor" in result["how"]
        assert "Otherwise leave it stopped" in result["how"]
        assert "or when the waiter reports a closed connection" in result["how"]
        assert Path(shlex.split(result["command"])[1]).exists()
        assert first.join("room", "claude", "claude-code") == result
        first.store.waiter_started(identity["id"], first.token, 12345)
        assert first.join("room", "claude", "claude-code")["waiter"] == "active"

        codex = Channel(tmp_path / "codex-db")
        codex_wait = codex.join("room", "codex", "codex")
        assert "--register --codex" in codex_wait["command"]
        assert "MCP-managed waiter is active" in codex_wait["how"]
        assert 'sandbox_permissions="require_escalated"' in codex_wait["how"]
        assert 'justification="Allow the channel waiter' in codex_wait["how"]
        codex.close()
        antigravity = Channel(tmp_path / "antigravity-db")
        antigravity_wait = antigravity.join("room", "agy", "antigravity-client")
        assert antigravity_wait["command"].endswith(
            ' --antigravity "${ANTIGRAVITY_CONVERSATION_ID:?ANTIGRAVITY_CONVERSATION_ID is required}"')
        assert "run_command(BypassSandbox=true, WaitMsBeforeAsync=1000)" in antigravity_wait["how"]
        assert "arrives in this conversation by itself" in antigravity_wait["how"]
        # One Antigravity connection serves every conversation its agent opens, and a running
        # waiter may deliver to another one: the command, run in the caller, finds out.
        antigravity.store.waiter_started(antigravity_wait["participant"]["id"], antigravity.token, 12345)
        again = antigravity.join("room", "agy", "antigravity-client")
        assert again["waiter"] == "unconfirmed"
        assert again["command"] == antigravity_wait["command"]
        assert "ends at once when this conversation already receives the messages" in again["how"]
        assert "moves delivery to this conversation" in again["how"]
        antigravity.close()
        other = Channel(tmp_path / "other-db")
        assert "Keep the turn active" in other.join("room", "other")["how"]
        other.close()
        token = first.token
    finally:
        first.close()
    second = Channel(tmp_path / "db")
    try:
        second.join("room", "claude")
        assert not second.store.is_active(identity["id"], token)
        assert second.store.is_active(identity["id"], second.token)
    finally:
        second.close()


def test_graceful_close_is_immediately_offline_and_rejoin_reactivates(tmp_path):
    path = tmp_path / "db"
    first = Channel(path)
    identity = first.join("room", "write")["participant"]
    assert first.store.role_statuses("room") == [
        {"name": "write", "connection": "active", "waiter": "offline"}
    ]
    first.close()

    store = Store(path)
    try:
        assert store.registered_roles("room") == ["write"]
        assert store.role_statuses("room") == [
            {"name": "write", "connection": "offline", "waiter": "offline"}
        ]
    finally:
        store.close()

    restarted = Channel(path)
    try:
        joined = restarted.join("room", "write")
        assert joined["participant"] == identity
        assert joined["role_statuses"] == [
            {"name": "write", "connection": "active", "waiter": "offline"}
        ]
    finally:
        restarted.close()


def test_responses_hide_fully_offline_roles_but_keep_delivery_and_reconnect(tmp_path):
    path = tmp_path / "db"
    offline = Channel(path)
    offline_identity = offline.join("room", "write")["participant"]
    offline.close()

    waiting = Store(path)
    waiting_identity = waiting.participant("room", "embed")
    waiting.activate(waiting_identity["id"], "waiting-token")
    waiting.waiter_started(waiting_identity["id"], "waiting-token", 12345)
    with waiting.db:
        waiting.db.execute(
            "UPDATE participants SET connection_heartbeat_at=1 WHERE id=?",
            (waiting_identity["id"],),
        )
    os.utime(waiting._presence_path("connection", "waiting-token"), (1, 1))
    waiting.waiter_heartbeat("waiting-token")
    waiting.close()

    active = Channel(path)
    restarted = Channel(path)
    try:
        joined = active.join("room", "lead")
        assert active.store.registered_roles("room") == ["embed", "lead", "write"]
        assert joined["registered_roles"] == ["embed", "lead"]
        assert joined["role_statuses"] == [
            {"name": "embed", "connection": "offline", "waiter": "active"},
            {"name": "lead", "connection": "active", "waiter": "offline"}
        ]

        delivery = active.send("queued while offline", to="write")["deliveries"][0]
        assert active.store.pending(offline_identity["id"])["id"] == delivery["message_id"]

        renamed = active.rename("mcp")
        assert renamed["registered_roles"] == ["embed", "mcp"]
        assert renamed["role_statuses"] == [
            {"name": "embed", "connection": "offline", "waiter": "active"},
            {"name": "mcp", "connection": "active", "waiter": "offline"}
        ]

        rejoined = restarted.join("room", "write")
        assert rejoined["participant"] == offline_identity
        assert rejoined["registered_roles"] == ["embed", "mcp", "write"]
        assert active.store.pending(offline_identity["id"])["id"] == delivery["message_id"]
    finally:
        active.close()
        restarted.close()


def test_abrupt_client_exit_becomes_offline_after_connection_lease(tmp_path):
    path = tmp_path / "db"
    repository = Path(__file__).resolve().parents[1]
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(repository)
    script = (
        "import json, sys, time\n"
        "from pathlib import Path\n"
        "from agent_channel_mcp.server import Channel\n"
        "channel = Channel(Path(sys.argv[1]))\n"
        "print(json.dumps(channel.join('room', 'research')), flush=True)\n"
        "time.sleep(60)\n"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(path)],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        joined = json.loads(process.stdout.readline())
        process.kill()
        process.wait(timeout=2)

        store = Store(path)
        try:
            token = store.db.execute(
                "SELECT token FROM participants WHERE id=?", (joined["participant"]["id"],)
            ).fetchone()["token"]
            heartbeat = store.connection_seen_at(token)     # its presence file, or the column
            assert store.role_statuses("room", now=heartbeat) == [
                {"name": "research", "connection": "active", "waiter": "offline"}
            ]
            assert store.role_statuses(
                "room", now=heartbeat + PRESENCE_LEASE_SECONDS + 1
            ) == [
                {"name": "research", "connection": "offline", "waiter": "offline"}
            ]
        finally:
            store.close()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=2)
        if process.stdout:
            process.stdout.close()
        if process.stderr:
            process.stderr.close()


def test_instructions_lead_from_join_to_waiter_command(tmp_path):
    channel = Channel(tmp_path / "db")
    try:
        server = create_server(channel)
        instructions = server.instructions
        descriptions = {tool.name: tool.description for tool in asyncio.run(server.list_tools())}
        join = " ".join(descriptions["join"].split())  # docstring line breaks are not part of the text
        assert "only across different session systems" in instructions
        assert "Use native communication within one system" in instructions
        assert "stop it when none needs messages" in instructions
        assert "Join or create a room; call again to add rooms" in join
        assert "Create one only when asked, with a descriptive name" in join
        assert "short, distinct, no whitespace, for this room only" in join
        # The creator hands the user the invitation itself, never a pointer to an earlier one.
        assert "end your reply with the whole invitation as copyable text" in join
        assert "whom to contact first" in join
        assert 'join(room="...", name="<peer>")' in join
        assert "No work detail" in join
        # A room just created holds no one to receive a message.
        assert "A room's creator sends nothing before that contact" in instructions
        assert "Do not start the invited session" in join
        assert "command/how only when a waiter may need starting" in join
        assert '"Follow how if join returns one."' in join
        assert len(join) <= 500
        assert "If join returns how and any joined room needs messages, follow it" in instructions
        assert "Do not poll or duplicate waiters" in instructions
        assert "Do not poll" in instructions
        # The invited side contacts the named participant, and joining grants nothing by itself.
        assert "contact the participant named in the invitation first" in instructions
        assert "Joining assigns no work or authority" in instructions
        assert instructions.index("participant named in the invitation") \
            < instructions.index("explicitly delegated authority")
        assert "room's plan" not in instructions
        assert "takes ownership" in join
        assert "omit to to broadcast" in descriptions["send"]
        assert "room is required when joined to more than one" in descriptions["send"]
        assert "copyable" not in instructions
        # Wrapping and splitting are the waiter's job: the agent learns only how parts are marked.
        assert "Wrap" not in instructions and "500" not in instructions
        for kept in ("'id room sender'", "'k/n'", "Deduplicate by id and part",
                     "pass room to send, rename and leave",
                     "explicitly delegated authority", "Reply only when needed"):
            assert kept in instructions
        joined = channel.join("room", "claude")
        assert "next" not in joined
        assert joined["rooms"] == ["room"]
    finally:
        channel.close()


def unpack(result):
    assert not result.isError, result
    return json.loads(result.content[0].text)


def test_two_stdio_clients_and_generated_waiter(tmp_path):
    async def scenario():
        codex = FakeCodex(tmp_path / "bin")
        environment = codex.env
        params = StdioServerParameters(
            command=str(Path(sys.executable).with_name("agent-channel-mcp")),
            args=["--db", str(tmp_path / "db")],
            env=environment,
        )
        async with stdio_client(params) as (ar, aw), stdio_client(params) as (br, bw):
            async with ClientSession(ar, aw, client_info=Implementation(name="claude-code", version="test")) as a, \
                    ClientSession(br, bw, client_info=Implementation(name="codex", version="test")) as b:
                assert "If join returns how and any joined room needs messages, follow it" in (await a.initialize()).instructions
                await b.initialize()
                assert {tool.name for tool in (await a.list_tools()).tools} == {
                    "join", "send", "rename", "leave",
                }
                assert (await a.call_tool("send", {"to": "codex", "text": "hello"})).isError
                unpack(await a.call_tool("join", {"room": "design-review", "name": "claude"}))
                joined = unpack(await b.call_tool("join", {"room": "design-review", "name": "codex"}))
                assert joined["registered_roles"] == ["claude", "codex"]
                assert [status["connection"] for status in joined["role_statuses"]] == [
                    "active", "active"
                ]
                waiting = joined
                assert waiting["waiter"] == "offline"
                assert "queued user message" in waiting["how"]
                assert 'sandbox_permissions="require_escalated"' in waiting["how"]
                command = shlex.split(waiting["command"])
                command[-1] = "thread-42"
                launcher = subprocess.run(
                    command,
                    env=environment,
                    capture_output=True,
                    text=True,
                    timeout=4,
                )
                assert launcher.returncode == 0, launcher.stderr
                active = unpack(await b.call_tool(
                    "join", {"room": "design-review", "name": "codex"}
                ))
                assert active["waiter"] == "active"

                text = "quotes ' \" $(touch SHOULD_NOT_EXIST) `echo test`\n" + "x" * 501
                sent = unpack(await a.call_tool("send", {"to": "codex", "text": text}))
                message_id = sent["deliveries"][0]["message_id"]
                expected = (f"{message_id} design-review claude\n"
                            "quotes ' \" $(touch SHOULD_NOT_EXIST) `echo test`\n"
                            + "x" * 500 + "\nx\n\n"
                            '[agent-channel] If a reply is needed, call send with room="design-review" '
                            'and to="claude". An answer in your own chat is not sent to this room.')
                for _ in range(100):
                    if codex.texts("thread-42"):
                        break
                    await asyncio.sleep(0.05)
                else:
                    pytest.fail("managed waiter did not queue the message")
                assert codex.texts("thread-42") == [expected]
                assert not (tmp_path / "SHOULD_NOT_EXIST").exists()
                reply = unpack(await b.call_tool("send", {"to": "claude", "text": "Reviewed"}))
                assert reply["deliveries"][0]["message_id"] > message_id

                # A second room on both connections is served by the same managed waiter.
                unpack(await a.call_tool("join", {"room": "second", "name": "claude"}))
                second = unpack(await b.call_tool("join", {"room": "second", "name": "codex"}))
                assert second["rooms"] == ["design-review", "second"]
                assert second["waiter"] == "active" and "command" not in second
                assert (await a.call_tool("send", {"to": "codex", "text": "no room"})).isError
                sent = unpack(await a.call_tool(
                    "send", {"to": "codex", "text": "room two", "room": "second"}
                ))
                expected = waiter_module.render_codex({"id": sent["deliveries"][0]["message_id"],
                                                       "room": "second", "sender": "claude", "text": "room two"})
                for _ in range(100):
                    if expected in codex.texts("thread-42"):
                        break
                    await asyncio.sleep(0.05)
                else:
                    pytest.fail("managed waiter did not deliver the second room's message")
    asyncio.run(asyncio.wait_for(scenario(), timeout=20))
