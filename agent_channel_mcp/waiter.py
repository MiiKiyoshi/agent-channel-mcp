"""Deliver messages as bounded text lines, acknowledging successful delivery."""

import argparse
import fcntl
import json
import os
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from .codex_sink import (
    COMMAND as CODEX_COMMAND, CodexSink, KeyConflict, SinkError, SinkTransportError, SinkUnsupported,
)
from .store import Store, is_busy

# An app-server call that hangs is cut off after this long; the message stays
# unacknowledged and is looked for before it is added again.
CODEX_QUEUE_TIMEOUT_SECONDS = 60
CODEX_RETRY_PAUSE_SECONDS = 5
CODEX_UNSUPPORTED_PAUSE_SECONDS = 30
# A message handed over once and not found at the thread is looked for again this often.
CODEX_UNCERTAIN_PAUSE_SECONDS = 10
# The per-thread delivery lock is waited for this long before the attempt is given up.
CODEX_LOCK_TIMEOUT_SECONDS = 60
# Claude Code shows about the first 3,000 characters of one Monitor event, and lines
# printed within 200 ms of each other become one event. A longer delivery therefore
# goes out as parts of at most this many characters, and no two prints, parts of one
# message or of back-to-back messages, come closer than this.
PART_CHARS = 2500
PART_PAUSE_SECONDS = 0.5
# An agentapi call that hangs is cut off after this long; the message stays unacknowledged.
ANTIGRAVITY_SEND_TIMEOUT_SECONDS = 60
ANTIGRAVITY_RETRY_PAUSE_SECONDS = 5
# One command argument holds at most 128 KiB, and a character takes up to four bytes in
# UTF-8, so a longer message goes to Antigravity as parts of at most this many characters.
ANTIGRAVITY_PART_CHARS = 30000
# A waiter hands delivery to another conversation between messages, and one hung part holds
# it for a send timeout, so a lock still held after twice that is not being handed over.
ANTIGRAVITY_HANDOVER_SECONDS = 2 * ANTIGRAVITY_SEND_TIMEOUT_SECONDS
# Said on stdout by a waiter whose conversation no longer receives, the one place its agent
# reads when the task ends.
MOVED = ("Delivery moved to another conversation of this agent, which ran the waiter after this "
         "one. This conversation no longer receives the room's messages; do not start the waiter "
         "here again unless the user asks.")


class DeliveryUncertain(Exception):
    """The message was handed over once, and is in neither the queue nor the items."""


class DeliveryNotOwned(Exception):
    """The recipient was taken over by another connection since the message was read."""


class AntigravityRefused(Exception):
    """agentapi did not take a part of the message."""


class AntigravityGone(Exception):
    """The executable that carries agentapi is gone, and no running process of it is left to
    run it from: only a new Antigravity session can deliver."""


class Moved(Exception):
    """Another conversation of the same connection asked for delivery after this one."""


class WaiterSignal(Exception):
    def __init__(self, signum: int):
        self.signum = signum


def _open_lock_file(path: Path, flags: int):
    """The lock file itself, never a link followed to another file and never a
    special file, checked on the descriptor that is then used."""
    # Non-blocking, so a FIFO left at the path cannot hold the open until a peer
    # appears; once the file is known to be regular the flag is dropped again.
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(f"{path} is not a regular file")
        fcntl.fcntl(fd, fcntl.F_SETFL, fcntl.fcntl(fd, fcntl.F_GETFL) & ~os.O_NONBLOCK)
    except BaseException:
        os.close(fd)
        raise
    return os.fdopen(fd, "r+")


def lock(path: Path, owner: str):
    handle = _open_lock_file(path, os.O_RDWR | os.O_CREAT)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise ValueError(f"Already running: {path.name}") from None
    handle.seek(0)
    handle.truncate()
    handle.write(owner)
    handle.flush()
    return handle


def lock_path(db: Path, token: str) -> Path:
    return db.with_name(f"{db.name}.{token}.wait.lock")


def target_path(db: Path, token: str) -> Path:
    """The file that names the Antigravity conversation the connection's messages go to."""
    return db.with_name(f"{db.name}.{token}.wait.to")


def _target(path: Path) -> str | None:
    try:
        with _open_lock_file(path, os.O_RDWR) as handle:
            return handle.read()
    except FileNotFoundError:
        return None


def _set_target(path: Path, conversation: str) -> None:
    # Replaced whole, so that a waiter reading it never sees it half written.
    fd, temporary = tempfile.mkstemp(prefix=f"{path.name}.", dir=path.parent)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        file.write(conversation)
    os.replace(temporary, path)


def _antigravity_agentapi(conversation: str) -> str:
    if not conversation.strip():
        raise ValueError("Antigravity conversation ID must not be blank")
    # Antigravity gives every command its agent runs the executable that carries agentapi,
    # and the address of the session that hosts the conversation, so only a waiter that
    # agent started can reach it.
    agentapi = os.environ.get("ANTIGRAVITY_AGENTAPI_EXE")
    if not agentapi:
        raise ValueError("ANTIGRAVITY_AGENTAPI_EXE is not set: the waiter must be "
                         "started by the Antigravity agent it delivers to")
    return agentapi


def _running_image(executable: str) -> str | None:
    """The program of the nearest parent process started from `executable`, as Linux keeps it
    under /proc/<pid>/exe while that process runs, the file at the path removed or not. None
    where no parent runs it, or where /proc does not say."""
    pid = os.getppid()
    while pid > 1:
        try:
            if os.readlink(f"/proc/{pid}/exe") in (executable, f"{executable} (deleted)"):
                return f"/proc/{pid}/exe"
            with open(f"/proc/{pid}/stat", encoding="utf-8") as file:
                # The name in parentheses may hold spaces; the parent follows the state after it.
                pid = int(file.read().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            return None
    return None


def _agentapi_program(agentapi: str) -> str:
    """The program to run agentapi with. An update of Antigravity replaces its executable and
    removes the one a running session was started from, which that session still names in
    ANTIGRAVITY_AGENTAPI_EXE. The session itself, a parent of this waiter, still runs it, so
    the waiter runs agentapi from that process's program: the same one the session speaks to.
    Raises AntigravityGone when the file is gone and no parent runs it."""
    if not os.path.isabs(agentapi) or os.path.exists(agentapi):
        return agentapi
    running = _running_image(agentapi)
    if running is None:
        raise AntigravityGone(
            f"{agentapi} is gone, as an update of Antigravity removes the executable a running "
            "session was started from, and no process of this waiter's runs it: restart "
            "Antigravity and join again")
    return running


def take_over(db: Path, token: str, conversation: str):
    """The lock of the connection's waiter, for one that delivers to `conversation`, or None
    when the running waiter already delivers there. Antigravity keeps one MCP connection for
    every conversation its agent opens, and the server cannot tell which one calls, so the
    conversation that ran the waiter last receives: it is named in the target file, which a
    running waiter for another conversation reads between messages and ends on. Raises Moved
    when a later conversation is named while this one waits."""
    path, target = lock_path(db, token), target_path(db, token)
    handle = _open_lock_file(path, os.O_RDWR | os.O_CREAT)
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if _target(target) == conversation:
                handle.close()
                return None
            # A start that could not deliver leaves the running waiter where it is.
            _antigravity_agentapi(conversation)
            _set_target(target, conversation)
            deadline = time.monotonic() + ANTIGRAVITY_HANDOVER_SECONDS
            while True:
                time.sleep(0.2)
                if _target(target) != conversation:
                    raise Moved()
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() > deadline:
                        raise ValueError(
                            f"Already running: {path.name} was not handed over within "
                            f"{ANTIGRAVITY_HANDOVER_SECONDS:g} s") from None
            if _target(target) != conversation:
                raise Moved()
        else:
            _set_target(target, conversation)
        handle.seek(0)
        handle.truncate()
        handle.write(token)
        handle.flush()
        return handle
    except BaseException:
        handle.close()
        raise


def render_message(message: dict) -> str:
    output = []
    text = f"{message['id']} {message['room']} {message['sender']}\n{message['text']}"
    for line in text.split("\n"):
        start = width = 0
        space = -1                      # the last whitespace in the current segment
        for index, char in enumerate(line):
            # Count UTF-16 units so a non-BMP character cannot straddle the limit.
            size = 2 if ord(char) > 0xFFFF else 1
            if width + size > 500:
                # Break after the segment's last whitespace, so a word stays whole,
                # and inside the word only when the segment has none.
                cut = space + 1 if space > start else index
                output.append(line[start:cut])
                start, space = cut, -1
                width = len(line[start:index].encode("utf-16-le")) // 2
            width += size
            if char.isspace():
                space = index
        output.append(line[start:])
    return "\n".join(output)


def reply_note(message: dict) -> str:
    """What the server adds after the sender's text where a message sits in the agent's own
    turn, marked as its own and built from the delivery: how a reply reaches the room. Only
    send does, and an answer in the final message does not."""
    return (f"[agent-channel] If a reply is needed, call send with room={json.dumps(message['room'])} "
            f"and to={json.dumps(message['sender'])}. An answer in your own chat is not sent to this room.")


def render_codex(message: dict) -> str:
    """A message as it is queued on a Codex thread, where it sits in the user's turn."""
    return f"{render_message(message)}\n\n{reply_note(message)}"


def render_parts(message: dict, limit: int = PART_CHARS) -> list[str]:
    """The rendered message as parts of at most `limit` characters, split between
    lines. More than one part are headed `id room sender k/n`."""
    header, *body = render_message(message).split("\n")
    room = limit - len(header) - 12             # the header and its " k/n" suffix
    parts: list[list[str]] = [[]]
    size = 0
    for line in body:
        if parts[-1] and size + len(line) + 1 > room:
            parts.append([])
            size = 0
        parts[-1].append(line)
        size += len(line) + 1
    if len(parts) == 1:
        return ["\n".join([header, *parts[0]])]
    return [f"{header} {number}/{len(parts)}\n" + "\n".join(lines)
            for number, lines in enumerate(parts, 1)]


def delivery_lock(db: Path, thread_id: str, stop: threading.Event):
    """The lock every waiter of this database takes around one look-then-add on a
    receiving thread, so two of them (an old one still running, a new one after a
    takeover) cannot both find nothing and both add. Released when the handle closes.
    Waited for in short steps: a `stop` ends the wait at once, and a holder that
    keeps it past CODEX_LOCK_TIMEOUT_SECONDS ends it with an error, both as
    SinkTransportError so that the attempt is given up without a mark or an add."""
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", thread_id)[:80]
    handle = _open_lock_file(db.with_name(f"{db.name}.{safe}.deliver.lock"), os.O_RDWR | os.O_CREAT)
    deadline = time.monotonic() + CODEX_LOCK_TIMEOUT_SECONDS
    try:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return handle
            except BlockingIOError:
                if stop.is_set():
                    raise SinkTransportError("stopped before the delivery lock was taken") from None
                if time.monotonic() >= deadline:
                    raise SinkTransportError(
                        f"delivery lock for thread {thread_id} held elsewhere for "
                        f"{CODEX_LOCK_TIMEOUT_SECONDS:g} s") from None
                stop.wait(0.1)
    except BaseException:
        handle.close()
        raise


def deliver_to_codex(store: Store, sink: CodexSink, thread_id: str, message: dict, text: str,
                     token: str) -> str:
    """Put one message on its thread at most once: "added", or "queued"/"consumed"
    when a delivery under its key is already there. Raises KeyConflict, DeliveryUncertain,
    DeliveryNotOwned, SinkUnsupported, SinkTransportError or SinkError, each leaving
    the message unacknowledged.

    The message is marked attempted, durably, before it is handed over, and a marked
    message is never added again: the thread's queue and items are read for its key,
    and a message in neither is uncertain, since the app-server deletes a queued
    message when its turn starts and records the item only later. The mark is cleared
    when the app-server answers that it did not take the message; a hand-over with no
    answer keeps it.

    The mark is written only while `token` still owns the recipient, in the statement
    that checks it, so a waiter whose role was taken over after it read the message
    hands nothing over. A takeover between that write and the add is not caught: the
    add then goes to the old thread, and the new waiter, seeing the mark, looks for
    the message in its own thread and reports it uncertain."""
    key = f"agent-channel:{store.channel_id}:{message['id']}"
    handle = delivery_lock(store.path, thread_id, sink.stop)
    try:
        # Read under the lock: another waiter may have marked and added it meanwhile.
        if store.attempted(message["id"]):
            found = sink.find(thread_id, key, text)
            if found is None:
                raise DeliveryUncertain(f"delivery uncertain for message {message['id']}; not re-adding")
            return found
        if not store.mark_attempted(message["id"], token):
            raise DeliveryNotOwned(f"message {message['id']} is no longer this connection's to deliver")
        try:
            sink.add(thread_id, key, text)
        except SinkError:                        # answered: the message was not taken
            store.clear_attempted(message["id"])
            raise
        return "added"
    finally:
        handle.close()


def deliver_to_antigravity(executable: str, conversation: str, message: dict) -> None:
    """Put one message in an Antigravity conversation with `agentapi send-message`. An idle
    conversation starts a turn with it, and a busy one takes it into the turn it is in.
    Raises AntigravityRefused when a part is not taken, leaving the message unacknowledged;
    the next attempt sends every part again, and the agent deduplicates by id and part.
    Raises AntigravityGone when no attempt can deliver (_agentapi_program)."""
    noted = {**message, "text": f"{message['text']}\n\n{reply_note(message)}"}
    program = _agentapi_program(executable)
    for part in render_parts(noted, ANTIGRAVITY_PART_CHARS):
        try:
            sent = subprocess.run(
                [program, "agentapi", "send-message", "--", conversation, part],
                stdin=subprocess.DEVNULL, capture_output=True, text=True,
                timeout=ANTIGRAVITY_SEND_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired:
            raise AntigravityRefused(f"timed out after {ANTIGRAVITY_SEND_TIMEOUT_SECONDS:g} s") from None
        except OSError as error:
            raise AntigravityRefused(str(error)) from None
        if sent.returncode != 0:
            said = " ".join((sent.stderr + " " + sent.stdout).split())
            raise AntigravityRefused(f"exit status {sent.returncode}: {said}")


def run(db: Path, token: str, codex_thread: str | None = None,
        stop: threading.Event | None = None, antigravity_conversation: str | None = None) -> int:
    """Serve every room the connection identified by `token` has joined, until the
    token is inactive or `stop` is set (the server closing over a waiter it runs)."""
    stop = threading.Event() if stop is None else stop
    store = Store(db)
    try:
        if antigravity_conversation is None:
            held = lock(lock_path(store.path, token), owner=token)
        else:
            try:
                held = take_over(store.path, token, antigravity_conversation)
            except Moved:
                print(MOVED, flush=True)
                return 0
            if held is None:
                print("This conversation already receives the room's messages; the waiter "
                      "delivering to it goes on.", flush=True)
                return 0
            target = target_path(store.path, token)
        moved = False
        with held:
            # A replacement after an abrupt exit closes the rows the old process left open.
            for participant_id in store.token_participants(token):
                store.waiter_started(participant_id, token, os.getpid())
            next_heartbeat = time.monotonic()
            reported_error = None
            failed: set[str] = set()                  # details written since the last acknowledgement

            def record(detail: str) -> None:
                # An app-server failure is written to the run row once per streak: the
                # same detail again, for the same or another message, is not a write.
                if detail not in failed:
                    store.waiter_error(token, detail)
                    failed.add(detail)
            sink: CodexSink | None = None
            conflicted: set[int] = set()
            uncertain: dict[int, float] = {}          # message id -> when to look again
            printed_at = float("-inf")                # when the last part went to stdout
            try:
                if codex_thread is not None:
                    if not codex_thread.strip():
                        raise ValueError("Codex thread ID must not be blank")
                    if shutil.which(CODEX_COMMAND[0]) is None:
                        raise ValueError(f"{CODEX_COMMAND[0]} must be on PATH")
                if antigravity_conversation is not None:
                    agentapi = _antigravity_agentapi(antigravity_conversation)
                    _agentapi_program(agentapi)
                while not stop.is_set():
                    try:
                        if not store.token_active(token):
                            break
                        if antigravity_conversation is not None and _target(target) != antigravity_conversation:
                            moved = True
                            break
                        for participant_id in store.token_participants(token, without_run=True):
                            store.waiter_started(participant_id, token, os.getpid())
                        if time.monotonic() >= next_heartbeat:
                            store.waiter_heartbeat(token)
                            next_heartbeat = time.monotonic() + 5
                        # An uncertain message is looked for again when its time comes;
                        # until then the ones after it are served.
                        waiting = {id for id, at in uncertain.items() if at > time.monotonic()}
                        message = store.pending_for_token(token, excluding=conflicted | waiting)
                        if message is None:
                            stop.wait(0.5)
                            continue
                        if antigravity_conversation is not None:
                            try:
                                deliver_to_antigravity(agentapi, antigravity_conversation, message)
                            except AntigravityRefused as error:
                                detail = f"antigravity agentapi {error} for message {message['id']}"
                                record(detail)
                                if detail != reported_error:
                                    print(
                                        f"Delivery failed for message {message['id']} ({error}); "
                                        f"retrying in {ANTIGRAVITY_RETRY_PAUSE_SECONDS} seconds",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                                    reported_error = detail
                                stop.wait(ANTIGRAVITY_RETRY_PAUSE_SECONDS)
                                continue
                        elif codex_thread is None:
                            # Every print keeps its distance from the one before, a part
                            # of this message or the last part of the previous one.
                            for part in render_parts(message):
                                stop.wait(max(0.0, printed_at + PART_PAUSE_SECONDS - time.monotonic()))
                                print(part, flush=True)
                                printed_at = time.monotonic()
                        else:
                            try:
                                if sink is None:
                                    sink = CodexSink(timeout=CODEX_QUEUE_TIMEOUT_SECONDS, stop=stop)
                                deliver_to_codex(store, sink, codex_thread, message, render_codex(message), token)
                            except DeliveryNotOwned:
                                # Taken over since the message was read: nothing handed
                                # over; the next round finds the token inactive and ends.
                                continue
                            except KeyConflict as conflict:
                                # Permanent: the key is taken by other text. Not acknowledged,
                                # not added, not tried again; written and said once.
                                if message["id"] not in conflicted:
                                    conflicted.add(message["id"])
                                    uncertain.pop(message["id"], None)
                                    detail = f"key conflict for message {message['id']}: {conflict}"
                                    store.waiter_error(token, detail)
                                    print(detail, file=sys.stderr, flush=True)
                                continue
                            except DeliveryUncertain as why:
                                # Handed over once, found nowhere: not added again, not
                                # acknowledged; looked for again later. Written and said
                                # once, when the doubt begins; the later looks write nothing.
                                if message["id"] not in uncertain:
                                    store.waiter_error(token, str(why))
                                    print(why, file=sys.stderr, flush=True)
                                uncertain[message["id"]] = time.monotonic() + CODEX_UNCERTAIN_PAUSE_SECONDS
                                continue
                            except SinkUnsupported as unsupported:
                                # No safe way to deliver: nothing is sent, and why is on record.
                                detail = f"codex app-server queue API unsupported: {unsupported}"
                                record(detail)
                                if detail != reported_error:
                                    print(detail, file=sys.stderr, flush=True)
                                    reported_error = detail
                                if sink is not None:
                                    sink.close()
                                sink = None
                                stop.wait(CODEX_UNSUPPORTED_PAUSE_SECONDS)
                                continue
                            except (SinkTransportError, SinkError) as error:
                                # The answer is lost or refused; the message stays marked and
                                # unacknowledged, and the next attempt reads before it adds.
                                detail = f"codex app-server {error} for message {message['id']}"
                                record(detail)
                                if detail != reported_error:
                                    print(
                                        f"Delivery failed for message {message['id']}; "
                                        f"retrying in {CODEX_RETRY_PAUSE_SECONDS} seconds",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                                    reported_error = detail
                                if sink is not None:
                                    sink.close()
                                sink = None
                                stop.wait(CODEX_RETRY_PAUSE_SECONDS)
                                continue
                        store.ack_for_token(token, message["id"])
                        uncertain.pop(message["id"], None)
                        reported_error = None
                        failed.clear()
                    except sqlite3.OperationalError as error:
                        # Another process holds the database. Keep serving; a message
                        # delivered before a busy ack is repeated and deduplicated by id.
                        # Any other database error ends the waiter with its cause on record.
                        if not is_busy(error):
                            raise
                        detail = f"{type(error).__name__}: {error}"
                        if detail != reported_error:
                            print(f"Database busy ({error}); retrying", file=sys.stderr, flush=True)
                            reported_error = detail
                        stop.wait(0.5)
            except WaiterSignal as stopped:
                name = signal.Signals(stopped.signum).name
                store.waiter_finished(token, "signal", 128 + stopped.signum, name)
                return 128 + stopped.signum
            except Exception as error:
                store.waiter_finished(token, "error", 1, f"{type(error).__name__}: {error}")
                raise
            else:
                why = "stopped by the server" if stop.is_set() else "token inactive"
                if moved:
                    why = "delivery moved to another conversation"
                    print(MOVED, flush=True)
                elif not stop.is_set():
                    # A re-arm runs this same command without join, and once the connection
                    # behind it has closed the command can only end. Said on stdout, the one
                    # place the agent reads, it joins again rather than believing a waiter runs.
                    print("The waiter ended because this connection closed. Call join again "
                          "and follow its result.", flush=True)
                try:
                    store.waiter_finished(token, "normal", 0, why)
                except sqlite3.OperationalError as error:
                    # The end is not held up by a database that is busy for it: the
                    # row it could not close lapses with its heartbeat.
                    if not is_busy(error):
                        raise
                    print(f"Waiter ended ({why}) but could not record it: {error}",
                          file=sys.stderr, flush=True)
                return 0
            finally:
                if sink is not None:
                    sink.close()
    finally:
        store.close()


def lock_owned(path: Path, owner: str) -> bool:
    try:
        handle = _open_lock_file(path, os.O_RDWR)
    except OSError:                      # absent, a link, or not a plain file: not ours
        return False
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.seek(0)
            return handle.read().strip() == owner
        return False
    finally:
        handle.close()


def register(args: argparse.Namespace) -> int:
    if args.codex is None:
        raise ValueError("--register requires --codex")
    path = args.db.expanduser().resolve()
    owned = lock_path(path, args.token)
    store = Store(path)
    try:
        def running() -> bool:
            # The lock is taken first and the run row written right after it; join
            # reports active only from the row, so wait for both.
            run = store.last_waiter_for_token(args.token)
            return lock_owned(owned, args.token) and run is not None and run["ended_at"] is None

        if running():
            return 0
        previous = store.last_waiter_for_token(args.token)
        previous_id = previous["id"] if previous is not None else 0
        request_id = store.request_waiter(args.token, args.codex)
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if running():
                return 0
            latest = store.last_waiter_for_token(args.token)
            if (
                latest is not None
                and latest["id"] > previous_id
                and latest["ended_at"] is not None
            ):
                raise RuntimeError(
                    f"MCP-managed waiter exited: {latest['detail'] or latest['exit_kind']}"
                )
            time.sleep(0.05)
        store.cancel_waiter_request(args.token, request_id)
        raise TimeoutError("MCP server did not start the registered waiter")
    finally:
        store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--token", required=True)
    sink = parser.add_mutually_exclusive_group()
    sink.add_argument("--codex", metavar="THREAD")
    sink.add_argument("--antigravity", metavar="CONVERSATION")
    parser.add_argument("--register", action="store_true")
    args = parser.parse_args()
    if args.register:
        raise SystemExit(register(args))

    def stop(signum, _frame):
        raise WaiterSignal(signum)

    handled = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGHUP"):
        handled.append(signal.SIGHUP)
    previous = {signum: signal.signal(signum, stop) for signum in handled}
    try:
        raise SystemExit(run(args.db, args.token, args.codex,
                             antigravity_conversation=args.antigravity))
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    main()
