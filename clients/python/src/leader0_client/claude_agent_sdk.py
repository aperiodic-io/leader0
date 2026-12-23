"""A Claude Agent SDK session store (`SessionStore`) on Leader0: a session begun on one machine is
resumed on another.

    store = Leader0SessionStore(Leader0(url, key))
    async for message in query(prompt="hello", options=ClaudeAgentOptions(session_store=store)): ...
    # on another machine, from a directory of the same path
    options = ClaudeAgentOptions(session_store=store, continue_conversation=True)

A transcript is a stream (the main one, and one a subagent), and a project has another, its
index, which says which sessions there are and which was written last. They are JSON streams of
the gateway's Durable Streams door, under the key's first prefix: `<prefix>/<project>` is the
index and `<prefix>/<project>/<session>[/<subpath>]` a transcript. Model:
crates/models/src/session_store.rs. Tested with claude-agent-sdk 0.2.202."""

from __future__ import annotations

import functools
import hashlib
import json
import re
import threading
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import anyio.to_thread

from .gateway import Leader0, Leader0Error, _Expired

if TYPE_CHECKING:
    from claude_agent_sdk import SessionStore as _SessionStore
else:
    _SessionStore = object

# The door takes about 3.75 MiB a request: an entry over `_PART` characters goes in parts, each at
# most twice that once escaped, and a request ends before `_BODY` bytes or at `_MESSAGES`.
_PART, _BODY, _MESSAGES = 1 << 20, 3 << 20, 1000
# An append gives up after this many seconds, and so does any one request: the SDK's own limit is
# 60, and a thread is not cancelled. Limitation: an answer that trickles in is read to its end
# (`Leader0._ask`'s time is for each read of the socket).
_APPEND_S = 45.0
# What the door says (400) to a producer that a stream does not know, past its first batch.
_UNKNOWN = "Producer-Seq 0"


def _part(name: str) -> str:
    """A key's part as a part of a stream's name (at most 255 bytes, no `..`): itself, or its hash."""
    plain = len(name) < 64 and re.fullmatch(r"[\w-][\w.-]*", name, re.ASCII)
    return name if plain else hashlib.sha256(name.encode()).hexdigest()


def _json(v: object) -> str:
    return json.dumps(v, separators=(",", ":"))


def _bodies(entries: Iterable[Any]) -> list[bytes]:
    """The requests that store `entries`: JSON arrays of messages, a message an entry (an object)
    or a part of one (`[id, parts, text]`: the parts' texts, joined, are the entry's JSON)."""
    bodies: list[list[str]] = [[]]
    size = 0
    for e in entries:
        text = _json(e)
        parts = [text[i : i + _PART] for i in range(0, len(text), _PART)]
        id = uuid.uuid4().hex
        for m in [text] if len(parts) == 1 else [_json([id, len(parts), p]) for p in parts]:
            if bodies[-1] and (size + len(m) > _BODY or len(bodies[-1]) == _MESSAGES):
                bodies.append([])
                size = 0
            bodies[-1].append(m)
            size += len(m) + 1
    return [f"[{','.join(b)}]".encode() for b in bodies]


def _entries(messages: Iterable[Any]) -> list[Any]:
    """The entries `messages` hold: those with parts missing (their writer died) are none, and one
    whose `uuid` came before is a duplicate."""
    entries: list[Any] = []
    seen: set[str] = set()
    parts: dict[str, list[str]] = {}
    for m in messages:
        if isinstance(m, list):
            id, of, text = m
            got = parts.setdefault(id, [])
            got.append(text)
            if len(got) < of:
                continue
            m = json.loads("".join(parts.pop(id)))
        if isinstance(m.get("uuid"), str):
            if m["uuid"] in seen:
                continue
            seen.add(m["uuid"])
        entries.append(m)
    return entries


@dataclass
class _Session:
    """What the index says of a session: when its main transcript was written last (None: it has
    none), and its other transcripts' subpaths."""

    mtime: int | None = None
    subs: dict[str, None] = field(default_factory=dict)


def _fold(records: Iterable[dict[str, Any]]) -> dict[str, _Session]:
    """The sessions the index's records say there are. A record is a batch's, `{"session", "ms"}`
    and `"sub"` if it is not the main transcript's, or with `"gone"` a delete's. The order of
    the records says which session was written last, and `ms`, its writer's clock, only how
    much later than the record before."""
    sessions: dict[str, _Session] = {}
    ms = 0
    for r in records:
        sid, sub = r["session"], r.get("sub")
        if r.get("gone"):
            if sub is None:
                sessions.pop(sid, None)
            elif sid in sessions:
                sessions[sid].subs.pop(sub, None)
            continue
        s = sessions.setdefault(sid, _Session())
        if sub is None:
            s.mtime = ms = max(ms + 1, r["ms"])
        else:
            s.subs[sub] = None
    return sessions


class _Producer:
    """A producer of a stream: a batch is stored once however often it is sent, by the sequence
    number it goes under (Leader0's batch identity)."""

    def __init__(self, store: Leader0SessionStore, stream: str) -> None:
        self._store, self._stream = store, stream
        self.renew()

    def renew(self) -> None:
        """A new producer from here on."""
        self._id, self._seq = uuid.uuid4().hex, 0

    def send(self, body: bytes, deadline: float | None = None) -> None:
        ask = functools.partial(self._store._ask, stream=self._stream, deadline=deadline)
        for created in (False, True):
            producer = {"Producer-Id": self._id, "Producer-Epoch": "0", "Producer-Seq": str(self._seq)}
            try:
                ask("POST", body=body, headers=producer)
                self._seq += 1
                return
            except Leader0Error as e:
                # (no such stream, or deleted since, and its producers with it; or there again,
                # written by another process: model rule `renew_unknown`)
                if created or not (e.status == 404 or (e.status == 400 and _UNKNOWN in str(e))):
                    raise
            self.renew()
            ask("PUT")


@dataclass
class _Log:
    """A transcript this process appends to: the batch given last (`text`) and what of it is not
    known to be stored, in order."""

    index: _Producer
    entries: _Producer
    text: str = ""
    pending: list[tuple[_Producer, bytes]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def flush(self, deadline: float) -> None:
        while self.pending:
            producer, body = self.pending[0]
            producer.send(body, deadline)
            self.pending.pop(0)
        self.text = ""

    def settle(self, deadline: float) -> None:
        """Sends what is left of a batch the SDK dropped. Refused for good, it is dropped here
        too: it would refuse each batch after it."""
        try:
            self.flush(deadline)
        except Leader0Error as e:
            if e.status not in (400, 409, 413):
                raise
            # (its numbers may be stored: model rule `renew_dropped`)
            for producer, _ in self.pending:
                producer.renew()
            self.pending = []


class Leader0SessionStore(_SessionStore):
    """`leader0`: the gateway's client, whose key reads and writes its first prefix. `prefix`:
    what the streams' names start with after it.

    A batch the SDK gives again after a failure is stored once. The SDK drops a batch after three
    failures (it says so: a `mirror_error` message): one whose outcome is not known is settled
    before the next, and one never sent is lost to the store.

    Route a store's readers and writers to one gateway where you can: a second one takes each
    stream over, and may make an append fail (503), which is then tried again. Its streams are of a class with no
    retention, which would cut a transcript's start and then the whole index
    (docs/CLAUDE-AGENT-SDK.md): `delete` a session instead, and not while an agent writes to it,
    which may leave entries that no listing names.

    Limitation: a listing reads the project's whole index, a record a batch, and the SDK's
    `list_sessions_from_store` then loads each session: a checkpoint of the index, and
    `list_session_summaries` (whose data is each SDK's own), if projects get long. A process
    keeps a small record of each transcript it appended to."""

    def __init__(self, leader0: Leader0, prefix: str = "claude") -> None:
        self._leader0, self._prefix = leader0, prefix
        self._logs: dict[str, _Log] = {}

    def _stream(self, project: str, session: str | None = None, sub: str | None = None) -> str:
        return "/".join([self._prefix, *(_part(p) for p in (project, session, sub) if p is not None)])

    def _ask(
        self,
        method: str,
        stream: str,
        query: str = "",
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
        deadline: float | None = None,
    ) -> dict[str, Any]:
        """A request to the Durable Streams door, each safe to send again: its page, of a read."""
        try:
            return self._leader0._ask(
                method,
                f"/v1/stream/{quote(stream)}{query}",
                body,
                lambda status: status in (0, 429, 502, 503),
                {"Content-Type": "application/json", **(headers or {})},
                deadline=deadline or time.monotonic() + _APPEND_S,
                take=lambda res: {
                    "messages": json.loads(res.read() or b"[]"),
                    "next": res.headers["Stream-Next-Offset"],
                    "end": res.headers["Stream-Up-To-Date"] == "true",
                },
            )
        except _Expired as e:
            raise TimeoutError(f"no answer to a {method} of {stream} in {_APPEND_S} s") from e

    def _read(self, stream: str) -> list[Any]:
        """The stream's messages (none: there is no such stream)."""
        messages: list[Any] = []
        offset = "-1"
        while True:
            try:
                page = self._ask("GET", stream, f"?offset={offset}")
            except Leader0Error as e:
                if e.status == 404:
                    return []
                raise
            messages += page["messages"]
            offset = page["next"]
            if page["end"]:
                return messages

    def _append(self, project: str, session: str, sub: str | None, entries: list[Any]) -> None:
        stream, index = self._stream(project, session, sub), self._stream(project)
        log = self._logs.setdefault(stream, _Log(_Producer(self, index), _Producer(self, stream)))
        text = _json(entries)
        deadline = time.monotonic() + _APPEND_S
        if not log.lock.acquire(timeout=_APPEND_S):
            raise TimeoutError(f"the append to {stream} before this one is still at it after {_APPEND_S} s")
        try:
            # (a batch given again while it is pending is the pending one, model rule
            # `same_batch`; any other goes after what is pending, rule `settle`)
            if not log.pending or log.text != text:
                log.settle(deadline)
                record = {"session": session, "ms": time.time_ns() // 1_000_000}
                record |= {} if sub is None else {"sub": sub}
                # (the index first, model rule `index_first`: it names whatever is stored)
                log.pending = [(log.index, _json([record]).encode())]
                log.pending += [(log.entries, b) for b in _bodies(entries)]
                log.text = text
            log.flush(deadline)
        finally:
            log.lock.release()

    def _delete(self, project: str, session: str, sub: str | None) -> None:
        known = _fold(self._read(self._stream(project))).get(session)
        for each in [sub] if sub is not None else [*(known.subs if known else ()), None]:
            stream = self._stream(project, session, each)
            # (with what is pending, of a transcript the index may not name yet: model rule
            # `delete_drops`)
            for name in list(self._logs):
                if name == stream or (sub is None and name.startswith(f"{self._stream(project, session)}/")):
                    self._logs.pop(name, None)
            try:
                self._ask("DELETE", stream)
            except Leader0Error as e:
                if e.status != 404:
                    raise
        # (last, model rule `gone_last`: a delete cut before this is asked again)
        if known and (sub is None or sub in known.subs):
            gone = {"session": session, "gone": True} | ({} if sub is None else {"sub": sub})
            _Producer(self, self._stream(project)).send(_json([gone]).encode())

    async def _get(self, stream: str) -> list[Any]:
        # (a read given up is left behind: it changes nothing)
        return await anyio.to_thread.run_sync(self._read, stream, abandon_on_cancel=True)

    async def append(self, key: Any, entries: list[Any]) -> None:
        if entries:
            sub = key.get("subpath") or None
            await anyio.to_thread.run_sync(self._append, key["project_key"], key["session_id"], sub, entries)

    async def load(self, key: Any) -> list[Any] | None:
        stream = self._stream(key["project_key"], key["session_id"], key.get("subpath") or None)
        return _entries(await self._get(stream)) or None

    async def list_sessions(self, project_key: str) -> list[Any]:
        sessions = _fold(await self._get(self._stream(project_key)))
        return [{"session_id": sid, "mtime": s.mtime} for sid, s in sessions.items() if s.mtime is not None]

    async def list_subkeys(self, key: Any) -> list[str]:
        sessions = _fold(await self._get(self._stream(key["project_key"])))
        return list(sessions.get(key["session_id"], _Session()).subs)

    async def delete(self, key: Any) -> None:
        sub = key.get("subpath") or None
        await anyio.to_thread.run_sync(self._delete, key["project_key"], key["session_id"], sub)
