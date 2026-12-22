"""An OpenAI Agents SDK session (`agents.memory.Session`) on a Leader0 owned stream: one stream a
session id, its history an append-only log of markers.

    session = Leader0Session("acme/chat-42", Leader0(url, key))
    await Runner.run(agent, "hello", session=session)

A session that only reads fences no one. It claims the stream at its first add or pop, and a
process that claims it later (the agent resumed elsewhere) supersedes it: its next operation
is refused (`Fenced`). A turn read before another process added is refused its claim
(`SeqMismatch`), and that session stays refused. Two processes never interleave silently.
After a refusal, or `Reclaim` (the gateway restarted), take a new session: it reads the
history. Needs no openai-agents import:
the SDK's `Session` is a protocol."""

import asyncio
import http.client
import json
import threading
import uuid
from collections.abc import Callable, Iterable
from typing import Any, TypeVar

from .gateway import Fenced, Leader0, Leader0Error, Owner, Reclaim, SeqMismatch

_T = TypeVar("_T")


class Leader0Session:
    """`add_items` appends `{"items": [...]}`, `pop_item` `{"pop": true}` and `clear_session`
    `{"clear": true}`, each with an `id`; the history is their fold (others' events passed
    over). Each operation reads the log's new entries first, and the operations of one session
    go one at a time: concurrent ones each hold a thread of asyncio's executor while they wait.
    Just after another process's claim took the stream over, a plain read may not yet show its
    last entries: a claim then refused (`SeqMismatch`) is safe, and the turn is run again.
    Limitation: a cleared or popped history stays in the log, read again by each new session;
    a checkpoint or a delete of the stream when that read gets long."""

    def __init__(self, session_id: str, leader0: Leader0, session_settings: Any = None) -> None:
        self.session_id, self.session_settings = session_id, session_settings
        self._leader0 = leader0
        self._owner: Owner | None = None
        self._read: tuple[int, str | None] | None = None
        self._refused: SeqMismatch | None = None
        self._lock = threading.Lock()
        self._reset()

    def _reset(self) -> None:
        # the history, the next sequence number to read (owned), and the entries read (their
        # count and the last id: where a read ended)
        self._items: list[Any] = []
        self._next = 0
        self._ended: tuple[int, str | None] = (0, None)

    def _fold(self, bodies: Iterable[bytes]) -> set[str]:
        """Folds entries into the history: the ids it folded."""
        ids = set()
        for body in bodies:
            try:
                e = json.loads(body)
            except ValueError:
                continue  # (not a session's entry)
            if not isinstance(e, dict) or "id" not in e:
                continue
            ids.add(e["id"])
            self._ended = (self._ended[0] + 1, e["id"])
            if "clear" in e:
                self._items.clear()
            elif "pop" in e:
                if self._items:
                    self._items.pop()
            else:
                self._items.extend(e.get("items", []))
        return ids

    def _sync(self) -> set[str]:
        # (Before the claim a plain read from the start, which
        # fences no one; after it the owner's read from the end it read)
        if self._owner is None:
            self._reset()
            page = self._leader0.read(self.session_id)
            while page.events:
                self._fold(e.body for e in page.events)
                page = self._leader0.read(self.session_id, page.cursor)
            self._read = self._ended
            return set()
        if self._next == 0:
            self._reset()
        ids: set[str] = set()
        while True:
            owned = self._owner.read(self._next)
            for seq, _ in owned["events"]:
                self._next = seq + 1
            ids |= self._fold(body for _, body in owned["events"])
            if not owned["events"] or self._next >= owned["next_seq"]:
                return ids

    def _claim(self) -> None:
        # (a claim is refused unless the log still ends at
        # the entry its read before ended at; checked by a plain read first too, so that a
        # stale turn mostly fences no one)
        read = self._read
        for claim in (False, True):
            if claim:
                self._owner = self._leader0.claim(self.session_id)
            self._sync()
            if read is not None and read != self._ended:
                # (and every later operation: a turn sent again on this session would be added on
                # the history it did not read)
                self._refused = SeqMismatch(
                    409, "the session's history changed since its turn read it: take a new session", "seq_mismatch"
                )
                raise self._refused

    async def _run(self, op: Callable[[], _T], mutates: bool) -> _T:
        def locked() -> _T:
            with self._lock:
                if self._refused:
                    raise self._refused
                if mutates and self._owner is None:
                    self._claim()
                else:
                    self._sync()
                return op()

        return await asyncio.to_thread(locked)

    def _append(self, entry: dict[str, Any]) -> None:
        # (an entry goes at the end the session
        # read; an answer lost, the entry may be stored or still on its way: read again and
        # look for its id, and send it again, the same id at the same end, so that only one
        # copy can be stored. Found, the caller is not told to send it again)
        entry["id"] = uuid.uuid4().hex
        body, end = json.dumps(entry), self._next
        assert self._owner is not None  # (only a claimed session appends)
        lost: Exception
        for _ in range(5):
            try:
                self._owner.append(body, expect_seq=end)
                return
            except SeqMismatch as e:
                lost = e  # (the end moved: by a copy of this entry, or it is not found)
            # (IncompleteRead, an answer cut mid-body, is no OSError; ValueError, a garbled one)
            except (Leader0Error, OSError, http.client.HTTPException, ValueError) as e:
                if isinstance(e, (Fenced, Reclaim)) or (isinstance(e, Leader0Error) and e.status < 500):
                    raise  # (refused: not stored)
                lost = e
            if entry["id"] in self._sync():
                return
            if self._next != end:
                raise lost
        raise lost

    async def get_items(self, limit: int | None = None) -> list[Any]:
        if limit is None:
            limit = getattr(self.session_settings, "limit", None)
        items = await self._run(lambda: list(self._items), False)
        return items if limit is None else items[max(len(items) - limit, 0) :] if limit > 0 else []

    async def add_items(self, items: list[Any]) -> None:
        if items:
            await self._run(lambda: self._append({"items": items}), True)

    async def pop_item(self) -> Any:
        def pop() -> Any:
            if not self._items:
                return None
            last = self._items[-1]
            self._append({"pop": True})
            return last

        return await self._run(pop, True)

    async def clear_session(self) -> None:
        await self._run(lambda: self._append({"clear": True}), True)
