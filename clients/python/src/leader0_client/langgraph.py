"""A LangGraph checkpointer (`BaseCheckpointSaver`) on Leader0: a thread's checkpoints in a stream.

    graph = builder.compile(checkpointer=Leader0Saver(Leader0(url, key)))
    graph.invoke(inputs, {"configurable": {"thread_id": "1"}})

A thread is a JSON stream of the gateway's Durable Streams door, `<prefix>/<thread>` under the
key's first prefix, which holds the checkpoints of all its namespaces, the values of their
channels and the writes of their tasks. Every append says where the thread ended when this
process read it, as the next batch of the producer whose batch it read last, so the state held
here is always the stream's: another process's records are read before this one's go after them,
and a stream deleted and created again, whose offsets start again, refuses the records of a
process that held the one deleted. Model: crates/models/src/checkpoint_saver.rs. Tested with
langgraph-checkpoint 4.4.2."""

from __future__ import annotations

import asyncio
import base64
import collections
import hashlib
import json
import random
import re
import threading
import uuid
from collections.abc import AsyncIterator, Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, TypeVar

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    DeltaChannelHistory,
    get_checkpoint_id,
    get_checkpoint_metadata,
    writes_sort_key,
)
from langgraph.checkpoint.serde.base import SerializerProtocol

from .durable import DurableStream, Moved
from .gateway import Leader0, Leader0Error

_T = TypeVar("_T")
_Message = dict[str, Any]
# A value as its serializer gave it: its type, and its bytes in base64.
_Typed = list[str]

# The door takes about 3.75 MiB a request: a record over `_PART` characters goes in parts, and a
# request ends before `_BODY`.
_PART, _BODY = 1 << 20, 3 << 20
# A state record is written once this many bytes of records came after the last one, and
# `_STATE_RATIO` times its own: about what opening a thread reads at most.
_STATE_EVERY, _STATE_RATIO = 1 << 20, 4
_EMPTY: _Typed = ["empty", ""]


class CheckpointConflict(Leader0Error):
    """An `exclusive` saver's checkpoint was refused, and not stored: the thread went on from its
    parent already, in another run. Read the thread again before going on."""


class _Unknown(Exception):
    """The state held came from a state record, which left out what was asked: the whole log says."""


def _json(v: object) -> str:
    return json.dumps(v, separators=(",", ":"))


class _State:
    """What a thread's records say, folded in their order."""

    def __init__(self) -> None:
        self.thread: str | None = None
        # (by namespace and checkpoint id: the checkpoint, its metadata and its parent's id)
        self.checkpoints: dict[tuple[str, str], tuple[_Typed, _Typed, str | None]] = {}
        # (by namespace, channel and version)
        self.blobs: dict[tuple[str, str, Any], _Typed] = {}
        # (by namespace and checkpoint id, then by task and index: the task, channel, value, path)
        self.writes: dict[tuple[str, str], dict[tuple[str, int], tuple[str, str, _Typed, str]]] = {}
        # the parts so far of the records not whole yet
        self.parts: dict[str, list[str]] = {}
        # From a state record: the newest checkpoint of each namespace then. Of what is not newer
        # it holds what the record kept alone. None: from the thread's start.
        self.floor: dict[str, str] | None = None
        # a checkpoint of it was dropped, and what is the latest now may be one it left out
        self.torn = False

    def latest(self, ns: str) -> str | None:
        if self.torn:
            raise _Unknown
        return max((id for n, id in self.checkpoints if n == ns), default=None)

    def _left_out(self, key: tuple[str, str]) -> bool:
        return self.floor is not None and key[1] <= self.floor.get(key[0], "") and key not in self.checkpoints

    def apply(self, m: _Message) -> None:
        self.thread = m["t"]
        kind = m["k"]
        if kind != "state part":
            # (a state record holds what is before its first part: cut by another record, it is none)
            self.parts.pop("state", None)
        if kind in ("part", "state part"):
            id = "state" if kind == "state part" else m["r"]
            got = self.parts.setdefault(id, [])
            if m["n"] == 0:
                got.clear()
            got.append(m["text"])
            if len(got) == m["of"]:
                del self.parts[id]
                self.apply({**json.loads("".join(got)), "t": m["t"]})
        elif kind == "state":
            self.load(m)
        elif kind == "put":
            key = (m["ns"], m["id"])
            for channel, version, *value in m["blobs"]:
                self.blobs[(m["ns"], channel, version)] = value
            # (model rule `floor`: its writes may be among what the state record left out)
            if not self._left_out(key):
                self.checkpoints[key] = (m["checkpoint"], m["metadata"], m["parent"])
        elif kind == "writes":
            key = (m["ns"], m["id"])
            if not self._left_out(key):
                held = self.writes.setdefault(key, {})
                for idx, channel, *value in m["writes"]:
                    # (an ordinary write keeps its first value; an error, an interrupt and the
                    # like, whose index is below 0, its last)
                    if idx < 0 or (m["task"], idx) not in held:
                        held[(m["task"], idx)] = (m["task"], channel, value, m["path"])
        elif kind == "drop":
            for id in m["ids"]:
                self.checkpoints.pop((m["ns"], id), None)
                self.writes.pop((m["ns"], id), None)
            self.torn = self.floor is not None

    def kept(self, serde: SerializerProtocol) -> dict[tuple[str, str], Checkpoint]:
        """Each namespace's latest checkpoint, and the ancestors whose writes a channel stored as
        deltas is rebuilt from, down to its last whole value."""
        kept = {}
        for ns in {ns for ns, _ in self.checkpoints}:
            at = self.latest(ns)
            deltas = None
            while at is not None and (ns, at) in self.checkpoints:
                typed, metadata, parent = self.checkpoints[(ns, at)]
                checkpoint = kept[(ns, at)] = _loads(serde, typed)
                if deltas is None:
                    deltas = set(_loads(serde, metadata).get("counters_since_delta_snapshot") or ())
                versions = checkpoint["channel_versions"]
                whole = {c for c in deltas if self.blobs.get((ns, c, versions.get(c)), _EMPTY)[0] != "empty"}
                deltas -= whole
                at = parent if deltas else None
        return kept

    def compact(self, serde: SerializerProtocol) -> _State:
        """What a state record keeps of it: the latest checkpoints (`kept`), and what came for
        checkpoints that have not (model rules `keep_early`, `keep_parts`)."""
        s = _State()
        s.thread, s.parts = self.thread, {k: list(v) for k, v in self.parts.items()}
        s.floor = {ns: self.latest(ns) or "" for ns in {ns for ns, _ in self.checkpoints}}
        for key, checkpoint in self.kept(serde).items():
            s.checkpoints[key] = self.checkpoints[key]
            for channel, version in checkpoint["channel_versions"].items():
                blob = (key[0], channel, version)
                if blob in self.blobs:
                    s.blobs[blob] = self.blobs[blob]
                elif self.floor is None:
                    s.blobs[blob] = _EMPTY
        for key, writes in self.writes.items():
            if key in s.checkpoints or key[1] > s.floor.get(key[0], ""):
                s.writes[key] = dict(writes)
        return s

    def record(self) -> _Message:
        return {
            "k": "state",
            "floor": self.floor,
            "checkpoints": [[*k, *v] for k, v in self.checkpoints.items()],
            "blobs": [[*k, *v] for k, v in self.blobs.items()],
            "writes": [[*k, i, t, c, v, p] for k, w in self.writes.items() for (_, i), (t, c, v, p) in w.items()],
            "parts": self.parts,
        }

    def load(self, m: _Message) -> None:
        self.floor, self.torn, self.parts = m["floor"], False, m["parts"]
        self.checkpoints = {(ns, id): (c, md, up) for ns, id, c, md, up in m["checkpoints"]}
        self.blobs = {(ns, channel, version): value for ns, channel, version, *value in m["blobs"]}
        self.writes = {}
        for ns, id, idx, task, channel, value, path in m["writes"]:
            self.writes.setdefault((ns, id), {})[(task, idx)] = (task, channel, value, path)


def _dumps(serde: SerializerProtocol, v: Any) -> _Typed:
    kind, data = serde.dumps_typed(v)
    return [kind, base64.b64encode(data).decode()]


def _loads(serde: SerializerProtocol, v: Sequence[str]) -> Any:
    return serde.loads_typed((v[0], base64.b64decode(v[1])))


def _config(thread_id: str, ns: str, id: str) -> RunnableConfig:
    return {"configurable": {"thread_id": thread_id, "checkpoint_ns": ns, "checkpoint_id": id}}


class _View(BaseCheckpointSaver[Any]):
    """The reads of a saver, from the state of one thread. `_Unknown`: it does not say."""

    def __init__(self, state: _State, thread_id: str, serde: SerializerProtocol) -> None:
        super().__init__(serde=serde)
        self._state, self._thread_id = state, thread_id

    def _tuple(self, ns: str, id: str) -> CheckpointTuple:
        s = self._state
        typed, metadata, parent = s.checkpoints[(ns, id)]
        checkpoint = _loads(self.serde, typed)
        values = {}
        for channel, version in checkpoint["channel_versions"].items():
            blob = s.blobs.get((ns, channel, version))
            if blob is None and s.floor is not None:
                raise _Unknown
            if blob is not None and blob[0] != "empty":
                values[channel] = _loads(self.serde, blob)
        writes = sorted(s.writes.get((ns, id), {}).items(), key=lambda w: writes_sort_key(w[1][3], *w[0]))
        return CheckpointTuple(
            config=_config(self._thread_id, ns, id),
            checkpoint={**checkpoint, "channel_values": values},
            metadata=_loads(self.serde, metadata),
            parent_config=_config(self._thread_id, ns, parent) if parent else None,
            pending_writes=[(task, channel, _loads(self.serde, v)) for _, (task, channel, v, _) in writes],
        )

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        ns = config["configurable"].get("checkpoint_ns", "")
        id = get_checkpoint_id(config) or self._state.latest(ns)
        if id is None or (ns, id) not in self._state.checkpoints:
            if id is not None and self._state.floor is not None:
                raise _Unknown
            return None
        return self._tuple(ns, id)

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        if self._state.floor is not None:
            raise _Unknown
        asked = config["configurable"] if config else {}
        ns, id = asked.get("checkpoint_ns"), get_checkpoint_id(config) if config else None
        until = get_checkpoint_id(before) if before else None
        spaces = dict.fromkeys(n for n, _ in self._state.checkpoints if ns is None or n == ns)
        for n in spaces:
            for i in sorted((i for m, i in self._state.checkpoints if m == n), reverse=True):
                if (id and i != id) or (until and i >= until):
                    continue
                metadata = _loads(self.serde, self._state.checkpoints[(n, i)][1])
                if not all(metadata.get(k) == v for k, v in (filter or {}).items()):
                    continue
                if limit is not None:
                    if limit <= 0:
                        return
                    limit -= 1
                yield self._tuple(n, i)


class _Thread:
    """A thread's stream, and its state as this process read it. Its `lock` is held by who uses it."""

    def __init__(self, stream: DurableStream, thread_id: str) -> None:
        self.lock = threading.Lock()
        self._stream, self._id = stream, thread_id
        self._forget()

    def _forget(self) -> None:
        self.state = _State()
        # where the state ends (None: not read, or there is no stream), and how many messages in
        self._end: str | None = None
        self._count = 0
        # the stream's own id, in each of its messages, and its last message's
        self._birth: str | None = None
        self._last: str | None = None
        # the producer of the last batch of this thread's read that had one, and the seq of its
        # next (model rule `producer`)
        self._producer: tuple[str, int] | None = None
        # the number of the latest state record's first message, the bytes since, and when the next is due
        self._from: int | None = None
        self._grown, self._due = 0, _STATE_EVERY

    def _apply(self, m: _Message, size: int) -> None:
        if m["k"] == "state" or (m["k"] == "state part" and m["n"] == 0):
            self._starts = self._count
        self.state.apply(m)
        self._birth, self._last = m["b"], m["i"]
        # (of this thread's own, since another's last: a copy is a fork, which holds its source's
        # records but knows none of its producers, the thread's before a delete among them; a
        # record that does not say its thread is an older release's, which had none)
        if m.get("t", self._id) != self._id:
            self._producer = None
        elif m.get("p"):
            self._producer = (m["p"][0], m["p"][1] + 1)
        self._count, self._grown = self._count + 1, self._grown + size
        if m["k"] == "state" or (m["k"] == "state part" and m["n"] == m["of"] - 1 and "state" not in self.state.parts):
            self._from, self._grown, self._due = self._starts, 0, _STATE_EVERY

    def _open(self, whole: bool = False) -> set[str]:
        """Reads the thread from its latest state record, or all of it: the ids it read."""
        self._forget()
        try:
            got = self._stream.read("last=1")
            at = got.messages[-1]["s"] if got.messages else None
            # (a thread read whole here, or that has no state record, from its start)
            if got.messages:
                got = self._stream.read_on("offset=-1" if whole or at is None else f"message={at}")
        except Leader0Error as e:
            if e.status == 404:
                return set()
            raise
        self._count = got.first or 0
        for m in got.messages:
            if whole and m["k"] in ("state", "state part"):
                self._skip(m)
            else:
                self._apply(m, len(_json(m)))
        self._end = got.next
        return {m["i"] for m in got.messages}

    def _skip(self, m: _Message) -> None:
        """A state record met by a read of the whole thread, whose records say all it does."""
        kept, self.state = self.state, _State()
        if m["k"] == "state part":
            self.state.parts = {k: v for k, v in kept.parts.items() if k == "state"}
        self._apply(m, 0)
        kept.parts.pop("state", None)
        if "state" in self.state.parts:
            kept.parts["state"] = self.state.parts["state"]
        self.state = kept

    def sync(self) -> set[str]:
        """Reads what the thread's stream holds past the state held: the ids of what it read."""
        if self._end is None or not self._count:
            return self._open()
        try:
            # (from the last message held: a stream deleted and created again has another there)
            got = self._stream.read_on(f"message={self._count - 1}")
        except Leader0Error as e:
            if e.status in (400, 404, 410):
                return self._open()
            raise
        if not got.messages or got.messages[0]["i"] != self._last:
            return self._open()
        for m in got.messages[1:]:
            self._apply(m, len(_json(m)))
        self._end = got.next
        return {m["i"] for m in got.messages}

    def ask(self, op: Callable[[_View], _T], serde: SerializerProtocol) -> _T:
        """What `op` says of the thread as it is now."""
        self.sync()
        try:
            return op(_View(self.state, self._id, serde))
        except _Unknown:
            self._open(whole=True)
            return op(_View(self.state, self._id, serde))

    def _messages(self, record: _Message, part: str = "part") -> list[_Message]:
        text, id = _json(record), uuid.uuid4().hex
        if len(text) <= _PART:
            return [{**record, "i": id}]
        texts = [text[i : i + _PART] for i in range(0, len(text), _PART)]
        return [
            {"k": part, "i": f"{id}.{n}", "r": id, "n": n, "of": len(texts), "text": t} for n, t in enumerate(texts)
        ]

    def _bodies(self, messages: Iterable[_Message]) -> list[list[_Message]]:
        bodies: list[list[_Message]] = [[]]
        size = 0
        for m in messages:
            # (escaped, a part is at most twice as long; its thread's id and the like with it)
            this = len(_json(m)) + len(_json(self._id)) + 256
            if bodies[-1] and size + this > _BODY:
                bodies.append([])
                size = 0
            bodies[-1].append(m)
            size += this
        return bodies

    def _post(self, messages: list[_Message]) -> None:
        """Stores `messages` where the state held ends, or `Moved`. As the batch of the producer
        of the last one read (`p`), or of a new one: a stream deleted and created again since does
        not know it, and refuses it though it ends where the state held does, as its offsets start
        again (model rule `producer`)."""
        birth = self._birth or uuid.uuid4().hex
        producer = self._producer or (uuid.uuid4().hex, 0)
        sent = [{**m, "t": self._id, "b": birth, "s": self._from, "p": list(producer)} for m in messages]
        assert self._end is not None
        self._end = self._stream.append(_json(sent).encode(), expected=self._end, producer=producer)
        for m in sent:
            self._apply(m, len(_json(m)))

    def _checkpoint(self, serde: SerializerProtocol) -> None:
        """Writes a state record if one is due. Refused, another process's records came, and the
        next append tries again (model rule `expect`)."""
        if self._grown < self._due or self.state.torn:
            return
        state = self.state.compact(serde)
        messages = self._messages(state.record(), "state part")
        self._due = max(_STATE_EVERY, _STATE_RATIO * sum(len(_json(m)) for m in messages))
        if self._grown < self._due:
            return
        try:
            for body in self._bodies(messages):
                self._post(body)
        except Moved:
            pass

    def commit(
        self, record: _Message, serde: SerializerProtocol, judge: Callable[[_State], None] = lambda s: None
    ) -> None:
        """Stores `record` after all the thread holds, once. `judge` refuses it (it raises) from
        the state it goes after, as often as that changes (model rules `judge_again`, `judge_rest`)."""
        bodies = self._bodies(self._messages(record))
        at = 0
        while at < len(bodies):
            if self._end is None:
                self._open()
            judge(self.state)
            if self._end is None:
                self._stream.create()
                self._open()
                continue
            try:
                self._checkpoint(serde)
                self._post(bodies[at])
                at += 1
            except Moved:
                end, birth = self._end, self._birth
                # (model rule `by_id`: moved by this append itself, whose answer was lost)
                if bodies[at][0]["i"] in self.sync():
                    at += 1
                elif self._birth != birth:
                    # (deleted since, and created again: what of the record was in it is gone)
                    at = 0
                elif self._end == end:
                    raise
            except Leader0Error as e:
                if e.status != 404:
                    raise
                # (deleted since: the record begins the thread again)
                self._forget()
                at = 0


class Leader0Saver(BaseCheckpointSaver[Any]):
    """`leader0`: the gateway's client, whose key reads and writes its first prefix. `prefix`: what
    the threads' streams are named under after it. `serde`: as any saver's. `threads`: how many
    threads' states this process keeps between calls (the least recently used are let go, and
    read again).

    `exclusive`: a checkpoint is stored only on the latest one of its thread and namespace, so of
    two runs that go on from the same checkpoint one goes on, and the other's next checkpoint is
    refused (`CheckpointConflict`), whichever process or saver each is in. A run that replays an
    older checkpoint forks it, which is stored; new input to an older one, or `update_state`, is refused.

    Limitation: a listing, a read of an older checkpoint, and `delete_for_runs` or `prune` read the
    thread from its start, and a listing of every thread reads each. What they drop is hidden, and
    its bytes stay until the thread is deleted."""

    def __init__(
        self,
        leader0: Leader0,
        prefix: str = "langgraph",
        *,
        exclusive: bool = False,
        serde: SerializerProtocol | None = None,
        threads: int = 64,
    ) -> None:
        super().__init__(serde=serde)
        self._leader0, self._prefix, self._exclusive = leader0, prefix.strip("/"), exclusive
        self._most, self._lock = threads, threading.Lock()
        self._threads: collections.OrderedDict[str, _Thread] = collections.OrderedDict()

    def _name(self, thread_id: str) -> str:
        """The thread's stream: its id as a part of a stream's name, or its id's hash."""
        plain = len(thread_id) < 64 and re.fullmatch(r"[\w-][\w.-]*", thread_id, re.ASCII)
        return f"{self._prefix}/{thread_id if plain else hashlib.sha256(thread_id.encode()).hexdigest()}"

    def _thread(self, thread_id: str) -> _Thread:
        with self._lock:
            if thread_id not in self._threads:
                stream = DurableStream(self._leader0, self._name(thread_id))
                self._threads[thread_id] = _Thread(stream, thread_id)
            self._threads.move_to_end(thread_id)
            if len(self._threads) > max(self._most, 1):
                self._threads.popitem(last=False)
            return self._threads[thread_id]

    def _ask(self, thread_id: str, op: Callable[[_View], _T]) -> _T:
        t = self._thread(thread_id)
        with t.lock:
            return t.ask(op, self.serde)

    def _all(self) -> list[str]:
        """The ids of the threads there are."""
        names: set[str] = set()
        after = None
        while True:
            page = self._leader0.list(after=after)
            # (the names come with the key's prefix, a thread's is one part after ours)
            for name in page["streams"]:
                under, _, last = f"/{name}".rpartition("/")
                if f"{under}/".endswith(f"/{self._prefix}/"):
                    names.add(f"{self._prefix}/{last}")
            if not page["more"]:
                break
            after = page["streams"][-1]
        ids = []
        for name in sorted(names):
            try:
                end = DurableStream(self._leader0, name).read("last=1").messages
            except Leader0Error as e:
                if e.status != 404:
                    raise
                continue
            if end:
                ids.append(end[0]["t"])
        # (a copy cut before its first record is still its source's)
        return [*dict.fromkeys(ids)]

    def get_next_version(self, current: Any, channel: None) -> str:
        """As LangGraph's in-memory saver's: two runs that go on from one checkpoint give a channel
        versions of their own, and so values of their own."""
        return f"{int(str(current or 0).split('.')[0]) + 1:032}.{random.random():016}"

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        return self._ask(str(config["configurable"]["thread_id"]), lambda v: v.get_tuple(config))

    def get_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        thread_id = str(config["configurable"]["thread_id"])
        got: Mapping[str, DeltaChannelHistory] = self._ask(
            thread_id, lambda v: v.get_delta_channel_history(config=config, channels=channels)
        )
        return got

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        for thread_id in [str(config["configurable"]["thread_id"])] if config else self._all():
            if limit is not None and limit <= 0:
                return
            left = limit
            got = self._ask(thread_id, lambda v: [*v.list(config, filter=filter, before=before, limit=left)])  # noqa: B023
            if limit is not None:
                limit -= len(got)
            yield from got

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        at = config["configurable"]
        thread_id, ns, parent = str(at["thread_id"]), at.get("checkpoint_ns", ""), at.get("checkpoint_id") or None
        rest: dict[str, Any] = {**checkpoint}
        values, id = rest.pop("channel_values"), checkpoint["id"]
        record = {
            "k": "put",
            "ns": ns,
            "id": id,
            "parent": parent,
            "checkpoint": _dumps(self.serde, rest),
            "metadata": _dumps(self.serde, get_checkpoint_metadata(config, metadata)),
            "blobs": [
                [channel, version, *(_dumps(self.serde, values[channel]) if channel in values else _EMPTY)]
                for channel, version in new_versions.items()
            ],
        }

        def judge(s: _State) -> None:
            latest = s.latest(ns) if self._exclusive else id
            if latest == id:
                return
            root = (metadata.get("parents") or {}).get("")
            if latest is not None and id < latest:
                # (model rule `newer`)
                why = f"checkpoint {id} is older than the thread's latest, {latest}: this machine's clock is behind"
            elif latest == parent or metadata.get("source") == "fork" or (root and self._begins(s, ns, root)):
                return
            else:
                why = f"thread {thread_id} went on to checkpoint {latest} from {parent or 'its start'}, in another run"
            raise CheckpointConflict(409, why, "conflict")

        self._commit(thread_id, record, judge)
        return _config(thread_id, ns, id)

    def _begins(self, s: _State, ns: str, root: str) -> bool:
        """Whether a subgraph's checkpoint is its first within `root`, the thread's latest: it may
        go on from an older one of its namespace, when `root` is a replay's."""
        latest = s.checkpoints.get((ns, s.latest(ns) or ""))
        within = latest and _loads(self.serde, latest[1]).get("parents", {}).get("")
        return ns != "" and s.latest("") == root != within

    def _commit(self, thread_id: str, record: _Message, judge: Callable[[_State], None] = lambda s: None) -> None:
        t = self._thread(thread_id)
        with t.lock:
            while True:
                try:
                    return t.commit(record, self.serde, judge)
                except _Unknown:
                    t._open(whole=True)

    def put_writes(
        self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = ""
    ) -> None:
        at = config["configurable"]
        record = {
            "k": "writes",
            "ns": at.get("checkpoint_ns", ""),
            "id": at["checkpoint_id"],
            "task": task_id,
            "path": task_path,
            "writes": [
                [WRITES_IDX_MAP.get(channel, idx), channel, *_dumps(self.serde, value)]
                for idx, (channel, value) in enumerate(writes)
            ],
        }
        self._commit(str(at["thread_id"]), record)

    def delete_thread(self, thread_id: str) -> None:
        t = self._thread(str(thread_id))
        with t.lock:
            t._stream.delete()
            t._forget()

    def _drop(self, thread_id: str, which: Callable[[_State], Iterable[tuple[str, str]]]) -> None:
        def ids(v: _View) -> dict[str, list[str]]:
            if v._state.floor is not None:
                raise _Unknown
            by: dict[str, list[str]] = {}
            for ns, id in which(v._state):
                by.setdefault(ns, []).append(id)
            return by

        for ns, dropped in self._ask(thread_id, ids).items():
            self._commit(thread_id, {"k": "drop", "ns": ns, "ids": dropped})

    def delete_for_runs(self, run_ids: Sequence[str]) -> None:
        runs = set(run_ids)

        def of(s: _State) -> list[tuple[str, str]]:
            return [k for k, c in s.checkpoints.items() if _loads(self.serde, c[1]).get("run_id") in runs]

        for thread_id in self._all() if runs else ():
            self._drop(thread_id, of)

    def prune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        for thread_id in thread_ids:
            if strategy == "delete":
                self.delete_thread(thread_id)
            else:
                self._drop(str(thread_id), lambda s: s.checkpoints.keys() - s.kept(self.serde).keys())

    def copy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        t = self._thread(str(target_thread_id))
        with t.lock:
            t._stream.create(forked_from=self._name(str(source_thread_id)))
            # (the door says nothing of one that was there: its last message does)
            if any(m["t"] == target_thread_id for m in t._stream.read("last=1").messages):
                raise Leader0Error(409, f"thread {target_thread_id} is there already", "conflict")
            t.commit({"k": "copy"}, self.serde)

    # (each waits for its answer in a thread of asyncio's executor)

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        return await asyncio.to_thread(self.get_tuple, config)

    async def aget_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        return await asyncio.to_thread(self.get_delta_channel_history, config=config, channels=channels)

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        got = self.list(config, filter=filter, before=before, limit=limit)
        while (each := await asyncio.to_thread(next, got, None)) is not None:
            yield each

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        return await asyncio.to_thread(self.put, config, checkpoint, metadata, new_versions)

    async def aput_writes(
        self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = ""
    ) -> None:
        await asyncio.to_thread(self.put_writes, config, writes, task_id, task_path)

    async def adelete_thread(self, thread_id: str) -> None:
        await asyncio.to_thread(self.delete_thread, thread_id)

    async def adelete_for_runs(self, run_ids: Sequence[str]) -> None:
        await asyncio.to_thread(self.delete_for_runs, run_ids)

    async def aprune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        await asyncio.to_thread(self.prune, thread_ids, strategy=strategy)

    async def acopy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        await asyncio.to_thread(self.copy_thread, source_thread_id, target_thread_id)
