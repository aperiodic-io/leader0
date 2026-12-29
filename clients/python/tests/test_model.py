"""Model tests (hypothesis RuleBasedStateMachine): the client's mesh, producer window and reader
cursor, each driven over real sockets against fake nodes whose faults change between steps, and
checked against a reference model after every step.

- ModelMesh: appends (new, retried with their bytes, conflicting) while each node is ok, down,
  silent after storing, answering unknown after storing, or rejecting. Each append's outcome is
  the reference's (``reference_append``: the C SDK's settle over the nodes in turn), every node's
  store is the reference's, a NotSent append reached no node, and every frame of an append
  carries its very bytes.
- ModelProducer: flushes, syncs and faults on the producer's nodes. The window holds at most 128
  batches, numbers its log densely, never stores two byte strings under one batch identity, and
  with every node well a sync settles (at most one StillInFlight first, for a batch whose
  deadline passed); a refusal refuses every batch of its epoch out with it, and the producer
  goes on in a later epoch from 0, the events it held kept; once synced, every batch flushed in
  its epoch is stored.
- ModelReader: a log of two writers on three replicas, appended to while a node is down, lagging
  or answering damaged bytes; polls, and resumes from the cursor in a new consumer. No event is
  given twice, each log's in order; an empty poll means every event on two nodes was given; a
  failed poll moves no cursor.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Coroutine
from typing import Any, TypeVar

from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from leader0_client import Client, codec, errors, mesh
from leader0_client.codec import Cursor, EventIn

from .fakenode import FakeNode, Reply, ack, ctl

T = TypeVar("T")
N = 3
MODEL = settings(
    max_examples=25,
    stateful_step_count=15,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)

Ident = tuple[str, str, int, int]


def ident_of(batch: bytes) -> Ident:
    b = codec.decode_batch(batch)
    return (b.stream, b.writer, b.epoch, b.first_seq)


class _Loop:
    """A machine's event loop: its fake nodes and its client live in it."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()

    def run(self, c: Coroutine[Any, Any, T]) -> T:
        return self.loop.run_until_complete(c)

    def close(self) -> None:
        async def end() -> None:
            tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        self.run(end())
        self.loop.close()


# ---- the mesh ----

MODES = ["ok", "down", "hang", "unknown", "reject"]


def reference_append(
    modes: list[str],
    stores: list[dict[Ident, bytes]],
    home: int,
    detours: dict[int, int],
    ident: Ident,
    batch: bytes,
) -> tuple[str, list[dict[Ident, bytes]]]:
    """What an append does to the nodes, and its outcome (the C SDK's settle, append_from): the
    nodes tried in turn from the preferred one (``home``), or from the one that took a batch in
    its place (``detours``, which this keeps), round after round till one settles it or the
    deadline, the modes fixed throughout."""
    stores = [dict(s) for s in stores]
    unknown = False
    start = detours.get(home, home)
    for k in range(N):
        i = (start + k) % N
        m = modes[i]
        if m == "down":
            continue
        if m in ("hang", "unknown"):
            stores[i].setdefault(ident, batch)  # (taken, and not answered or answered unknown)
            unknown = True
            continue
        if m == "reject" or (ident in stores[i] and stores[i][ident] != batch):
            return ("OutcomeUnknown" if unknown else "Refused"), stores
        stores[i].setdefault(ident, batch)
        if k and i == home:
            detours.pop(home, None)
        elif k:
            detours[home] = i
        return "ok", stores
    return ("OutcomeUnknown" if unknown else "NotSent"), stores


class ModelMesh(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        # (the reference keeps a detour for good; the client's lasts AWAY_FOR, 10 s, which a slow
        # run of many hanging appends outlived: the real client went home and the reference not)
        self.away_for, mesh.AWAY_FOR = mesh.AWAY_FOR, 1e9
        self.lp = _Loop()
        self.modes = ["ok"] * N
        self.stores: list[dict[Ident, bytes]] = [{} for _ in range(N)]  # the reference's
        self.real: list[dict[Ident, bytes]] = [{} for _ in range(N)]  # the fake nodes'
        self.nodes = [self.lp.run(FakeNode(self._handler(i)).start()) for i in range(N)]
        self.client = Client([n.addr for n in self.nodes], "t", rpc_timeout=0.05, append_deadline=0.3)
        self.sent: list[tuple[Ident, list[EventIn]]] = []
        self.detours: dict[int, int] = {}  # (the reference's: preferred node -> the one that took)

    def _handler(self, i: int) -> Any:
        def on(n: FakeNode, k: int, body: bytes) -> Reply:
            m = self.modes[i]
            if k != codec.K_APPEND or m == "down":
                return "close"
            batch = body[1:]
            ident = ident_of(batch)
            if m in ("hang", "unknown"):
                self.real[i].setdefault(ident, batch)
                return "hang" if m == "hang" else [ack(3, 1)]
            if m == "reject":
                return [ack(4)]
            have = self.real[i].get(ident)
            if have is not None and have != batch:
                return [ack(2)]
            self.real[i][ident] = batch
            return [ack(1 if have else 0)]

        return on

    def teardown(self) -> None:
        mesh.AWAY_FOR = self.away_for
        self.lp.run(self.client.close())
        for n in self.nodes:
            self.lp.run(n.stop())
        self.lp.close()

    @rule(i=st.integers(0, N - 1), mode=st.sampled_from(MODES))
    def fault(self, i: int, mode: str) -> None:
        self.modes[i] = mode
        n = self.nodes[i]
        n.proto = 0 if mode == "down" else codec.PEER_PROTOCOL
        if mode == "down":  # (its connections end, as a node's that dies)
            self.lp.run(n.drop_conns())

    def _append(self, stream: str, epoch: int, first: int, events: list[EventIn]) -> None:
        batch = codec.encode_batch(stream, "w", epoch, first, events)
        ident = ident_of(batch)
        home = self.client.preferred(stream)
        want, after = reference_append(self.modes, self.stores, home, self.detours, ident, batch)
        before = [len(n.of(codec.K_APPEND)) for n in self.nodes]
        try:
            self.lp.run(self.client.append(stream, "w", epoch, first, events))
            got = "ok"
        except errors.Leader0Error as e:
            got = type(e).__name__
        assert got == want, (got, want, self.modes)
        self.stores = after
        frames = [b for i, n in enumerate(self.nodes) for b in n.of(codec.K_APPEND)[before[i] :]]
        assert all(f[1:] == batch for f in frames), "a retry carries the batch's very bytes"
        if got == "NotSent":
            assert not frames, "a NotSent append reached a node"
        if got == "ok":
            assert any(s.get(ident) == batch for s in self.stores)
        self.sent.append((ident, events))

    @rule(stream=st.sampled_from(["a", "b", "c"]), n=st.integers(1, 3), data=st.data())
    def append_new(self, stream: str, n: int, data: st.DataObject) -> None:
        first = data.draw(st.integers(0, 3))
        self._append(stream, 1, first, [EventIn(i, b"", f"{stream}{first + i}".encode()) for i in range(n)])

    @precondition(lambda self: bool(self.sent))
    @rule(data=st.data())
    def retry(self, data: st.DataObject) -> None:
        (stream, _, epoch, first), events = data.draw(st.sampled_from(self.sent))
        self._append(stream, epoch, first, events)

    @precondition(lambda self: bool(self.sent))
    @rule(data=st.data())
    def conflict(self, data: st.DataObject) -> None:
        (stream, _, epoch, first), events = data.draw(st.sampled_from(self.sent))
        self._append(stream, epoch, first, [EventIn(e.time_us, e.key, e.payload + b"!") for e in events])

    @invariant()
    def stores_are_the_references(self) -> None:
        assert self.real == self.stores


TestModelMesh = ModelMesh.TestCase
TestModelMesh.settings = MODEL


# ---- the producer's window ----


class ModelProducer(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.lp = _Loop()
        self.modes = ["ok"] * N
        self.real: list[dict[Ident, bytes]] = [{} for _ in range(N)]
        self.nodes = [self.lp.run(FakeNode(self._handler(i)).start()) for i in range(N)]
        self.client = Client([n.addr for n in self.nodes], "t", rpc_timeout=0.05, append_deadline=0.4)
        self.p = self.client.producer("s", "w")
        self.flushed: list[tuple[int, int]] = []  # (first_seq, events) of each batch flushed in its epoch
        self.events = 0  # (the next sequence number of its epoch)
        self.pending = 0  # (the events sent and not flushed yet)
        self.epoch = self.p.epoch
        self.conflicted = False  # (a node refused appends at some point)
        self.faulted = False  # (a node was not well since the last clean sync)

    def _handler(self, i: int) -> Any:
        def on(n: FakeNode, k: int, body: bytes) -> Reply:
            m = self.modes[i]
            if k == codec.K_CONTROL:
                return [ctl({"op": "nodes", "nodes": []})]
            if m == "down":
                return "close"
            batch = body[1:]
            ident = ident_of(batch)
            if m == "conflict":
                return [ack(2)]
            have = self.real[i].get(ident)
            if have is None:
                self.real[i][ident] = batch
            if m == "hang":
                return "hang"
            return [ack(2)] if have is not None and have != batch else [ack(1 if have else 0)]

        return on

    def teardown(self) -> None:
        self.lp.run(self.p.close())
        self.lp.run(self.client.close())
        for n in self.nodes:
            self.lp.run(n.stop())
        self.lp.close()

    @rule(i=st.integers(0, N - 1), mode=st.sampled_from(["ok", "down", "down", "hang", "conflict"]))
    def fault(self, i: int, mode: str) -> None:
        self.modes[i] = mode
        self.nodes[i].proto = 0 if mode == "down" else codec.PEER_PROTOCOL
        if mode != "ok":
            self.faulted = True
            self.conflicted |= mode == "conflict"
        if mode == "down":
            self.lp.run(self.nodes[i].drop_conns())

    def _settled(self, e: errors.Leader0Error | None) -> None:
        if isinstance(e, (errors.Refused, errors.OutcomeUnknown)):
            assert self.conflicted, f"settled {type(e).__name__} with no node refusing"
            # (every batch of the epoch out told so with it; on in a later epoch, from 0)
            assert self.p.in_flight == 0
            assert self.p.epoch > self.epoch and self.p.next_seq == 0
            self.epoch, self.flushed, self.events = self.p.epoch, [], 0
        elif isinstance(e, errors.StillInFlight):
            assert self.faulted or self.p.in_flight > 0
            assert self.p.in_flight >= 1
        elif e is not None:
            raise AssertionError(f"a producer raised {e!r}")

    @rule(n=st.integers(1, 3))
    def flush(self, n: int) -> None:
        for i in range(n):
            self.p.send(i, f"id-{self.events}-{i}".encode(), b"x")
        self.pending += n
        try:
            self.lp.run(self.p.flush())
        except errors.Leader0Error as e:
            # (it waited for the oldest, the window full: as a sync's; the events it holds kept)
            self._settled(e)
            return
        self.flushed.append((self.events, self.pending))
        self.events += self.pending
        self.pending = 0

    @rule()
    def sync(self) -> None:
        try:
            self.lp.run(self.p.sync())
        except errors.Leader0Error as e:
            self._settled(e)
            return
        assert self.p.in_flight == 0
        self._all_stored()

    @rule()
    def heal_and_sync(self) -> None:
        """Every node well: the window settles (one StillInFlight at most, a batch whose
        deadline passed being sent again), and every batch flushed is stored."""
        for i in range(N):
            self.modes[i] = "ok"
            self.nodes[i].proto = codec.PEER_PROTOCOL
        for attempt in range(3):
            try:
                self.lp.run(self.p.sync())
                break
            except errors.StillInFlight:
                assert attempt < 2, "a window that never settles with every node well"
            except (errors.Refused, errors.OutcomeUnknown) as e:
                self._settled(e)  # (a batch a node refused before it healed)
                return
        assert self.p.in_flight == 0
        self.faulted = False
        self._all_stored()

    def _all_stored(self) -> None:
        stored = {ident for s in self.real for ident in s}
        for first, _ in self.flushed:
            assert ("s", "w", self.epoch, first) in stored, f"batch at {first} acknowledged and not stored"

    @invariant()
    def window_shape(self) -> None:
        assert 0 <= self.p.in_flight <= 128
        assert self.p.epoch == self.epoch and self.p.next_seq == self.events
        assert len(self.p._pending) == self.pending
        assert [f for f, _ in self.flushed] == sorted(f for f, _ in self.flushed)
        assert all(a + n == b for (a, n), (b, _) in zip(self.flushed, self.flushed[1:], strict=False))

    @invariant()
    def settled_means_stored(self) -> None:
        """Ack means durable: every batch the window let go of (all but the last in_flight
        flushed in its epoch) is stored on a node."""
        stored = {ident for s in self.real for ident in s}
        settled = self.flushed[: len(self.flushed) - self.p.in_flight]
        for first, _ in settled:
            assert ("s", "w", self.epoch, first) in stored, f"batch at {first} settled and stored nowhere"

    @invariant()
    def one_byte_string_per_identity(self) -> None:
        seen: dict[Ident, bytes] = {}
        for s in self.real:
            for ident, b in s.items():
                assert seen.setdefault(ident, b) == b, f"two batches of identity {ident}"


TestModelProducer = ModelProducer.TestCase
TestModelProducer.settings = settings(MODEL, max_examples=100)


# ---- the reader's cursor ----

Ev = tuple[str, int, int]  # (writer, epoch, seq)


class ModelReader(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.lp = _Loop()
        self.modes = ["ok"] * N
        self.log: list[bytes] = []  # every batch appended, in order
        self.held = [0] * N  # how many of them each node holds (a lagging node: a prefix)
        self.ends: dict[tuple[str, int], int] = {}
        self.nodes = [self.lp.run(FakeNode(self._handler(i)).start()) for i in range(N)]
        self.client = Client([n.addr for n in self.nodes], "t", rpc_timeout=0.05)
        self.r = self.client.consumer_at("s", None)
        self.given: list[Ev] = []

    def _handler(self, i: int) -> Any:
        def on(n: FakeNode, k: int, body: bytes) -> Reply:
            req = json.loads(body)
            if req["op"] == "nodes":
                return [ctl({"op": "nodes", "nodes": []})]
            m = self.modes[i]
            if m == "down":
                return "close"
            if m == "damaged":
                return [(codec.K_BATCHES, (40).to_bytes(4, "little") + b"PCB4" + bytes(36))]
            cur = Cursor.from_json(req["cursor"])
            out: list[bytes] = []
            size = 0
            for b in self.log[: self.held[i]]:
                d = codec.decode_batch(b)
                if d.first_seq + d.count > cur.get(d.writer, d.epoch):
                    if out and size + len(b) > req["max_bytes"]:
                        break
                    out.append(b)
                    size += len(b)
            return [(codec.K_BATCHES, b"".join(len(b).to_bytes(4, "little") + b for b in out))]

        return on

    def teardown(self) -> None:
        self.lp.run(self.client.close())
        for n in self.nodes:
            self.lp.run(n.stop())
        self.lp.close()

    @rule(i=st.integers(0, N - 1), mode=st.sampled_from(["ok", "down", "down", "lag", "damaged"]))
    def fault(self, i: int, mode: str) -> None:
        self.modes[i] = mode
        self.nodes[i].proto = 0 if mode == "down" else codec.PEER_PROTOCOL
        if mode == "down":
            self.lp.run(self.nodes[i].drop_conns())
        if mode != "lag":
            self.held[i] = len(self.log)  # (back, it catches up)

    @rule(writer=st.sampled_from(["a", "b"]), epoch=st.integers(1, 2), n=st.integers(1, 4), back=st.integers(0, 2))
    def append(self, writer: str, epoch: int, n: int, back: int) -> None:
        end = self.ends.get((writer, epoch), 0)
        first = max(0, end - back)  # (a retry's overlap, never a gap: a log is dense)
        evs = [EventIn(first + i, b"", f"{writer}{epoch}.{first + i}".encode()) for i in range(n)]
        self.log.append(codec.encode_batch("s", writer, epoch, first, evs))
        self.ends[(writer, epoch)] = max(end, first + n)
        for i in range(N):
            if self.modes[i] != "lag":
                self.held[i] = len(self.log)

    def _acknowledged(self) -> set[Ev]:
        """Every event of a batch two nodes hold."""
        out: set[Ev] = set()
        for k, b in enumerate(self.log):
            if sum(h > k for h in self.held) >= 2:
                out |= {(e.writer, e.epoch, e.seq) for e in codec.decode_batch(b).events}
        return out

    @rule(max_bytes=st.sampled_from([1, 200, 1 << 20]))
    def poll(self, max_bytes: int) -> None:
        before = self.r.cursor
        try:
            evs = self.lp.run(self.r.poll(max_bytes))
        except errors.ProtocolError:
            assert "damaged" in self.modes
            assert self.r.cursor == before, "a damaged answer moved the cursor"
            return
        except errors.TransportError:
            assert sum(m == "down" for m in self.modes) >= 2
            assert self.r.cursor == before, "a failed read moved the cursor"
            return
        got = [(e.writer, e.epoch, e.seq) for e in evs]
        assert not set(got) & set(self.given), "an event given twice"
        for e in evs:
            assert e.payload == f"{e.writer}{e.epoch}.{e.seq}".encode()
            assert e.seq >= before.get(e.writer, e.epoch), "an event behind the cursor"
        self.given += got
        if not evs:
            # (caught up only as enough nodes say: two of three answered)
            assert sum(m != "down" for m in self.modes) >= 2, "caught up on fewer nodes than it needs"
            missing = self._acknowledged() - set(self.given)
            assert not missing, f"caught up, and {sorted(missing)[:3]} never given"

    @rule()
    def resume(self) -> None:
        """A new consumer from the cursor, as after a restart: nothing lost, nothing again."""
        self.r = self.client.consumer_at("s", self.r.cursor)

    @invariant()
    def each_log_in_order(self) -> None:
        per: dict[tuple[str, int], list[int]] = {}
        for w, e, s in self.given:
            per.setdefault((w, e), []).append(s)
        assert all(v == sorted(v) for v in per.values())


TestModelReader = ModelReader.TestCase
TestModelReader.settings = settings(MODEL, max_examples=100)
