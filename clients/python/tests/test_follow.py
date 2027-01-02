"""A producer's appends move off a node that stops answering, to the leader that another node names
(clients/ARCHITECTURE.md, R21; the Follow model, crates/models/src/follow.rs): fake nodes over TCP
that freeze, die, are cut off and elect a leader, in the test's event loop, on a clock of its own."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import itertools
import json
import math
import random
import selectors
import struct
import sys
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from leader0_client import Client, codec, connection, errors, follow, mesh, producer
from leader0_client.codec import EventIn
from leader0_client.follow import ANSWERS, LATE, LEADERLESS, Asking, Said, Stores
from leader0_client.producer import Producer

RUNS = Path(__file__).parents[2] / "conformance" / "follow.json"
Batch = tuple[int, int]  # (its writer, its first sequence)


class _Clock(selectors.DefaultSelector):
    """Time passes only while nothing is to be done: a wait that no socket ends is over at once,
    and the clock is on by as much. So no bound here depends on the machine."""

    now = 1000.0
    busy = 0  # how often it was asked since time passed last

    def select(self, timeout: float | None = None) -> Any:
        self.busy += 1
        assert self.busy < 50_000, "the client goes on and on while no time passes"
        if timeout is None or timeout <= 0:
            return super().select(timeout)
        events = super().select(0) or super().select(0.002)  # (what is on its way over loopback)
        if not events:
            self.now += timeout
            self.busy = 0
        return events


class _Loop(asyncio.SelectorEventLoop):
    def __init__(self) -> None:
        self.clock = _Clock()
        super().__init__(self.clock)

    def time(self) -> float:
        return self.clock.now


def run(body: Callable[[], Awaitable[None]]) -> None:
    lp = _Loop()
    problems: list[Any] = []
    lp.set_exception_handler(lambda _, what: problems.append(what))
    try:
        try:
            lp.run_until_complete(asyncio.wait_for(body(), 300))
            problems.extend(asyncio.all_tasks(lp))  # (none is left over)
        finally:
            for t in asyncio.all_tasks(lp):
                t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    lp.run_until_complete(t)
    finally:
        lp.close()
    assert not problems, problems


def now() -> float:
    return asyncio.get_running_loop().time()


class Node:
    """A node: what is wrong with it, and what it was sent."""

    def __init__(self, k: Nodes, i: int) -> None:
        self.k, self.i, self.port = k, i, 0
        self.server: asyncio.base_events.Server | None = None
        self.conns: list[asyncio.StreamWriter] = []
        self.runs = asyncio.Event()  # (clear: frozen, it reads and answers nothing)
        self.runs.set()
        # whom it follows (None: it says nothing of a leader), or it refuses to say
        self.follows: Said | None = Said(0, 1)
        self.refuses = False
        self.alias = False  # it knows the others by a second address of theirs
        self.slow = self.hello = 0.0  # it answers an append, or a hello, this much later
        self.says = 0  # and an append with this
        self.says_once = False  # that to the next append only
        self.sent: list[Batch] = []
        self.outcome: list[tuple[Batch, int]] = []  # what its answers to appends said, once written
        self.asked = 0
        self.mute = False  # it answers no question
        # what the client's process does no work for once this frame (by its kind) is on its way to it
        self.stalls: dict[int, float] = {}

    @property
    def addr(self) -> str:
        return f"tcp://127.0.0.1:{self.port}"

    async def listen(self) -> None:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    def kill(self) -> None:
        """Its connections close, and it refuses new ones until it listens again."""
        if self.server is not None:
            self.server.close()
        for w in self.conns:
            w.close()
        self.conns.clear()

    async def _serve(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        self.conns.append(w)
        try:
            while True:
                kind, rid, n = codec.frame_header(await r.readexactly(13))
                body = await r.readexactly(n)
                await self.runs.wait()
                if kind == codec.K_HELLO:
                    self._write(w, self.hello, codec.K_ACK, rid, struct.pack("<I", codec.PEER_PROTOCOL))
                elif kind == codec.K_CONTROL and self.mute:
                    continue
                elif kind == codec.K_CONTROL:
                    self._write(w, 0, *self._control(rid, json.loads(body)))
                else:
                    b = codec.decode_batch(body[1:])
                    batch = int(b.writer[1:]), b.first_seq
                    self.sent.append(batch)
                    if self.says == -1:
                        break
                    if self.says == -3:
                        self._write(w, self.slow, codec.K_ACK, rid, b"?")
                        continue
                    if self.says == -2:
                        self._write(w, 0, codec.K_ERROR, rid, b"no")
                        continue
                    self._write(
                        w, self.slow, codec.K_ACK, rid, bytes([codec.ACK_BY_ID | self.says, 2]) + bytes(6), batch
                    )
                    if self.says_once:
                        self.says, self.says_once = 0, False
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        except errors.ProtocolError as e:
            # (bytes that are not a frame: a foreign writer on a port this node bound, issue #325.
            # Name the connection, so the test fails saying where the bytes came from, and retrieve
            # the error: no unretrieved task exception in some later test)
            asyncio.get_running_loop().call_exception_handler(
                {
                    "message": (
                        f"leader0: node {self.i} at {self.addr} read bytes that are not a frame, "
                        f"from {w.get_extra_info('peername')}: {e}"
                    ),
                    "exception": e,
                }
            )
        finally:
            w.close()

    def _write(
        self, w: asyncio.StreamWriter, late: float, kind: int, rid: int, body: bytes, batch: Batch | None = None
    ) -> None:
        def answer() -> None:
            if not w.is_closing():
                w.write(codec.encode_frame(kind, rid, body))
                lp = asyncio.get_running_loop()
                assert isinstance(lp, _Loop)
                lp.clock.now += self.stalls.pop(kind, 0)
                if batch is not None:
                    self.outcome.append((batch, body[0] & ~codec.ACK_BY_ID))
                if batch is not None and body[0] & ~codec.ACK_BY_ID in (0, 1):
                    self.k.stored.setdefault(batch, now())

        if late:
            asyncio.get_running_loop().call_later(late, answer)
        else:
            answer()

    def _control(self, rid: int, q: dict[str, Any]) -> tuple[int, int, bytes]:
        if q["op"] != "nodes":
            return codec.K_CONTROL_RESP, rid, codec.dumps({"op": "ends", "newest": []})
        self.asked += 1
        if self.refuses or not q["stream"].startswith("s"):
            return codec.K_ERROR, rid, b"no"
        return codec.K_CONTROL_RESP, rid, codec.dumps(self.names(q["stream"]))

    def names(self, stream: str) -> dict[str, Any]:
        """Where a stream is: on every node, node k of id 10 + k; that of "s1" node 1 first."""
        nodes: list[dict[str, Any]] = []
        for m in range(len(self.k)):
            k = (int(stream[1:]) + m) % len(self.k)
            addr = "" if k == self.i else self.k[k].addr
            nodes.append({"id": 10 + k, "domain": "", "addr": addr.replace("0.0.1", "0.0.2") if self.alias else addr})
        d: dict[str, Any] = {"op": "nodes", "nodes": nodes}
        if self.follows is not None:
            leader, term = self.follows
            d["follows"] = {"leader": None if leader is None else 10 + leader, "term": term}
        return d


class Nodes(list[Node]):
    """``n`` nodes that all follow node 0 in term 1."""

    async def start(self, n: int) -> Nodes:
        self.stored: dict[Batch, float] = {}  # when a batch was first answered as stored
        self.flushed: dict[Batch, float] = {}
        self.clients: list[Client] = []
        self.extend(Node(self, i) for i in range(n))
        for x in self:
            await x.listen()
        return self

    async def stop(self) -> None:
        for c in self.clients:
            await c.close()
        for x in self:
            x.runs.set()
            x.kill()
        await asyncio.sleep(0.01)

    def elect(self, leader: int | None, term: int, *up: int) -> None:
        for i in up:
            self[i].follows = Said(leader, term)

    @property
    def asked(self) -> int:
        return sum(x.asked for x in self)

    async def client(self, *to: int, of: int | None = None, **kw: Any) -> Client:
        """A client (of the first ``of`` nodes) connected to nodes ``to`` (none: to all)."""
        c = Client([x.addr for x in self[:of]], "tok", **kw)
        self.clients.append(c)
        for i in to or range(len(c.nodes)):
            await c._link(i, now() + 1)
        return c

    async def put(self, p: Producer, payload: bytes = b"x") -> Batch:
        """Flushes a batch of one event at ``p``."""
        batch = int(p.writer[1:]), p.next_seq
        self.flushed[batch] = now()
        p.send(1, b"", payload)
        await p.flush()
        return batch

    async def told(self, p: Producer, batch: Batch) -> float:
        """How long the batch took to be stored, once all are."""
        await p.sync()
        return self.stored[batch] - self.flushed[batch]


def test(n: int) -> Callable[[Callable[[Nodes], Awaitable[None]]], Callable[[], None]]:
    """A test of ``n`` nodes."""

    def of(f: Callable[[Nodes], Awaitable[None]]) -> Callable[[], None]:
        async def body() -> None:
            k = await Nodes().start(n)
            try:
                await f(k)
            finally:
                await k.stop()

        def go() -> None:
            run(body)

        go.__name__, go.__doc__ = f.__name__, f.__doc__
        return go

    return of


test.__test__ = False  # type: ignore[attr-defined]


def seqs(writer: int, *of: int) -> list[Batch]:
    return [(writer, s) for s in of]


def home(p: Producer) -> int:
    return p._moves.at


# ---- whom to ask, and where to go ----


def test_model_asking_takes_the_steps_every_sdk_takes() -> None:
    """Why: which moves are safe is the model's to say, and every SDK takes the same steps."""
    runs = json.loads(RUNS.read_text())["runs"]
    assert runs
    for r in runs:
        a = Asking(r["home"])
        for s in r["steps"]:
            at, name = s["at"], f"{r['name']}: {s}"
            if "ask" in s:
                assert a.ask(at, r["nodes"]) == s["ask"], name
            if "said" in s:
                i, asked, *said = s["said"]
                a.said(i, asked, at, Said(*said) if said else None)
            if "to" in s:
                assert a.to(at, r["since"]) == s["to"], name


def test_model_stores_count_the_homes_own_as_every_sdk_does() -> None:
    """Why: an append another node took was not stored by the home: counted so, appends that other
    nodes took never waited LATE, and a frozen home was never left. Every SDK takes these runs."""
    runs = json.loads(RUNS.read_text())["late"]
    assert runs
    for r in runs:
        st = Stores()
        for s in r["steps"]:
            if "stored" in s:
                since, by = s["stored"]
                st.stored(by == "home", since, s["at"])
            if s.get("does") == "begins":
                st.begins(s["at"], 50)
            elif s.get("does") == "moves":
                st.moved()
            else:
                assert "does" not in s, s
            if "waits" in s:
                assert st.since(s["waits"]) == s["from"], f"{r['name']}: {s}"


@test(3)
async def test_model_only_the_homes_own_attempt_is_its_store(k: Nodes) -> None:
    """Why: an append the home answered without an outcome, and that went on alone to another node,
    is not the home's, and one the home stores is, also one that went on alone round the nodes and
    back to it: counted the other way round, appends at a home whose every append went elsewhere were
    never late, and it was never left."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says = 3
    await k.put(p)
    await p.sync()
    assert k[1].sent == seqs(0, 0)
    st = p._moves._stored
    assert st.home == -math.inf and st.elsewhere < math.inf, vars(st)
    k[0].says = 0
    await k.put(p)
    await p.sync()
    assert st.home > -math.inf and st.elsewhere == math.inf, vars(st)
    k[0].says, k[0].says_once = 3, True
    k[1].kill()
    k[2].kill()
    before = st.home
    await k.put(p)
    await p.sync()
    assert k[0].sent == seqs(0, 0, 1, 2, 2) and st.home > before, (k[0].sent, vars(st))


@test(3)
async def test_model_the_home_left_acks_for_another_node_and_the_new_home_after_it_for_itself(k: Nodes) -> None:
    """Why: an ack of the home left, after the move, is not the new home's, and the new home's own
    ack of the same append, after it, is: counted the other way round, a new home that works would be
    late, and one that does not would not."""
    c = await k.client()
    p = c.producer("s0", "w0")
    st = p._moves._stored
    k[0].runs.clear()
    k[1].slow = 0.3
    k.elect(1, 2, 1, 2)
    await k.put(p)
    await asyncio.sleep(0.2)
    assert k[1].sent == seqs(0, 0)
    k[0].runs.set()
    await p.sync()
    assert st.home == -math.inf, vars(st)
    await asyncio.sleep(0.2)
    assert st.home > -math.inf, vars(st)


@test(3)
async def test_model_a_late_ack_of_the_home_left_is_not_the_new_homes_own(k: Nodes) -> None:
    """Why: an ack that the home left sends late, of an append the new home stored already, is not
    the new home's: counted as its own, a new home whose appends go elsewhere would never be late."""
    c = await k.client()
    p = c.producer("s0", "w0")
    st = p._moves._stored
    k[0].runs.clear()
    k.elect(1, 2, 1, 2)
    await k.put(p)
    await p.sync()
    was = st.home
    assert k[1].sent == seqs(0, 0) and was > -math.inf, vars(st)
    await asyncio.sleep(0.01)
    k[0].runs.set()
    await asyncio.sleep(0.2)
    assert k[0].sent == seqs(0, 0) and st.home == was, (k[0].sent, vars(st))


@test(3)
async def test_model_a_move_or_a_pause_forgets_what_another_node_took(k: Nodes) -> None:
    """Why: what another node took before the home moved says nothing of the new home, nor one long
    before an append that begins with none waiting: kept, those appends were late at once."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says = 3
    await k.put(p)
    await p.sync()
    st = p._moves._stored
    assert st.elsewhere < math.inf
    k[0].says, k[0].slow = 0, 60
    await asyncio.sleep(LATE)
    await k.put(p)
    assert st.elsewhere == math.inf, vars(st)
    st.stored(False, now(), now())
    p._moves.go(1)
    assert st.elsewhere == math.inf, vars(st)


@test(3)
async def test_model_a_first_home_begun_again_is_a_home_of_its_own(k: Nodes) -> None:
    """Why: a producer whose appends begin at another home (its move, ``Producer._move``) starts it
    as ``go`` starts one: what another node took is forgotten, and the home is counted anew, so a
    late ack of the home left is not the new one's own (Rust's
    ``a_late_ack_of_the_home_left_is_not_the_new_home_s_own``)."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    h = p._moves
    st, was = h._stored, h.count
    st.stored(False, now(), now())
    h.begin(1)
    assert (st.elsewhere, st.took, h.count) == (math.inf, math.inf, was + 1), vars(st)


@test(3)
async def test_model_a_listed_node_takes_a_home_that_stored_none_of_its_own_as_every_sdk_does(k: Nodes) -> None:
    """Why (R21, rule 6): a home that stored one of its own appends since it became the home stays
    when an answer that names a leader lists another first; any other gives way. A home that fails
    is left all the same, and the next starts with none of its own stored. The runs every SDK takes
    (``first`` of conformance/follow.json)."""
    c = await k.client()
    p = c.producer("s0", "w0")
    for run in json.loads(RUNS.read_text())["first"]:
        h = follow.Home(p._c, "s0", run["home"], p)
        for s in run["steps"]:
            if "stored" in s:
                h._took(s["stored"] == "home", now(), now())
            if s.get("fails"):
                h._next()
            at = h.listed(s["listed"]) if "listed" in s else h.at
            if "to" in s:
                assert at == s["to"], run["name"]


def test_props_asking_decides_as_the_rules_read() -> None:
    """Why: for any answers in any order, it goes where the rules say, over all that was said."""
    r = random.Random(21)
    moves = 0
    for _ in range(3000):
        n = r.randint(2, 4)
        at_home, since = r.randrange(n), r.randrange(150)
        a, at = Asking(at_home), 0
        asks: list[float] = []
        heard: list[tuple[int, float, float, Said | None]] = []
        for _ in range(r.randint(1, 40)):
            at += r.randrange(30)
            back = r.randrange(3)
            if r.random() < 0.5:
                turn = [(at_home + k) % n for k in range(1, n)]
                assert a.ask(at, n) == turn[len(asks) % (n - 1)]
                asks.append(at)
            elif len(asks) > back:
                said = r.choice([None, Said(r.choice([None, *range(n)]), r.randrange(4))])
                heard.append((r.randrange(n), asks[-1 - back], at, said))
                a.said(*heard[-1])
            named = [s for i, _, x, s in heard if i != at_home and x >= since and s and s.leader is not None]
            its = [(x, s) for i, _, x, s in heard if i == at_home][-1:]
            of_home = its[0][1] if its and its[0][0] >= since else None
            in_time = any(i == at_home and q == asks[-1] and x <= q + 25 for i, q, x, _ in heard)
            silent = bool(asks) and asks[-1] >= since and at >= asks[-1] + 25 and not in_time
            want = None
            if named and named[-1].leader != at_home:
                worse = of_home is not None and (of_home.leader is None or of_home.term < named[-1].term)
                want = named[-1].leader if silent or worse else None
            assert a.to(at, since) == want
            moves += want is not None
    assert moves > 500


# ---- a producer at nodes that fail ----


@test(3)
async def test_model_everything_a_frozen_home_left_moves_in_its_order_and_later_appends_follow(k: Nodes) -> None:
    """Why: a frozen home must cost a fraction of the timeout, and a move that sent a producer's
    batches out of order, or let a later one pass them (here while the leader is dialled), has the
    nodes refuse them."""
    c = await k.client(0, 1)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k[2].hello = 0.03
    k.elect(2, 2, 1, 2)
    for _ in range(60):
        await k.put(p)
        await asyncio.sleep(0.002)
    await p.sync()
    took = {b: k.stored[b] - k.flushed[b] for b in k.flushed if b[1]}
    assert took[0, 1] >= LATE + ANSWERS
    assert max(took.values()) <= 0.11, took
    assert max(took[0, s] for s in range(55, 61)) <= 0.001, "one flushed after the move waits for nothing"
    assert k[2].sent == seqs(0, *range(1, 61)) and not k[1].sent
    assert home(p) == 2


@test(3)
async def test_model_a_home_that_closes_or_refuses_is_left_at_once_for_the_next_in_turn(k: Nodes) -> None:
    """Why: a killed node closes its connections, and the next in turn takes the appends at once,
    whoever leads; with every node down the client does not dial in a loop, and finds one that is
    back soon."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].slow = 60
    one = await k.put(p)
    await asyncio.sleep(0.01)
    k[0].kill()
    assert await k.told(p, one) <= 0.02
    assert home(p) == 1
    # (one that closes while nothing waits there is left too, though it is back by the next append)
    k[1].kill()
    await k[1].listen()
    await asyncio.sleep(0.01)
    assert await k.told(p, await k.put(p)) <= 0.001
    assert home(p) == 2
    await k[0].listen()
    k[0].slow = 0
    k[2].kill()  # (the third to fail, but not in a row: there is nothing to wait for)
    await k[2].listen()
    await asyncio.sleep(0.01)
    assert await k.told(p, await k.put(p)) <= 0.001
    assert home(p) == 0
    for x in k:
        x.kill()
    await asyncio.sleep(0.01)
    before = p._moves.count
    one = await k.put(p)
    await asyncio.sleep(1)
    assert 4 <= p._moves.count - before <= 40
    await k[2].listen()
    assert await k.told(p, one) <= 3.5
    assert one in k[2].sent


@test(3)
async def test_model_nodes_that_close_on_every_append_are_not_sent_them_in_a_loop(k: Nodes) -> None:
    """Why: a node that takes the dial and closes on what it is sent fails it as one that is down
    does: each round of the nodes is waited after too."""
    c = await k.client()
    for x in k:
        x.says = -1
    p = c.producer("s0", "w0")
    await k.put(p)
    await asyncio.sleep(1)
    assert 4 <= p._moves.count <= 40


@test(3)
async def test_model_a_timeout_goes_on_in_turn_to_a_node_not_tried_yet(k: Nodes) -> None:
    """Why: this client alone does not reach the leader, and the node after it is frozen: each
    timeout must go on in turn, or the third node is never tried."""
    c = await k.client(rpc_timeout=0.3)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()  # (the others go on naming it)
    k[1].runs.clear()
    assert 0.55 <= await k.told(p, await k.put(p)) <= 0.7
    assert home(p) == 2


@test(3)
async def test_model_a_home_that_fails_is_not_the_next_in_its_own_turn(k: Nodes) -> None:
    """Why: after a move the turn may come to the node that has just failed: it is not its own next,
    or the appends would wait there once more."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k.elect(1, 2, 1, 2)
    assert await k.told(p, await k.put(p)) <= 0.1
    assert home(p) == 1
    k[1].slow = 60
    one = await k.put(p)
    await asyncio.sleep(0.005)
    k[1].kill()
    assert await k.told(p, one) <= 0.01
    assert home(p) == 2 and p._moves.count == 3


@test(4)
async def test_model_a_dead_new_home_is_left_and_a_recovered_node_is_a_home_again(k: Nodes) -> None:
    """Why: a leader named that is down must not be tried first by every later append; and a client
    must not be locked out of a node it left once that is back and leads."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k.elect(3, 2, 1, 2)
    k[3].kill()
    assert await k.told(p, await k.put(p)) <= 0.15
    at = home(p)
    assert at in (1, 2)
    for _ in range(4):
        assert await k.told(p, await k.put(p)) <= 0.001
    assert home(p) == at
    k[0].runs.set()
    k.elect(0, 3, 0, 1, 2)
    k[at].runs.clear()
    assert await k.told(p, await k.put(p)) <= 0.15
    assert home(p) == 0


@test(3)
async def test_model_a_dial_of_a_home_left_meanwhile_moves_nothing(k: Nodes) -> None:
    """Why: a home may be left while its dial is out: that dial's end is no word on the home the
    appends have now, which stays, and is sent them once."""
    c = await k.client(1, 2, rpc_timeout=0.3)
    p = c.producer("s0", "w0")
    k[0].runs.clear()
    k.elect(1, 2, 1, 2)
    assert await k.told(p, await k.put(p)) <= 0.13
    await asyncio.sleep(1)
    assert home(p) == 1 and p._moves.count == 2
    assert k[1].sent == seqs(0, 0) and not k[2].sent


def test_model_a_home_cut_off_is_left_by_what_it_names() -> None:
    """Why: a node cut off from the others answers clients: what says that it no longer serves is
    whom it follows; a refusal to say follows nobody."""
    for its in (Said(0, 1), Said(None, 7), None):

        @test(3)
        async def body(k: Nodes, its: Said | None = its) -> None:
            c = await k.client()
            p = c.producer("s0", "w0")
            await k.put(p)
            await p.sync()
            k[0].slow, k[0].follows, k[0].refuses = 60, its, its is None
            k.elect(1, 2, 1, 2)
            assert await k.told(p, await k.put(p)) <= 0.06, its
            assert home(p) == 1

        body()


@test(3)
async def test_model_a_slow_leader_keeps_its_appends_and_its_producers_share_the_asks(k: Nodes) -> None:
    """Why: a leader that is slow is not failed: leaving it would double the load that slows it.
    And its producers ask together, not each."""
    c = await k.client()
    ps = [c.producer("s0", f"w{w}") for w in range(8)]
    for p in ps:
        await k.put(p)
        await p.sync()
    before = k.asked
    k[0].slow = 0.38
    for p in ps:
        await k.put(p)
    for p in ps:
        await p.sync()
    assert len(k[0].sent) == 16 and not k[1].sent and not k[2].sent
    assert k.asked - before == 2 * 7  # (the home and another, each 50 ms from 50 to 350)
    k[0].slow = 0.09
    before = k.asked
    for _ in range(30):
        await k.put(ps[0])
        await asyncio.sleep(0.01)
    await ps[0].sync()
    assert k.asked - before == 2, "asked though appends are stored one after another"


@test(3)
async def test_model_a_node_that_is_down_does_not_have_a_slow_home_left(k: Nodes) -> None:
    """Why: another node that is down answers nothing at once, and that must not keep the home's own
    answer from being heard: a home that works would be left."""
    c = await k.client()  # (node 1 follows node 0; node 2 is down)
    p = c.producer("s1", "w0")
    k[2].kill()
    k[1].slow = 0.6
    await k.put(p)
    await p.sync()
    assert home(p) == 1 and k[1].sent == seqs(0, 0) and not k[0].sent


@test(3)
async def test_model_what_waits_for_one_dial_is_told_together_that_it_failed(k: Nodes) -> None:
    """Why: a node that takes a dial and says nothing holds each home that is to go there: dialled
    by one after another, the last waited a timeout for each before it. So with batches that go on
    by themselves to such a node."""
    c = await k.client(1, 2, rpc_timeout=0.3)
    k[0].runs.clear()  # (and the others go on naming it)
    ps = [c.producer("s0", f"w{w}") for w in range(12)]
    ones = [await k.put(p) for p in ps[:6]]
    for p, one in zip(ps, ones, strict=False):
        assert await k.told(p, one) <= 0.45
    k[0].runs.set()
    c = await k.client(rpc_timeout=0.3)
    k[2].says = 3
    ps = [c.producer("s2", f"w{w}") for w in range(6, 12)]
    await c._round(2, codec.ctl_stream("nodes", "s2"))
    k[0].runs.clear()
    c._drop(0, c._links[0])  # type: ignore[arg-type]
    ones = [await k.put(p) for p in ps]
    for p, one in zip(ps, ones, strict=True):
        assert await k.told(p, one) <= 0.45


@test(3)
async def test_model_a_full_socket_of_a_frozen_home_holds_nothing_up(k: Nodes) -> None:
    """Why: a socket that a frozen node no longer reads fills up. A write into it must hold up
    neither the move of what waits there, nor another producer's appends."""
    c = await k.client()
    full, beside = c.producer("s0", "w0"), c.producer("s2", "w1")
    full.codec = codec.Codec.NONE
    for p in (full, beside):
        await k.put(p)
        await p.sync()
    k[0].runs.clear()
    k.elect(1, 2, 1, 2)
    began = now()
    for _ in range(7):
        await k.put(full, bytes(1 << 20))
    one = await k.put(beside)
    assert now() - began <= 0.001, "a write waited"
    assert await k.told(beside, one) <= 0.001
    assert await k.told(full, (0, 7)) <= 0.1
    assert k[1].sent == seqs(0, *range(1, 8))


@test(3)
async def test_model_a_connection_given_up_on_is_let_go_of(k: Nodes) -> None:
    """Why: a frozen node never reads what waits to be written to it: closed as others are, its
    connection would keep that, and its socket, for as long. So with one half opened."""
    c = await k.client(0, 1, rpc_timeout=0.5)
    p = c.producer("s0", "w0")
    p.codec = codec.Codec.NONE
    await k.put(p)
    await p.sync()
    link = c._links[0]
    assert link is not None
    k[0].runs.clear()
    k[2].runs.clear()  # (it takes a dial, and says nothing)
    k.elect(1, 2, 1, 2)
    for _ in range(3):
        for q in (p, c.producer("s0", "w1"), c.producer("s0", "w2")):
            q.codec = codec.Codec.NONE
            for _ in range(2):
                await k.put(q, bytes(1 << 20))
    assert link.w.transport.get_write_buffer_size() > 0
    await asyncio.sleep(0.6)
    assert link.w.get_extra_info("socket").fileno() == -1
    await c.close()
    for x in k:
        x.runs.set()
    await asyncio.sleep(0.01)
    assert all(w.is_closing() for x in k for w in x.conns)


@test(3)
async def test_model_an_append_that_waits_between_rounds_hears_its_new_home(k: Nodes) -> None:
    """Why: in an election every node may say Unknown, and an append waits between two rounds: the
    new home may answer meanwhile."""
    c = await k.client()
    p = c.producer("s0", "w0")
    for x in k:
        x.says = 3
    one = await k.put(p)
    await asyncio.sleep(4)  # (the waits are half a second and more by now)
    began = now()
    k[1].says = 0
    k.elect(1, 2, 1, 2)
    await p.sync()
    assert k.stored[one] - began <= 0.2
    assert home(p) == 1


@test(2)
async def test_model_nodes_that_refuse_to_say_whom_they_follow_are_not_asked_on_and_on(k: Nodes) -> None:
    """Why: a node that refuses the question names nobody, and one that never does otherwise has no
    leader to name: it is not asked for as long as an append is late."""
    for x in k:
        x.refuses, x.slow = True, 0.6
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    assert k.asked <= 4  # (two where the stream is, two whom they follow)
    assert len(k[0].sent) + len(k[1].sent) == 1


@test(3)
async def test_model_nodes_that_say_nothing_of_a_leader_are_not_asked_and_keep_their_appends(k: Nodes) -> None:
    """Why: nodes with no one leader say nothing of one: clients do as they did, and do not ask again
    and again. Once the nodes do name one (an upgrade), what waits there moves, in its order."""
    for x in k:
        x.follows = None
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    (at,) = [x.i for x in k if x.sent]
    asked = k.asked
    k[at].slow = 1.2
    for _ in range(3):
        await k.put(p)
        await p.sync()
    assert k.asked == asked and k[at].sent == seqs(0, 0, 1, 2, 3) and len(k.stored) == 4
    assert sum(len(x.sent) for x in k) == 4
    await asyncio.sleep(LEADERLESS)
    others = [i for i in range(3) if i != at]
    k.elect(others[1], 2, *others)
    k[at].runs.clear()
    for _ in range(4):
        await k.put(p)
    took = await k.told(p, (0, 4))
    await k.put(p)
    await p.sync()
    assert took <= 0.2 and home(p) == others[1]
    assert k[others[1]].sent == seqs(0, 4, 5, 6, 7, 8) and not k[others[0]].sent
    k[at].runs.set()
    await asyncio.sleep(0.1)
    assert k[at].sent == seqs(0, *range(8)), "sent there again"


@test(3)
async def test_model_a_producer_goes_back_as_it_was_once_no_node_names_a_leader(k: Nodes) -> None:
    """Why: a cluster taken back to nodes with no one leader: its producers do as they did, and
    follow again once one is named."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    for x in k:
        x.follows = None
    await asyncio.sleep(LEADERLESS + 1)
    k[0].slow = 0.06
    await k.put(p)  # (asked of, late: none names one)
    await asyncio.sleep(0.055)
    await k.put(p)
    assert p._link is None, "went ahead of the one its home waits for"
    await p.sync()
    asked = k.asked
    for x in k:
        x.slow = 0.2
    for _ in range(3):
        await k.put(p)
    await p.sync()
    assert k.asked == asked and p._link is not None
    k.elect(0, 1, 0, 1, 2)
    await c._round(0, codec.ctl_stream("nodes", "s0"))
    for _ in range(3):
        await k.put(p)
    await p.sync()
    assert len(k.stored) == 9 and sum(len(x.sent) for x in k) == 9


@test(3)
async def test_model_a_refusal_where_the_home_went_silent_is_an_outcome_unknown(k: Nodes) -> None:
    """Why: a refusal says that nothing of the batch is stored, which an attempt left behind at a
    silent home may belie: told so, a caller would store its events twice."""
    c = await k.client(rpc_timeout=0.5)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k.elect(1, 2, 1, 2)
    k[1].says = 4
    epoch = p.epoch
    one = await k.put(p)
    await asyncio.sleep(0.2)
    k.elect(2, 3, 1, 2)  # (a home come to later is not sent what was refused)
    k[1].follows = None
    with pytest.raises(errors.OutcomeUnknown) as e:
        await p.sync()
    assert e.value.refused == "rejected" and p.epoch > epoch and p.in_flight == 0
    assert now() - k.flushed[one] >= 0.5, "the attempt left behind was not waited for"
    assert not k[2].sent
    k[home(p)].says = 4
    await k.put(p)
    with pytest.raises(errors.Refused):  # (with no other attempt out it is a refusal)
        await p.sync()


@test(4)
async def test_model_a_refused_batch_is_sent_to_no_home_come_to_later(k: Nodes) -> None:
    """Why: a batch refused waits only for an attempt that may have stored it: sent on, it would be
    stored behind the caller's back, or its outcome told a timeout later."""
    c = await k.client(0, 1, 2, rpc_timeout=0.5)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k[1].says, k[1].slow, k[3].hello = 4, 0.15, 0.3
    k.elect(1, 2, 1)
    k.elect(3, 3, 2)
    one = await k.put(p)
    await asyncio.sleep(0.08)
    k.elect(3, 3, 1)
    await asyncio.sleep(0.12)
    assert home(p) == 3 and k[1].sent == seqs(0, 1), "refused while its next home is dialled"
    out = p._flights[0].out
    assert out is not None
    await asyncio.wait({out.told})
    assert now() - k.flushed[one] == pytest.approx(0.5, abs=0.002)
    with pytest.raises(errors.OutcomeUnknown):
        await p.sync()
    assert k[1].sent == seqs(0, 1) and not k[2].sent and not k[3].sent
    # (nor is one refused before its home is left)
    k[1].slow = 0
    p = c.producer("s1", "w1")
    k[0].runs.set()
    k.elect(1, 4, 0, 1, 2, 3)
    k[1].says = 0
    await k.put(p)
    await p.sync()
    k[1].runs.clear()
    k[0].says = 4
    k.elect(0, 5, 0, 2, 3)
    await k.put(p)
    await asyncio.sleep(0.1)
    assert k[0].sent[-1] == (1, 1)
    k[0].slow = 60
    await k.put(p)
    k[0].kill()
    await asyncio.sleep(0.05)
    assert [b for b in k[2].sent if b[0] == 1] == seqs(1, 2)


@test(4)
async def test_model_a_batch_that_goes_on_by_itself_stops_once_it_is_told_or_refused(k: Nodes) -> None:
    """Why: a batch out at its new home and on its way from node to node too: what one of them says
    ends both, or it is sent to nodes that nobody waits for."""
    for says, slow in ((4, 0.15), (0, 60)):
        c = await k.client(rpc_timeout=0.5)
        p = c.producer("s0", f"w{says}")
        k.elect(None, 1, 0)
        k.elect(3, 2, 1, 2, 3)
        k[0].says, k[1].says, k[1].slow = 3, says, slow
        k[3].slow = 60 if says else 0
        await k.put(p)
        await asyncio.sleep(0.1)
        assert home(p) == 3 and all((says, 0) in k[i].sent for i in (0, 1, 3))
        if says:
            with pytest.raises(errors.OutcomeUnknown):
                await p.sync()
            assert now() - k.flushed[says, 0] >= 0.5
        else:
            await p.sync()
            await asyncio.sleep(1)
        assert not k[2].sent


@test(3)
async def test_model_what_the_new_home_does_not_know_goes_on_though_the_old_one_is_silent(k: Nodes) -> None:
    """Why: an answer without an outcome is no reason to wait for the attempt left at a frozen
    node."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k[1].says = 3
    k.elect(1, 2, 1, 2)
    assert await k.told(p, await k.put(p)) <= 0.1
    assert k[2].sent == seqs(0, 1)


@test(3)
async def test_model_a_refusal_after_a_dial_refused_is_a_refusal(k: Nodes) -> None:
    """Why: a home that refused the dial was sent nothing: told an outcome unknown, a caller would
    not send again events that no node has."""
    c = await k.client(1, 2)
    p = c.producer("s0", "w0")
    k[0].kill()
    k[1].says = 2
    await k.put(p)
    with pytest.raises(errors.Refused) as e:
        await p.sync()
    assert e.value.reason == "conflict"


@test(3)
async def test_model_an_answer_that_comes_late_from_the_home_left_counts(k: Nodes) -> None:
    """Why: an earlier attempt still counts: the home left answers late that it stored the batch,
    and the new one does not answer."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k[1].slow = 60
    k.elect(1, 2, 1, 2)
    await k.put(p)
    await asyncio.sleep(0.2)
    assert k[1].sent == seqs(0, 1)
    began = now()
    k[0].runs.set()
    await p.sync()
    assert now() - began <= 0.001


@test(3)
async def test_model_an_answer_without_an_outcome_takes_that_batch_on_and_leaves_the_home(k: Nodes) -> None:
    """Why: what a home answers without an outcome is that batch's to take elsewhere, and the node
    that then takes it is not the home."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says = 3
    await k.put(p)
    await p.sync()
    assert k[0].sent == seqs(0, 0) and k[1].sent == seqs(0, 0)
    k[0].says = 0
    await k.put(p)
    await p.sync()
    assert k[0].sent == seqs(0, 0, 1) and len(k[1].sent) == 1 and home(p) == 0


@test(3)
async def test_model_a_home_that_is_heard_is_not_left_for_a_batch_that_timed_out(k: Nodes) -> None:
    """Why: a home that is heard while it takes longer than the timeout over a batch is at work: that
    batch goes on to another node, and the producer's others stay; its connection too, which a
    request given up on, timed out or refused must not close either."""
    c = await k.client(rpc_timeout=0.3)
    link = c._links[0]
    p = c.producer("s0", "w0")
    k[0].slow = 60
    one = await k.put(p)
    with pytest.raises(errors.RemoteError):
        await c._call(0, codec.K_CONTROL, codec.ctl_stream("nodes", "other"))
    append = b"\x01" + codec.encode_batch("s0", "w9", 1, 0, [EventIn(1, b"", b"x")])
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(c._call(0, codec.K_APPEND, append), 0.01)
    with pytest.raises(errors.Timeout):  # (the home answers what it is asked meanwhile)
        await c._call(0, codec.K_APPEND, append)
    assert 0.299 <= await k.told(p, one) <= 0.301
    assert home(p) == 0 and c._links[0] is link and link is not None and link.dead is None
    assert not link.pending, "an answer nobody waits for is kept a place"
    k[1].hello, k[1].slow = 0.25, 60
    c = await k.client(0, rpc_timeout=0.3)
    await c._round(0, codec.ctl_stream("nodes", "s0"))
    with pytest.raises(errors.Timeout):
        await c._call(1, codec.K_APPEND, append)
    assert c._open(1) is not None, "closed though most of the time was the dial's"
    k[1].hello = k[1].slow = 0


@test(3)
async def test_model_where_no_leader_is_named_a_timeout_drops_the_connection_though_it_was_heard(k: Nodes) -> None:
    """Why: a client whose nodes name no leader does as before."""
    for x in k:
        x.follows = None
    c = await k.client(rpc_timeout=0.3)
    k[0].slow = 60
    append = b"\x01" + codec.encode_batch("s0", "w9", 1, 0, [EventIn(1, b"", b"x")])
    call = asyncio.ensure_future(c._call(0, codec.K_APPEND, append))
    await asyncio.sleep(0.1)
    await c._call(0, codec.K_CONTROL, codec.ctl_stream("nodes", "s0"))
    with pytest.raises(errors.Timeout):
        await call
    assert c._open(0) is None


@test(3)
async def test_model_a_slow_request_that_is_no_append_has_no_home_left(k: Nodes) -> None:
    """Why: a node that is long over a question works: the appends that wait on the connection the two
    share stay there, and so does the producer of a home that has nothing out."""
    append = b"\x01" + codec.encode_batch("s0", "w9", 1, 0, [EventIn(1, b"", b"x")])
    for idle in (False, True):
        for x in k:
            x.sent.clear()
        c = await k.client(rpc_timeout=0.3)
        p = c.producer("s0", f"w{idle:d}")
        await k.put(p)
        await p.sync()
        link = c._links[0]
        assert link is not None
        k[0].mute = True
        asks = asyncio.ensure_future(c._ask(0, codec.ctl_stream("nodes", "s0")))
        await asyncio.sleep(0.2)
        if not idle:
            k[0].slow = 0.2
            await k.put(p)
        with pytest.raises(errors.Timeout):
            await asks
        assert c._open(0) is not link, "a request sent now would wait for a node that may be gone"
        assert (link.dead is None) != idle
        k[0].slow = 0
        await k.put(p)
        await p.sync()
        await k.put(p)
        await p.sync()
        assert home(p) == 0 and not k[1].sent and not k[2].sent
        await asyncio.sleep(0.3)
        assert link.dead is not None, "nothing waits on it any more"
        k[0].mute = False
        # (one closes as the last of what waited on it is answered, or with the client)
        for x in k:
            x.mute, x.slow = True, 0.2
        link = await c._link(0, now() + 1)
        asks = asyncio.ensure_future(c._ask(0, codec.ctl_stream("nodes", "s0")))
        await asyncio.sleep(0.2)
        waits = asyncio.ensure_future(c._call(0, codec.K_APPEND, append))
        with pytest.raises(errors.Timeout):
            await asks
        assert link.dead is None
        await waits
        assert link.dead is not None
        for x in k:
            x.mute, x.slow = False, 0
        k[0].mute, k[0].slow = True, 60
        link = c._links[0] = await c._link(0, now() + 1)
        asks = asyncio.ensure_future(c._ask(0, codec.ctl_stream("nodes", "s0")))
        await asyncio.sleep(0.2)
        waits = asyncio.ensure_future(c._call(0, codec.K_APPEND, append))
        with pytest.raises(errors.Timeout):
            await asks
        assert link.dead is None
        await c.close()
        assert link.dead is not None
        with pytest.raises(errors.Closed):
            await waits
        k[0].mute, k[0].slow = False, 0


@test(3)
async def test_model_what_is_in_the_socket_is_read_before_a_node_is_taken_for_silent(k: Nodes) -> None:
    """Why: a process that did no work for a while finds its timers over and the answers there: its
    nodes were not silent."""
    c = await k.client(rpc_timeout=0.3)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].slow, k[0].stalls = 0.02, {codec.K_ACK: 1}  # (an append's answer)
    await k.put(p)
    await p.sync()
    k[0].stalls = {codec.K_ACK: 1}  # (of one that is no producer's)
    at = c._first()
    k[at].stalls = {codec.K_ACK: 1}
    await c.append("s0", "w1", 1, 0, [EventIn(1, b"", b"x")])
    assert sum(x.sent.count((1, 0)) for x in k) == 1
    k[at].stalls = {codec.K_CONTROL_RESP: 1}  # (a question's)
    await c._ask(at, codec.ctl_stream("nodes", "s0"))
    k[0].slow, k[0].stalls = 0.2, {}
    k.elect(1, 1, 1, 2)
    one = await k.put(p)
    await asyncio.sleep(0.045)
    k[0].stalls = {codec.K_CONTROL_RESP: 0.03}  # (whom it follows)
    await p.sync()
    assert not k[0].stalls and k[0].sent.count(one) == 1
    c = await k.client(1, rpc_timeout=0.3)
    k[0].slow, k[0].stalls = 0, {codec.K_ACK: 1}  # (a hello's)
    p = c.producer("s0", "w2")
    await k.put(p)
    await p.sync()
    assert home(p) == 0 and not any(b[0] != 1 for x in k[1:] for b in x.sent)


@test(3)
async def test_model_a_client_that_waits_for_ever_does(k: Nodes) -> None:
    """Why: no timeout and no deadline are infinite ones, and a timer must take them."""
    for w, leads in enumerate((True, False)):
        for x in k:
            x.follows = Said(0, 1) if leads else None
        c = await k.client(rpc_timeout=math.inf, append_deadline=math.inf)
        p = c.producer("s0", f"w{w}")
        for _ in range(2):
            await k.put(p)
            await p.sync()
        at = home(p) if leads else p._at
        k[at].slow = 60
        one = await k.put(p)
        await asyncio.sleep(0.01)
        k[at].kill()
        await p.sync()
        assert one in k.stored
        k[at].slow = 0
        await k[at].listen()
        await c.append("s0", f"w{w + 5}", 1, 0, [EventIn(1, b"", b"x")])


@test(3)
async def test_model_short_syncs_go_round_all_the_nodes(k: Nodes) -> None:
    """Why: given up on at the node after the one that failed, a batch began there again with the next
    sync: behind two silent nodes the third was never tried."""
    for x in k:
        x.follows = None
    c = await k.client(rpc_timeout=0.3)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    works = (p._at + 2) % 3
    for x in k:
        if x.i != works:
            x.runs.clear()
    k[works].slow = 0.15  # (longer than a wait: its answer is waited for on)
    one = await k.put(p)
    for _ in range(30):
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(p.sync(), 0.2)
            break
    assert k.stored[one] - k.flushed[one] <= 1.2


@test(4)
async def test_model_a_batch_goes_on_from_its_newest_attempt_whatever_older_ones_wait_for(k: Nodes) -> None:
    """Why: an attempt left at a silent node, at a home left or on the batch's way by itself, ends
    after its whole timeout: a node that has just said it does not know is not waited on so long."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k.elect(None, 1, 0)
    k.elect(2, 2, 1, 2, 3)
    k[0].says = k[2].says = 3  # (it goes on by itself, to node 1, which is silent; its home moves)
    k[1].slow = 60
    assert await k.told(p, await k.put(p)) <= 0.15
    assert all((0, 0) in x.sent for x in k)


@test(3)
async def test_model_a_batch_no_node_knows_the_outcome_of_is_not_sent_in_a_loop(k: Nodes) -> None:
    """Why: nodes that all answer at once that they do not know would be sent it without end: each
    round of them is waited after, longer each time."""
    c = await k.client()
    p = c.producer("s0", "w0")
    for x in k:
        x.says = 3
    await k.put(p)
    await asyncio.sleep(1)
    assert 9 <= sum(len(x.sent) for x in k) <= 30


@test(3)
async def test_props_what_a_batch_is_told_is_what_the_nodes_did_with_it(k: Nodes) -> None:
    """Why: a caller told "refused" or "not sent" writes the event again: once an attempt ended, or was
    given up, without an outcome, it may be stored, in whatever order the others end and however it is
    sent: a leader named and named no more, connections closed, the producer closed and used again."""
    r, told = random.Random(5), Counter[str]()

    def sent(b: Batch) -> int:
        return sum(x.sent.count(b) for x in k)

    def said(b: Batch) -> list[int]:
        return [o for x in k for of, o in x.outcome if of == b]

    async def change(c: Client, w: int) -> None:
        what, x = r.randrange(8), r.choice(k)
        if what == 0:
            x.kill()
            await asyncio.sleep(r.choice([0, 0.02]))
            await x.listen()
        elif what < 3 and w % 3:
            for y in k:
                y.follows = Said(r.choice([None, 0, 1, 2]), r.randrange(3)) if what == 1 else None
            if what == 2:
                c._follow._names = -1.0  # (as if it was long ago)
            with contextlib.suppress(errors.Leader0Error):
                await c._round(x.i, codec.ctl_stream("nodes", "s0"))
        else:
            x.says, x.slow = r.choice([0, 3, 4, 4, -1, -2, -3]), r.choice([0, 0, 0.06, 0.12, 0.6])

    for w in range(300):
        for x in k:
            x.follows = Said(r.choice([None, 0, 1, 2]), r.randrange(3)) if w % 3 == 1 else None
            x.says, x.slow = r.choice([0, 3, 4, 4, -2, -3]), r.choice([0, 0, 0.06, 0.12, 0.6])
            x.outcome.clear()
            x.sent.clear()
        c = await k.client(rpc_timeout=0.3, append_deadline=1)
        p = c.producer("s0", f"w{w}")
        waits: list[Batch] = []
        for _ in range(r.randint(4, 14)):  # (a caller may give up waiting, and wait again)
            try:
                if len(waits) < 5 and r.random() < 0.5:
                    waits.append(await k.put(p))
                elif waits:
                    # (as sync does, a batch at a time; what a cancelled one met, the next sync says)
                    await asyncio.wait_for(p._settle_oldest() if p.in_flight else p.sync(), r.choice([0.02, 0.2, 5]))
                    assert {0, 1} & set(said(waits.pop(0))), f"{w}: stored"
                    told["stored"] += 1
                if r.random() < 0.1:
                    await p.close()
                await change(c, w)
            except errors.Refused:
                told["refused"] += 1
                assert said(waits[0]) == [4] * sent(waits[0]), f"{w}: refused"
                break
            except errors.OutcomeUnknown:
                told["unknown"] += 1
                break
            except errors.StillInFlight as e:
                told["sent" if e.sent else "not sent"] += 1
                assert e.sent or not sent(waits[0]), f"{w}: in flight, not sent"
            except asyncio.TimeoutError:
                told["given up"] += 1
        await p.close()
        try:
            await c.append("s0", f"w{w}", 1, 9, [EventIn(1, b"", b"x")])
        except errors.Refused:
            assert said((w, 9)) == [4] * sent((w, 9)), f"{w}: refused"
        except errors.NotSent:
            assert not sent((w, 9)), f"{w}: not sent"
        except errors.OutcomeUnknown:
            pass
        await c.close()
    assert min(told[x] for x in ("stored", "refused", "unknown", "sent", "given up")) > 5, told


@test(3)
async def test_model_a_move_after_a_reconnect_sends_all_in_order_and_stays(k: Nodes) -> None:
    """Why: with batches out on two connections, one closed, to the same node as a leader is named, a home
    left before it had them all was sent 1 and 3, and was left itself once 2's connection closed."""
    for x in k:
        x.follows = None
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    at = p._at
    k[at].slow = 60
    await k.put(p)
    await asyncio.sleep(0.01)
    k[at].kill()
    await k[at].listen()
    await asyncio.sleep(0.01)
    await k.put(p)
    await asyncio.sleep(0.01)
    assert [f.fut is not None for f in p._flights] == [True, True]
    for x in k:
        x.follows = Said(at, 2)
    await c._round(at, codec.ctl_stream("nodes", "s0"))
    await k.put(p)
    await asyncio.sleep(0.02)
    new = home(p)
    assert new != at and k[new].sent == seqs(0, 1, 2, 3)
    k[at].kill()
    await asyncio.sleep(0.02)
    assert home(p) == new


@test(3)
async def test_props_a_move_sends_a_home_all_that_waits_whatever_it_was_out_on(k: Nodes) -> None:
    """Why: batches answered, not yet settled, lost with their connection, out on the next one to the
    same node, or not sent yet, as a leader is named: a node sent one without those before it, or out of
    order, refuses it."""
    r = random.Random(7)
    for w in range(80):
        for x in k:
            x.follows, x.slow, x.says = None, 0, 0
            x.sent.clear()
        c = await k.client()
        p = c.producer("s0", f"w{w}")
        await k.put(p)
        await p.sync()
        at, first, unknown = p._at, 1, r.random() < 0.3
        k[at].says = 3 if unknown else 0
        for _ in range(r.randrange(3)):  # (answered, and so not sent again, unless with no outcome)
            await k.put(p)
            first += not unknown
        await asyncio.sleep(0.01)
        for _ in range(r.randint(1, 3)):
            for _ in range(r.randint(1, 3)):
                k[at].slow = r.choice([0, 60]) if unknown else 60  # (one may be answered before those ahead)
                await k.put(p)
                await asyncio.sleep(0.005)
            k[at].kill()
            await k[at].listen()
            await asyncio.sleep(0.01)
        k[at].slow = 60
        for _ in range(r.randrange(3)):
            await k.put(p)
        await asyncio.sleep(r.choice([0, 0.01]))
        for x in k:
            x.follows = Said(r.randrange(3), 2)
        await c._round(at, codec.ctl_stream("nodes", "s0"))
        for _ in range(r.randint(1, 2)):
            await k.put(p)
        await p.sync()
        new = home(p)
        assert new != at, w
        want = seqs(w, *range(first, p.next_seq))  # (after those that went on by themselves, if any did)
        assert k[new].sent[-len(want) :] == want, f"{w}: sent {[x.sent for x in k]}"
        assert not k[3 - at - new].sent, w
        for x in (k[at], k[new]):
            got = [s for _, s in x.sent]
            assert all(b <= a + 1 for a, b in itertools.pairwise(got)), f"{w}: a gap in {got}"
        k[at].kill()
        await k[at].listen()
        await asyncio.sleep(0.01)
        assert home(p) == new, f"{w}: left for the old one's connection"
        await c.close()


@test(3)
async def test_model_an_answer_read_before_its_connection_closed_settles_its_batch(k: Nodes) -> None:
    """Why: a stored batch sent again to the leader named meanwhile is stored twice, or told refused."""
    for w, (lost, flushed) in enumerate([("closed", True), ("closed", False), ("timed out", False)]):
        for x in k:
            x.follows, x.slow = None, 0
        c = await k.client(rpc_timeout=0.3)
        p = c.producer("s0", f"w{w}")
        await k.put(p)
        await p.sync()
        at = p._at
        if lost == "timed out":  # (the batch before it is not answered, there or at the next node)
            for x in k:
                x.slow = 60
            await k.put(p)
            await asyncio.sleep(0.01)
            k[at].slow = 0
        one = await k.put(p)
        await asyncio.sleep(0.01)
        assert one in k.stored
        if lost == "timed out":
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(p.sync(), 0.4)
        else:
            k[at].kill()
            await asyncio.sleep(0.01)
            if flushed:  # (its node refuses the dial)
                await k.put(p)
        for x in k:
            x.follows, x.slow = Said((at + 1) % 3, 2), 0
        await c._round((at + 1) % 3, codec.ctl_stream("nodes", "s0"))
        await k.put(p)
        await p.sync()
        assert sum(x.sent.count(one) for x in k) == 1, (lost, flushed)
        if lost == "closed":
            await k[at].listen()


@test(3)
async def test_model_nodes_that_contradict_each_other_do_not_have_a_producer_go_round(k: Nodes) -> None:
    """Why: a leader that has stepped down, one of an older term that does not know it yet, and a node
    that still follows the first send a home from one to the other as fast as they answer, with all that
    waits."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].follows, k[1].follows, k[2].follows = Said(None, 2), Said(1, 1), Said(0, 2)
    for x in k:
        x.slow = 60
    before, one = p._moves.count, await k.put(p)
    for _ in range(500):
        await asyncio.sleep(0.001)
        assert p._moves.count - before <= 2 + 2 * (now() - k.flushed[one]) / LATE
    assert p._moves.count - before >= 5, "it is looked for on"
    for x in k:
        x.slow = 0
    k.elect(2, 3, 0, 1, 2)
    await p.sync()


@test(4)
async def test_model_a_connection_lost_before_a_leader_is_named_has_its_node_left_once(k: Nodes) -> None:
    """Why: its node closed it, so the next in turn takes the batches, all of them, though the node takes
    a dial again."""
    for x in k:
        x.follows = None
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    at = p._at
    k[at].slow = 60
    for _ in range(3):
        await k.put(p)
    k[at].kill()
    await k[at].listen()
    await asyncio.sleep(0.01)
    k[at].sent.clear()
    k.elect(at, 1, 0, 1, 2, 3)
    await c._round(at, codec.ctl_stream("nodes", "s0"))
    await p.sync()
    assert [x.sent for x in k] == [seqs(0, 1, 2, 3) if x.i == (at + 1) % 4 else [] for x in k]


@test(2)
async def test_model_an_answer_that_does_not_read_leaves_the_outcome_unknown(k: Nodes) -> None:
    """Why: the node may have stored the batch that it answered so: "not sent" has it written again."""
    for x in k:
        x.says = -3
    c = await k.client(append_deadline=0.3)
    with pytest.raises(errors.OutcomeUnknown):
        await c.append("s0", "w1", 1, 0, [EventIn(1, b"", b"x")])
    p = c.producer("s0", "w0")
    await k.put(p)
    for _ in range(3):
        with pytest.raises(errors.StillInFlight) as e:
            await p.sync()
        assert e.value.sent
    waits = asyncio.ensure_future(c.append("s0", "w1", 1, 0, [EventIn(1, b"", b"x")]))
    await asyncio.sleep(0.2)
    await c.close()
    with pytest.raises(errors.OutcomeUnknown):
        await waits


@test(2)
async def test_model_a_dial_given_up_on_sent_nothing(k: Nodes) -> None:
    """Why: a batch that no node was sent is refused, not of an unknown outcome, when one refuses it."""
    k[0].follows = k[1].follows = None
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    for x in k:
        x.kill()
    await asyncio.sleep(0.01)
    await k.put(p)  # (refused the dial)
    for x in k:
        x.hello, x.says = 0.5, 4
        await x.listen()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(p.sync(), 0.1)
    with pytest.raises(errors.Refused):
        await p.sync()


@test(3)
async def test_model_short_syncs_leave_a_frozen_node_too(k: Nodes) -> None:
    """Why: a caller that waits a second at a time gives its batch the same time at a node, not each
    wait anew, or it stays at a frozen one for ever."""
    for x in k:
        x.follows = None
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[p._at].runs.clear()
    one = await k.put(p)
    for _ in range(3):
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(p.sync(), 1.0)
    assert k.stored[one] - k.flushed[one] <= c.rpc_timeout + 0.01


@test(3)
async def test_model_a_producer_closed_and_used_again_sends_in_order(k: Nodes) -> None:
    """Why: a batch settled between two that are not must not have the older one sent last."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    for x in k:
        x.says = 3
    await k.put(p)
    await asyncio.sleep(0.01)
    k[0].says = 0
    await k.put(p)
    outs = [f.out for f in p._flights if f.out is not None]
    while not outs[1].told.done():
        await asyncio.sleep(0.001)
    k[0].slow = 60
    last = await k.put(p)
    while last not in k[0].sent:
        await asyncio.sleep(0.001)
    await p.close()
    assert [f.out is not None for f in p._flights] == [False, True, False]
    for x in k:
        x.sent.clear()
        x.says = x.slow = 0
    await p.sync()
    assert [x.sent for x in k] == [seqs(0, 1, 3), [], []]


@test(3)
async def test_model_a_producer_closed_and_used_again_keeps_its_home(k: Nodes) -> None:
    """Why: the connection was closed here: its node did not fail, and may lead."""
    for w, leads in enumerate((True, False)):
        for x in k:
            x.follows = None
        c = await k.client()
        p = c.producer("s0", f"w{w}")
        await k.put(p)
        at = p._at
        if leads:  # (its connection is the home's at first)
            for x in k:
                x.follows = Said(at, 1)
            await c._round(at, codec.ctl_stream("nodes", "s0"))
        for wait in (True, False):  # (nothing waits, or some do)
            await k.put(p)
            if wait:
                await p.sync()
            else:
                k[at].slow = 60
                for _ in range(2):
                    await k.put(p)
                await asyncio.sleep(0.005)
            await p.close()
            k[at].slow = 0
            await k.put(p)
            await p.sync()
        await k.put(p)
        await p.sync()
        assert all(b[0] != w for x in k if x.i != at for b in x.sent), leads
        assert not p._shut, "a node that fails from now on is left"


@test(3)
async def test_model_a_producer_closed_leaves_the_others_their_connection_and_home(k: Nodes) -> None:
    """Why: producers share a node's connection. Nobody waits for what a closed one left there, so
    its time running out must not take the connection, or the home, from one still open; what an
    open one waits for in vain does."""
    c = await k.client(rpc_timeout=0.3)
    p, q = c.producer("s0", "w0"), c.producer("s0", "w1")
    for x in (p, q):
        await k.put(x)
        await x.sync()
    link = q._moves._link
    assert link is not None and link is p._moves._link
    k[0].runs.clear()  # (the others go on naming it)
    await k.put(p)
    await asyncio.sleep(0.01)
    await p.close()
    await asyncio.sleep(1)
    assert (link.dead, q._moves._link is link, home(q)) == (None, True, 0)
    one = await k.put(q)
    assert 0.25 <= await k.told(q, one) <= 0.45
    assert link.dead is not None and home(q) != 0


@test(3)
async def test_model_a_dial_that_fails_after_its_producer_closed_moves_nothing(k: Nodes) -> None:
    """Why: closed and used again, a producer goes on at the home it had."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()

    async def fails(i: int, deadline: float) -> connection.Link:
        await asyncio.sleep(0.05)
        raise errors.NotSent("leader0: no dial")

    real, c._link = c._link, fails  # type: ignore[method-assign]
    p._moves._link = None
    c._links[0], link = None, c._links[0]
    await k.put(p)
    await asyncio.sleep(0.01)
    await p.close()
    await asyncio.sleep(0.02)  # (and its dial is out yet)
    c._link, c._links[0] = real, link  # type: ignore[method-assign]
    await asyncio.sleep(0.2)
    assert home(p) == 0
    assert await k.told(p, await k.put(p)) <= 0.05
    assert home(p) == 0


@test(1)
async def test_a_node_that_reads_bytes_that_are_not_a_frame_fails_with_the_connection_named(k: Nodes) -> None:
    """Why: a foreign writer on a port a stand-in node has bound — a thread a test left trying
    again, dialing a port a later test reused (issue #325: an HTTP tail's GET read as a frame of
    542393671 bytes) — must fail the test saying which connection the bytes came on, and must not
    surface later as an unretrieved task exception in whatever test the collector runs in."""
    x = k[0]
    said: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    real = loop.get_exception_handler()
    loop.set_exception_handler(lambda _, what: said.append(what))
    try:
        r, w = await asyncio.open_connection("127.0.0.1", x.port)
        peer = w.get_extra_info("sockname")
        w.write(b"GET /v1/streams/acme/s/tail?cursor=")  # (the bytes of CI run 52584804101)
        await w.drain()
        for _ in range(1000):  # (the node's reader runs between yields; no wait on the clock)
            if said:
                break
            await asyncio.sleep(0)
        w.close()
        await r.read()  # (the node closes a connection it cannot read in step)
    finally:
        loop.set_exception_handler(real)
    assert said, "the node said nothing of bytes that are not a frame"
    what = said[0]
    assert f"node {x.i} at {x.addr}" in what["message"] and str(peer[1]) in what["message"], what
    assert isinstance(what["exception"], errors.ProtocolError), what
    assert "542393671" in str(what["exception"]), what


@test(3)
async def test_model_a_producer_dropped_is_sent_for_until_its_deadline(k: Nodes) -> None:
    """Why: nobody closes a producer that was dropped, nor hears of its batches: a cluster that takes
    none of them would be sent them until the client is closed."""
    for says in (3, -1):
        for x in k:
            x.says = says
        c = await k.client(append_deadline=3)
        p = c.producer("s0", "w0")
        await k.put(p)

        def sent() -> int:
            return sum(len(x.sent) for x in k)

        await asyncio.sleep(6)
        before = sent()
        await asyncio.sleep(3)
        assert sent() > before, "it is sent for as long as the producer is there"
        q = c.producer("s0", "w1")
        await k.put(q)
        moves = q._moves
        await p.close()
        del q
        gc.collect()
        before = sent()
        await asyncio.sleep(2)
        assert sent() > before
        await asyncio.sleep(3)
        before = sent()
        await asyncio.sleep(9)
        assert sent() == before and not moves.out
        await c.close()


@test(3)
async def test_model_a_refusal_before_a_late_answer_that_does_not_read_is_an_outcome_unknown(k: Nodes) -> None:
    """Why: the attempts end in any order: the one that may have stored it may end last."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says, k[0].slow, k[1].says = -3, 0.3, 4
    k.elect(1, 2, 1, 2)
    one = await k.put(p)
    with pytest.raises(errors.OutcomeUnknown):
        await p.sync()
    assert now() - k.flushed[one] == pytest.approx(0.3, abs=0.002)


@test(2)
async def test_model_a_refusal_after_a_wait_given_up_is_an_outcome_unknown(k: Nodes) -> None:
    """Why: a caller that gives up a sync leaves an attempt at a node, which may store it, also where
    no node names a leader."""
    k[0].follows = k[1].follows = None
    c = await k.client()
    k[0].kill()
    k[1].slow = 60
    p = c.producer("s0", "w0")
    await k.put(p)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(p.sync(), 0.1)
    assert k[1].sent == seqs(0, 0)
    k[1].slow, k[1].says = 0, 4
    with pytest.raises(errors.OutcomeUnknown):
        await p.sync()


@test(4)
async def test_model_a_batch_is_sent_no_further_for_an_older_attempt_or_once_it_is_stored(k: Nodes) -> None:
    """Why: a newer attempt is out, or it is stored: another copy is only work for a node."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says, k[0].slow, k[1].slow = 3, 0.3, 0.6
    k.elect(1, 2, 1, 2, 3)
    await k.put(p)
    await p.sync()
    assert k[0].sent == k[1].sent == seqs(0, 0) and not k[2].sent and not k[3].sent
    k.elect(None, 1, 0)
    c = await k.client(0, 1, 2)
    p = c.producer("s0", "w1")
    k[0].says, k[0].slow, k[3].hello = 0, 0.15, 0.3
    k.elect(3, 3, 1, 2, 3)
    assert await k.told(p, await k.put(p)) <= 0.151
    assert home(p) == 3
    await asyncio.sleep(1)
    assert not k[3].sent, "sent though it was stored while its next home was dialled"


@test(3)
async def test_model_an_append_costs_the_same_however_many_wait(k: Nodes) -> None:
    """Why: a walk over what waits, for each append begun, sent, acknowledged or given up, makes a
    producer with much in flight slow; only a move sends it all again."""

    files = {m.__file__ for m in (connection, follow, mesh, producer)}

    async def lines(of: Awaitable[Any]) -> int:
        """How many lines of the client run until ``of`` is done."""
        count = 0

        def line(f: Any, what: str, _: Any) -> Any:
            nonlocal count
            count += what == "line"
            return line if f.f_code.co_filename in files else None

        before = sys.gettrace()  # (coverage's)
        sys.settrace(line)
        try:
            await of
        finally:
            sys.settrace(before)
        return count

    async def steps(n: int, slow: float) -> int:
        c = await k.client(rpc_timeout=0.5)
        k[0].slow = slow
        h = c.producer("s0", "w0")._moves
        bodies = [b"\x01" + codec.encode_batch("s0", "w0", 1, i, [EventIn(1, b"", b"x")]) for i in range(n)]

        async def all_of_them() -> None:
            outs = [h.give(b, mesh.Tries()) for b in bodies]
            await asyncio.wait([o.told for o in outs])

        count = await lines(all_of_them())
        await c.close()
        return count

    for x in k:
        x.follows = Said(0, 1)
    for slow in (0.02, 0.6):  # (acknowledged; and given up at the home, which is heard, and sent on)
        few, many = await steps(100, slow), await steps(1600, slow)
        assert many <= 16 * few * 1.5, (slow, few, many)
    k[0].slow = 60
    c = await k.client()
    link = c._links[0]
    assert link is not None
    out = [link.start(codec.K_CONTROL, codec.ctl_stream("nodes", "s0")) for _ in range(100)]

    async def forget(f: connection.Request) -> None:
        link.forget(f)

    assert await lines(forget(out[-1])) <= 5
    p = c.producer("s0", "w1")
    each = [await lines(k.put(p)) for _ in range(120)]  # (the window has room for 128)
    assert max(each[100:]) <= max(each[5:20]) + 20, each


@test(3)
async def test_model_an_error_answered_to_an_append_leaves_its_outcome_unknown(k: Nodes) -> None:
    """Why: a node that answers an append with an error may have it: a refusal after that is not
    word that nothing is stored."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says, k[1].says = -2, 4
    await k.put(p)
    with pytest.raises(errors.OutcomeUnknown):
        await p.sync()


@test(1)
async def test_model_a_client_of_one_node_asks_nobody(k: Nodes) -> None:
    """Why: a client of one node has nobody else to ask, and its appends nowhere to go: they are sent
    again there once it is back, and told in flight still at their deadline."""
    c = await k.client(append_deadline=0.5)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    asked = k.asked
    k[0].slow = 0.2
    await k.put(p)
    await p.sync()
    assert k.asked == asked
    k[0].kill()
    one = await k.put(p)
    await asyncio.sleep(0.1)
    await k[0].listen()
    assert await k.told(p, one) <= 0.51  # (0.1 down, the fourth wait, 0.2 at most, and the answer, 0.2)
    k[0].kill()
    await asyncio.sleep(0.01)
    one = await k.put(p)
    with pytest.raises(errors.StillInFlight) as e:
        await p.sync()
    assert 0.49 <= now() - k.flushed[one] <= 0.51 and p.in_flight == 1 and not e.value.sent
    await k[0].listen()
    await asyncio.sleep(1)  # (it waits as long between two rounds by now)
    await p.sync()
    assert k[0].sent[-1] == one
    k[0].runs.clear()
    await k.put(p)
    with pytest.raises(errors.StillInFlight) as e:
        await p.sync()
    assert e.value.sent


def test_model_a_client_or_a_producer_closed_tells_its_appends() -> None:
    """Why: a client that is closed tells every append, wherever it waits; a producer closed sends no
    more by itself, and goes on if it is used again."""
    for dead in (False, True):

        @test(2)
        async def body(k: Nodes, dead: bool = dead) -> None:
            c = await k.client()
            p, q = c.producer("s0", "w0"), c.producer("s0", "w1")
            for pr in (p, q):
                await k.put(pr)
                await pr.sync()
            for x in k:
                x.runs.clear()
                if dead:
                    x.kill()
            for pr in (p, q):
                for _ in range(4):
                    await k.put(pr)
            waits = asyncio.ensure_future(p.sync())
            await asyncio.sleep(0.12)
            ends = asyncio.ensure_future(q.sync())
            await asyncio.sleep(0)
            await q.close()
            with pytest.raises(errors.Closed):
                await ends
            assert q.in_flight == 4 and not q._moves.out
            for i, x in enumerate(k):
                x.runs.set()
                if dead:
                    await x.listen()
                k.elect(0, 1, i)
            await asyncio.sleep(0)
            assert q.in_flight == 4
            await q.sync()
            assert {(1, s) for s in range(5)} <= set(k.stored)
            await waits
            for x in k:
                x.runs.clear()
            for _ in range(4):
                await k.put(p)
            if dead:  # (closed while its home is dialled)
                await asyncio.sleep(0.01)
                for x in k:
                    x.kill()
            waits = asyncio.ensure_future(p.sync())
            await asyncio.sleep(0.12)
            await c.close()
            with pytest.raises(errors.OutcomeUnknown):
                await asyncio.wait_for(waits, 1)
            await k.put(p)
            with pytest.raises(errors.Closed):
                await asyncio.wait_for(p.sync(), 1)

        body()


@test(3)
async def test_model_a_producer_starts_at_the_node_listed_first(k: Nodes) -> None:
    """Why: where nodes name their leader a producer starts at the node they list first, whatever its
    writer; asked of another after 25 ms if one does not answer, or its first append waits a
    timeout."""
    c = await k.client()
    for w in range(8):
        p = c.producer("s2", f"w{w}")
        await k.put(p)
        await p.sync()
    assert len(k[2].sent) == 8
    k[c._first()].runs.clear()
    p = c.producer("s2", "w8")
    began = now()
    await k.put(p)
    assert now() - began == pytest.approx(ANSWERS, abs=0.001)
    assert home(p) == 2


@test(3)
async def test_model_where_a_stream_is_learnt_late_moves_no_home(k: Nodes) -> None:
    """Why: a producer that no node told where its stream is at its first append does not ask
    again: its next batch stays with the leader its appends moved to (begun at its first ask, moved
    once by R21), whatever a node says later."""
    c = await k.client()
    await c._round(0, codec.ctl_stream("nodes", "s0"))
    p = c.producer("s2", "w0")
    at = c._first()
    others = [i for i in range(3) if i != at]
    for x in k:
        x.refuses = True
    p.send(1, b"", b"x")
    k[at].slow = 60
    await p.flush()
    for i in others:
        k[i].refuses = False
    leader = next(i for i in others if i != 2)
    k.elect(leader, 2, *others)
    await p.sync()
    assert home(p) == leader
    await k.put(p)
    await p.sync()
    assert home(p) == leader and p._moves.count == 2 and k[at].sent == seqs(0, 0)


@test(3)
async def test_model_batches_past_a_refused_one_do_not_move(k: Nodes) -> None:
    """Why: a producer goes on in a new epoch after a refusal, the batches of the old one told refused
    already: a home that moves must not send them again."""
    c = await k.client()
    p = c.producer("s0", "w0")
    k[0].says = 2
    await k.put(p)
    await asyncio.sleep(0.01)
    k[0].slow = 60
    for _ in range(3):
        await k.put(p)
    with pytest.raises(errors.Refused):
        await p.sync()
    k[0].kill()
    await k.put(p)
    await p.sync()
    assert k[1].sent == seqs(0, 0)


@test(3)
async def test_model_a_leader_is_known_by_its_id_and_one_never_heard_of_is_learnt(k: Nodes) -> None:
    """Why: a client is given some of the nodes, or knows one by another address than the others do:
    nodes are told apart by their ids, and a leader it was not given is learnt and followed, not
    read as nobody."""
    c = await k.client(of=2)
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    for i in range(2):  # (each says its own id)
        await c._round(i, codec.ctl_stream("nodes", "s0"))
    f = c._follow
    assert f.whom(0, k[0].names("s0")) == Said(0, 1)
    assert f.count() == 3 and len(c.nodes) == 2 and c._first() < 2
    await c._link(2, now() + 1)
    k[1].alias = True
    assert f.whom(1, k[1].names("s0")) == Said(0, 1), "a second address of node 0 is node 0"
    k[0].runs.clear()
    k.elect(2, 2, 1, 2)
    assert await k.told(p, await k.put(p)) <= 0.1
    assert home(p) == 2 and k[2].sent == seqs(0, 1)
    assert f.count() == 3


def test_props_whatever_a_node_names_is_read_as_a_node_or_nobody() -> None:
    """Why: an answer that does not read must not end the asking, which would leave the appends at a
    silent home."""
    f = Client(["tcp://a:1", "tcp://b:1"], "t")._follow
    ns = [{"id": 7, "addr": ""}, {"id": 8, "addr": "tcp://b:1"}, {"id": 6}, 3, {"id": 5, "addr": "no address"}]
    for follows, want in [
        ({"leader": 8, "term": 3}, Said(1, 3)),
        ({"leader": 7, "term": 4}, Said(0, 4)),
        ({"leader": 6, "term": 3}, Said(None, 3)),
        ({"leader": 5, "term": 3}, Said(None, 3)),
        ({"leader": 99, "term": 3}, Said(None, 3)),
        ({"leader": None, "term": codec.U64}, Said(None, codec.U64)),
        ({"leader": 8, "term": -1}, None),
        ({"leader": 8}, None),
        (None, None),
        ([], None),
    ]:
        assert f.whom(0, {"op": "nodes", "nodes": ns, "follows": follows}) == want
    odd: list[Any] = [None, 3, {}, [[]]]
    for nodes in odd:
        assert f.whom(0, {"op": "nodes", "nodes": nodes, "follows": {"leader": 8, "term": 3}}) == Said(None, 3)
    assert f.count() == 2


@test(3)
async def test_model_a_leader_at_an_address_that_no_resolver_takes_is_one_that_refuses_the_dial(k: Nodes) -> None:
    """Why: an address is a node's word: one that cannot be looked up must not end what dials it, and
    leave the appends waiting for ever."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    k[0].runs.clear()
    k.elect(2, 2, 1, 2)
    k[2].kill()
    k[2].port = 0

    class Odd(Node):
        addr = f"tcp://{'a' * 70}.x:1"

    k[2].__class__ = Odd
    c._follow.ids.clear()
    c._drop(2, c._links[2])  # type: ignore[arg-type]
    assert await k.told(p, await k.put(p)) <= 0.15
    assert home(p) != 3 and k[1].sent == seqs(0, 1)


def test_model_nodes_have_no_leader_only_while_none_of_them_names_one() -> None:
    """Why: in a rolling upgrade some nodes name a leader and some do not: as long as one does, homes
    move. With none, clients do as they did."""

    async def body() -> None:
        f = Client(["tcp://a:1"], "t")._follow

        def is_(leads: bool, unasked: bool) -> None:
            assert (f.leads(), f.unasked() > 0) == (leads, unasked)

        is_(False, False)  # (not asked yet)
        f.heard(False)
        is_(False, True)
        f.heard(True)
        is_(True, False)
        f.heard(False)
        is_(True, False)
        await asyncio.sleep(9)
        f.heard(False)
        await asyncio.sleep(1.5)
        is_(False, True)
        await asyncio.sleep(9)
        is_(False, False)
        f.heard(True)
        await asyncio.sleep(40)
        is_(True, False)  # (it was the last to answer)

    run(body)


@test(2)
async def test_model_a_node_that_does_not_answer_says_nothing_and_a_refusal_takes_nothing_back(k: Nodes) -> None:
    """Why: no answer is not "nobody", or a node that is down would speak for the home; and where a
    leader was ever named, a node that refuses to say does not end the following."""
    c = await k.client()
    f = c._follow
    assert await f.ask(0, "s0") == (True, Said(0, 1))
    k[1].kill()
    await asyncio.sleep(LEADERLESS + 1)
    assert await f.ask(1, "s0") == (False, None)
    k[0].refuses = True
    assert await f.ask(0, "s0") == (True, Said(None, 0))
    assert f.leads() and not f.unasked()


@test(3)
async def test_model_an_append_that_is_no_producers_goes_as_before(k: Nodes) -> None:
    """Why: only a producer's appends have a home: an append of an identity the caller chose begins at
    the node that answered the client last, whoever leads and wherever the producers went."""
    c = await k.client()
    p = c.producer("s0", "w0")
    await k.put(p)
    await p.sync()
    at = c._first()
    for x in k:
        x.sent.clear()
    k[at].slow = 0.4
    k.elect((at + 1) % 3, 2, 0, 1, 2)
    await c.append("s0", "w1", 1, 0, [EventIn(1, b"", b"x")])
    assert [x.sent for x in k] == [seqs(1, 0) if x.i == at else [] for x in k]


def test_props_no_append_waits_long_for_a_failed_node_and_none_leaves_one_that_works() -> None:
    """Why: one node fails while producers send, and the others elect a leader a while later. No batch
    waits long past that; every node was sent each producer's batches in their order; and a home
    that works is never left (the Follow model's Ends and Once, at the code)."""
    for seed in range(45):
        r = random.Random(seed)
        n = r.randint(3, 5)

        @test(n)
        async def body(k: Nodes, r: random.Random = r, n: int = n, seed: int = seed) -> None:
            c = await k.client()
            await c._round(0, codec.ctl_stream("nodes", "s0"))
            fails = r.randrange(n) if seed % 2 else 0
            slow, elected = r.randrange(40) / 1000, r.randrange(150) / 1000
            at = r.randrange(5, 200) / 1000
            for x in k:
                x.slow = slow

            async def fault() -> None:
                await asyncio.sleep(at)
                if seed % 3 == 0:
                    k[fails].runs.clear()
                elif seed % 3 == 1:
                    k[fails].kill()
                else:  # (cut off)
                    k[fails].slow = 60
                    if fails:
                        k.elect(None, 1, fails)
                if fails == 0:
                    await asyncio.sleep(elected)
                    k.elect(1, 2, *range(1, n))

            async def sends(w: int, first: int) -> None:
                p = c.producer(f"s{first}", f"w{w}")
                for _ in range(40):
                    await k.put(p)
                    await asyncio.sleep(0.01)
                await p.sync()
                if first != fails:
                    assert home(p) == first, "left a home that works"
                    assert all(b[0] != w for x in k if x.i != first for b in x.sent), "sent twice"

            await asyncio.gather(fault(), *(sends(w, r.randrange(n)) for w in range(r.randint(1, 5))))
            # (50 to be late, 25 to be silent, a round more, and the election)
            most = 0.15 + slow + elected
            longest = max(k.stored[b] - t for b, t in k.flushed.items())
            assert longest <= most, f"seed {seed}: waited {longest} of {most}"
            for x in k:
                of = defaultdict(list)
                for w, s in x.sent:
                    of[w].append(s)
                for w, got in of.items():  # (a home come to is sent all that waits, then what follows)
                    assert got == list(range(got[0], got[0] + len(got))), f"seed {seed}, node {x.i}, w{w}: {got}"

        body()


@test(3)
async def test_model_every_append_is_told_once_while_the_leader_moves(k: Nodes) -> None:
    """Why: no number of moves is the last, and none loses an append or holds one up."""
    c = await k.client(rpc_timeout=0.3)

    async def moves() -> None:
        for term in range(2, 400):
            await asyncio.sleep(0.15)
            leader = term % 3
            k[leader].runs.set()
            k.elect(leader, term, 0, 1, 2)
            k[leader - 1].runs.clear()  # (the leader before)

    mover = asyncio.ensure_future(moves())

    async def sends(w: int) -> None:
        p = c.producer(f"s{w % 3}", f"w{w}")
        for _ in range(300):
            await k.put(p)
            await asyncio.sleep(0.005)
        await p.sync()
        assert p.in_flight == 0 and not p._moves.out

    await asyncio.gather(*(sends(w) for w in range(6)))
    mover.cancel()
    assert set(k.stored) == set(k.flushed) and len(k.stored) == 1800
    assert max(k.stored[b] - k.flushed[b] for b in k.stored) <= 1
