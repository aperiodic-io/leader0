"""The client moves its appends off a node that stops answering, to the leader another names
(clients/ARCHITECTURE.md, R21; the Follow model, crates/models/src/follow.rs)."""

from __future__ import annotations

import asyncio
import json
import pathlib
import random
import time
from typing import Any

import pytest

from leader0_client import BatchIn, Client, OutcomeUnknown, Refused, codec, follow
from leader0_client.codec import EventIn
from leader0_client.errors import Leader0Error, Timeout
from leader0_client.mesh import Answer, Outgoing, Tries, settle

from .fakenode import HANG, FakeNode, Reply, ack, ctl
from .test_client import client, run

ONE = [EventIn(1, b"", b"x")]


def test_model_asking_takes_the_steps_every_sdk_takes() -> None:
    """Why: which moves are safe is the model's to say, and every SDK takes the same steps: whom
    it asks and when, and when it moves, on the shared runs."""
    runs = json.loads((pathlib.Path(__file__).parents[2] / "conformance" / "follow.json").read_text())
    assert runs
    for r in runs:
        a = follow.Asking(r["nodes"], r["home"])
        for s in r["steps"]:
            at, name = s["at"], f"{r['name']}: {s}"
            if "late" in s:
                assert a.next(at, s["late"]) == s["ask"], name
            if "said" in s:
                i, *said = s["said"]
                a.said(i, bool(said), follow.Said(*said) if len(said) == 2 else None)
            assert a.to(at) == s.get("to"), name
            if "wake" in s:
                assert a.wake(at) == s["wake"], name
            assert a.leaderless == ("leaderless" in s), name


def test_props_asking_keeps_the_models_rules() -> None:
    """Why: for any answers in any order, a home that answered in time that it follows a leader as
    new is never left (Once), a move is to a leader another named in this round, and the rounds
    come no faster than AGAIN and no slower than SELDOM."""
    r = random.Random(21)
    for _ in range(1000):
        n = r.randint(2, 5)
        home = r.randrange(n)
        a = follow.Asking(n, home)
        now, others = 0, set()
        for _ in range(20):
            ask = a.next(now, 0)
            assert ask[-1] != home and len(ask) <= 2
            others.add(ask[-1])
            assert follow.AGAIN <= a.round - now <= follow.SELDOM
            named: dict[int, int] = {}
            while now < a.round:
                i, ok = r.choice(ask), r.random() < 0.75
                s = r.choice([None, follow.Said(r.choice([None, *range(n)]), r.randrange(3))])
                if r.random() < 0.5 and (i != home or a.out):
                    a.said(i, ok, s)
                    if i != home and ok and s and s.leader is not None:
                        named[s.leader] = max(named.get(s.leader, 0), s.term)
                to = a.to(now)
                if to is not None:
                    assert to != home and to in named
                    if a.asked is None and a.at is not None and a.at.leader is not None:
                        assert a.at.term < named[to]
                    assert a.asked is None or now >= a.asked + follow.ANSWERS
                wake = a.wake(now)
                assert now < wake <= a.round
                now = min(wake, now + r.randint(1, 20))
        assert len(others) == n - 1


def test_props_an_append_on_its_way_to_two_nodes_has_one_outcome() -> None:
    """Why: a batch is stored if either node says so, and refused only if no attempt may have
    stored it (client/MC_hedge)."""

    async def body() -> None:
        r = random.Random(5)
        for _ in range(2000):
            o = Outgoing(codec.K_APPEND, b"x")
            assert o.sent(0) and o.sent(1) and not o.sent(1)
            told: list[str] = []
            for i in r.sample([0, 1], 2):
                was, how = o.done.done(), r.choice(["stored", "refused", "unknown", "silent"])
                if how == "silent":
                    o.take(i, Timeout("no answer"))
                else:
                    o.take(i, None, *ack({"stored": 0, "refused": 2, "unknown": 3}[how]))
                if not was:
                    told.append(how)
            (a,) = o.done.result()
            t = Tries(unknown=a.doubt)
            settled, out = settle(t, a.err, a.kind, a.ack)
            if "stored" in told:
                assert settled and out is None
            elif told == ["refused", "refused"]:
                assert isinstance(out, Refused)
            elif "refused" in told and len(told) == 2:
                assert isinstance(out, OutcomeUnknown)
            else:
                assert not settled and t.unknown

    run(body)


def test_model_a_frame_moved_has_an_answer_for_each_batch() -> None:
    """Why: a frame's batches settle each on its own: one stored at the home is stored, though the
    leader it moved to does not know of it."""

    async def body() -> None:
        def many(*of: int) -> tuple[int, bytes]:
            return codec.K_ACK, b"".join(ack(s)[1] for s in of)

        o = Outgoing(codec.K_APPEND_MANY, b"", 3)
        o.sent(0)
        o.sent(1)
        o.take(0, None, *many(0, 3, 2))
        assert not o.done.done()  # (a refusal waits for the other)
        o.take(1, None, *many(3, 0, 2))
        got: list[Answer] = o.done.result()
        assert [(a.node, a.ack[0] & 0x7F, a.doubt) for a in got] == [(0, 0, True), (1, 0, True), (1, 2, False)]
        o = Outgoing(codec.K_APPEND_MANY, b"", 2)
        o.sent(0)
        o.take(0, None, *many(0))  # (an ack short)
        assert all(a.err is not None for a in o.done.result())

    run(body)


def test_props_whom_a_node_follows_is_read_as_a_node_of_the_clients() -> None:
    """Why: whatever a node answers, it is read as a node the client has, nobody, or nothing."""
    addrs = ["tcp://a:1", "tcp://b:1"]
    ns = [{"id": 7, "addr": ""}, {"id": 8, "addr": "tcp://b:1"}, {"id": 9, "addr": "tcp://c:1"}, 3, {"id": 6}]
    big = (1 << 64) - 1
    for f, want in [
        ({"leader": 8, "term": 3}, (1, 3)),
        ({"leader": 7, "term": 4}, (0, 4)),
        ({"leader": 9, "term": 3}, (None, 3)),
        ({"leader": 6, "term": 3}, (None, 3)),
        ({"leader": 5, "term": 3}, (None, 3)),
        ({"leader": None, "term": big}, (None, big)),
        ({"leader": 8, "term": -1}, None),
        ({"leader": 8}, None),
        (None, None),
        ([], None),
    ]:
        assert follow.follows(0, addrs, {"op": "nodes", "nodes": ns, "follows": f}) == want
    assert follow.follows(0, addrs, {"op": "nodes", "nodes": ns}) is None
    assert follow.follows(0, addrs, {"op": "nodes", "follows": {"leader": 8, "term": 3}}) == (None, 3)
    assert follow.follows(0, addrs, []) is None
    b = codec.encode_batch("a/b", "w", 1, 0, ONE, codec.Codec.NONE)
    assert follow.stream_of(codec.K_APPEND, b"\x02" + b) == "a/b"
    assert follow.stream_of(codec.K_APPEND_MANY, codec.append_many_body([b"\x02" + b])) == "a/b"
    assert follow.stream_of(codec.K_APPEND, b"\x02PCB4") == ""


class Electing:
    """Nodes that say whom they follow: ``follows[i]`` is node i's answer (None: it leaves the
    field out); a frozen one answers nothing, a slow one its questions and no append."""

    def __init__(self, n: int, says: follow.Said | None) -> None:
        self.follows = [says] * n
        self.frozen: set[int] = set()
        self.slow: set[int] = set()
        self.ns: list[FakeNode] = []

    async def start(self, **kw: Any) -> Any:
        for i in range(len(self.follows)):

            def handler(node: FakeNode, kind: int, body: bytes, i: int = i) -> Reply:
                return self._answer(i, kind, body)

            self.ns.append(await FakeNode(handler).start())
        c = client(self.ns, **kw)
        for i in range(len(self.ns)):  # (a connection to each, as a client that has run a while has)
            await c._call(i, codec.K_CONTROL, codec.ctl_stream("floor", "warm"))
        for n in self.ns:
            n.frames.clear()
        return c

    async def stop(self, c: Any) -> None:
        await c.close()
        for n in self.ns:
            await n.stop()

    def _answer(self, i: int, kind: int, body: bytes) -> Reply:
        if i in self.frozen or (i in self.slow and kind != codec.K_CONTROL):
            return HANG
        if kind == codec.K_CONTROL:
            r: dict[str, Any] = {"op": "nodes", "nodes": []}
            for k, n in enumerate(self.ns):
                r["nodes"].append({"id": 10 + k, "domain": "", "addr": "" if k == i else n.addr})
            s = self.follows[i]
            if s is not None:
                r["follows"] = {"leader": None if s.leader is None else 10 + s.leader, "term": s.term}
            return [ctl(r)]
        if kind == codec.K_APPEND_MANY:
            return [(codec.K_ACK, b"".join(ack()[1] for _ in parts(body)))]
        return [ack()]

    def asked(self, i: int) -> int:
        return len(self.ns[i].of(codec.K_CONTROL))

    def appends(self, i: int) -> list[bytes]:
        """The batches node i was sent, in their order."""
        out: list[bytes] = []
        for kind, b in self.ns[i].frames:
            if kind in (codec.K_APPEND, codec.K_APPEND_MANY):
                out += [b] if kind == codec.K_APPEND else parts(b)
        return out


def parts(body: bytes) -> list[bytes]:
    out, at = [], 0
    while at < len(body):
        n = int.from_bytes(body[at : at + 4], "little")
        out.append(body[at + 4 : at + 4 + n])
        at += 4 + n
    return out


def home_0(c: Any) -> str:
    return next(s for s in "abcdefghijkl" if c.preferred(s) == 0)


def elected(e: Electing) -> None:
    """Node 0 freezes, and the others follow node 1."""
    e.frozen.add(0)
    e.follows[1:] = [follow.Said(1, 2)] * (len(e.follows) - 1)


def test_model_what_a_frozen_home_left_unanswered_moves_in_its_order() -> None:
    """Why: a home that freezes used to hold every append of every writer for the client's
    timeout, though another node leads by then. They move together, in their order, the same
    bytes, with a question or two to each node, and those after go to the new home at once."""

    async def body() -> None:
        e = Electing(3, follow.Said(0, 1))
        c = await e.start(rpc_timeout=1.5)
        elected(e)
        s = home_0(c)
        began = time.monotonic()
        await asyncio.gather(*(c.append(s, "w", 1, k, ONE) for k in range(30)))
        assert await c.append_many([BatchIn(s, "w", 1, 30 + k, ONE) for k in range(3)]) == [None] * 3
        assert time.monotonic() - began < 0.8
        began = time.monotonic()
        await c.append(s, "w", 1, 33, ONE)
        assert time.monotonic() - began < 0.045
        want = [b"\x02" + codec.encode_batch(s, "w", 1, k, ONE, codec.Codec.NONE) for k in range(34)]
        assert e.appends(1) == want and e.appends(2) == []
        assert e.appends(0) == want[:30]
        assert e.asked(0) <= 3 and e.asked(1) + e.asked(2) <= 3
        await e.stop(c)

    run(body)


def test_model_a_frame_and_a_producers_batches_move_too() -> None:
    """Why: a producer has a connection of its own and an append_many one frame: neither may wait
    out the timeout, and a producer's later batches go to the leader, in their order."""

    async def body() -> None:
        e = Electing(3, follow.Said(0, 1))
        c = await e.start(rpc_timeout=1.5)
        s = home_0(c)
        p = c.producer(s, next(w for w in "abcdefghijkl" if codec.xxh3_64(f"{s}\0{w}".encode()) % 3 == 0))
        p.send(1, b"", b"x")
        await p.sync()
        assert len(e.appends(0)) == 1
        elected(e)
        began = time.monotonic()
        for _ in range(10):
            p.send(1, b"", b"x")
            await p.flush()
        many = asyncio.ensure_future(c.append_many([BatchIn(s, "w", 1, k, ONE) for k in range(3)]))
        await p.sync()
        assert await many == [None] * 3
        assert time.monotonic() - began < 0.8
        began = time.monotonic()
        for _ in range(3):
            p.send(1, b"", b"x")
            await p.sync()
        assert time.monotonic() - began < 0.045 * 3
        firsts = [codec.decode_batch(b[1:]).first_seq for b in e.appends(1) if b"\x01\x00" + p.writer.encode() in b]
        assert firsts == list(range(1, 14)), firsts
        assert e.appends(2) == []
        await p.close()
        await e.stop(c)

    run(body)


def test_model_a_slow_leader_that_answers_keeps_its_appends() -> None:
    """Why: a slow leader still answers whom it follows: its appends are not sent twice, or a
    cluster under load would be given more of it. The others are behind, and name another."""

    async def body() -> None:
        e = Electing(3, follow.Said(0, 2))
        e.follows[1:] = [follow.Said(2, 1)] * 2
        c = await e.start(rpc_timeout=0.5)
        e.slow.add(0)
        t = asyncio.ensure_future(c.append(home_0(c), "w", 1, 0, ONE))
        await asyncio.sleep(0.4)
        assert [len(e.appends(i)) for i in range(3)] == [1, 0, 0]
        assert e.asked(0) >= 2 and e.asked(1) and e.asked(2)
        await t
        await e.stop(c)

    run(body)


def test_model_a_cluster_that_names_no_leader_is_asked_once_and_its_appends_stay() -> None:
    """Why: a cluster whose nodes name no leader is used as before: no append moves, however long
    its node is silent, and it is asked once, not all along. It is asked again after a while."""

    async def body() -> None:
        e = Electing(3, None)
        c = await e.start(rpc_timeout=0.4)
        e.frozen.add(0)
        s = home_0(c)
        began = time.monotonic()
        await c.append(s, "w", 1, 0, ONE)
        assert time.monotonic() - began >= 0.4
        assert [e.asked(i) for i in range(3)] == [1, 1, 0]
        assert c._leaderless > asyncio.get_running_loop().time() + 8
        c._detours.clear()
        await c.append(s, "w", 1, 1, ONE)
        assert [e.asked(i) for i in range(3)] == [1, 1, 0]
        c._detours.clear()
        c._leaderless = 0.0
        await c.append(s, "w", 1, 2, ONE)
        assert sum(e.asked(i) for i in range(3)) == 4
        await e.stop(c)

    run(body)


def test_model_a_node_left_silent_is_no_home_until_it_speaks() -> None:
    """Why: a node behind names the frozen node still, and would send every append back to it: it
    is no home until it has said something since (rule heard)."""

    async def body() -> None:
        e = Electing(3, follow.Said(0, 1))
        c = await e.start()
        elected(e)
        s = home_0(c)
        await c.append(s, "w", 1, 0, ONE)
        assert c._from(0) == 1
        o = Outgoing(codec.K_APPEND, b"")  # (one unanswered at node 1, for a move to be of)
        o.sent(1)
        c._out[1][o] = None
        assert not await c._move(1, 0) and c._from(0) == 1
        # (and an append sent it all the same goes where the others went)
        (a,) = await c._send(0, codec.K_APPEND, b"\x02x")
        assert a.node == 1 and a.err is None
        c._links[0].heard += 1
        c._out[1][o] = None
        assert await c._move(1, 0) and c._from(0) == 0 and c._from(1) == 0
        await e.stop(c)

    run(body)


def test_model_a_home_never_reached_is_left_too() -> None:
    """Why: a node that is frozen before the client's first append takes its connection and never
    says hello: the append that waits for it moves as one that was sent does."""

    async def body() -> None:
        hung = await asyncio.start_server(lambda r, w: asyncio.sleep(3600), "127.0.0.1", 0)
        e = Electing(3, follow.Said(1, 2))
        c = await e.start(rpc_timeout=1.5)
        c._addrs[0] = type(c._addrs[0])("", False, "127.0.0.1", hung.sockets[0].getsockname()[1])
        c._drop(0, c._links[0])
        began = time.monotonic()
        await c.append(home_0(c), "w", 1, 0, ONE)
        assert time.monotonic() - began < 0.8 and len(e.appends(1)) == 1
        await e.stop(c)
        hung.close()

    run(body)


def test_model_a_cancelled_append_leaves_nothing_behind() -> None:
    """Why: an append given up on is sent nowhere else, and its node's connection stays."""

    async def body() -> None:
        e = Electing(2, follow.Said(0, 1))
        c = await e.start()
        e.slow.add(0)
        link = c._links[0]
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(c.append(home_0(c), "w", 1, 0, ONE), 0.02)
        assert c._links[0] is link and link.dead is None and not c._out[0]
        await asyncio.sleep(0.1)
        assert e.appends(1) == [] and e.asked(1) == 0 and not c._tasks
        await e.stop(c)

    run(body)


def test_model_an_append_ends_whatever_ends_its_attempt() -> None:
    """Why: an attempt is a task beside the append, and one that ended without an answer left the
    append waiting for ever: a client closed before the attempt's first step, and an address that no
    resolver takes, which is told as it is."""

    async def body() -> None:
        e = Electing(2, follow.Said(0, 1))
        c = await e.start()
        t = asyncio.create_task(c.append(home_0(c), "w", 1, 0, ONE))
        await asyncio.sleep(0)
        await c.close()
        with pytest.raises(Leader0Error):
            await asyncio.wait_for(t, 2)
        await e.stop(c)
        c = Client(["tcp://a..b:1"], "t")
        with pytest.raises(UnicodeError):
            await asyncio.wait_for(c.append("s", "w", 1, 0, ONE), 2)
        await c.close()

    run(body)
