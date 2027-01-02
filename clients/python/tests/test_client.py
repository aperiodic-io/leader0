"""The client against fake nodes in this process: what it sends, and what it makes of every answer
a node can give (an ack of each status, an error, silence, a closed connection)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import pytest

from leader0_client import BatchIn, Changed, Client, OwnedEvent, Start, codec, errors
from leader0_client.codec import Codec, Cursor, EventIn

from .fakenode import CLOSE, HANG, FakeNode, Reply, ack, acks_ok, ctl, nodes, owner

T = TypeVar("T")


def run(f: Callable[[], Awaitable[T]]) -> T:
    return asyncio.run(asyncio.wait_for(f(), 60))


def client(ns: list[FakeNode], **kw: Any) -> Client:
    kw.setdefault("rpc_timeout", 0.3)
    kw.setdefault("append_deadline", 1.5)
    return Client([n.addr for n in ns], "tok", **kw)


EV = [EventIn(1, b"id-1", b"x")]


# ---- connections ----


def test_addresses_are_checked_and_nothing_is_dialled() -> None:
    for bad in [[], ["http://a:1"], ["tcp://a"], ["tcp://:1"], ["tcp://a:x"], ["tcp://[::1:1"]]:
        with pytest.raises(errors.InvalidArgument):
            Client(bad, "t")
    c = Client(["tcp://[::1]:7000", "tls://h:1", "tcp://h:2"], "t")
    assert c._first() == 0  # (the first node given, till another answers in its place)


def test_one_node_asks_one_copy() -> None:
    async def go() -> None:
        [n] = await nodes(1)
        async with client([n]) as c:
            await c.append("s", "w", 1, 0, EV)
        assert n.of(codec.K_APPEND)[0][0] == 1

    run(go)


def test_r10_an_old_node_is_refused_and_a_refused_hello_was_sent_nothing() -> None:
    async def go() -> None:
        [n] = await nodes(1)
        n.proto = 8
        async with client([n]) as c:
            with pytest.raises(errors.OldProtocol):
                await c.append("s", "w", 1, 0, EV)
            with pytest.raises(errors.OldProtocol):
                await c.deleted_below("s")
        n.proto = 0  # (a token it does not take: it closes the connection)
        async with client([n], append_deadline=0.3) as c:
            with pytest.raises(errors.NotSent, match="token"):
                await c.append("s", "w", 1, 0, EV)
            with pytest.raises(errors.NotSent):
                await c.deleted_below("s")
        n.proto = -1
        async with client([n]) as c:
            with pytest.raises(errors.NotSent, match="refused"):
                await c.deleted_below("s")
        assert n.frames == []

    run(go)


def test_r5_a_node_that_cannot_be_dialled_was_sent_nothing() -> None:
    async def go() -> None:
        [n] = await nodes(1)
        await n.stop()
        async with client([n], append_deadline=0.3) as c:
            with pytest.raises(errors.NotSent) as e:
                await c.append("s", "w", 1, 0, EV)
            assert not e.value.sent

    run(go)


def test_closed_client_refuses_requests() -> None:
    async def go() -> None:
        [n] = await nodes(1)
        c = client([n])
        await c.close()
        with pytest.raises(errors.Closed):
            await c.append("s", "w", 1, 0, EV)
        await c.close()

    run(go)


def test_an_answer_to_a_request_given_up_on_is_skipped() -> None:
    async def go() -> None:
        [n] = await nodes(1, lambda n, k, b: [(-1, b"zz"), ack()])
        async with client([n]) as c:
            await c.append("s", "w", 1, 0, EV)

    run(go)


# ---- appends ----


def test_append_statuses() -> None:
    async def go() -> None:
        statuses: list[tuple[int, str | None]] = [(0, None), (1, None), (2, "conflict"), (4, "rejected")]
        for status, reason in statuses:
            [n] = await nodes(1, lambda n, k, b, s=status: [ack(s)])  # type: ignore[misc]
            async with client([n]) as c:
                if reason is None:
                    await c.append("s", "w", 1, 0, EV)
                else:
                    with pytest.raises(errors.Refused) as r:
                        await c.append("s", "w", 1, 0, EV)
                    assert r.value.reason == reason

    run(go)


def test_r1_r4_an_unknown_ack_is_retried_on_the_next_node_the_same_bytes() -> None:
    async def go() -> None:
        ns = await nodes(3)
        async with client(ns) as c:
            p = c._first()
            ns[p].handler = lambda n, k, b: [ack(3, 1)]
            await c.append("s", "w", 1, 0, EV, copies=3)
            sent = ns[p].of(codec.K_APPEND)[0]
            assert sent[0] == 3 and ns[(p + 1) % 3].of(codec.K_APPEND) == [sent]

    run(go)


def test_r3_refused_after_an_unknown_attempt_is_outcome_unknown() -> None:
    async def go() -> None:
        ns = await nodes(2, lambda n, k, b: [ack(2)])
        async with client(ns) as c:
            ns[c._first()].handler = lambda n, k, b: [ack(3)]
            with pytest.raises(errors.OutcomeUnknown):
                await c.append("s", "w", 1, 0, EV)

    run(go)


def test_r2_silence_and_closes_then_the_deadline() -> None:
    async def go() -> None:
        ns = await nodes(2, lambda n, k, b: HANG)
        async with client(ns, append_deadline=0.8) as c:
            with pytest.raises(errors.OutcomeUnknown, match="attempts"):
                await c.append("s", "w", 1, 0, EV)
            # a hung node's connection is dropped, not reused: the next request dials again
            ns[0].handler = ns[1].handler = acks_ok
            await c.append("s", "w", 1, 0, EV)
        ns = await nodes(2, lambda n, k, b: CLOSE)
        async with client(ns, append_deadline=0.5) as c:
            with pytest.raises(errors.OutcomeUnknown):
                await c.append("s", "w", 1, 0, EV)
        # bad acks: retried till the deadline; the node may have stored it (as the Rust SDK)
        ns = await nodes(1, lambda n, k, b: [(codec.K_ACK, b"short")])
        async with client(ns, append_deadline=0.3) as c:
            with pytest.raises(errors.OutcomeUnknown):
                await c.append("s", "w", 1, 0, EV)
        # an error answer: the node may have taken it (sent, and answered with an error)
        ns = await nodes(1, lambda n, k, b: [(codec.K_ERROR, b"busy")])
        async with client(ns, append_deadline=0.3) as c:
            with pytest.raises(errors.OutcomeUnknown, match="busy"):
                await c.append("s", "w", 1, 0, EV)

    run(go)


def test_what_is_out_as_the_client_closes_has_an_unknown_outcome() -> None:
    """Why: a node took it, and may do it: "closed" has the caller do it again."""

    def on(n: FakeNode, k: int, body: bytes) -> Reply:
        if k == codec.K_CONTROL and json.loads(body)["op"] == "floor":
            return [ctl({"op": "deleted", "epoch": 5})]
        if k == codec.K_OWNER and b'"claim"' in body:
            return [owner({"is": "claimed", "len": 0, "ckpt": None})]
        return HANG

    async def go() -> None:
        for what in ("append", "append_many", "delete", "owner"):
            ns = await nodes(2, on)
            async with client(ns, rpc_timeout=30) as c:
                o = await c.takeover("s", 5)
                calls: dict[str, Callable[[], Awaitable[Any]]] = {
                    "append": lambda c=c: c.append("s", "w", 1, 0, EV),  # type: ignore[misc]
                    "append_many": lambda c=c: c.append_many([BatchIn("s", "w", 1, i, EV) for i in (0, 1)]),  # type: ignore[misc]
                    "delete": lambda c=c: c.delete("s"),  # type: ignore[misc]
                    "owner": lambda o=o: o.append([OwnedEvent(1, b"x")]),  # type: ignore[misc]
                }
                before = sum(len(n.frames) for n in ns) + (what == "delete")  # (it asks for the floor first)
                t = asyncio.ensure_future(calls[what]())
                while sum(len(n.frames) for n in ns) <= before:
                    await asyncio.sleep(0.005)
                await c.close()
                [out] = await asyncio.gather(t, return_exceptions=True)
                for e in out if isinstance(out, list) else [out]:
                    assert isinstance(e, errors.OutcomeUnknown), (what, e)
                [out] = await asyncio.gather(calls["append"](), return_exceptions=True)
                assert isinstance(out, errors.Closed), "sent nothing"

    run(go)


def test_append_refuses_what_cannot_be_sent() -> None:
    async def go() -> None:
        [n] = await nodes(1)
        async with client([n]) as c:
            with pytest.raises(errors.InvalidArgument):
                await c.append("", "w", 1, 0, EV)
            with pytest.raises(errors.InvalidArgument):
                await c.append("s", "w", 1, 0, [EventIn(1, b"", bytes(9 << 20))])
        assert n.frames == []

    run(go)


def test_append_many_goes_as_one_frame_a_node_an_ack_each() -> None:
    async def go() -> None:
        ns = await nodes(2)
        async with client(ns) as c:
            streams = [f"s{i}" for i in range(6)]
            out = await c.append_many([BatchIn(s, "w", 1, 0, EV) for s in streams] + [BatchIn("", "w", 1, 0, EV)])
            assert out[:6] == [None] * 6 and isinstance(out[6], errors.InvalidArgument)
            # (every stream's to the first node: no stream is routed by its name)
            kinds = [[k for k, _ in n.frames if k != codec.K_CONTROL] for n in ns]
            assert kinds == [[codec.K_APPEND_MANY], []]
            # acks of the wrong count: retried alone, on the next node
            bad: Reply = [(codec.K_ACK, ack()[1])]
            for n in ns:
                n.frames.clear()
                n.handler = lambda n, k, b: bad if k == codec.K_APPEND_MANY else acks_ok(n, k, b)
            out = await c.append_many([BatchIn(s, "w", 1, 0, EV) for s in streams])
            assert out == [None] * 6
            # refused, unknown and fine in one frame
            for n in ns:
                n.handler = lambda n, k, b: (
                    [(codec.K_ACK, ack(0)[1] + ack(2)[1] + ack(3)[1])] if k == codec.K_APPEND_MANY else [ack(0)]
                )
            three = ["t0", "t1", "t2"]
            out = await c.append_many([BatchIn(s, "w", 1, 0, EV) for s in three])
            assert out[0] is None and isinstance(out[1], errors.Refused) and out[2] is None
            assert await c.append_many([]) == []

    run(go)


def test_append_many_retries_logs_in_the_caller_s_order() -> None:
    """Why: the retries share one deadline. A log stuck at a gap, sorted ahead by its name,
    would use it up before a log the caller listed first is tried again."""

    async def go() -> None:
        tried = 0

        def handler(n: FakeNode, k: int, b: bytes) -> Reply:
            nonlocal tried
            if k == codec.K_APPEND_MANY:
                return [(codec.K_ACK, ack(3)[1] * 2)]
            if k != codec.K_APPEND:
                return acks_ok(n, k, b)
            if codec.decode_batch(b[1:]).writer == "a":
                return [ack(3)]
            tried += 1
            return [ack(0 if tried > 3 else 3)]

        ns = await nodes(2, handler)
        async with client(ns) as c:
            out = await c.append_many([BatchIn("s", "z", 1, 0, EV), BatchIn("s", "a", 1, 5, EV)])
            assert out[0] is None and isinstance(out[1], errors.OutcomeUnknown)

    run(go)


def test_append_many_retries_a_log_s_batches_in_its_order() -> None:
    """Why: a node answers a batch behind a gap with no ack until the one before it is stored.
    Retrying what did not settle in the caller's order spent the whole deadline on such a batch
    while the one before it was never sent."""

    async def go() -> None:
        have = 0  # (the log's batches stored: one event each)

        def handler(n: FakeNode, k: int, b: bytes) -> Reply:
            nonlocal have
            if k == codec.K_APPEND_MANY:
                return [(codec.K_ACK, ack(3)[1] * 2)]
            if k != codec.K_APPEND:
                return acks_ok(n, k, b)
            seq = codec.decode_batch(b[1:]).first_seq
            if seq > have:
                return [ack(3)]  # (waits at the gap)
            have = max(have, seq + 1)
            return [ack(0)]

        ns = await nodes(2, handler)
        async with client(ns) as c:
            out = await c.append_many([BatchIn("s", "w", 1, 1, EV), BatchIn("s", "w", 1, 0, EV)])
            assert out == [None, None]

    run(go)


# ---- producers ----


def test_r9_producer_numbers_its_log_and_keeps_a_window() -> None:
    async def go() -> None:
        ns = await nodes(3)
        async with client(ns) as c:
            p = c.producer("s", "w")
            assert p.epoch > 0 and p.next_seq == 0 and not p.full
            for i in range(10):
                p.send(i, f"id-{i}".encode(), b"x")
            p.put(10, b"k", b"v")
            await p.flush()
            assert p.next_seq == 11 and p.in_flight == 1
            await p.sync()
            assert p.in_flight == 0
            await p.flush()  # (nothing buffered: nothing sent)
            appends = [b for n in ns for b in n.of(codec.K_APPEND)]
            assert len(appends) == 1
            b = codec.decode_batch(appends[0][1:])
            assert b.writer == "w" and b.first_seq == 0 and b.count == 11 and b.events[0].key == b"id-0"
            q = c.producer("s", "w2", epoch=5, next_seq=7)
            q.codec = Codec.NONE
            q.send(1, bytes(2000), b"")  # (a long id: its hash)
            await q.flush()
            await q.sync()
            last = [x for n in ns for x in n.of(codec.K_APPEND)][-1]
            got = codec.decode_batch(last[1:])
            assert (got.epoch, got.first_seq, got.events[0].key) == (5, 7, codec.dedup_key(bytes(2000)))
            with pytest.raises(errors.InvalidArgument):
                q.put(1, bytes(1025), b"")
            with pytest.raises(errors.InvalidArgument):
                c.producer("", "w")
            for _ in range(4096):
                q.send(1, b"", b"")
            assert q.full

    run(go)


def test_r9_producer_home_is_the_node_that_answered() -> None:
    """Why: every node of a cell holds every stream. Where no node names a leader, a producer's
    home is the node that answered its one ask where the stream is, at its first append, not one of
    the nodes listed by a hash of its writer; and it asks as many copies as the nodes listed make
    (two at most). It never asks again."""

    async def go() -> None:
        ns = await nodes(3)

        def placed(n: FakeNode, k: int, b: bytes) -> Reply:
            if k == codec.K_CONTROL:
                return [ctl({"op": "nodes", "nodes": [{"id": 2, "addr": ns[2].addr}], "dedup": [1, 2]})]
            return acks_ok(n, k, b)

        for n in ns:
            n.handler = placed
        async with client(ns) as c:
            p = c.producer("s", "w")
            for _ in range(3):
                p.send(1, b"", b"x")
                await p.flush()
                await p.sync()
            assert [len(n.of(codec.K_APPEND)) for n in ns] == [3, 0, 0]
            assert {b[0] for b in ns[0].of(codec.K_APPEND)} == {1}, "one copy: one node listed"
            assert sum(len(n.of(codec.K_CONTROL)) for n in ns) == 1, "asked once"

    run(go)


def test_r9_producer_window_across_a_lost_connection() -> None:
    async def go() -> None:
        ns = await nodes(3)
        async with client(ns) as c:
            p = c.producer("s", "w")
            home = c._first()
            p.send(1, b"", b"a")
            await p.flush()
            await p.sync()
            ns[home].handler = lambda n, k, b: CLOSE if k == codec.K_APPEND else acks_ok(n, k, b)
            for i in range(5):
                p.send(i, b"", b"b")
                await p.flush()
            await p.sync()
            assert p.in_flight == 0
            others = [b for i, n in enumerate(ns) if i != home for b in n.of(codec.K_APPEND)]
            assert sorted(codec.decode_batch(b[1:]).first_seq for b in others) == [1, 2, 3, 4, 5]

    run(go)


def test_r9_producer_window_waits_for_the_oldest_when_full() -> None:
    async def go() -> None:
        ns = await nodes(1)
        async with client(ns) as c:
            p = c.producer("s", "w")
            for i in range(130):
                p.send(i, b"", b"x")
                await p.flush()
            assert p.in_flight <= 128
            await p.sync()

    run(go)


def test_r9_producer_refused_refuses_every_batch_after() -> None:
    """A refusal refuses every later batch of its epoch with it; the producer goes on in a new
    epoch, its next batch numbered from 0 (as the Go and Rust producers do: C21)."""

    async def go() -> None:
        ns = await nodes(1, lambda n, k, b: [ack(2)] if k == codec.K_APPEND else acks_ok(n, k, b))
        async with client(ns) as c:
            p = c.producer("s", "w")
            old = p.epoch
            p.send(1, b"", b"x")
            await p.flush()
            p.send(2, b"", b"y")
            await p.flush()
            with pytest.raises(errors.Refused) as r:
                await p.sync()
            assert r.value.reason == "conflict"
            assert p.in_flight == 0 and p.epoch > old and p.next_seq == 0
            await p.sync()  # (nothing left of the epoch refused)
            p.send(3, b"", b"z")
            await p.flush()
            with pytest.raises(errors.Refused):
                await p.sync()
            z = codec.decode_batch(ns[0].of(codec.K_APPEND)[-1][1:])
            assert z.first_seq == 0 and z.epoch > old and [e.payload for e in z.events] == [b"z"]

    run(go)


def test_r9_producer_still_in_flight_is_kept_and_sent_again() -> None:
    async def go() -> None:
        ns = await nodes(1, lambda n, k, b: HANG if k == codec.K_APPEND else acks_ok(n, k, b))
        async with client(ns, append_deadline=0.6) as c:
            p = c.producer("s", "w")
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.StillInFlight) as e:
                await p.sync()
            assert e.value.sent and p.in_flight == 1
            ns[0].handler = acks_ok
            await p.sync()
            assert p.in_flight == 0
            bodies = ns[0].of(codec.K_APPEND)
            assert len(set(bodies)) == 1 and len(bodies) >= 2  # (the very bytes, again)
            # a node down: never sent
            await ns[0].stop()
            p.send(2, b"", b"y")
            await p.flush()
            with pytest.raises(errors.StillInFlight) as e:
                await p.sync()
            assert not e.value.sent

    run(go)


def test_r9_producer_outcome_unknown_when_refused_after_unknown() -> None:
    async def go() -> None:
        ns = await nodes(2)
        async with client(ns) as c:
            home = c._first()
            ns[home].handler = lambda n, k, b: [ack(3)] if k == codec.K_APPEND else acks_ok(n, k, b)
            ns[1 - home].handler = lambda n, k, b: [ack(2)] if k == codec.K_APPEND else acks_ok(n, k, b)
            p = c.producer("s", "w")
            old = p.epoch
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.OutcomeUnknown) as e:
                await p.sync()
            assert e.value.refused == "conflict"
            # (on in a new epoch, from 0: the batch's outcome unknown for good, past it a gap)
            assert p.in_flight == 0 and p.epoch > old and p.next_seq == 0

    run(go)


def test_r9_producer_bad_ack_is_retried() -> None:
    async def go() -> None:
        ns = await nodes(2)
        async with client(ns) as c:
            home = c._first()
            ns[home].handler = lambda n, k, b: [(codec.K_ERROR, b"x")] if k == codec.K_APPEND else acks_ok(n, k, b)
            p = c.producer("s", "w")
            p.send(1, b"", b"x")
            await p.flush()
            await p.sync()
            assert len(ns[1 - home].of(codec.K_APPEND)) == 1

    run(go)


def ends_node(status: list[int], newest: list[list[Any]] | None) -> Callable[[FakeNode, int, bytes], Reply]:
    """A node that says the stream is on the node asked alone, acks appends with ``status[0]``,
    and answers Control::Ends with ``newest`` as its writers' newest epochs (None: an error)."""

    def on(n: FakeNode, k: int, body: bytes) -> Reply:
        if k != codec.K_CONTROL:
            return [ack(status[0])]
        req = json.loads(body)
        if req["op"] == "nodes":
            return [ctl({"op": "nodes", "nodes": [{"id": 0, "domain": "", "addr": ""}]})]
        assert req == {"op": "ends", "stream": "s"}, req
        if newest is None:
            return [(codec.K_ERROR, b"no ends here")]
        return [ctl({"op": "ends", "ends": [], "newest": newest})]

    return on


def test_r18_a_producer_refused_goes_past_the_newest_epoch_its_writer_has() -> None:
    """Why: a node refuses a batch of an epoch below its writer's newest there (Rejected). A
    producer that re-epoched to its own clock alone (max(now, old + 1)) was refused for as long
    as another producer of the writer name had a clock ahead of its own: hours, for a clock that
    ran ahead by hours. Refused, it asks the stream's nodes that answer for the writer's newest
    epoch (Control::Ends) and goes past it (the CursorBound model in crates/models/src/cursor.rs,
    NewestPlusOne). A refusal of another kind, or no node answering, leaves it to its clock."""
    ahead = codec.U64 // 2
    newest = [["w", ahead], ["other", codec.U64 - 1]]

    async def refused(handler: Callable[[FakeNode, int, bytes], Reply], writer: str) -> tuple[int, int, FakeNode]:
        [n] = await nodes(1, handler)
        async with client([n]) as c:
            p = c.producer("s", writer)
            mine = p.epoch
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.Refused):
                await p.sync()
            assert p.next_seq == 0
            return mine, p.epoch, n

    async def go() -> None:
        status = [4]
        mine, e, n = await refused(ends_node(status, newest), "w")
        assert e == ahead + 1, "past the newest of its own writer"
        assert [json.loads(b)["op"] for b in n.of(codec.K_CONTROL)].count("ends") == 1
        # (and it goes on there: the next batch at the new epoch, from 0, taken)
        async with client([n]) as c:
            p = c.producer("s", "w", epoch=e)
            status[0] = 0
            p.send(2, b"", b"y")
            await p.flush()
            await p.sync()
            b = codec.decode_batch(n.of(codec.K_APPEND)[-1][1:])
            assert (b.epoch, b.first_seq) == (ahead + 1, 0)
        # (another writer's newest, however far ahead, is not its own: the clock's)
        mine, e, _ = await refused(ends_node([4], newest), "x")
        assert mine < e < ahead
        # (a conflict is no fence: the clock's, and no node is asked)
        mine, e, n = await refused(ends_node([2], newest), "w")
        assert mine < e < ahead
        assert "ends" not in [json.loads(b)["op"] for b in n.of(codec.K_CONTROL)]
        # (no node answers ends: the clock's)
        mine, e, _ = await refused(ends_node([4], None), "w")
        assert mine < e < ahead

    run(go)


def test_r18_the_newest_is_the_largest_of_the_nodes_that_answer() -> None:
    """Of the stream's nodes, those that answer Control::Ends count: the largest newest of the
    writer among them; a node whose answer is an error is passed over."""
    ahead = codec.U64 // 2

    async def go() -> None:
        ns = await nodes(3)
        ends = [[["w", ahead]], None, [["w", ahead + 5], ["v", codec.U64 - 1]]]

        def on(i: int) -> Callable[[FakeNode, int, bytes], Reply]:
            def h(n: FakeNode, k: int, body: bytes) -> Reply:
                if k != codec.K_CONTROL:
                    return [ack(4)]
                if json.loads(body)["op"] == "nodes":
                    return [
                        ctl(
                            {
                                "op": "nodes",
                                "nodes": [{"id": j, "domain": "", "addr": x.addr} for j, x in enumerate(ns)],
                            }
                        )
                    ]
                e = ends[i]
                return [(codec.K_ERROR, b"no")] if e is None else [ctl({"op": "ends", "ends": [], "newest": e})]

            return h

        for i, n in enumerate(ns):
            n.handler = on(i)
        async with client(ns) as c:
            p = c.producer("s", "w")
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.Refused):
                await p.sync()
            assert p.epoch == ahead + 6
            for n in ns:
                assert [json.loads(b)["op"] for b in n.of(codec.K_CONTROL)].count("ends") == 1

    run(go)


def test_r18_answers_to_ends_that_do_not_read_name_no_epoch() -> None:
    """An answer to Control::Ends that does not read (another kind, bytes that are no JSON, no
    list of newest, entries that are not [writer, u64]) names no epoch: the clock's. Nor does a
    stream whose nodes none names: no node is asked."""
    big = codec.U64 // 2

    async def go() -> None:
        answers: list[list[tuple[int, bytes]]] = [
            [ack(0)],
            [(codec.K_CONTROL_RESP, b"{not json")],
            [ctl({"op": "committed"})],
            [ctl({"op": "ends", "ends": [], "newest": "w"})],
            [
                ctl(
                    {
                        "op": "ends",
                        "ends": [],
                        "newest": [["w", codec.U64 + 1], ["w", -1], ["w", True], ["w"], "w", ["w", "9"]],
                    }
                )
            ],
        ]
        ns = await nodes(len(answers))

        def on(i: int) -> Callable[[FakeNode, int, bytes], Reply]:
            def h(n: FakeNode, k: int, body: bytes) -> Reply:
                if k != codec.K_CONTROL:
                    return [ack(4)]
                if json.loads(body)["op"] == "nodes":
                    return [
                        ctl(
                            {
                                "op": "nodes",
                                "nodes": [{"id": j, "domain": "", "addr": x.addr} for j, x in enumerate(ns)],
                            }
                        )
                    ]
                return answers[i]

            return h

        for i, n in enumerate(ns):
            n.handler = on(i)
        async with client(ns) as c:
            p = c.producer("s", "w")
            mine = p.epoch
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.Refused):
                await p.sync()
            assert mine < p.epoch < big
            assert all(n.of(codec.K_CONTROL) for n in ns)
        # (no node says where the stream is: none asked for ends)
        [n] = await nodes(1, lambda n, k, b: [ack(4)] if k != codec.K_CONTROL else acks_ok(n, k, b))
        async with client([n]) as c:
            p = c.producer("s", "w")
            mine = p.epoch
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.Refused):
                await p.sync()
            assert mine < p.epoch < big
            assert "ends" not in [json.loads(b)["op"] for b in n.of(codec.K_CONTROL)]

    run(go)


def test_r18_rejected_after_an_unknown_attempt_still_goes_past_the_newest() -> None:
    """A batch an attempt of unknown outcome went before, then refused Rejected, is
    OutcomeUnknown to the caller; the fence it met is still the writer's newest, and the producer
    goes past it, as the Rust producer does (or every batch of its next epoch is refused)."""
    ahead = codec.U64 // 2

    async def go() -> None:
        ns = await nodes(2)
        appends = [0]

        def on(i: int) -> Callable[[FakeNode, int, bytes], Reply]:
            def h(n: FakeNode, k: int, body: bytes) -> Reply:
                if k != codec.K_CONTROL:
                    appends[0] += 1  # (the first attempt unknown, the next refused)
                    return [ack(3 if appends[0] == 1 else 4)]
                if json.loads(body)["op"] == "nodes":
                    return [
                        ctl(
                            {
                                "op": "nodes",
                                "nodes": [{"id": j, "domain": "", "addr": x.addr} for j, x in enumerate(ns)],
                            }
                        )
                    ]
                return [ctl({"op": "ends", "ends": [], "newest": [["w", ahead]]})]

            return h

        for i, n in enumerate(ns):
            n.handler = on(i)
        async with client(ns) as c:
            p = c.producer("s", "w")
            p.send(1, b"", b"x")
            await p.flush()
            with pytest.raises(errors.OutcomeUnknown) as e:
                await p.sync()
            assert e.value.refused == "rejected"
            assert (p.epoch, p.next_seq) == (ahead + 1, 0)

    run(go)


def test_r18_a_lookup_cut_short_leaves_the_producer_in_a_new_epoch() -> None:
    """Why: the refused batch and every one after it are gone from the window before the nodes
    are asked for the writer's newest. Cancelled there (or failing), the producer kept its fenced
    epoch and numbered on past the gap. It takes the clock's epoch and 0 first; the lookup only
    raises it, and never raises. And the refusal is still told: a sync that returned after it would
    say that the batch is stored."""

    async def go() -> None:
        hang = ["ends"]  # (the request of the lookup that hangs)

        def on(n: FakeNode, k: int, body: bytes) -> Reply:
            if k != codec.K_CONTROL:
                return [ack(4)]
            if json.loads(body)["op"] == "nodes":
                n.state = (n.state or 0) + 1
                if n.state > 1 and hang[0] == "nodes":
                    return HANG
                return [ctl({"op": "nodes", "nodes": [{"id": 0, "domain": "", "addr": ""}]})]
            return HANG

        [n] = await nodes(1, on)
        async with client([n], rpc_timeout=30) as c:
            p = c.producer("s", "w")
            old = p.epoch
            p.send(1, b"", b"x")
            await p.flush()
            t = asyncio.create_task(p.sync())
            while not any(json.loads(b)["op"] == "ends" for b in n.of(codec.K_CONTROL)):
                await asyncio.sleep(0.01)
            t.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t
            assert p.in_flight == 0 and p.epoch > old and p.next_seq == 0
            # (nobody was told yet that the batch is refused: the next call says so, once)
            p.send(2, b"", b"y")
            n.handler = acks_ok
            with pytest.raises(errors.Refused):
                await p.sync()
            await p.sync()
            assert codec.decode_batch(n.of(codec.K_APPEND)[-1][1:]).first_seq == 0
        n.handler = on
        # (the client closed under the lookup: the refusal, and a new epoch all the same)
        n.state, hang[0] = 0, "nodes"
        c = client([n], rpc_timeout=30)
        p = c.producer("s", "w")
        old = p.epoch
        p.send(1, b"", b"x")
        await p.flush()
        t = asyncio.create_task(p.sync())
        while n.state < 2:
            await asyncio.sleep(0.01)
        await c.close()
        with pytest.raises(errors.Refused):
            await t
        assert p.in_flight == 0 and p.epoch > old and p.next_seq == 0

    run(go)


# ---- reads ----


def batches(*bs: bytes) -> bytes:
    return b"".join(len(b).to_bytes(4, "little") + b for b in bs)


def batch(first: int, n: int, w: str = "w", e: int = 1) -> bytes:
    return codec.encode_batch("s", w, e, first, [EventIn(first + i, b"", f"e{first + i}".encode()) for i in range(n)])


def reader(store: list[bytes], named: tuple[str, ...] = ()) -> Callable[[FakeNode, int, bytes], Reply]:
    """A node holding `store`'s batches: a read answers those its cursor has not passed."""

    def on(n: FakeNode, k: int, body: bytes) -> Reply:
        req = json.loads(body)
        op = req.get("op")
        if op == "read_cursor":
            cur = Cursor.from_json(req["cursor"])
            out = [b for b in store if codec.decode_batch(b).first_seq + codec.decode_batch(b).count > cur.get("w", 1)]
            if req.get("times"):
                return [(codec.K_TIMED_BATCHES, len(out).to_bytes(4, "little") + bytes(8 * len(out)) + batches(*out))]
            return [(codec.K_BATCHES, batches(*out[:1]))]
        if op == "nodes":
            return [ctl({"op": "nodes", "nodes": [{"addr": a} for a in named]})]
        if op == "position":
            return [ctl((n.state or {}).get(req["group"]) or {"op": "cursor", "cursor": None})]
        if op == "commit":
            n.state = n.state or {}
            n.state[req["group"]] = {"op": "cursor", "cursor": req["cursor"], "generation": req.get("generation", 0)}
            return [ctl({"op": "committed"})]
        if op == "cursor_at":
            return [ctl({"op": "cursor", "cursor": [["w", 1, 9 if req["time_ms"] == codec.U64 else 2]]})]
        return [(codec.K_ERROR, b"no")]

    return on


@pytest.mark.parametrize(
    "behind",
    [
        {"cursor": []},
        {"cursor": [["a", 1, 2]]},
        None,
        # (one that lacks what others logged since, and one whose retention took it)
        {"cursor": [["a", 1, 9], ["b", 1, 3]], "gaps": [["a", 1, 7]]},
        {"cursor": [["a", 1, 9], ["b", 1, 3]], "taken": [["a", 1, 9]]},
    ],
)
def test_a_reader_starts_past_what_a_node_behind_missed(behind: dict[str, Any] | None) -> None:
    """Why (crates/models/src/start_time.rs, MC_start_one_node): a node that holds nothing of the
    stream, or not its last batches, answers a time with less than the others, and a reader that
    asked it alone read events logged before that time. Enough of the stream's nodes are asked and
    the furthest taken, wherever the node behind is, for the end too, those the client was not
    given learnt where the nodes name them; with too few that answer, opening fails rather than
    starting anywhere."""
    held = [["a", 1, 7], ["b", 1, 3]]
    whole = {"cursor": held}

    async def go() -> None:
        ns: list[FakeNode] = []
        said = True

        def on(at: dict[str, Any] | None) -> Callable[[FakeNode, int, bytes], Reply]:
            def answer(_n: FakeNode, _kind: int, body: bytes) -> Reply:
                if json.loads(body)["op"] == "nodes":
                    if not said:
                        return [ctl({"op": "nodes", "nodes": []})]
                    return [
                        ctl(
                            {
                                "op": "nodes",
                                "nodes": [{"id": i, "domain": "", "addr": m.addr} for i, m in enumerate(ns)],
                            }
                        )
                    ]
                return [(codec.K_ERROR, b"no")] if at is None else [ctl({"op": "cursor", **at})]

            return answer

        for i in range(3):
            ns[:] = [(await nodes(1, on(behind if k == i else whole)))[0] for k in range(3)]
            async with client(ns) as c:
                for start in (Start.TIME, Start.END):
                    r = await c.consumer("s", None, start, time_ms=5)
                    assert r.cursor.to_json() == held, f"node {i} behind"
            # (no node says where the stream is: an error)
            said = False
            async with client(ns) as c:
                with pytest.raises(errors.TransportError, match="where a reader of s starts"):
                    await c.consumer("s", None, Start.TIME, time_ms=5)
            said = True
            # (one address of three is enough: the others are learnt at the addresses the nodes
            # name, and asked, Rust's MeshClient::node_at)
            async with client(ns[(i + 1) % 3 : (i + 1) % 3 + 1]) as c:
                r = await c.consumer("s", None, Start.TIME, time_ms=5)
                assert r.cursor.to_json() == held, f"node {i} behind, one given"
            # (a client given two of the stream's three nodes asks the third too, where one fails)
            async with client(ns[:2]) as c:
                r = await c.consumer("s", None, Start.TIME, time_ms=5)
                assert r.cursor.to_json() == held, f"node {i} behind, two given"
        # (a refusal is told as one: a caller does not try again)
        for bad, err in ((None, errors.RemoteError), ({"cursor": 7}, errors.ProtocolError)):
            ns[:] = [(await nodes(1, on(whole if k == 0 else bad)))[0] for k in range(3)]
            async with client(ns) as c:
                with pytest.raises(err):
                    await c.consumer("s", None, Start.TIME, time_ms=5)

    run(go)


def test_r11_consumer_reads_from_enough_nodes() -> None:
    async def go() -> None:
        store = [batch(0, 2), batch(2, 3)]
        ns = await nodes(3, reader(store))
        async with client(ns) as c:
            r = await c.consumer("s")
            got = []
            while evs := await r.poll(1 << 20):
                got += [e.payload for e in evs]
            assert got == [b"e0", b"e1", b"e2", b"e3", b"e4"] and r.cursor.get("w", 1) == 5
            # caught up only when enough nodes say so: one down of three is enough still
            await ns[0].stop()
            assert await r.poll() == []
            await ns[1].stop()
            with pytest.raises(errors.TransportError, match="needs 2 nodes"):
                await r.poll()
            r2 = c.consumer_at("s", Cursor([("w", 1, 3)]))
            assert [e.seq for e in await r2.poll()] == [3, 4]
            with pytest.raises(errors.InvalidArgument):
                await r2.commit()
            big = Cursor([(f"w{i}", 1, 0) for i in range(4097)])
            with pytest.raises(errors.InvalidArgument):
                await c.consumer_at("s", big).poll()

    run(go)


def test_consumer_skips_batches_it_has_passed() -> None:
    async def go() -> None:
        # (a node that answers a batch the cursor is past, then the next: read on)
        store = [batch(0, 2), batch(2, 1)]
        calls = {"n": 0}

        def on(n: FakeNode, k: int, body: bytes) -> Reply:
            req = json.loads(body)
            if req["op"] != "read_cursor":
                return [ctl({"op": "nodes", "nodes": []})]
            calls["n"] += 1
            return [(codec.K_BATCHES, batches(store[0] if calls["n"] == 1 else store[1]))]

        [n] = await nodes(1, on)
        async with client([n]) as c:
            r = c.consumer_at("s", Cursor([("w", 1, 2)]))
            assert [e.seq for e in await r.poll()] == [2]

    run(go)


def test_consumer_starts_and_groups() -> None:
    async def go() -> None:
        ns = await nodes(1, reader([batch(0, 5)], ("",)))
        async with client(ns) as c:
            assert await c.position("s", "g") is None
            r = await c.consumer("s", "g", Start.COMMITTED_OR_BEGINNING)
            await r.poll()
            await r.commit()
            assert (await c.position("s", "g")) == Cursor([("w", 1, 5)])
            r = await c.consumer("s", "g", Start.COMMITTED_OR_END)
            assert r.cursor.get("w", 1) == 5
            r = await c.consumer("s", "h", Start.COMMITTED_OR_END)
            assert r.cursor.get("w", 1) == 9
            r = await c.consumer("s", None, Start.END)
            assert r.cursor.get("w", 1) == 9
            r = await c.consumer("s", None, Start.TIME, time_ms=5)
            assert r.cursor.get("w", 1) == 2
            with pytest.raises(errors.InvalidArgument):
                await c.consumer("s", None, Start.COMMITTED_OR_BEGINNING)
            r = await c.consumer("s", "g2")
            await r.poll()
            await r.commit()  # (asks the generation first)
            await c.rewind("s", "g", Cursor([("w", 1, 1)]))
            assert ns[0].state["g"]["generation"] == 1
            await c.rewind("s", "g", None)
            assert ns[0].state["g"]["generation"] == 2 and ns[0].state["g"]["cursor"] == []

    run(go)


def test_a_reopen_reads_the_position_of_one_node_the_first_that_answers() -> None:
    """Why: a node of a cell answers a position once it has applied all that the leader had
    committed when it was asked (a barrier), so one answer holds every commit acknowledged before
    it, whichever node took it. A reopen (``position``, ``Start.COMMITTED_*``) reads one node, the
    first that answers, where the mesh read n - 1 of n and joined them. A node down is passed
    over, and the commit after goes under the generation that node said; with none answering, the
    reopen fails."""

    async def go() -> None:
        asked: list[FakeNode] = []

        def answer(n: FakeNode, k: int, b: bytes) -> Reply:
            d = json.loads(b)
            if d.get("op") == "position":
                asked.append(n)
                return [ctl({"op": "cursor", "cursor": [["w", 1, 18]], "generation": 2})]
            if d.get("op") == "commit":
                return [ctl({"op": "committed"})]
            return [ctl({"op": "nodes", "nodes": []})]

        down = await FakeNode().start()
        await down.stop()
        ns = [down, *await nodes(2, answer)]
        async with client(ns) as c:
            for _ in range(3):
                asked.clear()
                r = await c.consumer("s", "g", Start.COMMITTED_OR_BEGINNING)
                assert r.cursor == Cursor([("w", 1, 18)])
                assert await c.position("s", "g") == Cursor([("w", 1, 18)])
                assert asked == [ns[1], ns[1]], "one node, twice"
            await r.commit()
            commits = [json.loads(b) for b in ns[1].of(codec.K_CONTROL) if json.loads(b)["op"] == "commit"]
            assert [d.get("generation") for d in commits] == [2]
        async with client([down, down]) as c:
            with pytest.raises(errors.TransportError):
                await c.position("s", "g")
        ns = await nodes(1, lambda n, k, b: [ctl({"op": "cursor", "cursor": [[1, 2]]})])
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.position("x", "g")
        ns = await nodes(1, lambda n, k, b: HANG)
        async with client(ns) as c:
            with pytest.raises(errors.TransportError):
                await c.position("x", "g")
        ns = await nodes(1, lambda n, k, b: [ctl({"op": "nope"})])
        async with client(ns) as c:
            with pytest.raises(errors.Leader0Error):
                await c.rewind("x", "g", None)

    run(go)


def test_reads_refuse_answers_that_do_not_read() -> None:
    async def go() -> None:
        ns = await nodes(
            1,
            lambda n, k, b: (
                [(codec.K_BATCHES, b"\x05\x00")]
                if b"read_cursor" in b
                else [ctl({"op": "nodes", "nodes": [{"addr": ""}]})]
            ),
        )
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.consumer_at("s", None).poll()
        ns = await nodes(
            1,
            lambda n, k, b: (
                [(codec.K_ACK, b"")] if b"read_cursor" in b else [ctl({"op": "nodes", "nodes": [{"addr": ""}]})]
            ),
        )
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.consumer_at("s", None).poll()
        ns = await nodes(
            1,
            lambda n, k, b: (
                [(codec.K_CONTROL_RESP, b"{")] if b"cursor_at" in b else [ctl({"op": "nodes", "nodes": [{"addr": ""}]})]
            ),
        )
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.consumer("s", None, Start.END)
        ns = await nodes(
            1,
            lambda n, k, b: (
                [ctl({"op": "cursor", "cursor": 3})]
                if b"cursor_at" in b
                else [ctl({"op": "nodes", "nodes": [{"addr": ""}]})]
            ),
        )
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.consumer("s", None, Start.END)

    run(go)


# ---- tails ----


def subscriber(pushes: list[bytes], die: bool = False) -> Callable[[FakeNode, int, bytes], Reply]:
    def on(n: FakeNode, k: int, body: bytes) -> Reply:
        if k == codec.K_SUBSCRIBE:
            out: list[tuple[int, bytes]] = [(codec.K_PUSH, b"")] + [(codec.K_PUSH, p) for p in pushes]
            return out + ([(codec.K_ERROR, b"bye")] if die else [])
        return acks_ok(n, k, body)

    return on


def test_tail_takes_pushes_past_its_cursor_and_ends_on_an_error() -> None:
    async def go() -> None:
        [n] = await nodes(1, subscriber([batch(0, 2), batch(1, 2), batch(3, 1)], die=True))
        async with client([n]) as c:
            t = await c.tail("s", Cursor())
            got = []
            with pytest.raises(errors.RemoteError, match="bye"):
                while True:
                    got += [e.seq for e in await t.next(2)]
            assert got == [0, 1, 2, 3] and t.cursor.get("w", 1) == 4
            with pytest.raises(errors.Closed):
                await t.next()
            await t.close()
            sub = json.loads(n.of(codec.K_SUBSCRIBE)[0])
            assert sub == {"stream": "s", "cursor": []}

    run(go)


def test_tail_waits_and_times_out_open() -> None:
    async def go() -> None:
        [n] = await nodes(1, subscriber([]))
        async with client([n]) as c:
            t = await c.tail("s")
            assert await t.next(0.1) == []
            async with t:
                pass
            with pytest.raises(errors.Closed):
                await t.next(0.1)

    run(go)


def test_tail_refused_goes_to_the_next_node() -> None:
    async def go() -> None:
        ns = await nodes(2, subscriber([batch(0, 1)]))
        async with client(ns) as c:
            ns[c._first()].handler = lambda n, k, b: [(codec.K_ERROR, b"not here")]
            t = await c.tail("s")
            assert [e.seq for e in await t.next(2)] == [0]
            for n in ns:
                n.handler = lambda n, k, b: [(codec.K_ERROR, b"not here")]
            with pytest.raises(errors.RemoteError, match="not here"):
                await c.tail("s")
            ns[0].handler = ns[1].handler = subscriber([b"garbage"])
            t = await c.tail("s")
            with pytest.raises(errors.ProtocolError):
                await t.next(2)
            ns[0].handler = ns[1].handler = lambda n, k, b: (
                [(codec.K_PUSH, b""), (codec.K_PUSH, batch(0, 1))] if k == codec.K_SUBSCRIBE else CLOSE
            )
            t = await c.tail("s")
            await t.next(2)
            await ns[0].stop()
            await ns[1].stop()
            with pytest.raises(errors.TransportError):
                await t.next(2)

    run(go)


# ---- streams ----


def test_streams_list_pages() -> None:
    async def go() -> None:
        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            req = json.loads(b)
            if req["after"] == "":
                return [ctl({"op": "streams", "names": ["a", "b"], "more": True})]
            return [ctl({"op": "streams", "names": ["c"], "more": False})]

        ns = await nodes(1, on)
        async with client(ns) as c:
            assert await c.streams("") == ["a", "b", "c"]
        ns = await nodes(1, lambda n, k, b: [ctl({"op": "streams", "names": [1]})])
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.streams()

    run(go)


def deleter(state: dict[str, Any]) -> Callable[[FakeNode, int, bytes], Reply]:
    def on(n: FakeNode, k: int, b: bytes) -> Reply:
        req = json.loads(b)
        if req["op"] == "floor":
            return [ctl({"op": "deleted", "epoch": state["floor"]})]
        if req["op"] == "delete":
            state["deletes"] += 1
            if state.get("apply_silently"):
                state["floor"] = 77
                return HANG
            if state.get("hang"):
                return HANG
            state["floor"] = 77
            return [ctl({"op": "deleted", "epoch": 77})]
        return [ctl({"op": "nodes", "nodes": []})]

    return on


def test_r6_delete_rule() -> None:
    async def go() -> None:
        st: dict[str, Any] = {"floor": 5, "deletes": 0}
        ns = await nodes(3, deleter(st))
        async with client(ns) as c:
            assert await c.deleted_below("s") == 5
            assert await c.delete("s") == 77 and st["deletes"] == 1
            assert await c.deleted_below("s") == 77
            # unanswered, the floor risen: it took effect
            st.update(floor=5, apply_silently=True)
            assert await c.delete("s") == 77 and st["deletes"] == 2
            # unanswered, the floor where it was: outcome unknown, sent to one node only
            st.update(floor=5, apply_silently=False, hang=True)
            with pytest.raises(errors.OutcomeUnknown, match="deleted below 5"):
                await c.delete("s")
            assert st["deletes"] == 3
            # its node cannot be dialled: the next is sent it
            st.update(hang=False)
            await ns[c._first()].stop()
            assert await c.delete("s") == 77 and st["deletes"] == 4
        # no node can be dialled: not sent
        for n in ns:
            await n.stop()
        async with client(ns) as c:
            with pytest.raises(errors.NotSent):
                await c.delete("s")
        ns = await nodes(1, lambda n, k, b: [ctl({"op": "deleted"})])
        async with client(ns) as c:
            with pytest.raises(errors.ProtocolError):
                await c.delete("s")
        ns = await nodes(
            1, lambda n, k, b: [(codec.K_ERROR, b"no")] if b"delete" in b else [ctl({"op": "deleted", "epoch": 1})]
        )
        async with client(ns) as c:
            with pytest.raises(errors.RemoteError):
                await c.delete("s")

    run(go)


def test_latest_merges_enough_nodes() -> None:
    async def go() -> None:
        ns = await nodes(3)
        answers = [
            {
                "op": "latest",
                "entries": [[[1], [9]], [[2], [1]]],
                "order": [[5, "w", 1, 1], [5, "w", 1, 1]],
                "floor": 0,
            },
            {"op": "latest", "entries": [[[1], [3]]], "order": [[6, "w", 1, 2]], "floor": 0},
            {"op": "latest", "entries": [], "order": [], "floor": 0},
        ]
        async with client(ns) as c:
            at = c._first()
            for i in range(3):
                ns[(at + i) % 3].handler = lambda n, k, b, a=answers[i]: (
                    [ctl({"op": "nodes", "nodes": []})] if b"nodes" in b else [ctl(a)]
                )  # type: ignore[misc]
            assert await c.latest("s") == [(b"\x01", b"\x03"), (b"\x02", b"\x01")]
            await ns[at].stop()
            await ns[(at + 1) % 3].stop()
            with pytest.raises(errors.TransportError):
                await c.latest("s")

    run(go)


# ---- owners ----


def owner_node(n: FakeNode, k: int, b: bytes) -> Reply:
    if k != codec.K_OWNER:
        return acks_ok(n, k, b)
    hl = int.from_bytes(b[:4], "little")
    head, tail = json.loads(b[4 : 4 + hl]), b[4 + hl :]
    op, st = head["op"], n.state
    if op == "claim":
        if st == "fenced":
            return [owner({"is": "refused", "code": "fenced", "at": 99, "why": "newer"})]
        return [owner({"is": "claimed", "epoch": head["epoch"], "len": 5, "ckpt": None})]
    if op == "append":
        if st in ("fenced", "unknown", "seq", "reclaim"):
            code = {"fenced": "fenced", "unknown": "unknown", "seq": "seq_mismatch", "reclaim": "reclaim"}[st]
            return [owner({"is": "refused", "code": code, "at": 3, "why": code})]
        if st == "hang":
            return HANG
        bt = codec.decode_batch(tail)
        assert bt.writer == "__owner" and bt.first_seq == head["expect"]
        return [owner({"is": "stored", "seq": head["expect"]})]
    if op == "read":
        if st == "empty":
            return [owner({"is": "events"})]
        return [owner({"is": "events"}, codec.encode_batch("s", "__owner", 7, 0, [EventIn(1, b"", b"a0")]))]
    if op == "control":
        if st == "empty":
            return [owner({"is": "control", "ckpt": None, "handoff": None})]
        return [owner({"is": "control", "ckpt": [6, {"n": [1, "x"]}], "handoff": [7, 7, "b", "bye"]})]
    if op == "current":
        return [owner({"is": "current", "owns": True})]
    return [owner({"is": "what"})]


def fencing_owner_node(ahead: int, always: bool, claims: list[int]) -> Callable[[FakeNode, int, bytes], Reply]:
    """A node that refuses a claim below ``ahead`` (or every claim) Fenced(ahead), as a node an
    owner with a clock ahead fenced does, and takes any other; the epochs claimed go to ``claims``."""

    def handler(n: FakeNode, k: int, b: bytes) -> Reply:
        if k != codec.K_OWNER:
            return acks_ok(n, k, b)
        hl = int.from_bytes(b[:4], "little")
        head = json.loads(b[4 : 4 + hl])
        claims.append(head["epoch"])
        if always or head["epoch"] < ahead:
            return [owner({"is": "refused", "code": "fenced", "at": ahead, "why": "newer"})]
        return [owner({"is": "claimed", "epoch": head["epoch"], "len": 0, "ckpt": None})]

    return handler


def lossy_fencing_owner_node(ahead: int, claims: list[int]) -> Callable[[FakeNode, int, bytes], Reply]:
    """A node whose fence is ``ahead``: it refuses an epoch at or below its fence, Fenced(fence),
    and takes any other (the fence rises to it); the claim at ``ahead + 1`` is taken and its
    answer lost (the connection closed). The epochs claimed go to ``claims``."""
    fence = [ahead]

    def handler(n: FakeNode, k: int, b: bytes) -> Reply:
        if k != codec.K_OWNER:
            return acks_ok(n, k, b)
        hl = int.from_bytes(b[:4], "little")
        epoch = json.loads(b[4 : 4 + hl])["epoch"]
        claims.append(epoch)
        if epoch <= fence[0]:
            return [owner({"is": "refused", "code": "fenced", "at": fence[0], "why": "newer"})]
        fence[0] = epoch
        if epoch == ahead + 1:
            return CLOSE
        return [owner({"is": "claimed", "epoch": epoch, "len": 0, "ckpt": None})]

    return handler


def test_a_claim_retried_after_the_fence_is_newer_than_the_lost_claim() -> None:
    """Why: the claim past a fence may be taken by the nodes and its answer lost; the transport
    retry at the bare clock (below it) is then refused Fenced(that claim's own epoch), and with
    the fenced retry used, ``own`` gave up with no other owner. A retried claim is newer than the
    lost one: max(clock, epoch + 1) (crates/models/src/owner_rpc.rs, Claim)."""

    async def go() -> None:
        ahead = codec.U64 // 2
        claims: list[int] = []
        ns = [await FakeNode(lossy_fencing_owner_node(ahead, claims)).start() for _ in range(2)]
        async with client(ns) as c:
            o = await c.own("s")
            assert len(claims) == 3 and claims[1] == ahead + 1 and claims[0] < ahead, claims
            assert claims[2] > ahead + 1 and o.epoch == claims[2], claims

    run(go)


def test_an_owner_fenced_above_its_clock_claims_again_past_the_fence() -> None:
    """Why: an owner whose clock ran ahead fenced the nodes past what the clock of the owner after
    it reads, and every claim of the later one was refused until its clock caught up. Refused
    Fenced(f) at an epoch below f, ``own`` claims again, once, at max(clock, f + 1) (the
    OwnedClockAhead model in crates/models/src/owned.rs, past_fence). A fence below the epoch
    claimed (a node does not say it) is not claimed past, and a second refusal is the answer too."""

    async def go() -> None:
        ahead = codec.U64 // 2
        claims: list[int] = []
        [n] = await nodes(1, fencing_owner_node(ahead, False, claims))
        async with client([n]) as c:
            o = await c.own("s")
            assert o.epoch == ahead + 1
            assert len(claims) == 2 and claims[1] == ahead + 1 and claims[0] < ahead, claims
        # fenced again at the second claim: the answer, after exactly two claims
        claims = []
        [n] = await nodes(1, fencing_owner_node(codec.U64, True, claims))
        async with client([n]) as c:
            with pytest.raises(errors.OwnerRefused) as r:
                await c.own("s")
            assert (r.value.reason, r.value.epoch) == ("fenced", codec.U64)
            assert len(claims) == 2
        # a fence below the epoch claimed (a node does not say it): not claimed past
        claims = []
        [n] = await nodes(1, fencing_owner_node(9, True, claims))
        async with client([n]) as c:
            with pytest.raises(errors.OwnerRefused):
                await c.own("s")
            assert len(claims) == 1

    run(go)


def test_owner_appends_checkpoints_handoffs_reads() -> None:
    async def go() -> None:
        ns = await nodes(3, owner_node)
        async with client(ns) as c:
            o = await c.own("s")
            assert o.len == 5 and o.checkpoint_seq is None and o.epoch > 0
            assert await o.append([OwnedEvent(1, b"a"), OwnedEvent(2, b"b")]) == 5 and o.len == 7
            assert await o.checkpoint(3, {"pos": 7}) == 7 and o.checkpoint_seq == 7
            assert await o.handoff(4, "b", "bye") == 8
            heads = [json.loads(b[4 : 4 + int.from_bytes(b[:4], "little")]) for n in ns for b in n.of(codec.K_OWNER)]
            ck = [h for h in heads if h.get("ckpt") is True]
            assert len(ck) == 1 and ck[0]["expect"] == 7
            assert [e.payload for e in await o.read(0)] == [b"a0"]
            assert await o.read_checkpoint() == (6, {"n": [1, "x"]})
            h = await o.last_handoff()
            assert h is not None and (h.seq, h.from_epoch, h.to, h.note) == (7, 7, "b", "bye")
            await o.told()
            for n in ns:
                n.state = "empty"
            assert await o.read(0) == [] and await o.read_checkpoint() is None and await o.last_handoff() is None
            with pytest.raises(errors.InvalidArgument):
                await o.checkpoint(1, {1, 2})

    run(go)


def test_r7_r8_owner_refusals_and_outcomes() -> None:
    async def go() -> None:
        ns = await nodes(1, owner_node)
        async with client(ns) as c:
            ns[0].state = "fenced"
            with pytest.raises(errors.OwnerRefused) as r:
                await c.takeover("s", 5)
            assert (r.value.reason, r.value.kind, r.value.epoch) == ("fenced", "fenced", 99)
            with pytest.raises(errors.OwnerRefused):
                await c.own("s")
            ns[0].state = None
            o = await c.takeover("s", 5)
            ns[0].state = "fenced"
            with pytest.raises(errors.OwnerRefused):
                await o.append([OwnedEvent(1, b"x")])
            ns[0].state = "seq"
            with pytest.raises(errors.OwnerAnswer) as a:
                await o.append([OwnedEvent(1, b"x")])
            assert a.value.code == "seq_mismatch" and a.value.at == 3 and not isinstance(a.value, errors.Reclaim)
            ns[0].state = "reclaim"
            with pytest.raises(errors.Reclaim) as rc:
                await o.append([OwnedEvent(1, b"x")])
            assert rc.value.code == "reclaim"
            # (refused: not poisoned)
            ns[0].state = None
            await o.append([OwnedEvent(1, b"x")])
            # answered unknown: outcome unknown, and every append after it till a takeover
            ns[0].state = "unknown"
            with pytest.raises(errors.OutcomeUnknown):
                await o.append([OwnedEvent(1, b"x")])
            ns[0].state = None
            with pytest.raises(errors.OutcomeUnknown, match="take over again"):
                await o.append([OwnedEvent(1, b"x")])
            # taken and not answered: outcome unknown
            o = await c.takeover("s", 6)
            ns[0].state = "hang"
            with pytest.raises(errors.OutcomeUnknown):
                await o.append([OwnedEvent(1, b"x")])
            # its node down, and no other: not sent, and not poisoned
            o = await c.takeover("s", 7)
            await ns[0].stop()
            with pytest.raises(errors.NotSent):
                await o.append([OwnedEvent(1, b"x")])
            with pytest.raises(errors.NotSent):
                await c.own("s")

    run(go)


def test_r8_owner_goes_to_the_next_node_when_its_own_cannot_be_dialled() -> None:
    async def go() -> None:
        ns = await nodes(2, owner_node)
        async with client(ns) as c:
            first = c._first()
            await ns[first].stop()
            o = await c.own("s")
            assert await o.append([OwnedEvent(1, b"x")]) == 5
            ns[1 - first].state = "what"
            ns[1 - first].handler = lambda n, k, b: [owner({"is": "what"})]
            with pytest.raises(errors.ProtocolError):
                await o.append([OwnedEvent(1, b"x")])
            ns[1 - first].handler = lambda n, k, b: [(codec.K_OWNER, b"\x01")]
            with pytest.raises(errors.ProtocolError):
                await o.read_checkpoint()

    run(go)


# ---- follows ----


def follower(state: dict[str, Any]) -> Callable[[FakeNode, int, bytes], Reply]:
    def on(n: FakeNode, k: int, body: bytes) -> Reply:
        if k != codec.K_SUBSCRIBE_MANY:
            return acks_ok(n, k, body)
        req = json.loads(body)
        out: list[tuple[int, bytes]] = [
            ctl(
                {
                    "added": req.get("add", []),
                    "removed": req.get("remove", []),
                    "refused": [["bad", "no"]] if "bad" in req.get("add", []) else [],
                }
            )
        ]
        for s in req.get("add", []):
            if s != "bad":
                out.append((codec.K_PUSH, codec.encode_batch(s, "w", 1, 0, [EventIn(1, b"", s.encode())])))
        if state.get("die"):
            out.append((codec.K_ERROR, b"gone"))
        return out

    return on


def test_follow_a_set_and_change_it() -> None:
    async def go() -> None:
        st: dict[str, Any] = {}
        ns = await nodes(2, follower(st))
        async with client(ns) as c:
            names = [f"f{i}" for i in range(6)]
            f = await c.follow(names[:3])
            added: list[str] = []
            seen: list[bytes] = []
            while len(seen) < 3 or len(added) < 3:
                x = await f.next(2)
                if isinstance(x, Changed):
                    added += x.added
                elif x:
                    seen += [e.payload for e in x]
            assert sorted(added) == names[:3] and sorted(seen) == [n.encode() for n in names[:3]]
            assert f.members == sorted(names[:3])
            await f.change(add=names[3:] + ["bad"], remove=[names[0], "unknown"])
            removed: list[str] = []
            refused: list[tuple[str, str]] = []
            while len(removed) < 1 or len(added) < 6:
                x = await f.next(2)
                if isinstance(x, Changed):
                    added += x.added
                    removed += x.removed
                    refused += x.refused
            assert names[0] in removed and ("bad", "no") in refused
            assert f.members == sorted(names[1:] + ["bad"]) or f.members == sorted(names[1:])
            with pytest.raises(errors.InvalidArgument):
                await f.change(add=[""])
            await f.close()
            with pytest.raises(errors.Closed):
                await f.next(0.1)
            with pytest.raises(errors.Closed):
                await f.change(add=["x"])
            # an empty set: one part, a change fills it
            f = await c.follow([])
            assert await f.next(2) == Changed()
            await f.change(add=["g"])
            x = await f.next(2)
            assert isinstance(x, Changed) and x.added == ["g"]
            await f.close()
            # a part's node gone: the feed ends
            st["die"] = True
            f = await c.follow(["h"])
            with pytest.raises(errors.RemoteError):
                while True:
                    await f.next(2)
            with pytest.raises(errors.InvalidArgument):
                await c.follow([""])
        for n in ns:
            await n.stop()
        async with client(ns) as c:
            with pytest.raises(errors.TransportError):
                await c.follow(["x"])

    run(go)


def test_follow_refuses_what_does_not_read() -> None:
    async def go() -> None:
        for bad in [
            [(codec.K_PUSH, b"junk")],
            [(codec.K_CONTROL_RESP, b"{")],
            [ctl({"added": 3})],
            [ctl({"refused": [[1]]})],
        ]:
            [n] = await nodes(1, lambda n, k, b, x=bad: x if k == codec.K_SUBSCRIBE_MANY else acks_ok(n, k, b))  # type: ignore[misc]
            async with client([n]) as c:
                f = await c.follow(["a"])
                with pytest.raises(errors.ProtocolError):
                    await f.next(2)

    run(go)


# ---- the sync client ----


def test_sync_client_mirrors_the_async_one() -> None:
    from leader0_client import sync

    loop = asyncio.new_event_loop()
    ns = [loop.run_until_complete(FakeNode(_everything).start()) for _ in range(2)]

    import threading

    t = threading.Thread(target=loop.run_forever, daemon=True)
    t.start()
    try:
        with sync.Client([n.addr for n in ns], "tok", rpc_timeout=0.5, append_deadline=2) as c:
            c.append("s", "w", 1, 0, EV)
            assert c.append_many([BatchIn("s", "w", 1, 1, EV)]) == [None]
            p = c.producer("s", "w")
            p.send(1, b"i", b"x")
            p.put(2, b"k", b"v")
            assert not p.full and p.epoch > 0
            p.flush()
            assert p.in_flight in (0, 1)
            p.sync()
            assert p.next_seq == 2
            p.codec = Codec.NONE
            assert p.codec == Codec.NONE
            r = c.consumer("s", "g")
            assert [e.seq for e in r.poll()] == [0, 1, 2, 3, 4]
            r.commit()
            assert r.cursor.get("w", 1) == 5
            assert c.position("s", "g") is not None
            c.rewind("s", "g", None)
            assert c.consumer_at("s", Cursor([("w", 1, 4)])).poll()[0].seq == 4
            with c.tail("s") as tl:
                assert tl.next(0.05) == [] and tl.cursor == Cursor()
            with c.follow(["a"]) as f:
                assert isinstance(f.next(2), Changed) and f.members == ["a"]
                f.change(remove=["a"])
            assert c.streams() == ["a"] and c.deleted_below("s") == 3 and c.delete("s") == 3
            assert c.latest("s") == []
            o = c.own("s")
            assert o.append([OwnedEvent(1, b"x")]) == 5 and o.len == 6 and o.epoch > 0
            assert o.checkpoint(1, {}) == 6 and o.checkpoint_seq == 6 and o.handoff(1, "b", "n") == 7
            assert o.read(0) and o.read_checkpoint() is not None and o.last_handoff() is not None
            o.told()
            assert c.takeover("s", 9).epoch == 9
    finally:

        async def down() -> None:
            for n in ns:
                await n.stop()
            await asyncio.sleep(0.1)  # (their connections' tasks end)

        asyncio.run_coroutine_threadsafe(down(), loop).result()
        loop.call_soon_threadsafe(loop.stop)
        t.join()
        loop.close()


def _everything(n: FakeNode, k: int, body: bytes) -> Reply:
    if k == codec.K_OWNER:
        return owner_node(n, k, body)
    if k == codec.K_SUBSCRIBE:
        return [(codec.K_PUSH, b"")]
    if k == codec.K_SUBSCRIBE_MANY:
        return follower({})(n, k, body)
    if k != codec.K_CONTROL:
        return acks_ok(n, k, body)
    op = json.loads(body)["op"]
    if op == "streams":
        return [ctl({"op": "streams", "names": ["a"], "more": False})]
    if op in ("floor", "delete"):
        return [ctl({"op": "deleted", "epoch": 3})]
    if op == "latest":
        return [ctl({"op": "latest", "entries": [], "order": [], "floor": 0})]
    return reader([batch(0, 5)])(n, k, body)


# ---- sync sends what send() buffered ----


def test_sync_alone_sends_what_send_buffered() -> None:
    """Rust's and Go's ``sync`` flush first; a caller who sends then syncs must not lose events."""

    async def go() -> None:
        [n] = await nodes(1)
        async with client([n]) as c:
            p = c.producer("s", "w")
            p.send(1, b"id-1", b"x")
            p.put(2, b"k", b"v")
            await p.sync()  # (no flush)
            assert p.in_flight == 0 and p.next_seq == 2
            [body] = n.of(codec.K_APPEND)
            assert [e.key for e in codec.decode_batch(body[1:]).events] == [codec.dedup_key(b"id-1"), b"k"]

    run(go)


def test_blocking_sync_alone_sends_what_send_buffered() -> None:
    import threading

    from leader0_client import sync

    loop = asyncio.new_event_loop()
    n = loop.run_until_complete(FakeNode(acks_ok).start())
    t = threading.Thread(target=loop.run_forever, daemon=True)
    t.start()
    try:
        with sync.Client([n.addr], "tok", rpc_timeout=0.5, append_deadline=2) as c:
            p = c.producer("s", "w")
            p.send(1, b"id-1", b"x")
            p.sync()  # (no flush)
            assert p.next_seq == 1 and len(n.of(codec.K_APPEND)) == 1
    finally:
        asyncio.run_coroutine_threadsafe(n.stop(), loop).result()
        loop.call_soon_threadsafe(loop.stop)
        t.join()
        loop.close()


def test_an_event_sent_while_a_flush_waits_is_kept_for_the_next() -> None:
    """A flush encodes its events, then waits (the stream's nodes, room in the window): an event
    sent meanwhile is not in that batch, so it must stay buffered, not be numbered and dropped."""

    async def slow(n: FakeNode, k: int, body: bytes) -> Reply:
        if k == codec.K_CONTROL:
            await asyncio.sleep(0.2)  # (the stream's nodes, asked by the first flush)
        return acks_ok(n, k, body)

    async def go() -> None:
        [n] = await nodes(1, slow)
        async with client([n]) as c:
            p = c.producer("s", "w")
            p.codec = Codec.NONE
            p.send(1, b"id-1", b"x")
            t = asyncio.create_task(p.sync())
            await asyncio.sleep(0.05)
            p.send(2, b"id-2", b"y")  # (while sync's flush waits)
            await t
            assert p.next_seq == 1
            await p.sync()
            got = [codec.decode_batch(b[1:]) for b in n.of(codec.K_APPEND)]
            assert [(b.first_seq, [e.payload for e in b.events]) for b in got] == [(0, [b"x"]), (1, [b"y"])]
            assert p.next_seq == 2

    run(go)


def test_a_start_whose_node_list_is_refused_raises_that_refusal() -> None:
    async def go() -> None:
        ns = await nodes(1, lambda n, k, b: [(codec.K_ERROR, b"forbidden")])
        async with client(ns) as c:
            with pytest.raises(errors.RemoteError, match="forbidden"):
                await c.consumer("s", None, Start.END)

    run(go)
