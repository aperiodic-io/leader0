"""Where appends go after a node did not settle one."""

from __future__ import annotations

import asyncio
import functools

from leader0_client import BatchIn, codec
from leader0_client.codec import EventIn

from .fakenode import HANG, FakeNode, Reply, ack, acks_ok
from .test_client import client, run


def test_appends_go_on_at_the_node_that_took_the_last_one() -> None:
    """Why: a node cut off from its cluster, which its clients still reach, takes each append and
    answers nothing, or that it does not know, only after its timeout. Appends that begin at it
    must not each wait that out: the node that took one last takes the next."""

    async def body(reply: Reply | str) -> None:
        def cut(node: FakeNode, kind: int, b: bytes) -> Reply | str:
            return reply

        ns = [await FakeNode(cut).start(), await FakeNode(acks_ok).start()]
        c = client(ns)
        stream = next(s for s in "abcdefgh" if c.preferred(s) == 0)
        for i in range(4):
            await c.append(stream, "w", 1, i, [EventIn(1, b"", b"x")])

        def appends() -> int:
            return len(ns[0].of(codec.K_APPEND)) + len(ns[0].of(codec.K_APPEND_MANY))

        assert appends() == 1
        sent = appends()
        many = await c.append_many([BatchIn(stream, "w", 1, 4, [EventIn(1, b"", b"x")])])
        assert many == [None] and appends() == sent, "a frame too"
        p = c.producer(stream, "p")
        for _ in range(2):
            p.send(1, b"", b"x")
            await p.sync()
        assert appends() == sent, "a producer too"
        await c.close()
        for n in ns:
            await n.stop()

    for reply in (HANG, [ack(3)]):
        run(functools.partial(body, reply))


def test_a_producer_leaves_a_node_that_stops_saying_what_became_of_its_batches() -> None:
    """Why: a producer keeps one connection, which a node cut off from its cluster does not close:
    it must leave it for the node that took its batch, and not send what waits back to it. A
    node healthy again is returned to."""

    async def body() -> None:
        cut = False

        def first(node: FakeNode, kind: int, b: bytes) -> Reply | str:
            return [ack(3)] if cut else acks_ok(node, kind, b)

        ns = [await FakeNode(first).start(), await FakeNode(acks_ok).start()]
        c = client(ns)
        stream = next(s for s in "abcdefgh" if c.preferred(s) == 0)
        p = c.producer(stream, "p")

        def count(n: int) -> int:
            return len(ns[n].of(codec.K_APPEND))

        async def put() -> None:
            p.send(1, b"", b"x")
            await p.flush()

        await put()
        await p.sync()
        cut = True
        await put()
        await put()
        await p.sync()
        assert (count(0), count(1)) == (3, 2), "in flight"
        for _ in range(2):
            await put()
            await p.sync()
        assert (count(0), count(1)) == (3, 4), "after"
        cut = False
        c._detours.clear()  # (as once its time is up)
        await put()
        await p.sync()
        assert (count(0), count(1)) == (4, 4), "back"
        await p.close()
        await c.close()
        for n in ns:
            await n.stop()

    run(body)


def test_a_healthy_producer_keeps_sending_when_another_append_leaves_its_node() -> None:
    """Why: a writer's batches leave in sequence and without waiting for each other: one unanswered
    append of some other writer must neither move a producer past its own batches in flight nor
    make it wait for them."""

    async def body() -> None:
        ns = [await FakeNode(acks_ok).start(), await FakeNode(acks_ok).start()]
        c = client(ns)
        stream = next(s for s in "abcdefgh" if c.preferred(s) == 0)
        p = c.producer(stream, "p")
        p.send(1, b"", b"x")
        await p.flush()
        c._detours[0] = (1, asyncio.get_running_loop().time() + 60)
        p.send(1, b"", b"x")
        await p.flush()
        await asyncio.sleep(0.05)
        assert (len(ns[0].of(codec.K_APPEND)), len(ns[1].of(codec.K_APPEND))) == (2, 0)
        await p.sync()
        await p.close()
        await c.close()
        for n in ns:
            await n.stop()

    run(body)


def test_a_producer_that_never_waits_is_not_slowed_to_one_batch_at_a_time() -> None:
    """Why: a producer flushing without waiting keeps batches unanswered all along. One its node
    says it does not know of must not make each later one wait to be settled alone."""

    async def body() -> None:
        ns = [await FakeNode(lambda n, k, b: [ack(3)] if k == codec.K_APPEND else acks_ok(n, k, b)).start()]
        ns.append(await FakeNode(acks_ok).start())
        c = client(ns)
        stream = next(s for s in "abcdefgh" if c.preferred(s) == 0)
        p = c.producer(stream, "p")
        for _ in range(200):
            p.send(1, b"", b"x")
            await p.flush()
        await asyncio.sleep(0.2)
        assert len(ns[0].of(codec.K_APPEND)) == 200
        await p.sync()
        await p.close()
        await c.close()
        for n in ns:
            await n.stop()

    run(body)


def test_a_producer_whose_connection_drops_does_not_overtake_at_another_node() -> None:
    """Why: batches unanswered on a connection that closed are still to be sent: the next one does
    not go to another node ahead of them."""

    async def body() -> None:
        ns = [await FakeNode(lambda n, k, b: HANG).start(), await FakeNode(acks_ok).start()]
        c = client(ns)
        stream = next(s for s in "abcdefgh" if c.preferred(s) == 0)
        p = c.producer(stream, "p")
        for _ in range(3):
            p.send(1, b"", b"x")
            await p.flush()
        await asyncio.sleep(0.05)
        await ns[0].drop_conns()
        await asyncio.sleep(0.05)
        c._detours[0] = (1, asyncio.get_running_loop().time() + 60)
        p.send(1, b"", b"x")
        await p.flush()
        await asyncio.sleep(0.05)
        assert not ns[1].of(codec.K_APPEND), "overtook"
        await p.sync()
        assert len(ns[1].of(codec.K_APPEND)) == 4
        await p.close()
        await c.close()
        for n in ns:
            await n.stop()

    run(body)
