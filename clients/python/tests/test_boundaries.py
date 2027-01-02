"""Tests written from mutation testing's survivors (mutmut): each holds a boundary, an order or a
value a mutant changed without a test noticing. The PR names the survivor each kills."""

from __future__ import annotations

import itertools
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from leader0_client import codec, errors
from leader0_client.codec import EventIn


def test_a_batch_ends_at_u64_at_most() -> None:
    # (a batch's last event is first_seq + count - 1: the nodes and the decoder refuse an end
    # past u64; the encoder let first_seq + count == 2^64 through)
    b = codec.encode_batch("s", "w", codec.U64, codec.U64 - 1, [EventIn(1)])
    d = codec.decode_batch(b)
    assert (d.epoch, d.first_seq, d.count) == (codec.U64, codec.U64 - 1, 1)
    with pytest.raises(errors.InvalidArgument):
        codec.encode_batch("s", "w", 1, codec.U64, [EventIn(1)])
    with pytest.raises(errors.InvalidArgument):
        codec.encode_batch("s", "w", 1, codec.U64 - 1, [EventIn(1), EventIn(2)])


# ---- the codec's bounds ----


def test_a_batch_of_exactly_8_mib_is_written_and_read() -> None:
    # (header 38 bytes, an event's 14, the crc 4: 56 bytes and the payload)
    p = codec.MAX_BATCH_BYTES - 56
    b = codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", bytes(p))])
    assert len(b) == codec.MAX_BATCH_BYTES and codec.decode_batch(b).events[0].payload == bytes(p)
    with pytest.raises(errors.InvalidArgument):
        codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", bytes(p + 1))])


def test_keys_names_counts_and_times_at_their_bounds() -> None:
    b = codec.encode_batch("s" * 255, "w" * 255, 1, 0, [EventIn(codec.U64, bytes(1024), b"x")])
    d = codec.decode_batch(b)
    assert (len(d.stream), len(d.writer), d.events[0].key, d.events[0].time_us) == (255, 255, bytes(1024), codec.U64)
    many = codec.decode_batch(codec.encode_batch("s", "w", 1, 0, [EventIn(i) for i in range(codec.MAX_EVENTS)]))
    assert many.count == codec.MAX_EVENTS and many.events[-1].seq == codec.MAX_EVENTS - 1
    for bad in [
        ("s" * 256, "w", [EventIn(1)]),
        ("s", "w" * 256, [EventIn(1)]),
        ("s", "w", [EventIn(-1)]),
        ("s", "w", [EventIn(codec.U64 + 1)]),
        ("s", "w", [EventIn(1)] * (codec.MAX_EVENTS + 1)),
    ]:
        with pytest.raises(errors.InvalidArgument):
            codec.encode_batch(bad[0], bad[1], 1, 0, bad[2])


@pytest.mark.skipif(not codec.HAS_ZSTD, reason="no zstd module")
def test_a_zstd_batch_holds_32_mib_of_payloads_at_most() -> None:
    # (its block is small: the bound is on what it holds, as every reader's)
    four = 4 * codec.MAX_BATCH_BYTES
    b = codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", bytes(four))], codec.Codec.ZSTD)
    assert len(codec.decode_batch(b).events[0].payload) == four
    with pytest.raises(errors.InvalidArgument):
        codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", bytes(four + 1))], codec.Codec.ZSTD)


def test_lz4_long_runs_far_offsets_and_cut_blocks() -> None:
    from .test_props import lz4_block

    lit = bytes(range(256)) * 300  # (76800 bytes: offsets past one byte, and long literal runs)
    for seqs in [[(lit[:600], 300, 600)], [(lit, 65535, 700)], [(lit[:20], 7, 4)], [(lit[:270], 255, 270 + 255)]]:
        block, raw = lz4_block(seqs, b"end")
        assert codec.lz4_decode(block, len(raw)) == raw
    for cut in [b"\xf0", b"\xf0\xff", b"\x1fa\x01", b"\x10a\x01", b"\x1fa\x01\x00", b"\x10a\x00\x00end"]:
        with pytest.raises(errors.ProtocolError):
            codec.lz4_decode(cut, 64)


def test_zstd_frames_of_every_header_and_block_shape() -> None:
    mg = "28b52ffd"

    def blk(size: int, kind: int, last: int) -> str:
        return ((size << 3) | (kind << 1) | last).to_bytes(3, "little").hex()

    shapes = {
        # single segment, a 1-byte size, an RLE block of 5
        mg + "20" + "05" + blk(5, 1, 1) + "78": 5,
        # two raw blocks
        mg + "20" + "05" + blk(3, 0, 0) + "616263" + blk(2, 0, 1) + "6465": 5,
        # a 2-byte dictionary id, a 4-byte one
        mg + "22" + "0100" + "03" + blk(3, 0, 1) + "616263": 3,
        mg + "23" + "01000000" + "03" + blk(3, 0, 1) + "616263": 3,
        # a window byte and a 4-byte size, an 8-byte size
        mg + "80" + "00" + "03000000" + blk(3, 0, 1) + "616263": 3,
        mg + "c0" + "00" + "0300000000000000" + blk(3, 0, 1) + "616263": 3,
        # a checksum after the last block
        mg + "24" + "03" + blk(3, 0, 1) + "616263" + "00000000": 3,
    }
    for h, size in shapes.items():
        b = bytes.fromhex(h)
        assert codec.zstd_frame_size(b) == (size, len(b)), h
    with pytest.raises(errors.ProtocolError):  # (no size: a window byte and nothing else)
        codec.zstd_frame_size(bytes.fromhex(mg + "00" + "00" + blk(3, 0, 1) + "616263"))


def test_control_events_are_written_as_go_and_rust_write_them() -> None:
    h = codec.encode_control_event(codec.ControlEvent("handoff", from_epoch=7, to="b", note="n"))
    assert h == b'{"from":7,"note":"n","to":"b","type":"handoff"}'
    c = codec.encode_control_event(codec.ControlEvent("checkpoint", state={"pos": 3, "é": [1]}))
    assert c == '{"state":{"pos":3,"é":[1]},"type":"checkpoint"}'.encode()
    assert codec.parse_control_event(b'{"type":"handoff","from":"7","to":"b","note":"n"}') is None
    assert codec.parse_control_event(b'{"type":"handoff","from":7,"to":1,"note":"n"}') is None
    assert codec.parse_control_event(b'{"type":"handoff","from":7,"to":"b","note":1}') is None
    assert codec.parse_control_event(b'{"type":"fork","from":1,"at":3}') is None
    assert codec.parse_control_event(b'{"type":"fork","from":"a","at":-1}') is None
    assert codec.parse_control_event(b'{"type":"checkpoint"}') is None
    assert codec.parse_control_event(b'{"type":"checkpoint","state":null}') == codec.ControlEvent("checkpoint")


def test_epochs_rise_with_a_clock_that_does_not(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("leader0_client.codec.time.time_ns", lambda: 1000)
    monkeypatch.setattr(codec, "_last_epoch", 0)
    assert [codec.epoch_now() for _ in range(3)] == [1000, 1001, 1002]
    monkeypatch.setattr("leader0_client.codec.time.time_ns", lambda: 5000)
    assert codec.epoch_now() == 5000


def test_every_epoch_a_process_takes_is_above_the_one_before() -> None:
    """Why: two producers never share a writer and an epoch: a batch of one under the other's
    identity is a Conflict. Producers opened at once on several threads took the same nanosecond
    when the step past the last epoch was not one atomic step (the Rust SDK's clock.rs test of
    the same name). Every epoch a process takes is above the one before, on every thread."""
    before = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)  # (threads switched as often as the interpreter lets them)
    try:
        start = threading.Barrier(8)

        def take() -> list[int]:
            start.wait()
            return [codec.epoch_now() for _ in range(20_000)]

        with ThreadPoolExecutor(8) as ex:
            taken = list(ex.map(lambda _: take(), range(8)))
    finally:
        sys.setswitchinterval(before)
    for mine in taken:
        assert all(b > a for a, b in itertools.pairwise(mine)), "a thread's own went back"
    every = [e for mine in taken for e in mine]
    assert len(set(every)) == len(every), f"{len(every) - len(set(every))} epochs taken twice"


def test_latest_answers_bytes_and_ties() -> None:
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": [[[256], [1]]], "order": [[1, "w", 1, 1]]}])
    assert codec.merge_latest([{"entries": [[[255], [0]]], "order": [[1, "w", 1, 1]]}]) == [(b"\xff", b"\x00")]
    # one order: the smaller value; a later order of any part wins whatever its value
    a = {"entries": [[[1], [9]]], "order": [[5, "w", 1, 1]]}
    b = {"entries": [[[1], [3]]], "order": [[5, "w", 1, 1]]}
    later = {"entries": [[[1], [99]]], "order": [[5, "w", 1, 2]]}
    assert codec.merge_latest([a, b]) == codec.merge_latest([b, a]) == [(b"\x01", b"\x03")]
    assert codec.merge_latest([a, later]) == codec.merge_latest([later, b]) == [(b"\x01", b"\x63")]
    for o in ([6, "a", 0, 0], [5, "x", 0, 0], [5, "w", 2, 0]):
        assert codec.merge_latest([b, {"entries": [[[1], [99]]], "order": [o]}]) == [(b"\x01", b"\x63")], o
    # an answer without its order does not read: every node this client takes says it
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": [[[1], [7]], [[2], [8]]]}])


def test_owner_answers_with_no_tail_and_a_tail() -> None:
    head = b'{"is":"events"}'
    assert codec.owner_answer(len(head).to_bytes(4, "little") + head) == ({"is": "events"}, b"")
    assert codec.owner_answer(len(head).to_bytes(4, "little") + head + b"t") == ({"is": "events"}, b"t")
    with pytest.raises(errors.ProtocolError):
        codec.owner_answer((len(head) + 1).to_bytes(4, "little") + head)


# ---- the client: orders, defaults and bounds ----

import asyncio  # noqa: E402
import json  # noqa: E402
import time  # noqa: E402
from collections.abc import Awaitable, Callable  # noqa: E402
from typing import Any, TypeVar  # noqa: E402

from leader0_client import BatchIn, Changed, Client, OwnedEvent, Start, mesh, sync  # noqa: E402
from leader0_client.codec import Cursor  # noqa: E402

from .fakenode import HANG, FakeNode, Reply, ack, acks_ok, ctl, nodes, owner  # noqa: E402

T = TypeVar("T")
EV = [EventIn(1, b"id", b"x")]


def run(f: Callable[[], Awaitable[T]]) -> T:
    return asyncio.run(asyncio.wait_for(f(), 120))


def client(ns: list[FakeNode], **kw: Any) -> Client:
    kw.setdefault("rpc_timeout", 0.3)
    kw.setdefault("append_deadline", 1.0)
    return Client([n.addr for n in ns], "tok", **kw)


def stream_on(c: Client, node: int, prefix: str = "s") -> str:
    """A stream, and ``node`` as the client's first (as once it answered last): where every
    request begins."""
    c._at = node
    return f"{prefix}{node}"


def test_failover_goes_to_the_next_node_in_order() -> None:
    """With three nodes the next is the first one's + 1, never + 2; and the node that answered in
    its place is every later request's first: appends, deletes and the floor they ask of the node
    after theirs, owners' requests."""

    def floors(n: FakeNode, k: int, b: bytes) -> Reply:
        if k == codec.K_OWNER:
            return [owner({"is": "claimed", "epoch": 1, "len": 0, "ckpt": None})]
        if k == codec.K_CONTROL:
            op = json.loads(b)["op"]
            if op in ("floor", "delete"):
                return [ctl({"op": "deleted", "epoch": 4})]
            return [ctl({"op": "nodes", "nodes": []})]
        return acks_ok(n, k, b)

    async def go() -> None:
        for p in range(3):
            ns = await nodes(3, floors)
            async with client(ns) as c:
                s = stream_on(c, p)
                await ns[p].stop()
                await c.append(s, "w", 1, 0, EV)
                await c.delete(s)
                await c.takeover(s, 1)
                nxt, far = ns[(p + 1) % 3], ns[(p + 2) % 3]
                assert len(nxt.of(codec.K_APPEND)) == 1 and not far.of(codec.K_APPEND)
                assert len(nxt.of(codec.K_OWNER)) == 1 and not far.of(codec.K_OWNER)
                ops = [json.loads(b)["op"] for b in nxt.of(codec.K_CONTROL)]
                assert ops == ["delete"]
                assert [json.loads(b)["op"] for b in far.of(codec.K_CONTROL)] == ["floor"]
            for n in ns:
                await n.stop()

    run(go)


def test_a_delete_asks_the_floor_of_the_node_after_its_own() -> None:
    async def go() -> None:
        st: dict[str, Any] = {"floor": 5}

        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            op = json.loads(b)["op"]
            if op == "floor":
                return [ctl({"op": "deleted", "epoch": st["floor"]})]
            st["floor"] = 9
            return HANG

        ns = await nodes(3, on)
        async with client(ns) as c:
            s = stream_on(c, 0)
            assert await c.delete(s) == 9
            assert [json.loads(b)["op"] for b in ns[0].of(codec.K_CONTROL)] == ["delete"]
            assert [json.loads(b)["op"] for b in ns[1].of(codec.K_CONTROL)] == ["floor", "floor"]
            assert ns[2].of(codec.K_CONTROL) == []

    run(go)


def test_append_many_defaults_codec_retries_and_frames() -> None:
    async def go() -> None:
        ns = await nodes(3)
        async with client(ns) as c:
            s = stream_on(c, 0)
            assert await c.append_many([BatchIn(s, "w", 1, 0, EV), BatchIn(s, "w", 1, 1, EV)]) == [None, None]
            many = ns[0].of(codec.K_APPEND_MANY)[0]
            first = many[4 : 4 + int.from_bytes(many[:4], "little")]
            assert first[0] == 2  # (two copies, of three nodes)
            if codec.HAS_ZSTD:
                await c.append_many([BatchIn(s, "w", 2, 0, EV)], codec.Codec.ZSTD, copies=3)
                one = ns[0].of(codec.K_APPEND)[-1]
                assert one[0] == 3 and one[1:5] == b"PCZ7"
            # a frame that fails: each of its appends again alone, from the next node
            ns[0].handler = lambda n, k, b: HANG
            out = await c.append_many([BatchIn(s, "w", 3, 0, EV), BatchIn(s, "w", 3, 1, EV)])
            assert out == [None, None]
            assert len(ns[1].of(codec.K_APPEND)) == 2 and ns[2].of(codec.K_APPEND) == []
        # frames of 4096 appends at most, and of 16 MiB less 1 KiB
        ns = await nodes(1)
        async with client(ns) as c:
            assert await c.append_many([BatchIn("s", "w", 1, i, EV) for i in range(4097)]) == [None] * 4097
            frames = [b for k, b in ns[0].frames if k in (codec.K_APPEND, codec.K_APPEND_MANY)]
            parts = []
            for f in frames:
                n, at = 0, 0
                while at < len(f):
                    at += 4 + int.from_bytes(f[at : at + 4], "little")
                    n += 1
                parts.append(n)
            assert [k for k, _ in ns[0].frames] == [codec.K_APPEND_MANY, codec.K_APPEND] and parts[0] == 4096
            ns[0].frames.clear()
            big = [EventIn(1, b"", bytes(5 << 20))]
            assert await c.append_many([BatchIn("t", "w", 1, i, big) for i in range(4)]) == [None] * 4
            sizes = [len(b) for k, b in ns[0].frames]
            assert [k for k, _ in ns[0].frames] == [codec.K_APPEND_MANY, codec.K_APPEND]
            assert sizes[0] <= codec.MAX_FRAME_BYTES - 1024 and sizes[0] > 3 * (5 << 20)

    run(go)


def test_a_streams_nodes_as_a_node_answers_them() -> None:
    async def go() -> None:
        ns = await nodes(3)
        answers: list[Any] = []

        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            return [ctl(answers[0])]

        for n in ns:
            n.handler = on
        async with client(ns) as c:
            addr = [n.addr for n in ns]
            cases: list[tuple[Any, tuple[list[int], int, bool, bool]]] = [
                # the asked node first, an unknown address learnt (the client's fourth) and junk
                # skipped, "" the node asked
                (
                    {"op": "nodes", "nodes": [{"addr": addr[2]}, {"addr": "tcp://x:1"}, 3, {"addr": ""}], "dedup": [1]},
                    ([1, 3, 2], 4, True, True),
                ),
                ({"op": "nodes", "nodes": [{"addr": addr[0]}, {"addr": addr[2]}]}, ([0, 2], 2, False, True)),
                ({"op": "nodes", "nodes": [{"addr": addr[0]}, {"addr": addr[1]}]}, ([1, 0], 2, False, True)),
                # a node it learnt, as learnt before; another answer: every node from the one asked
                ({"op": "nodes", "nodes": [{"addr": "tcp://x:1"}]}, ([3], 1, False, True)),
                ({"op": "other", "nodes": [{"addr": addr[0]}]}, ([1, 2, 0], 0, False, False)),
                # a node named twice: once
                ({"op": "nodes", "nodes": [{"addr": a} for a in addr + addr]}, ([1, 0, 2], 6, False, True)),
            ]
            for answer, want in cases:
                answers[:] = [answer]
                assert await c._readers("s", 1) == want, answer

    run(go)


def test_backoff_doubles_from_25_ms_to_1_s_with_jitter_within_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []

    async def sleep(d: float) -> None:
        slept.append(d)

    monkeypatch.setattr("leader0_client.mesh.asyncio.sleep", sleep)

    async def go() -> None:
        now = asyncio.get_running_loop().time()
        for top in (False, True):
            monkeypatch.setattr("leader0_client.mesh.random.uniform", (lambda a, b: b) if top else (lambda a, b: a))
            for r in (0, 1, 2, 3, 7, 8):
                await mesh.backoff(r, now + 100)
        await mesh.backoff(5, now + 0.01)
        await mesh.backoff(5, now - 1)

    asyncio.run(go())
    low = [0.0125, 0.0125, 0.025, 0.05, 0.5, 0.5]
    assert slept[:6] == pytest.approx(low) and slept[6:12] == pytest.approx([2 * x for x in low])
    assert 0 < slept[12] <= 0.01 and slept[13] == 0


def test_backoff_comes_after_each_round_of_the_nodes(monkeypatch: pytest.MonkeyPatch) -> None:
    rounds: list[int] = []
    real = mesh.backoff

    async def spy(r: int, deadline: float) -> None:
        rounds.append(r)
        await real(r, deadline)

    monkeypatch.setattr(mesh, "backoff", spy)

    async def go() -> None:
        ns = await nodes(3, lambda n, k, b: [ack(3)])
        async with client(ns, append_deadline=0.4) as c:
            with pytest.raises(errors.OutcomeUnknown):
                await c.append("s", "w", 1, 0, EV)
        attempts = sum(len(n.of(codec.K_APPEND)) for n in ns)
        assert rounds == list(range(1, len(rounds) + 1)) and attempts // 3 in (len(rounds), len(rounds) + 1)

    run(go)


def test_an_old_node_after_an_unknown_attempt_is_outcome_unknown() -> None:
    async def go() -> None:
        ns = await nodes(2, lambda n, k, b: [ack(3)])
        async with client(ns) as c:
            s = stream_on(c, 0)
            ns[1].proto = 8
            with pytest.raises(errors.OutcomeUnknown, match="older"):
                await c.append(s, "w", 1, 0, EV)

    run(go)


def test_owner_refusals_carry_their_epoch_and_why() -> None:
    async def go() -> None:
        heads: list[Any] = []
        ns = await nodes(1, lambda n, k, b: [owner(heads[0])])
        async with client(ns) as c:
            cases: list[tuple[dict[str, Any], type[errors.OwnerRefused], str, int]] = [
                ({"is": "refused", "code": "malformed", "at": 7, "why": "w1"}, errors.OwnerRefused, "malformed", 0),
                ({"is": "refused", "code": "fenced", "why": "w2"}, errors.OwnerRefused, "fenced", 0),
                ({"is": "refused", "code": "deleted", "at": 9, "why": "w3"}, errors.OwnerRefused, "deleted", 9),
            ]
            for head, cls, reason, epoch in cases:
                heads[:] = [head]
                with pytest.raises(cls, match=str(head["why"])) as e:
                    await c.takeover("s", 1)
                assert (e.value.reason, e.value.epoch) == (reason, epoch)
            heads[:] = [{"is": "refused", "code": "seq_mismatch", "at": 4, "why": "w4"}]
            with pytest.raises(errors.OwnerAnswer, match="w4") as a:
                await c.takeover("s", 1)
            assert (a.value.code, a.value.at, a.value.why) == ("seq_mismatch", 4, "w4")
            heads[:] = [{"is": "refused", "code": "seq_mismatch", "at": "x", "why": 5}]
            with pytest.raises(errors.OwnerAnswer) as a:
                await c.takeover("s", 1)
            assert (a.value.at, a.value.why) == (0, "")
            for bad in [
                {"is": "claimed", "len": "x"},
                {"is": "claimed", "len": 1, "ckpt": "x"},
                {"is": "nope", "len": 1},
            ]:
                heads[:] = [bad]
                with pytest.raises(errors.ProtocolError):
                    await c.takeover("s", 1)
            heads[:] = [{"is": "claimed", "len": 2, "ckpt": 1}]
            o = await c.takeover("s", 1)
            for h in [[1, "x", "b", "n"], [1, 2, 3, "n"], [1, 2, "b", 4], ["1", 2, "b", "n"], [1, 2, "b"], "x"]:
                heads[:] = [{"is": "control", "handoff": h}]
                with pytest.raises(errors.ProtocolError):
                    await o.last_handoff()
            for ck in [["1", {}], [1], "x"]:
                heads[:] = [{"is": "control", "ckpt": ck}]
                with pytest.raises(errors.ProtocolError):
                    await o.read_checkpoint()
            heads[:] = [{"is": "stored", "seq": "x"}]
            with pytest.raises(errors.ProtocolError):
                await o.append([OwnedEvent(1, b"x")])
            heads[:] = [{"is": "nope"}]
            with pytest.raises(errors.ProtocolError):
                await o.read(0)

    run(go)


def test_a_tail_takes_only_an_empty_push_as_its_confirmation() -> None:
    batch = codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", b"a")])

    async def go() -> None:
        ns = await nodes(2)
        async with client(ns) as c:
            p = c._first()
            ns[p].handler = lambda n, k, b: [(codec.K_PUSH, batch)]
            ns[1 - p].handler = lambda n, k, b: [(codec.K_PUSH, b""), (-1, b"x"), (codec.K_PUSH, batch)]
            t = await c.tail("s")
            t0 = time.monotonic()
            assert [e.payload for e in await t.next(2)] == [b"a"]  # (an answer of another id: skipped)
            assert await t.next(0.2) == [] and time.monotonic() - t0 < 1.5
            assert len(ns[1 - p].of(codec.K_SUBSCRIBE)) == 1
            await t.close()

    run(go)


def test_a_follow_skips_another_ids_frames_and_times_out_open() -> None:
    batch = codec.encode_batch("a", "w", 1, 0, [EventIn(1, b"", b"a")])

    async def go() -> None:
        ns = await nodes(1, lambda n, k, b: [ctl({"added": ["a"]}), (-1, b"x"), (codec.K_PUSH, batch)])
        async with client(ns) as c:
            f = await c.follow(["a"])
            assert await f.next(2) == Changed(["a"])
            x = await f.next(2)
            assert isinstance(x, list) and [e.payload for e in x] == [b"a"]
            t0 = time.monotonic()
            assert await f.next(0.2) is None and time.monotonic() - t0 < 1.5
            await f.close()
        ns = await nodes(1, lambda n, k, b: [(codec.K_ACK, b"")])
        async with client(ns) as c:
            f = await c.follow(["a"])
            with pytest.raises(errors.ProtocolError):
                await f.next(2)

    run(go)


def test_a_producers_home_its_copies_and_its_window_bytes() -> None:
    async def go() -> None:
        ns = await nodes(3)
        answer: list[Any] = []

        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            return [ctl(answer[0])] if k == codec.K_CONTROL else acks_ok(n, k, b)

        for n in ns:
            n.handler = on
        async with client(ns) as c:
            addr = [n.addr for n in ns]
            # every writer's to the node that answered (no node names a leader), none spread by a
            # hash of its writer: a cell's nodes all hold every stream
            answer[:] = [{"op": "nodes", "nodes": [{"addr": a} for a in addr]}]
            for w in ("w0", "w1", "w2", "w3"):
                p = c.producer("s", w)
                p.send(1, b"", b"x")
                await p.flush()
                await p.sync()
                home = 0
                got = [
                    i
                    for i, n in enumerate(ns)
                    if any(codec.decode_batch(b[1:]).writer == w for b in n.of(codec.K_APPEND))
                ]
                assert got == [home], w
                await p.close()
            # one node the stream's: one copy asked
            answer[:] = [{"op": "nodes", "nodes": [{"addr": addr[1]}], "dedup": [1, 2]}]
            p = c.producer("s", "solo")
            p.codec = codec.Codec.NONE
            p.send(1, b"", b"x")
            await p.flush()
            assert p._fl_bytes == len(p._flights[0].body)
            p.send(2, b"", b"y")
            await p.flush()
            assert p._fl_bytes == sum(len(f.body) for f in p._flights)
            await p.sync()
            assert p._fl_bytes == 0
            assert [b[0] for b in ns[0].of(codec.K_APPEND)][-2:] == [1, 1]

    run(go)


def test_a_producers_buffer_at_its_bounds() -> None:
    async def go() -> None:
        ns = await nodes(1)
        async with client(ns) as c:
            p = c.producer("s", "w")
            p.put(1, bytes(1024), bytes((1 << 20) - 1025))
            assert not p.full
            p.put(1, b"", b"x")
            assert p.full
            q = c.producer("s", "v")
            for _ in range(codec.MAX_EVENTS):
                q.put(1, b"", b"")
            with pytest.raises(errors.InvalidArgument):
                q.put(1, b"", b"")

    run(go)


def test_a_producers_retry_goes_to_the_node_after_its_home() -> None:
    async def go() -> None:
        ns = await nodes(3)
        async with client(ns, append_deadline=2.0) as c:
            s = stream_on(c, 1)
            ns[1].handler = lambda n, k, b: HANG if k == codec.K_APPEND else acks_ok(n, k, b)
            p = c.producer(s, "w")
            p.send(1, b"", b"x")
            await p.flush()
            await p.sync()
            assert len(ns[2].of(codec.K_APPEND)) == 1 and ns[0].of(codec.K_APPEND) == []

    run(go)


def test_streams_pages_from_the_last_name() -> None:
    async def go() -> None:
        reqs: list[Any] = []

        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            r = json.loads(b)
            reqs.append(r)
            if r["after"] == "":
                return [ctl({"op": "streams", "names": ["a", "b"], "more": True})]
            return [ctl({"op": "streams", "names": [], "more": True})]

        ns = await nodes(3, on)
        async with client(ns) as c:
            assert await c.streams("p") == ["a", "b"]
            assert [(r["prefix"], r["after"], r["limit"]) for r in reqs] == [("p", "", 1000), ("p", "b", 1000)]
            assert len(ns[0].frames) == 2  # (asked of the first node)

    run(go)


def test_latest_asks_as_many_nodes_as_it_needs() -> None:
    async def go() -> None:
        ans = {"op": "latest", "entries": [[[1], [2]]], "order": [[1, "w", 1, 1]], "floor": 0}

        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            op = json.loads(b)["op"]
            return [ctl({"op": "nodes", "nodes": []})] if op == "nodes" else [ctl(ans)]

        ns = await nodes(3, on)
        async with client(ns) as c:
            p = c._first()
            ns[p].handler = lambda n, k, b: (
                [ctl({"op": "nodes", "nodes": []})] if b"nodes" in b else [(codec.K_ACK, b"")]
            )
            assert await c.latest("s") == [(b"\x01", b"\x02")]
            asked = [sum(json.loads(b)["op"] == "latest" for b in n.of(codec.K_CONTROL)) for n in ns]
            assert asked[p] == 1 and sum(asked) == 3  # (the first did not answer as latest: two more)
            ns[p].handler = on
            for n in ns:
                n.frames.clear()
            await c.latest("s")
            assert sum(json.loads(b)["op"] == "latest" for n in ns for b in n.of(codec.K_CONTROL)) == 2

    run(go)


def test_the_blocking_client_passes_every_argument() -> None:
    import threading

    reqs: list[tuple[int, bytes]] = []

    def on(n: FakeNode, k: int, b: bytes) -> Reply:
        reqs.append((k, b))
        if k == codec.K_OWNER:
            h = json.loads(b[4 : 4 + int.from_bytes(b[:4], "little")])
            if h["op"] == "claim":
                return [owner({"is": "claimed", "len": 0, "ckpt": None})]
            if h["op"] == "read":
                return [owner({"is": "events"})]
            return [owner({"is": "stored", "seq": 0})]
        if k == codec.K_SUBSCRIBE:
            return [(codec.K_PUSH, b"")]
        if k == codec.K_SUBSCRIBE_MANY:
            return [ctl({"added": []})]
        if k == codec.K_CONTROL:
            op = json.loads(b)["op"]
            if op == "cursor_at":
                return [ctl({"op": "cursor", "cursor": []})]
            if op == "position":
                return [ctl({"op": "cursor", "cursor": None})]
            if op == "streams":
                return [ctl({"op": "streams", "names": [], "more": False})]
            return [ctl({"op": "committed"})] if op == "commit" else [ctl({"op": "nodes", "nodes": [{"addr": ""}]})]
        return acks_ok(n, k, b)

    loop = asyncio.new_event_loop()
    n = loop.run_until_complete(FakeNode(on).start())
    th = threading.Thread(target=loop.run_forever, daemon=True)
    th.start()

    def heads(kind: int) -> list[Any]:
        return [
            json.loads(b[4 : 4 + int.from_bytes(b[:4], "little")]) if kind == codec.K_OWNER else json.loads(b)
            for k, b in reqs
            if k == kind
        ]

    try:
        with sync.Client([n.addr], "t", rpc_timeout=0.5) as c:
            c.append("s", "w", 1, 0, EV, codec.Codec.NONE, 3)
            assert [b for k, b in reqs if k == codec.K_APPEND][-1][0] == 3
            assert c.append_many([BatchIn("s", "w", 2, 0, EV)], codec.Codec.NONE, 3) == [None]
            assert [b for k, b in reqs if k == codec.K_APPEND][-1][0] == 3
            p = c.producer("s", "w", epoch=5, next_seq=7)
            assert (p.epoch, p.next_seq) == (5, 7)
            c.consumer("s", None, Start.TIME, time_ms=42)
            assert heads(codec.K_CONTROL)[-1] == {"op": "cursor_at", "stream": "s", "time_ms": 42}
            c.rewind("s", "g", Cursor([("w", 1, 3)]))
            assert heads(codec.K_CONTROL)[-1]["cursor"] == [["w", 1, 3]] and heads(codec.K_CONTROL)[-1]["group"] == "g"
            assert c.streams("pre") == [] and heads(codec.K_CONTROL)[-1]["prefix"] == "pre"
            with c.tail("s", Cursor([("w", 1, 2)])) as t:
                assert heads(codec.K_SUBSCRIBE)[-1]["cursor"] == [["w", 1, 2]]
                assert t.next(0.05) == []
            with c.follow([]) as f:
                f.change(add=["x"], remove=["y"])
                t0 = time.monotonic()
                while f.next(0.05) is not None:
                    pass
                assert time.monotonic() - t0 < 1.0
            o = c.takeover("s", 77)
            assert heads(codec.K_OWNER)[-1]["epoch"] == 77
            o.read(3, 99)
            assert {k: heads(codec.K_OWNER)[-1][k] for k in ("from", "max_bytes")} == {"from": 3, "max_bytes": 99}
            o.read()
            assert heads(codec.K_OWNER)[-1]["from"] == 0
            o.handoff(1, "to-x", "note-y")
            o.checkpoint(2, {"z": 1})
            tails = [b[4 + int.from_bytes(b[:4], "little") :] for k, b in reqs if k == codec.K_OWNER][-2:]
            payloads = [codec.decode_batch(t).events[0].payload for t in tails]
            assert (
                b'"note":"note-y"' in payloads[0]
                and b'"to":"to-x"' in payloads[0]
                and b'"state":{"z":1}' in payloads[1]
            )
    finally:

        async def down() -> None:
            await n.stop()

        asyncio.run_coroutine_threadsafe(down(), loop).result()
        loop.call_soon_threadsafe(loop.stop)
        th.join()
        loop.close()
    sub = [json.loads(b) for k, b in reqs if k == codec.K_SUBSCRIBE_MANY]
    assert sub[-1] == {"add": ["x"], "remove": ["y"]}


# ---- the second mutation run's survivors ----


def test_a_groups_position_is_one_nodes_answer_whole() -> None:
    """A position is the first answer that reads, whole, with its generation: no other node is
    asked, nothing joined; one that answers what is no position is passed over for the next."""

    async def go() -> None:
        ns = await nodes(3)
        async with client(ns) as c:
            s = stream_on(c, 0)
            ans = [
                {"op": "cursor", "cursor": [["a", 1, 3], ["b", 1, 1]], "generation": 2},
                {"op": "cursor", "cursor": [["a", 1, 2], ["b", 1, 4], ["c", 1, 1]], "generation": 2},
                {"op": "cursor", "cursor": [["a", 1, 99]], "generation": 9},
            ]
            for i in range(3):
                ns[i].handler = lambda n, k, b, i=i: [ctl(ans[i])]  # type: ignore[misc]
            assert await c._position(s, "g") == (Cursor([("a", 1, 3), ("b", 1, 1)]), 2)
            assert ns[1].frames == [] and ns[2].frames == []
            ans[0] = {"op": "cursor", "cursor": None}
            assert await c._position(s, "g") == (None, 0)
            ans[0] = {"op": "other"}
            ans[1] = {"op": "cursor", "cursor": [["a", 1, 1]], "generation": "x"}
            assert await c._position(s, "g") == (Cursor([("a", 1, 99)]), 9)
            assert c._first() == 2, "the node that answered is the next request's first"

    run(go)


def test_a_hello_is_an_ack_of_a_protocol_the_client_takes() -> None:
    async def go() -> None:
        [n] = await nodes(1)
        async with client([n]) as c:
            n.proto = codec.OLDEST_PEER_PROTOCOL
            await c.append("s", "w", 1, 0, EV)  # (the oldest it takes)
        orig = n._serve

        async def not_an_ack(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            _, rid, ln = codec.frame_header(await r.readexactly(13))
            await r.readexactly(ln)
            w.write(codec.encode_frame(codec.K_CONTROL_RESP, rid, (11).to_bytes(4, "little")))
            await w.drain()
            await orig(r, w)

        n._serve = not_an_ack  # type: ignore[method-assign]
        assert n.server is not None
        n.server.close()
        n.server = await asyncio.start_server(n._serve, "127.0.0.1", int(n.addr.rsplit(":", 1)[1]))
        async with client([n]) as c:
            with pytest.raises(errors.OldProtocol, match="protocol 0"):
                await c.deleted_below("s")

    run(go)


def test_a_cursor_of_4096_logs_is_read_one_more_refused() -> None:
    async def go() -> None:
        ns = await nodes(
            1, lambda n, k, b: [(codec.K_BATCHES, b"")] if b"read_cursor" in b else [ctl({"op": "nodes", "nodes": []})]
        )
        async with client(ns) as c:
            at = Cursor([(f"w{i}", 1, 0) for i in range(codec.MAX_CURSOR_LOGS)])
            assert await c.consumer_at("s", at).poll() == []

    run(go)


def test_a_read_is_not_caught_up_by_the_nodes_it_kept() -> None:
    """Why (ListChange rule asks_again, crates/models/src/lists.rs): copies raised while a consumer
    keeps where a stream is, one "nothing more" of the nodes it kept ended a read that lacked a
    batch the new nodes had acknowledged."""

    def batch(writer: str) -> bytes:
        b = codec.encode_batch("s", writer, 1, 0, [EventIn(5, b"", writer.encode())])
        return len(b).to_bytes(4, "little") + b

    async def go() -> None:
        ns = await nodes(3)
        on = 1

        def answer(n: FakeNode, k: int, body: bytes) -> Reply:
            if b"read_cursor" not in body:
                return [ctl({"op": "nodes", "nodes": [{"addr": m.addr} for m in ns[:on]]})]
            read = len(json.loads(body)["cursor"])
            if n is ns[1]:
                return [(codec.K_ERROR, b"down")]
            if n is ns[0] and read == 0:
                return [(codec.K_BATCHES, batch("a"))]
            return [(codec.K_BATCHES, batch("b") if n is ns[2] and read == 1 else b"")]

        for n in ns:
            n.handler = answer
        async with client(ns) as c:
            r = c.consumer_at("s", None)
            assert [e.payload for e in await r.poll()] == [b"a"]
            on = 3
            assert [e.payload for e in await r.poll()] == [b"b"]
            assert await r.poll() == []

    run(go)


def test_nodes_known_by_other_names_are_asked() -> None:
    """Why: nodes that name each other as this client does not (inside a network, by a mapped port)
    say which is themselves and no address of the others: it asks every node it has."""

    async def go() -> None:
        def answer(n: FakeNode, k: int, body: bytes) -> Reply:
            if b'"nodes"' in body:
                return [ctl({"op": "nodes", "nodes": [{"addr": a} for a in ("", "tcp://in:1", "tcp://in:2")]})]
            if b'"latest"' in body:
                return [ctl({"op": "latest", "entries": [], "order": [], "floor": 0})]
            return [(codec.K_BATCHES, b"")]

        async with client(await nodes(3, answer)) as c:
            assert await c.consumer_at("s", None).poll() == []
            assert await c.latest("s") == []

    run(go)


def test_a_node_the_client_was_not_given_counts_in_the_quorum() -> None:
    """Why (R11): copies raised onto a node this client was not given, it counted its quorum of the
    nodes it knows: one "nothing more", or one node's newest values, was enough without a batch
    the other two hold. The node is learnt where the nodes name it, and asked: it is one of the
    two that must say so; down too, the read fails."""

    async def go() -> None:
        ns = await nodes(3)
        down = {0}

        def answer(n: FakeNode, k: int, body: bytes) -> Reply:
            if b'"nodes"' in body:
                return [ctl({"op": "nodes", "nodes": [{"addr": m.addr} for m in ns]})]
            if ns.index(n) in down:
                return [(codec.K_ERROR, b"down")]
            if b'"latest"' in body:
                return [ctl({"op": "latest", "entries": [], "order": [], "floor": 0})]
            return [(codec.K_BATCHES, b"")]

        for n in ns:
            n.handler = answer
        async with client(ns[:2]) as c:
            assert await c.consumer_at("s", None).poll() == []
            assert await c.latest("s") == []
            assert len(ns[2].of(codec.K_CONTROL)) == 2
        down.add(2)
        async with client(ns[:2]) as c:
            with pytest.raises(errors.TransportError, match="needs 2 nodes, 1 answered"):
                await c.consumer_at("s", None).poll()
            with pytest.raises(errors.TransportError, match="1 of the 2 nodes"):
                await c.latest("s")

    run(go)


def _stream_of_three(ns: list[FakeNode], named: list[str], down: tuple[int, ...] = ()) -> list[int]:
    """The first three of ``ns`` hold the stream, and all say it is on ``named``; those ``down`` and
    the others answer no read. How many each is asked."""
    asked = [0] * len(ns)

    def answer(n: FakeNode, k: int, body: bytes) -> Reply:
        if b'"nodes"' in body:
            return [ctl({"op": "nodes", "nodes": [{"addr": a} for a in named]})]
        i = ns.index(n)
        asked[i] += 1
        if i > 2 or i in down:
            return [(codec.K_ERROR, b"not this one")]
        if b'"latest"' in body:
            return [ctl({"op": "latest", "entries": [], "order": [], "floor": 0})]
        return [(codec.K_BATCHES, b"")]

    for n in ns:
        n.handler = answer
    return asked


def test_a_stream_s_nodes_are_as_many_as_they_say_under_any_name() -> None:
    """Why (R11): a client that knew none of a stream's nodes by the name they give took the number
    of addresses it was given for theirs. Of fewer, one "nothing more" was enough; of more, it
    waited for nodes that do not hold the stream, and was never caught up."""

    async def go() -> None:
        named = ["tcp://in:0", "tcp://in:1", "tcp://in:2"]
        ns = await nodes(5)
        _stream_of_three(ns, named, down=(0,))
        async with client(ns[:2]) as c:
            with pytest.raises(errors.TransportError):
                await c.consumer_at("s", None).poll()
            with pytest.raises(errors.TransportError):
                await c.latest("s")
        asked = _stream_of_three(ns, named)
        async with client(ns) as c:
            assert await c.consumer_at("s", None).poll() == []
            assert sum(asked[:3]) == 2  # (and no more of them than must answer)
            assert await c.latest("s") == []

    run(go)


def test_a_producer_asks_the_copies_of_a_stream_whose_nodes_have_other_names() -> None:
    """Why: a client that knew none of a stream's nodes by the name they give asked for as many
    copies as it had addresses: with one, a batch acknowledged on one node alone, which a reader
    caught up by the two others never got."""

    async def go() -> None:
        asks = 0

        def answer(n: FakeNode, k: int, body: bytes) -> Reply:
            nonlocal asks
            if k == codec.K_CONTROL:
                asks += 1
                if asks > 1:
                    return [(codec.K_ERROR, b"it has heard no peer")]
                return [ctl({"op": "nodes", "nodes": [{"addr": f"tcp://in:{i}"} for i in range(3)]})]
            return acks_ok(n, k, body)

        ns = await nodes(1, answer)
        async with client(ns) as c:
            p = c.producer("s", "w")
            for _ in range(2):  # (and what a node said stands while none says)
                p.send(1, b"", b"x")
                await p.flush()
                await p.sync()
        assert [b[0] for b in ns[0].of(codec.K_APPEND)] == [2, 2]

    run(go)


def test_other_nodes_are_asked_only_while_too_few_answered() -> None:
    """Why: a client not given one of the stream's nodes asked every other node it had at each empty
    poll, one after another: of a node slow to say it does not hold the stream, its timeout each."""

    async def go() -> None:
        ns = await nodes(5)
        asked = _stream_of_three(ns, [ns[0].addr, ns[1].addr, "tcp://in:2"])
        async with client(ns) as c:
            assert await c.consumer_at("s", None).poll() == []
        assert asked == [1, 1, 0, 0, 0]

    run(go)


def test_a_consumer_reads_timed_batches() -> None:
    b = codec.encode_batch("s", "w", 1, 0, [EventIn(5, b"", b"t")])

    async def go() -> None:
        def on(n: FakeNode, k: int, body: bytes) -> Reply:
            if b"read_cursor" not in body:
                return [ctl({"op": "nodes", "nodes": []})]
            if Cursor.from_json(json.loads(body)["cursor"]).get("w", 1) >= 1:
                return [(codec.K_TIMED_BATCHES, bytes(4))]
            return [(codec.K_TIMED_BATCHES, (1).to_bytes(4, "little") + bytes(8) + len(b).to_bytes(4, "little") + b)]

        ns = await nodes(1, on)
        async with client(ns) as c:
            r = c.consumer_at("s", None)
            assert [e.payload for e in await r.poll()] == [b"t"] and await r.poll() == []

    run(go)


def test_addresses_hosts_and_ports_at_their_bounds() -> None:
    c = Client(["tcp://[::1]:1", "tls://h:65535", "tcp://[fe80::1]:7000"], "t")
    assert [(a.host, a.port, a.tls) for a in c._addrs] == [
        ("::1", 1, False),
        ("h", 65535, True),
        ("fe80::1", 7000, False),
    ]
    for bad in ["tcp://h:0", "tcp://h:65536", "tcp://[]:1"]:
        with pytest.raises(errors.InvalidArgument):
            Client([bad], "t")


def test_requests_are_serde_json_non_ascii_raw() -> None:
    assert codec.ctl_stream("latest", "é ") == '{"op":"latest","stream":"é "}'.encode()
    assert codec.encode_control_event(codec.ControlEvent("handoff", from_epoch=1, to="ü", note="")) == (
        '{"from":1,"note":"","to":"ü","type":"handoff"}'.encode()
    )
    assert (
        codec.encode_control_event(codec.ControlEvent("checkpoint", state="ü"))
        == '{"state":"ü","type":"checkpoint"}'.encode()
    )


def test_requests_name_their_stream_and_group() -> None:
    async def go() -> None:
        seen: list[Any] = []

        def on(n: FakeNode, k: int, b: bytes) -> Reply:
            r = json.loads(b)
            seen.append(r)
            op = r["op"]
            if op == "floor":
                return [ctl({"op": "deleted", "epoch": 1})]
            if op == "delete":
                return HANG
            if op == "position":
                return [ctl({"op": "cursor", "cursor": None})]
            if op == "commit":
                return [ctl({"op": "committed"})]
            if op == "streams":
                return [ctl({"op": "streams", "names": ["a", "b", "c"] if r["after"] == "" else [], "more": True})]
            return [ctl({"op": "nodes", "nodes": []})]

        ns = await nodes(3, on)
        async with client(ns) as c:
            with pytest.raises(errors.OutcomeUnknown):
                await c.delete("str-x")
            assert {r["stream"] for r in seen} == {"str-x"}
            seen.clear()
            await c.rewind("str-y", "grp", None)
            assert all(r["stream"] == "str-y" and r["group"] == "grp" for r in seen)
            seen.clear()
            assert await c.streams() == ["a", "b", "c"]
            assert [r["after"] for r in seen] == ["", "c"]

    run(go)


def test_a_follow_is_one_feed_on_the_first_node() -> None:
    """Every stream of a follow goes to one node, the client's first, in one request: none is
    routed by a hash of its name."""

    async def go() -> None:
        ns = await nodes(3, lambda n, k, b: [ctl({"added": json.loads(b).get("add", [])})])
        async with client(ns) as c:
            c._at = 1
            streams = [f"f{i}" for i in range(12)]
            f = await c.follow(streams)
            x = await f.next(2)
            assert isinstance(x, Changed) and x.added == streams
            adds = [[json.loads(b).get("add", []) for b in n.of(codec.K_SUBSCRIBE_MANY)] for n in ns]
            assert adds == [[], [streams], []]
            await f.change(["g"], ["f0"])
            assert await f.next(2) == Changed(["g"])
            assert [json.loads(b) for b in ns[1].of(codec.K_SUBSCRIBE_MANY)][-1] == {"add": ["g"], "remove": ["f0"]}
            await f.change()  # (nothing to change: nothing sent)
            assert len(ns[1].of(codec.K_SUBSCRIBE_MANY)) == 2
            await f.close()
            with pytest.raises(errors.Closed):
                await f.change(["h"])

    run(go)


def test_appends_default_to_two_copies_and_take_their_codec() -> None:
    async def go() -> None:
        ns = await nodes(3)
        async with client(ns) as c:
            s = stream_on(c, 0)
            await c.append(s, "w", 1, 0, EV)
            assert ns[0].of(codec.K_APPEND)[-1][0] == 2
            if codec.HAS_ZSTD:
                await c.append(s, "w", 1, 1, EV, codec.Codec.ZSTD)
                assert ns[0].of(codec.K_APPEND)[-1][1:5] == b"PCZ7"

    run(go)
