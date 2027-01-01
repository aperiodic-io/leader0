"""Property and model tests of the codec (hypothesis): batches round-trip and refuse any flipped
bit or cut; a read's batches against a reference of what a cursor takes; LZ4 blocks against a
reference encoder; the merge of nodes' newest values against a reference; xxh3 against the
reference implementation."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from leader0_client import codec, errors
from leader0_client.codec import Codec, Cursor, EventIn

names = st.text(min_size=1, max_size=40).filter(lambda s: 0 < len(s.encode()) <= 255)
u64 = st.integers(0, codec.U64)
events_in = st.lists(
    st.builds(EventIn, u64, st.binary(max_size=40), st.binary(max_size=200)),
    min_size=1,
    max_size=30,
)
codecs = st.sampled_from([Codec.NONE, Codec.ZSTD] if codec.HAS_ZSTD else [Codec.NONE])


@given(names, names, u64, st.integers(0, 2**40), events_in, codecs)
def test_batches_round_trip(stream: str, writer: str, epoch: int, first: int, evs: list[EventIn], cdc: Codec) -> None:
    b = codec.encode_batch(stream, writer, epoch, first, evs, cdc)
    got = codec.decode_batch(b)
    assert (got.stream, got.writer, got.epoch, got.first_seq, got.count) == (stream, writer, epoch, first, len(evs))
    assert [(e.seq, e.time_us, e.key, e.payload) for e in got.events] == [
        (first + i, e.time_us, e.key, e.payload) for i, e in enumerate(evs)
    ]
    # a retry is byte-identical: the same inputs, the same bytes
    assert codec.encode_batch(stream, writer, epoch, first, evs, cdc) == b


@given(events_in, codecs, st.data())
def test_any_flipped_bit_or_cut_is_refused(evs: list[EventIn], cdc: Codec, data: st.DataObject) -> None:
    b = codec.encode_batch("s", "w", 1, 0, evs, cdc)
    i = data.draw(st.integers(0, len(b) - 1))
    bit = data.draw(st.integers(0, 7))
    v = bytearray(b)
    v[i] ^= 1 << bit
    with pytest.raises(errors.ProtocolError):
        codec.decode_batch(bytes(v))
    cut = data.draw(st.integers(0, len(b) - 1))
    with pytest.raises(errors.ProtocolError):
        codec.decode_batch(b[:cut])


# a batch of the reference: (writer, epoch, first, n)
batch_specs = st.lists(
    st.tuples(st.sampled_from(["a", "b"]), st.integers(1, 2), st.integers(0, 12), st.integers(1, 4)),
    max_size=8,
)


@given(
    batch_specs,
    st.dictionaries(st.tuples(st.sampled_from(["a", "b"]), st.integers(1, 2)), st.integers(0, 16)),
    st.booleans(),
)
def test_r12_reads_agree_with_a_reference_cursor(
    specs: list[tuple[str, int, int, int]], start: dict[tuple[str, int], int], timed: bool
) -> None:
    body = b""
    for w, e, first, n in specs:
        b = codec.encode_batch("s", w, e, first, [EventIn(first + i, b"", bytes([first + i])) for i in range(n)])
        body += len(b).to_bytes(4, "little") + b
    if timed:
        body = len(specs).to_bytes(4, "little") + b"".join(i.to_bytes(8, "little") for i in range(len(specs))) + body
    cur = Cursor(start)
    events, after, nb = codec.take_batches(body, timed, cur)
    # the reference: every event at or past its log's position as each batch is read in turn
    pos = dict(start)
    want = []
    for w, e, first, n in specs:
        at = pos.get((w, e), 0)
        want += [(w, e, first + i) for i in range(n) if first + i >= at]
        if (w, e) not in pos or first + n > pos[(w, e)]:
            pos[(w, e)] = first + n
    assert [(x.writer, x.epoch, x.seq) for x in events] == want
    assert after == Cursor(pos) and nb == len(specs)
    assert cur == Cursor(start)  # (the cursor given is not moved)


def lz4_block(seqs: list[tuple[bytes, int, int]], last: bytes) -> tuple[bytes, bytes]:
    """A reference LZ4 encoder of (literals, offset, match length) sequences, and what they say."""
    out, raw = bytearray(), bytearray()

    def length(n: int) -> bytes:
        b = bytearray()
        while n >= 255:
            b.append(255)
            n -= 255
        b.append(n)
        return bytes(b)

    for lit, off, ml in seqs:
        lt, mt = min(len(lit), 15), min(ml - 4, 15)
        out.append(lt << 4 | mt)
        if lt == 15:
            out += length(len(lit) - 15)
        out += lit
        raw += lit
        out += off.to_bytes(2, "little")
        if mt == 15:
            out += length(ml - 4 - 15)
        for _ in range(ml):
            raw.append(raw[-off])
    lt = min(len(last), 15)
    out.append(lt << 4)
    if lt == 15:
        out += length(len(last) - 15)
    out += last
    raw += last
    return bytes(out), bytes(raw)


@given(
    st.lists(st.tuples(st.binary(min_size=1, max_size=300), st.integers(1, 64), st.integers(4, 600)), max_size=6),
    st.binary(max_size=300),
)
def test_lz4_blocks_decode_as_the_reference_says(seqs: list[tuple[bytes, int, int]], last: bytes) -> None:
    # (an offset no further back than what is written)
    fixed, have = [], 0
    for lit, off, ml in seqs:
        have += len(lit)
        fixed.append((lit, min(off, have), ml))
        have += ml
    block, raw = lz4_block(fixed, last)
    assume(block)
    assert codec.lz4_decode(block, len(raw)) == raw
    with pytest.raises(errors.ProtocolError):
        codec.lz4_decode(block, len(raw) + 1)
    if raw:
        with pytest.raises(errors.ProtocolError):
            codec.lz4_decode(block, len(raw) - 1)


@given(st.binary(max_size=64), st.integers(0, 100))
def test_lz4_refuses_garbage_or_decodes_exactly(b: bytes, n: int) -> None:
    try:
        assert len(codec.lz4_decode(b, n)) == n
    except errors.ProtocolError:
        pass


orders = st.tuples(st.integers(0, 3), st.sampled_from(["w", "x"]), st.integers(0, 3), st.integers(0, 3))
answer = st.lists(st.tuples(st.binary(min_size=1, max_size=2), st.binary(max_size=2), orders), max_size=6)


@given(st.lists(answer, min_size=1, max_size=3), st.lists(st.integers(0, 3), min_size=3, max_size=3))
def test_r15_latest_merge_agrees_with_a_reference(
    answers: list[list[tuple[bytes, bytes, Any]]], floors: list[int]
) -> None:
    docs = [
        {
            "op": "latest",
            "entries": [[list(k), list(v)] for k, v, _ in a],
            "order": [list(o) for _, _, o in a],
            "floor": floors[i],
        }
        for i, a in enumerate(answers)
    ]
    floor = max(floors[: len(answers)])
    ref: dict[bytes, tuple[Any, bytes]] = {}
    for a in answers:
        for k, v, o in a:
            if o[2] < floor:
                continue
            if k not in ref or ref[k][0] < o or (ref[k][0] == o and v < ref[k][1]):
                ref[k] = (o, v)
    assert codec.merge_latest(docs) == sorted((k, v) for k, (_, v) in ref.items())
    # the order of the answers does not change the merge
    assert codec.merge_latest(list(reversed(docs))) == codec.merge_latest(docs)


LACKS, BEFORE, AFTER, GONE = range(4)


def start_answer(node: list[int]) -> tuple[Cursor, Cursor, Cursor]:
    """What a node that logged a log's events so answers a time with (``Store::cursor_at``, and the
    gap named with it): its position; the first sequence it lacks if it lacks the one before; and
    where it is up to there, if retention took the one before that."""
    held = [i for i, c in enumerate(node) if c != LACKS]
    if not held:
        return Cursor(), Cursor(), Cursor()
    at = node.index(AFTER) if AFTER in node else held[-1] + 1
    gap = [("w", 1, i) for i in range(at) if node[i] == LACKS and node[at - 1] == LACKS][:1]
    to = gap[0][2] if gap else at
    taken = [("w", 1, to)] if to and node[to - 1] == GONE else []
    return Cursor([("w", 1, at)]), Cursor(gap), Cursor(taken)


def trimmed(node: list[int], n: int) -> list[int]:
    """``node`` once retention took what it held of its first ``n``."""
    return [GONE if i < n and c != LACKS else c for i, c in enumerate(node)]


NODE = st.builds(trimmed, st.lists(st.integers(0, 2), min_size=5, max_size=5), st.integers(0, 5))


@given(st.lists(NODE, min_size=3, max_size=3))
def test_a_start_skips_nothing_logged_since_and_reads_nothing_older(nodes: list[list[int]]) -> None:
    """Why (SkipsNone and StartsAtTime of crates/models/src/start_time.rs, at the code): whatever
    two of three nodes hold of a log, and whenever they logged it, a start skips no event on two
    nodes (acknowledged) that may have been sent since (no node logged it, or a later one of its
    writer's, before that time) and that retention did not take on one of the two; and reads none
    older that two logged before it, if both nodes asked took theirs in order and hold the last."""
    answers = [start_answer(n) for n in nodes[:2]]
    start = codec.start_at(answers)
    assert start == codec.start_at(reversed(answers))
    had = [[c in (BEFORE, GONE) for c in n] for n in nodes[:2]]
    in_order = all(h == sorted(h, reverse=True) for h in had)
    in_order &= all(not any(h) or n[sum(h) - 1] == BEFORE for h, n in zip(had, nodes[:2], strict=True))
    for i in range(5):
        on = [n[i] for n in nodes]
        acked = on.count(LACKS) <= 1
        if i < start.get("w", 1):
            gone = GONE in on[:2] and not {BEFORE, AFTER} & {*on[:2]}
            assert not acked or gone or any(BEFORE in n[i:] for n in nodes), f"{i} skipped"
        else:
            assert not in_order or on.count(BEFORE) < 2, f"{i} is older"


def test_a_start_is_not_a_gap_that_every_node_names() -> None:
    """Why (rule held): retention took a log's start everywhere, and nodes that never held it name
    a gap that never fills: a reader starts where they hold the log, not at the gap."""

    def c(seq: int) -> Cursor:
        return Cursor([("w", 1, seq)])

    assert codec.start_at([(c(50), c(0), Cursor()), (c(60), c(0), Cursor())]) == c(50)
    assert codec.start_at([(c(50), c(0), Cursor()), (c(55), Cursor(), Cursor())]) == c(55)


def test_latest_merge_takes_one_answer_without_its_order() -> None:
    a = {"entries": [[[1], [2]]]}
    b = {"entries": [[[1], [3]]], "order": [[9, "w", 1, 1]]}
    assert codec.merge_latest([a, b]) == [(b"\x01", b"\x02")]
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": [[[300], [1]]], "order": [[1, "w", 1, 1]]}])
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": None}])
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": [[[1], [1]]], "order": [[1, 2, 1, 1]]}])
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": [[[1]]], "order": [[1, "w", 1, 1]]}])
    with pytest.raises(errors.ProtocolError):
        codec.merge_latest([{"entries": [], "order": [], "floor": -1}])


@given(st.one_of(st.binary(max_size=300), st.binary(min_size=1000, max_size=3000)))
def test_xxh3_agrees_with_the_reference(b: bytes) -> None:
    ref = pytest.importorskip("xxhash")
    assert codec.xxh3_64(b) == ref.xxh3_64_intdigest(b)
    assert codec.xxh3_128(b) == ref.xxh3_128_intdigest(b)


@given(st.binary(max_size=3000))
def test_r16_dedup_keys_are_the_id_or_its_hash(b: bytes) -> None:
    k = codec.dedup_key(b)
    assert k == b if len(b) <= 1024 else len(k) == 16 and k == codec.xxh3_128(b).to_bytes(16, "little")


@given(st.lists(st.tuples(names, u64, u64), max_size=10))
def test_cursors_round_trip_through_json(entries: list[tuple[str, int, int]]) -> None:
    c = Cursor(entries)
    back = Cursor.from_json(codec.parse_json(codec.dumps(c.to_json())))
    assert back == c and len(back) == len(c) and list(back) == list(c)


@given(st.text(), st.integers(0, codec.U64))
def test_control_events_round_trip(s: str, n: int) -> None:
    for e in [
        codec.ControlEvent("fork", from_=s, at=n),
        codec.ControlEvent("handoff", from_epoch=n, to=s, note=s[::-1]),
        codec.ControlEvent("checkpoint", state={"s": s, "n": n}),
    ]:
        assert codec.parse_control_event(codec.encode_control_event(e)) == e


@given(st.binary(min_size=1, max_size=2000), st.binary(min_size=1, max_size=8))
def test_zstd_frames_read_alone_and_refuse_bytes_after(raw: bytes, junk: bytes) -> None:
    if not codec.HAS_ZSTD:
        pytest.skip("no zstd module")
    b = codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", raw)], Codec.ZSTD)
    assert codec.decode_batch(b).events[0].payload == raw
    assert codec._zstd is not None
    block = codec._zstd(raw)
    assert codec.zstd_frame_size(block) == (len(raw), len(block))
    with pytest.raises(errors.ProtocolError):
        codec._unzstd_exact(block + junk, len(raw))
    with pytest.raises(errors.ProtocolError):
        codec._unzstd_exact(block, len(raw) + 1)


@given(u64, u64, u64)
def test_r18_an_epoch_after_a_refusal_is_past_its_own_and_the_newest(now: int, old: int, newest: int) -> None:
    """Why: a producer's epoch after a refusal is above its own and above the newest a node named,
    or the node refuses it again; and at least the clock, so a later producer of the writer still
    fences it (the CursorBound model in crates/models/src/cursor.rs: NewestPlusOne, Fence)."""
    e = codec.next_epoch(now, old, newest)
    assert 0 <= e <= codec.U64
    assert e >= now
    assert e > old or old == codec.U64
    assert e > newest or newest == codec.U64
    # (and no further than it must go)
    assert e in (now, min(old + 1, codec.U64), min(newest + 1, codec.U64))


@given(u64, u64)
def test_a_claim_after_a_refusal_is_past_its_fence_and_the_clock(now: int, fence: int) -> None:
    """Why: an owner's claim after a refusal naming ``fence`` is above it and at least the clock
    (``next_epoch(now, 0, fence)``, the OwnedClockAhead model's past_fence in
    crates/models/src/owned.rs): at or below the fence it is refused again, below the clock it
    is behind a claim this clock already made."""
    e = codec.next_epoch(now, 0, fence)
    assert e >= now
    assert e > fence or fence == codec.U64
    assert e in (now, min(fence + 1, codec.U64))


# The join of two of a group's positions (``join_positions``; the Resume model's rule A, ``ResumeLogs``'
# ``LogFloor``, crates/models/src/consumers.rs; crates/wire/src/cursor.rs ``join_positions``), against a
# reference: where a cursor reads a log is its entry, else "for good" below a later epoch's fold mark.
FOLDED = codec.U64


def reads_at(c: Cursor, w: str, e: int) -> int:
    if (w, e) in c:
        return c.get(w, e)
    return FOLDED if any(x == w and y > e and s == FOLDED for x, y, s in c) else 0


small_cursors = st.lists(
    st.tuples(st.sampled_from("ab"), st.integers(1, 4), st.sampled_from([0, 1, 5, FOLDED])), max_size=8
).map(lambda es: Cursor({(w, e): s for w, e, s in es}))


def form(c: Cursor) -> list[tuple[str, int, int]]:
    return sorted(c)


@given(small_cursors, small_cursors, small_cursors, st.integers(0, 1), st.integers(0, 1))
def test_a_groups_positions_join_to_the_further_each_reads_per_log(
    a: Cursor, b: Cursor, c: Cursor, ga: int, gb: int
) -> None:
    """Why: the join is a pointwise max of where each reads a log, in one form whatever the order
    (rule A, crates/wire/src/cursor.rs ``join_positions``): every node's join is then the same."""
    g, ab = codec.join_positions(ga, a, gb, b)
    assert g == max(ga, gb)
    assert form(ab) == form(codec.join_positions(gb, b, ga, a)[1])
    # (every log they could name, and epochs on either side: one neither names must not turn read)
    for w, e in [(w, e) for w in "abc" for e in (0, 1, 2, 3, 4, 5, codec.U64)]:
        want = max(reads_at(a, w, e), reads_at(b, w, e)) if ga == gb else reads_at(a if ga > gb else b, w, e)
        assert reads_at(ab, w, e) == want
    assert form(codec.join_positions(g, ab, g, ab)[1]) == form(ab)
    left = codec.join_positions(0, codec.join_positions(0, a, 0, b)[1], 0, c)[1]
    right = codec.join_positions(0, a, 0, codec.join_positions(0, b, 0, c)[1])[1]
    assert form(left) == form(right)


def test_a_position_that_a_fold_left_out_does_not_come_back_from_an_answer_that_names_the_log() -> None:
    """Why: a log a fold dropped stays read (Go's ``joinPositions``): an older answer naming it does not bring it back."""
    folded, old = Cursor([("w", 2, FOLDED)]), Cursor([("w", 1, 5)])
    assert form(codec.join_positions(0, folded, 0, old)[1]) == [("w", 2, FOLDED)]
    both = Cursor([("w", 1, FOLDED), ("w", 2, FOLDED)])
    assert codec.join_positions(1, both, 0, old) == (1, folded)
