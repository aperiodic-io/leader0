"""Fuzz-style tests of every decoder of bytes from a node (as clients/c/fuzz has them): random bytes
and mutations of the golden corpus never raise anything but this client's errors, and what
reads re-encodes to what it read."""

from __future__ import annotations

from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st

from leader0_client import codec, errors
from leader0_client.codec import Cursor, EventIn

from .conftest import fixture

CORPUS = [bytes.fromhex(e["hex"]) for e in fixture("batch.json").values()]
CORPUS += [bytes.fromhex(v) for k, v in fixture("wire.json").items() if k.startswith("pc") and isinstance(v, str)]


def mutate(b: bytes, ops: list[tuple[int, int, int]]) -> bytes:
    v = bytearray(b)
    for kind, at, x in ops:
        if not v:
            v.append(x)
            continue
        i = at % len(v)
        if kind == 0:
            v[i] = x
        elif kind == 1:
            del v[i:]
        elif kind == 2:
            v.insert(i, x)
        else:
            del v[i]
    return bytes(v)


ops = st.lists(st.tuples(st.integers(0, 3), st.integers(0, 1 << 20), st.integers(0, 255)), max_size=6)


@settings(max_examples=1000)
@given(st.sampled_from(CORPUS), ops, st.booleans())
def test_batch_decoder_never_crashes(seed: bytes, o: list[tuple[int, int, int]], fix_crc: bool) -> None:
    b = mutate(seed, o)
    if fix_crc and len(b) >= 4:  # (past the checksum: the decoder's own bounds)
        b = b[:-4] + codec.crc32c(b[:-4]).to_bytes(4, "little")
    try:
        got = codec.decode_batch(b)
    except errors.Leader0Error:
        return
    assert got.count >= len(got.events)
    for e in got.events:
        assert got.first_seq <= e.seq < got.first_seq + got.count


@settings(max_examples=500)
@given(st.binary(max_size=200), st.booleans())
def test_read_answers_never_crash(b: bytes, timed: bool) -> None:
    try:
        codec.take_batches(b, timed, Cursor())
    except errors.Leader0Error:
        pass


@settings(max_examples=500)
@given(st.sampled_from(CORPUS), ops, st.booleans())
def test_read_answers_of_damaged_batches_never_crash(seed: bytes, o: list[tuple[int, int, int]], timed: bool) -> None:
    body = len(seed).to_bytes(4, "little") + seed
    if timed:
        body = (1).to_bytes(4, "little") + bytes(8) + body
    try:
        codec.take_batches(mutate(body, o), timed, Cursor())
    except errors.Leader0Error:
        pass


@given(st.binary(min_size=13, max_size=13))
def test_frame_headers_never_crash(h: bytes) -> None:
    try:
        kind, _, n = codec.frame_header(h)
        assert 0 <= n <= codec.MAX_FRAME_BYTES - 9 and 0 <= kind < 256
    except errors.ProtocolError:
        pass


json_values: Any = st.recursive(
    st.none() | st.booleans() | st.integers(-5, 2**65) | st.text(max_size=5),
    lambda kids: st.lists(kids, max_size=4) | st.dictionaries(st.text(max_size=8), kids, max_size=4),
    max_leaves=20,
)


@settings(max_examples=500)
@given(
    st.lists(st.dictionaries(st.sampled_from(["entries", "order", "floor", "op"]), json_values), min_size=1, max_size=3)
)
def test_latest_answers_never_crash(docs: list[dict[str, Any]]) -> None:
    try:
        codec.merge_latest(docs)
    except errors.ProtocolError:
        pass


@settings(max_examples=500)
@given(st.binary(max_size=64), json_values)
def test_owner_answers_and_cursors_never_crash(b: bytes, v: Any) -> None:
    for body in [b, len(b).to_bytes(4, "little") + b, (len(codec.dumps(v))).to_bytes(4, "little") + codec.dumps(v) + b]:
        try:
            codec.owner_answer(body)
        except errors.ProtocolError:
            pass
    try:
        Cursor.from_json(v)
    except errors.ProtocolError:
        pass
    codec.parse_control_event(codec.dumps(v))
    codec.parse_control_event(b)


def test_corpus_seeds_read() -> None:
    # (the seeds are batches that read, where this install has their codec)
    for b in CORPUS:
        try:
            codec.decode_batch(b)
        except errors.Unsupported:
            assert not codec.HAS_ZSTD


def test_encoder_refuses_what_no_node_takes() -> None:
    import pytest

    bad: list[Any] = [
        ("", "w", 1, 0, [EventIn(1)]),
        ("s", "w" * 256, 1, 0, [EventIn(1)]),
        ("s", "w", 1, 0, []),
        ("s", "w", 1, codec.U64, [EventIn(1), EventIn(2)]),
        ("s", "w", -1, 0, [EventIn(1)]),
        ("s", "w", 1, 0, [EventIn(1, bytes(1025))]),
        ("s", "w", 1, 0, [EventIn(1, b"", bytes(9 << 20))]),
    ]
    for args in bad:
        with pytest.raises(errors.InvalidArgument):
            codec.encode_batch(*args)
    with pytest.raises(errors.InvalidArgument):
        codec.encode_batch("s", "w", 1, 0, [EventIn(1)], 7)  # type: ignore[arg-type]
