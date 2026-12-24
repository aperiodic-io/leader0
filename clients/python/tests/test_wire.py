"""The codec against the shared golden corpus (clients/fixtures), as clients/c/tests/test_wire.c
reads it: every batch format reads as its entry says, today's encoder writes the bytes Rust and
Go write, frames and control requests are byte for byte Rust's, answers read, xxh3 routes as
every SDK routes."""

from __future__ import annotations

import struct
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from leader0_client import codec, errors
from leader0_client.codec import Cursor, EventIn

from .conftest import fixture

STREAM, WRITER, EPOCH = "raw.trades.x", "producer-a", 1700000000123456789


def small_events() -> list[EventIn]:
    return [EventIn(1700000000000001, b"trade-1", b"t1"), EventIn(2), EventIn(3, b"k", b"hello")]


def is_zstd(name: str) -> bool:
    return name.startswith("PCZ7")


@pytest.mark.parametrize("name", sorted(fixture("batch.json")))
def test_batch_corpus_reads_as_its_entry_says(name: str) -> None:
    e = fixture("batch.json")[name]
    raw, r = bytes.fromhex(e["hex"]), e["reads"]
    if is_zstd(name) and not codec.HAS_ZSTD:
        with pytest.raises(errors.Unsupported):
            codec.decode_batch(raw)
        return
    b = codec.decode_batch(raw)
    assert (b.stream, b.writer, b.epoch, b.first_seq, b.count) == (
        r["stream"],
        r["writer"],
        r["epoch"],
        r["first_seq"],
        r["count"],
    )
    got = [[ev.seq, ev.time_us, ev.key.hex(), ev.payload.hex()] for ev in b.events]
    assert got == r["events"]
    assert all(ev.stream == b.stream and ev.writer == b.writer and ev.epoch == b.epoch for ev in b.events)
    if name == "PCB4":
        ins = [EventIn(ev.time_us, ev.key, ev.payload) for ev in b.events]
        assert codec.encode_batch(b.stream, b.writer, b.epoch, b.first_seq, ins) == raw


@pytest.mark.parametrize(
    ("magic", "said"),
    [
        (b"PCB1", "batch format 1: this version reads format 4"),
        (b"PCB2", "batch format 2: this version reads format 4"),
        (b"PCZ2", "batch format 2: this version reads format 4"),
        (b"PCZ3", "batch format 2: this version reads format 4"),
        (b"PCB3", "batch format 3: this version reads format 4"),
        (b"PCZ4", "batch format 3: this version reads format 4"),
        (b"PCZ5", "batch format 3: this version reads format 4"),
        (b"PCB9", "bad batch magic"),
    ],
)
def test_a_batch_of_an_earlier_format_is_refused_by_name(magic: bytes, said: str) -> None:
    body = magic + codec.encode_batch(STREAM, WRITER, EPOCH, 42, small_events())[4:-4]
    with pytest.raises(errors.ProtocolError) as e:
        codec.decode_batch(body + codec.crc32c(body).to_bytes(4, "little"))
    assert str(e.value) == f"leader0: {said}"


def test_encoder_writes_rust_and_go_bytes(wire_json: Any) -> None:
    batch = codec.encode_batch(STREAM, WRITER, EPOCH, 42, small_events())
    assert batch.hex() == wire_json["pcb2"]
    # an Append: u8 copies | batch
    assert codec.encode_frame(codec.K_APPEND, 7, bytes([2]) + batch).hex() == wire_json["append_frame"]
    # an AppendMany: (u32 len | append) each
    pcz = bytes.fromhex(wire_json["pcz2"])
    many = codec.append_many_body([bytes([2]) + batch, bytes([1]) + pcz])
    frame = codec.encode_frame(codec.K_APPEND_MANY, 8, many)
    assert frame.hex() == wire_json["append_many_frame"]
    assert codec.frame_header(frame[:13]) == (codec.K_APPEND_MANY, 8, len(frame) - 13)


def test_frame_header_refuses_lengths_out_of_bounds() -> None:
    with pytest.raises(errors.ProtocolError):
        codec.frame_header(bytes([8, 0, 0, 0]) + bytes(9))
    with pytest.raises(errors.ProtocolError):
        codec.frame_header(bytes([10, 0, 0, 0x10]) + bytes(9))
    with pytest.raises(errors.ProtocolError):
        codec.frame_header(bytes(5))


@pytest.mark.parametrize(
    ("name", "by_id", "size"), [("append_many_acks", codec.ACK_BY_ID, 20), ("append_many_acks_11", 0, 10)]
)
def test_acks_split_one_for_each_append(wire_json: Any, name: str, by_id: int, size: int) -> None:
    acks = bytes.fromhex(wire_json[name])
    got = codec.split_acks(acks, 2)
    assert [a[0] for a in got] == [by_id, by_id | 3] and [a[1] for a in got] == [2, 1]
    assert [len(a) for a in got] == [size, size]
    for n in (0, 1, 3):
        with pytest.raises(errors.ProtocolError):
            codec.split_acks(acks, n)


@given(
    st.lists(st.tuples(st.integers(0, 4), st.booleans(), st.sets(st.integers(0, 2**32 - 1), max_size=9)), max_size=9),
    st.binary(min_size=1, max_size=7),
)
def test_props_acks_of_both_layouts_split_back(acks: list[tuple[int, bool, set[int]]], more: bytes) -> None:
    each = [
        struct.pack(f"<BBIH{len(ids)}I", codec.ACK_BY_ID | s, 1, 7, len(ids), *sorted(ids))
        if by_id
        else bytes([s]) + bytes(9)
        for s, by_id, ids in acks
    ]
    assert codec.split_acks(b"".join(each), len(each)) == each
    with pytest.raises(errors.ProtocolError):  # (no ack fits in 7 bytes)
        codec.split_acks(b"".join(each) + more, len(each) + 1)


def test_control_requests_byte_for_byte(wire_json: Any) -> None:
    c = Cursor()
    c.set("producer-a", 7, 3)
    c.set("b", 1, 0)
    want = wire_json["controls"]
    assert codec.ctl_commit("g", "s", c).decode() == want["commit"]
    assert codec.ctl_cursor_at("s", 2**64 - 1).decode() == want["cursor_at"]
    assert codec.ctl_stream("latest", "s").decode() == want["latest"]
    assert codec.ctl_position("g", "s").decode() == want["position"]
    assert codec.ctl_read_cursor("s", c, 1024).decode() == want["read_cursor"]
    assert codec.ctl_read_cursor("s", Cursor(), 1).decode() == want["read_cursor_empty"]
    assert codec.ctl_read_cursor("s", Cursor(), 1, times=True).decode() == want["read_cursor_timed"]
    assert codec.ctl_hello("tok").decode() == wire_json["hello"]


def test_answers_read(wire_json: Any) -> None:
    resp = wire_json["responses"]
    a = codec.parse_json(resp["cursor"].encode())
    got = Cursor.from_json(a["cursor"])
    assert len(got) == 2 and got.get("producer-a", 7) == 3 and got.get("b", 1) == 0
    assert codec.parse_json(resp["no_cursor"].encode())["cursor"] is None
    latest = codec.parse_json(resp["latest"].encode())
    assert codec.merge_latest([latest]) == []  # (its one value is below the floor 9)
    assert latest["order"][0][1] == "w " and latest["order"][0][0] == 2**64 - 1
    entries = codec.merge_latest([dict(latest, floor=0)])
    assert entries == [(b"k1", bytes([118, 255]))]
    assert codec.parse_json(resp["committed"].encode())["op"] == "committed"


def test_timed_batches_read_and_refuse_any_cut(wire_json: Any) -> None:
    timed = bytes.fromhex(wire_json["timed_batches"])
    events, cur, n = codec.take_batches(timed, True, Cursor())
    assert n == 2 and len(events) == 3  # (the second batch is the first's events again, past the cursor)
    assert cur.get(WRITER, EPOCH) == 45
    for cut in range(len(timed)):
        with pytest.raises(errors.ProtocolError):
            codec.take_batches(timed[:cut], True, Cursor())


def test_r17_xxh3_routes_as_every_sdk(wire_json: Any) -> None:
    for v in wire_json["xxh3"]:
        assert codec.xxh3_64(bytes.fromhex(v["in"])) == int(v["hash"]), len(v["in"]) // 2


def test_r16_dedup_keys(wire_json: Any) -> None:
    assert codec.dedup_key(bytes([7]) * 2000).hex() == wire_json["dedup_long"]
    assert codec.dedup_key(b"trade-1") == b"trade-1"
    assert codec.dedup_key(b"") == b""
    assert codec.dedup_key(bytes(1024)) == bytes(1024)


def test_dropped_events_are_skipped_their_neighbours_keep_sequences(wire_json: Any) -> None:
    for name, first in [("pcb2_dropped", 42), ("pcz2_dropped", 0), ("pcz3_dropped", 0)]:
        raw = bytes.fromhex(wire_json[name])
        if name.startswith("pcz3") and not codec.HAS_ZSTD:
            with pytest.raises(errors.Unsupported):
                codec.decode_batch(raw)
            continue
        b = codec.decode_batch(raw)
        assert [e.seq for e in b.events] == [first, first + 2]
        assert b.first_seq + b.count == first + 3


def test_lz4_and_zstd_blocks_of_matches(wire_json: Any) -> None:
    for name in ["pcz2_matches", "pcz3_matches"]:
        raw = bytes.fromhex(wire_json[name])
        if name.startswith("pcz3") and not codec.HAS_ZSTD:
            with pytest.raises(errors.Unsupported):
                codec.decode_batch(raw)
            continue
        b = codec.decode_batch(raw)
        assert [e.time_us for e in b.events] == [10, 11, 12]
        assert all(e.payload == b"abc" * 40 for e in b.events)


@pytest.mark.parametrize("why", sorted(fixture("wire.json")["pcz3_odd"]))
def test_odd_zstd_blocks_are_refused(why: str, wire_json: Any) -> None:
    # (one standard frame that says its length, and nothing else: every reader refuses the rest)
    raw = bytes.fromhex(wire_json["pcz3_odd"][why])
    with pytest.raises((errors.ProtocolError, errors.Unsupported)):
        codec.decode_batch(raw)


def test_every_flipped_bit_of_a_batch_is_refused() -> None:
    batch = codec.encode_batch(STREAM, WRITER, EPOCH, 42, small_events())
    for i in range(len(batch)):
        for bit in range(8):
            v = bytearray(batch)
            v[i] ^= 1 << bit
            with pytest.raises(errors.ProtocolError):
                codec.decode_batch(bytes(v))


@pytest.mark.parametrize("name", sorted(fixture("go_zstd.json")))
def test_go_zstd_batches_read(name: str) -> None:
    raw = bytes.fromhex(fixture("go_zstd.json")[name])
    if not codec.HAS_ZSTD:
        with pytest.raises(errors.Unsupported):
            codec.decode_batch(raw)
        return
    b = codec.decode_batch(raw)
    assert b.stream == STREAM


# fork events as serde writes them (the vectors wire.json held until main's #4 dropped the key,
# no Core test reading it): keys sorted, U+2028 and non-ASCII raw, control characters escaped
FORKS = [
    ("acme/a", "7b226174223a332c2266726f6d223a2261636d652f61222c2274797065223a22666f726b227d"),
    ("a\u2028b\u2029c", "7b226174223a332c2266726f6d223a2261e280a862e280a963222c2274797065223a22666f726b227d"),
    (
        'q"\\\b\f\n\r\t\u0001\u001f\u007f<>&\u00e9\U0001f30d',
        "7b226174223a332c2266726f6d223a22715c225c5c5c625c665c6e5c725c745c75303030315c75303031667f3c3e26c3a9f09f8c8d222c2274797065223a22666f726b227d",
    ),
]


@pytest.mark.parametrize(("frm", "event"), FORKS)
def test_fork_events_read_and_write_as_serde(frm: str, event: str) -> None:
    ev = codec.parse_control_event(bytes.fromhex(event))
    assert ev is not None and ev.type == "fork" and ev.from_ == frm and ev.at == 3
    assert codec.encode_control_event(ev) == bytes.fromhex(event)
