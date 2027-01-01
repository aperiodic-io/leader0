"""Leader0's wire formats (crates/wire/src/proto.rs; the Go SDK's wire.go)::

  frame := u32 len | u8 kind | u64 req_id | body            (len covers kind..body)
  batch := "PCB4" | u16 len | stream | u16 len | writer | u64 epoch | u64 first_seq
         | u32 count | u64 ident | count * (u64 time | u16 key_len | u32 payload_len | key | payload)
         | u32 crc32c(everything before)
  PCZ6:  header as PCB4 | u32 raw_len | count * (u64 time | u16 key_len | u32 payload_len | key)
         | u32 block_len | lz4 block of every payload | u32 crc32c
  PCZ7:  PCZ6 with the block one zstd frame

An event dropped as a duplicate keeps its key: in a PCB4, payload_len 2^32-1 and no payload; in
a compressed batch, payload_len's top bit set, its bytes still in the block. The formats before
(PCB1 to PCB3, PCZ2 to PCZ5) are refused, naming their version.

All integers are little-endian. Every length read is the sender's claim: it is checked against
the bytes there before anything is sized from it. Pure Python: zstd blocks need a zstd module
(the standard library's ``compression.zstd`` from 3.14, else ``zstandard``); without one a zstd
batch read is :class:`~leader0_client.errors.Unsupported` and a producer writes PCB4.
"""

from __future__ import annotations

import enum
import itertools
import json
import struct
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from . import _xxh3
from .errors import InvalidArgument, ProtocolError, Unsupported

# frame kinds (proto.rs, Kind)
K_HELLO = 1
K_APPEND = 2
K_ACK = 4
K_CONTROL = 5
K_CONTROL_RESP = 6
K_ERROR = 7
K_BATCHES = 8
K_SUBSCRIBE = 9
K_PUSH = 10
K_SUBSCRIBE_MANY = 12
K_APPEND_MANY = 14
K_TIMED_BATCHES = 17
K_OWNER = 19

#: the peer protocol this client speaks, and the oldest it takes (the Go SDK's wire.go)
PEER_PROTOCOL = 19
OLDEST_PEER_PROTOCOL = 19
MAX_FRAME_BYTES = 16 << 20
MAX_BATCH_BYTES = 8 << 20
MAX_EVENTS = 65536
MAX_KEY = 1024
MAX_NAME = 255
MAX_PARTS_PER_FRAME = 4096
MAX_CURSOR_LOGS = 4096
U64 = (1 << 64) - 1

_TOMBSTONE = 0xFFFFFFFF  # PCB4: a dropped event
_DROPPED = 0x80000000  # PCZ6, PCZ7: a dropped event's payload length flag
_ZSTD_MAGIC = 0xFD2FB528

xxh3_64 = _xxh3.xxh3_64
xxh3_128 = _xxh3.xxh3_128

# ---- zstd, if this Python has a module for it ----

_unzstd: Callable[[bytes, int], bytes] | None = None
_zstd: Callable[[bytes], bytes] | None = None
try:  # pragma: no cover - which one depends on the Python
    from compression import zstd as _std_zstd  # type: ignore[import-not-found,unused-ignore]

    def _std_unzstd(b: bytes, n: int) -> bytes:
        return bytes(_std_zstd.decompress(b))

    _unzstd, _zstd = _std_unzstd, lambda b: bytes(_std_zstd.compress(b, level=3))
except ImportError:  # pragma: no cover
    try:
        import zstandard as _zstandard

        def _zs_unzstd(b: bytes, n: int) -> bytes:
            return bytes(_zstandard.ZstdDecompressor().decompress(b, max_output_size=n))

        _unzstd = _zs_unzstd
        _zstd = lambda b: bytes(_zstandard.ZstdCompressor(level=3, write_content_size=True).compress(b))  # noqa: E731
    except ImportError:
        pass

#: whether zstd batches (PCZ7: every Go and Rust producer's default) read and write here
HAS_ZSTD = _unzstd is not None


# ---- CRC-32C (Castagnoli, reflected 0x82F63B78) ----


def _crc_table() -> list[int]:
    t = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        t.append(c)
    return t


_CRC = _crc_table()


def crc32c(b: bytes | bytearray | memoryview) -> int:
    c = 0xFFFFFFFF
    t = _CRC
    for x in bytes(b):
        c = t[(c ^ x) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


# ---- events and batches ----


@dataclass(frozen=True, slots=True)
class EventIn:
    """An event to append: its time (µs), its key (a dedup id as :func:`dedup_key` makes it, or a
    compacted stream's key; empty: none) and its payload."""

    time_us: int
    key: bytes = b""
    payload: bytes = b""


@dataclass(frozen=True, slots=True)
class Event:
    """An event read: its writer log (stream, writer, epoch), its sequence number in it, its time,
    key and payload."""

    stream: str
    writer: str
    epoch: int
    seq: int
    time_us: int
    key: bytes
    payload: bytes


@dataclass(frozen=True, slots=True)
class Batch:
    """A batch read: ``count`` events from ``first_seq``, those dropped included (it ends at
    ``first_seq + count``); ``events`` those not dropped."""

    stream: str
    writer: str
    epoch: int
    first_seq: int
    count: int
    events: list[Event]


class Codec(enum.IntEnum):
    """How a batch's payloads are compressed: none (PCB4), or zstd (PCZ7)."""

    NONE = 0
    ZSTD = 2


def dedup_key(event_id: bytes) -> bytes:
    """A dedup id as it travels (every SDK's dedup_key): itself up to 1024 bytes, a longer one its
    16-byte xxh3-128 (low half first, little-endian)."""
    if len(event_id) <= MAX_KEY:
        return bytes(event_id)
    return xxh3_128(bytes(event_id)).to_bytes(16, "little")


def _name(s: str, what: str) -> bytes:
    b = s.encode() if isinstance(s, str) else b""
    if not 0 < len(b) <= MAX_NAME:
        raise InvalidArgument(f"leader0: {what} names must be 1..255 bytes")
    return b


def check_name(s: str, what: str = "stream") -> str:
    _name(s, what)
    return s


def encode_batch(
    stream: str,
    writer: str,
    epoch: int,
    first_seq: int,
    events: Sequence[EventIn],
    codec: Codec = Codec.NONE,
) -> bytes:
    """A batch as an append sends it: PCB4, or PCZ7 with ``Codec.ZSTD``. Its identity is
    (stream, writer, epoch, first_seq); a retry sends these very bytes."""
    s, w = _name(stream, "stream"), _name(writer, "writer")
    n = len(events)
    if not 0 < n <= MAX_EVENTS or not 0 <= epoch <= U64 or not 0 <= first_seq or first_seq + n > U64:
        raise InvalidArgument("leader0: a batch of 1..65536 events, its end (first_seq + count) at most 2^64 - 1")
    if codec not in (Codec.NONE, Codec.ZSTD):
        raise InvalidArgument(f"leader0: codec {codec!r}")
    z = codec == Codec.ZSTD
    if z and _zstd is None:
        raise Unsupported("leader0: zstd batches need a zstd module (pip install leader0-client[zstd])")
    total = 0
    for e in events:
        if len(e.key) > MAX_KEY or len(e.payload) >= _DROPPED or not 0 <= e.time_us <= U64:
            raise InvalidArgument("leader0: dedup key or payload too long")
        total += len(e.payload)
        if total > 4 * MAX_BATCH_BYTES:
            raise InvalidArgument("leader0: a batch over 8 MiB")
    out = bytearray(b"PCZ7" if z else b"PCB4")
    out += struct.pack("<H", len(s)) + s + struct.pack("<H", len(w)) + w
    out += struct.pack("<QQIQ", epoch, first_seq, n, 0)  # (ident 0: the batch is its own identity)
    if z:
        out += struct.pack("<I", total)
    for e in events:
        out += struct.pack("<QHI", e.time_us, len(e.key), len(e.payload)) + e.key
        if not z:
            out += e.payload
    if z:
        assert _zstd is not None
        block = _zstd(b"".join(e.payload for e in events))
        out += struct.pack("<I", len(block)) + block
    if len(out) + 4 > MAX_BATCH_BYTES:
        raise InvalidArgument("leader0: a batch over 8 MiB")
    out += struct.pack("<I", crc32c(out))
    return bytes(out)


class _Reader:
    __slots__ = ("at", "b")

    def __init__(self, b: bytes, at: int = 0) -> None:
        self.b, self.at = b, at

    def take(self, n: int) -> bytes:
        if n > len(self.b) - self.at:
            raise ProtocolError("leader0: truncated batch")
        v = self.b[self.at : self.at + n]
        self.at += n
        return v

    def u16(self) -> int:
        return int.from_bytes(self.take(2), "little")

    def u32(self) -> int:
        return int.from_bytes(self.take(4), "little")

    def u64(self) -> int:
        return int.from_bytes(self.take(8), "little")

    def left(self) -> int:
        return len(self.b) - self.at


def lz4_decode(src: bytes, out_len: int) -> bytes:
    """An LZ4 block decoded to exactly out_len bytes, or ProtocolError."""
    n = len(src)
    if n == 0:
        if out_len:
            raise ProtocolError("leader0: damaged lz4 block")
        return b""
    out = bytearray()
    ip = 0
    bad = ProtocolError("leader0: damaged lz4 block")
    while True:
        if ip >= n:
            raise bad
        token = src[ip]
        ip += 1
        lit = token >> 4
        if lit == 15:
            while True:
                if ip >= n:
                    raise bad
                x = src[ip]
                ip += 1
                lit += x
                if lit > out_len:
                    raise bad
                if x != 255:
                    break
        if lit > n - ip or lit > out_len - len(out):
            raise bad
        out += src[ip : ip + lit]
        ip += lit
        if ip == n:
            break  # the last sequence: literals alone
        if n - ip < 2:
            raise bad
        off = src[ip] | src[ip + 1] << 8
        ip += 2
        if off == 0 or off > len(out):
            raise bad
        ml = token & 15
        if ml == 15:
            while True:
                if ip >= n:
                    raise bad
                x = src[ip]
                ip += 1
                ml += x
                if ml > out_len:
                    raise bad
                if x != 255:
                    break
        ml += 4
        if ml > out_len - len(out):
            raise bad
        start = len(out) - off
        if ml <= off:
            out += out[start : start + ml]
        else:  # (overlapping: byte by byte)
            for i in range(ml):
                out.append(out[start + i])
    if len(out) != out_len:
        raise bad
    return bytes(out)


def zstd_frame_size(b: bytes) -> tuple[int, int]:
    """One standard zstd frame's (content size, compressed size), or ProtocolError: a frame
    without its content size, a skippable or legacy frame, a reserved block type."""
    bad = ProtocolError("leader0: damaged compressed block: not one zstd frame of its length")
    if len(b) < 6 or int.from_bytes(b[:4], "little") != _ZSTD_MAGIC:
        raise bad
    fhd = b[4]
    fcs_flag, single, checksum, did = fhd >> 6, (fhd >> 5) & 1, (fhd >> 2) & 1, fhd & 3
    if fhd & 0x08:
        raise bad  # (reserved bit)
    at = 5 + (0 if single else 1) + (0, 1, 2, 4)[did]
    fcs_len = (1 if single else 0, 2, 4, 8)[fcs_flag]
    if fcs_len == 0 or len(b) < at + fcs_len:
        raise bad
    size = int.from_bytes(b[at : at + fcs_len], "little") + (256 if fcs_len == 2 else 0)
    at += fcs_len
    while True:
        if len(b) - at < 3:
            raise bad
        h = int.from_bytes(b[at : at + 3], "little")
        at += 3
        last, kind, bsize = h & 1, (h >> 1) & 3, h >> 3
        if kind == 3:
            raise bad
        at += 1 if kind == 1 else bsize
        if at > len(b):
            raise bad
        if last:
            break
    at += 4 if checksum else 0
    if at > len(b):
        raise bad
    return size, at


def _unzstd_exact(b: bytes, raw_len: int) -> bytes:
    size, whole = zstd_frame_size(b)
    if size != raw_len or whole != len(b):
        raise ProtocolError("leader0: damaged compressed block: not one zstd frame of its length")
    if _unzstd is None:
        raise Unsupported("leader0: a zstd batch, and no zstd module here (pip install leader0-client[zstd])")
    try:
        out = _unzstd(b, raw_len)
    except Exception as e:  # (the module's own error, whichever module)
        raise ProtocolError(f"leader0: damaged compressed block: {e}") from None
    if len(out) != raw_len:
        raise ProtocolError("leader0: damaged compressed block: not its length")
    return out


#: the format of each magic before 4's
_OLD_FORMATS = {b"PCB1": 1, b"PCB2": 2, b"PCZ2": 2, b"PCZ3": 2, b"PCB3": 3, b"PCZ4": 3, b"PCZ5": 3}


def decode_batch(b: bytes, skip: Cursor | None = None) -> Batch:
    """A batch read (PCB4, PCZ6 lz4, PCZ7 zstd), its checksum and every bound
    checked; ProtocolError if it does not read. With ``skip``, the events before its position of
    the batch's log are left out."""
    b = bytes(b)
    if not 32 <= len(b) <= MAX_BATCH_BYTES:
        raise ProtocolError("leader0: bad batch length")
    if crc32c(memoryview(b)[:-4]) != int.from_bytes(b[-4:], "little"):
        raise ProtocolError("leader0: batch checksum mismatch")
    m = b[:4]
    if m in _OLD_FORMATS:
        raise ProtocolError(f"leader0: batch format {_OLD_FORMATS[m]}: this version reads format 4")
    zst = m == b"PCZ7"
    z = zst or m == b"PCZ6"
    if not z and m != b"PCB4":
        raise ProtocolError("leader0: bad batch magic")
    r = _Reader(b[:-4], 4)
    sb = r.take(r.u16())
    wb = r.take(r.u16())
    epoch, first, count = r.u64(), r.u64(), r.u32()
    r.u64()  # ident
    if not (0 < len(sb) <= MAX_NAME and 0 < len(wb) <= MAX_NAME and 0 < count <= MAX_EVENTS) or first + count > U64:
        raise ProtocolError("leader0: bad batch header")
    try:
        stream, writer = sb.decode(), wb.decode()
    except UnicodeDecodeError:
        raise ProtocolError("leader0: a name that is not UTF-8") from None
    start = skip.get(writer, epoch) if skip is not None else 0
    events: list[Event] = []
    if not z:
        for i in range(count):
            t, k, n = r.u64(), r.u16(), r.u32()
            key = r.take(k)
            if n == _TOMBSTONE:
                continue
            pl = r.take(n)
            if first + i >= start:
                events.append(Event(stream, writer, epoch, first + i, t, key, pl))
        if r.left():
            raise ProtocolError("leader0: trailing bytes in batch")
        return Batch(stream, writer, epoch, first, count, events)
    raw_len = r.u32()
    cols = []
    total = 0
    for _ in range(count):
        t, k, n = r.u64(), r.u16(), r.u32()
        key = r.take(k)
        cols.append((t, key, n & ~_DROPPED, bool(n & _DROPPED)))
        total += n & ~_DROPPED
    block_len = r.u32()
    if total != raw_len or raw_len > 4 * MAX_BATCH_BYTES or block_len != r.left():
        raise ProtocolError("leader0: bad compressed batch")
    block = r.take(block_len)
    raw = _unzstd_exact(block, raw_len) if zst else lz4_decode(block, raw_len)
    at = 0
    for i, (t, key, n, dropped) in enumerate(cols):
        if not dropped and first + i >= start:
            events.append(Event(stream, writer, epoch, first + i, t, key, raw[at : at + n]))
        at += n
    return Batch(stream, writer, epoch, first, count, events)


# ---- frames ----


def encode_frame(kind: int, req_id: int, body: bytes) -> bytes:
    return struct.pack("<IBQ", 9 + len(body), kind, req_id) + body


def frame_header(h: bytes) -> tuple[int, int, int]:
    """A frame's header: (kind, id, body length); refused outside 9..MAX_FRAME_BYTES."""
    if len(h) != 13:
        raise ProtocolError("leader0: a frame header of 13 bytes")
    n, kind, rid = struct.unpack("<IBQ", h)
    if not 9 <= n <= MAX_FRAME_BYTES:
        raise ProtocolError(f"leader0: a frame of {n} bytes")
    return kind, rid, n - 9


def append_many_body(appends: Iterable[bytes]) -> bytes:
    """An AppendMany's body: (u32 len | append body) each."""
    return b"".join(struct.pack("<I", len(a)) + a for a in appends)


#: set in the first byte of an ack, which names its nodes by id (peer protocol 12); the rest of
#: that byte is its status
ACK_BY_ID = 0x80


def ack_len(b: bytes, at: int = 0) -> int:
    """The length of the ack at ``at``, or -1 if none is there (the node's ``ack_len``): u8
    ACK_BY_ID | status, u8 copies, the batch's CRC, a u16 count and as many u32 node ids, in
    ascending order."""
    left = len(b) - at
    if left < 8 or not b[at] & ACK_BY_ID or b[at] & ~ACK_BY_ID > 4:
        return -1
    n = int.from_bytes(b[at + 6 : at + 8], "little")
    if left < 8 + 4 * n:
        return -1
    ids = struct.unpack_from(f"<{n}I", b, at + 8)
    return 8 + 4 * n if all(x < y for x, y in itertools.pairwise(ids)) else -1


def split_acks(body: bytes, n: int) -> list[bytes]:
    """An AppendMany's answer: its n acks."""
    acks: list[bytes] = []
    at = 0
    while len(acks) < n and (size := ack_len(body, at)) > 0:
        acks.append(body[at : at + size])
        at += size
    if len(acks) != n or at != len(body):
        raise ProtocolError(f"leader0: {len(body)} bytes of acks for {n} appends")
    return acks


# ---- cursors ----


class Cursor:
    """A position in a stream: per writer log (writer, epoch), the next sequence to read."""

    __slots__ = ("_m",)

    def __init__(self, entries: Mapping[tuple[str, int], int] | Iterable[tuple[str, int, int]] = ()) -> None:
        self._m: dict[tuple[str, int], int] = {}
        if isinstance(entries, Mapping):
            for (w, e), s in entries.items():
                self.set(w, e, s)
        else:
            for w, e, s in entries:
                self.set(w, e, s)

    def get(self, writer: str, epoch: int) -> int:
        """The next sequence of the log (0: the cursor names none)."""
        return self._m.get((writer, epoch), 0)

    def set(self, writer: str, epoch: int, seq: int) -> None:
        check_name(writer, "writer")
        if not (0 <= epoch <= U64 and 0 <= seq <= U64):
            raise InvalidArgument("leader0: a cursor's numbers are u64")
        self._m[(writer, epoch)] = seq

    def __contains__(self, log: object) -> bool:
        return log in self._m

    def __len__(self) -> int:
        return len(self._m)

    def __iter__(self) -> Iterator[tuple[str, int, int]]:
        return iter([(w, e, s) for (w, e), s in self._m.items()])

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Cursor) and self._m == other._m

    def __hash__(self) -> int:  # pragma: no cover - (mutable: by identity)
        return id(self)

    def __repr__(self) -> str:
        return f"Cursor({list(self)!r})"

    def copy(self) -> Cursor:
        c = Cursor()
        c._m = dict(self._m)
        return c

    def to_json(self) -> list[list[Any]]:
        """As the wire has it: [[writer, epoch, seq], ...]."""
        return [[w, e, s] for (w, e), s in self._m.items()]

    @staticmethod
    def from_json(v: Any) -> Cursor:
        """A cursor from JSON (an array of [writer, epoch, seq]), or ProtocolError."""
        if not isinstance(v, list):
            raise ProtocolError("leader0: a cursor that does not read")
        c = Cursor()
        for e in v:
            if not (isinstance(e, list) and len(e) == 3 and isinstance(e[0], str) and is_u64(e[1]) and is_u64(e[2])):
                raise ProtocolError("leader0: a cursor that does not read")
            try:
                c.set(e[0], e[1], e[2])
            except InvalidArgument:
                raise ProtocolError("leader0: a cursor that does not read") from None
        return c


def take_batches(body: bytes, timed: bool, cursor: Cursor) -> tuple[list[Event], Cursor, int]:
    """A Batches body (repeated u32 len | batch), or a TimedBatches body (u32 n | n u64 times |
    the same): each event past the cursor's position, the cursor past each batch, and how many
    batches. A damaged answer moves nothing: ProtocolError."""
    at, n = 0, len(body)
    if timed:
        # (u32 count | count * u64 time | the batches, one for each time and nothing after)
        if n < 4:
            raise ProtocolError("leader0: timed batches without their count")
        times = int.from_bytes(body[:4], "little")
        if times > (n - 4) // 8:
            raise ProtocolError("leader0: timed batches cut short")
        at = 4 + 8 * times
        p = at
        for _ in range(times):
            if n - p < 4 or int.from_bytes(body[p : p + 4], "little") > n - p - 4:
                raise ProtocolError("leader0: timed batches cut short")
            p += 4 + int.from_bytes(body[p : p + 4], "little")
        if p != n:
            raise ProtocolError("leader0: timed batches cut short")
    nxt = cursor.copy()
    events: list[Event] = []
    batches = 0
    while n - at >= 4:
        ln = int.from_bytes(body[at : at + 4], "little")
        if n - at - 4 < ln:
            raise ProtocolError("leader0: truncated batches")
        b = decode_batch(body[at + 4 : at + 4 + ln], nxt)
        events += b.events
        end = b.first_seq + b.count
        if (b.writer, b.epoch) not in nxt or end > nxt.get(b.writer, b.epoch):
            nxt.set(b.writer, b.epoch, end)
        batches += 1
        at += 4 + ln
    if at != n:
        raise ProtocolError("leader0: truncated batches")
    return events, nxt, batches


# ---- JSON, as serde writes and reads it ----


def dumps(v: Any) -> bytes:
    """v as serde_json writes it: no spaces, non-ASCII raw, control characters escaped."""
    return json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode()


def parse_json(b: bytes) -> Any:
    """A node's JSON answer, or ProtocolError."""
    try:
        return json.loads(bytes(b))
    except (ValueError, UnicodeDecodeError):
        raise ProtocolError(f"leader0: an answer that does not read: {bytes(b[:100])!r}") from None


def is_u64(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= U64


# ---- control requests, byte for byte as serde writes proto.rs Control ----


def ctl_hello(token: str) -> bytes:
    return dumps({"token": token, "node_id": None, "protocol": PEER_PROTOCOL})


def ctl_stream(op: str, stream: str) -> bytes:
    """{"op":op,"stream":stream}: latest, nodes, floor, delete."""
    return dumps({"op": op, "stream": stream})


def ctl_cursor_at(stream: str, time_ms: int) -> bytes:
    return dumps({"op": "cursor_at", "stream": stream, "time_ms": time_ms})


FOLDED = U64  # a cursor's fold mark: this epoch of the writer, and every lower one it does not name, is read to its end


def _reads_from(c: Cursor, writer: str, epoch: int) -> int:
    """Where ``c`` reads log (writer, epoch) from: its entry; for one it does not name, for good
    (``FOLDED``) if a later epoch of the writer is a mark, else its start (0)."""
    if (writer, epoch) in c:
        return c.get(writer, epoch)
    return FOLDED if any(w == writer and e > epoch and s == FOLDED for w, e, s in c) else 0


def normal_position(c: Cursor) -> Cursor:
    """``c`` in the fewest entries that read as it does (Rust's ``normal``, Go's ``normalPosition``):
    per writer with a mark (its highest folded epoch), none below its floor (the lowest epoch below
    the mark it names short of its end, or else the mark), no other folded one below the mark, and
    none at its start above the mark."""
    marks: dict[str, int] = {}
    for w, e, s in c:
        if s == FOLDED and e > marks.get(w, -1):
            marks[w] = e
    floors = dict(marks)
    for w, e, s in c:
        if w in marks and s != FOLDED and e < marks[w] and e < floors[w]:
            floors[w] = e
    out = Cursor()
    for w, e, s in c:
        below = w in floors and e < floors[w]
        unread = s == 0 and (w not in marks or e > marks[w])
        marked = s == FOLDED and w in marks and e < marks[w]
        if not (below or unread or marked):
            out.set(w, e, s)
    return out


def join_positions(ga: int, a: Cursor, gb: int, b: Cursor) -> tuple[int, Cursor]:
    """Two commits of a group's position as one (Rust's ``join_positions``, Go's ``joinPositions``;
    the Resume model's rule A): the higher generation's whole; of one generation, per writer log the
    further of where each reads it from, in its normal form. A pointwise max: the same whatever the
    order."""
    if ga != gb:
        return (ga, normal_position(a)) if ga > gb else (gb, normal_position(b))
    out = Cursor()
    for c in (a, b):
        for w, e, _ in c:
            out.set(w, e, max(_reads_from(a, w, e), _reads_from(b, w, e)))
    return ga, normal_position(out)


def ctl_position(group: str, stream: str) -> bytes:
    return dumps({"op": "position", "group": group, "stream": stream})


def ctl_commit(group: str, stream: str, cursor: Cursor, generation: int = 0) -> bytes:
    d: dict[str, Any] = {"op": "commit", "group": group, "stream": stream, "cursor": cursor.to_json()}
    if generation:
        d["generation"] = generation
    return dumps(d)


def ctl_read_cursor(stream: str, cursor: Cursor, max_bytes: int, times: bool = False) -> bytes:
    d: dict[str, Any] = {"op": "read_cursor", "stream": stream, "cursor": cursor.to_json(), "max_bytes": max_bytes}
    if times:
        d["times"] = True
    return dumps(d)


def ctl_streams(prefix: str, after: str, limit: int) -> bytes:
    return dumps({"op": "streams", "prefix": prefix, "after": after, "limit": limit})


def ctl_subscribe(stream: str, cursor: Cursor) -> bytes:
    return dumps({"stream": stream, "cursor": cursor.to_json()})


def ctl_subscribe_many(add: Sequence[str], remove: Sequence[str]) -> bytes:
    """A change of a feed (SubscribeMany: removes first), each list left out if empty."""
    d: dict[str, Any] = {}
    if add:
        d["add"] = list(add)
    if remove:
        d["remove"] = list(remove)
    return dumps(d)


def owner_request(head: Mapping[str, Any], tail: bytes = b"") -> bytes:
    """An owner's request (proto's encode_owner): u32 len | its JSON head | tail."""
    h = dumps(dict(head))
    return struct.pack("<I", len(h)) + h + tail


def owner_answer(body: bytes) -> tuple[dict[str, Any], bytes]:
    """An owner's answer: its JSON head and its tail, or ProtocolError."""
    if len(body) < 4:
        raise ProtocolError("leader0: an owner's frame cut short")
    n = int.from_bytes(body[:4], "little")
    if n > len(body) - 4:
        raise ProtocolError("leader0: an owner's frame cut short")
    head = parse_json(body[4 : 4 + n])
    if not isinstance(head, dict) or not isinstance(head.get("is"), str):
        raise ProtocolError("leader0: an owner's answer without what it is")
    return head, bytes(body[4 + n :])


# ---- a compacted stream's newest values ----


def _u64_of(v: Any) -> int:
    if not is_u64(v):
        raise ProtocolError("leader0: an answer to latest that does not read")
    return int(v)


def _bytes_of(v: Any) -> bytes:
    if not isinstance(v, list) or not all(is_u64(x) and x < 256 for x in v):
        raise ProtocolError("leader0: an answer to latest that does not read")
    return bytes(v)


def start_at(answers: Iterable[tuple[Cursor, Cursor, Cursor]]) -> Cursor:
    """The start from several nodes' answers to a time (Rust's ``start_at``, the StartTime model in
    crates/models/src/start_time.rs), each its position; the first sequence it lacks of the logs it
    lacks the one just before that of; and the logs whose batch before either place its retention
    took. Per writer log the furthest a node vouches for: all up to its position was sent before
    that time, or up to the first of the gap that ends there (rules ``furthest``, ``gaps``);
    nothing, if retention took the batch before it, logged whenever (rule ``taken``). But no less
    than the least position answered, which an acknowledged batch logged since is at or past, on
    the node asked that holds it (rule ``held``: a gap retention made everywhere never fills)."""
    logs: dict[tuple[str, int], tuple[int, int]] = {}
    for cursor, gaps, taken in answers:
        for w, e, at in cursor:
            vouched = 0 if (w, e) in taken else min(at, gaps.get(w, e)) if (w, e) in gaps else at
            far, least = logs.get((w, e), (vouched, at))
            logs[w, e] = (max(far, vouched), min(least, at))
    return Cursor({log: max(x) for log, x in logs.items()})


def merge_latest(answers: Sequence[Mapping[str, Any]]) -> list[tuple[bytes, bytes]]:
    """Nodes' answers to latest merged (Go's mergeLatest, crates/models/src/latest.rs): each key's
    newest by the order its node answers with it, the smaller value of two of one order, none
    below the highest floor among them; an answer without its order (a node before it) is taken
    alone. Sorted by key."""
    use = list(answers)
    for a in answers:
        e, o = a.get("entries"), a.get("order")
        if not isinstance(e, list) or not isinstance(o, list) or len(o) != len(e):
            use = use[:1]
    floor = 0
    for a in use:
        if "floor" in a and a["floor"] is not None:
            floor = max(floor, _u64_of(a["floor"]))
    best: dict[bytes, tuple[tuple[int, str, int, int], bytes]] = {}
    for a in use:
        e, o = a.get("entries"), a.get("order")
        if not isinstance(e, list):
            raise ProtocolError("leader0: an answer to latest that does not read")
        ordered = isinstance(o, list) and len(o) == len(e)
        for i, kv in enumerate(e):
            if not isinstance(kv, list) or len(kv) != 2:
                raise ProtocolError("leader0: an answer to latest that does not read")
            k, v = _bytes_of(kv[0]), _bytes_of(kv[1])
            order: tuple[int, str, int, int] = (0, "", 0, 0)
            if ordered:
                assert isinstance(o, list)
                ov = o[i]
                if not (isinstance(ov, list) and len(ov) == 4 and isinstance(ov[1], str)):
                    raise ProtocolError("leader0: an answer to latest that does not read")
                order = (_u64_of(ov[0]), ov[1], _u64_of(ov[2]), _u64_of(ov[3]))
                if order[2] < floor:
                    continue  # (a deleted value, from a node behind the delete)
            have = best.get(k)
            if have is None or have[0] < order or (have[0] == order and v < have[1]):
                best[k] = (order, v)
    return [(k, best[k][1]) for k in sorted(best)]


# ---- owned streams' control events ----


@dataclass(frozen=True, slots=True)
class ControlEvent:
    """An owned stream's control event (Go's ControlEvent, Rust's owned::ControlEvent): an event
    whose payload is JSON with a "type". "checkpoint": ``state``, the owner's state; "handoff":
    the owner of epoch ``from_epoch`` hands the stream to ``to``, with ``note``; "fork": a fork
    of ``from_`` at ``at``."""

    type: str
    state: Any = None
    from_epoch: int = 0
    to: str = ""
    note: str = ""
    from_: str = ""
    at: int = 0


def parse_control_event(payload: bytes) -> ControlEvent | None:
    """The control event a payload is, or None: another event."""
    try:
        v = json.loads(payload)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(v, dict) or not isinstance(v.get("type"), str):
        return None
    t = v["type"]
    if t == "checkpoint" and "state" in v:
        return ControlEvent(t, state=v["state"])
    if t == "handoff" and is_u64(v.get("from")) and isinstance(v.get("to"), str) and isinstance(v.get("note"), str):
        return ControlEvent(t, from_epoch=v["from"], to=v["to"], note=v["note"])
    if t == "fork" and isinstance(v.get("from"), str) and is_u64(v.get("at")):
        return ControlEvent(t, from_=v["from"], at=v["at"])
    return None


def encode_control_event(e: ControlEvent) -> bytes:
    """A control event's payload, its keys sorted as Go's and Rust's write them."""
    if e.type == "checkpoint":
        return json.dumps({"state": e.state, "type": e.type}, ensure_ascii=False, separators=(",", ":")).encode()
    if e.type == "handoff":
        d: dict[str, Any] = {"from": e.from_epoch, "note": e.note, "to": e.to, "type": e.type}
    elif e.type == "fork":
        d = {"at": e.at, "from": e.from_, "type": e.type}
    else:
        raise InvalidArgument(f"leader0: a control event of type {e.type!r}")
    return json.dumps(d, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()


# ---- the clock ----

_last_epoch = 0
#: the step past the last epoch is one step on every thread: two producers opened at once on two
#: threads never take one epoch (the Rust SDK's epoch_nanos, Go's epochNow)
_epoch_lock = threading.Lock()


def epoch_now() -> int:
    """The clock as a producer's epoch: ns, above every epoch this process took, on any thread."""
    global _last_epoch
    with _epoch_lock:
        now = time.time_ns()
        _last_epoch = now if now > _last_epoch else _last_epoch + 1
        return _last_epoch


def next_epoch(now: int, old: int, newest: int) -> int:
    """A producer's epoch after a refusal: above its own (``old``), and above ``newest``, the
    newest epoch of its writer a node fences below (0: none known), whatever the clock (``now``)
    reads; u64 at most (the CursorBound model in crates/models/src/cursor.rs, NewestPlusOne)."""
    return min(max(now, old + 1, newest + 1), U64)
