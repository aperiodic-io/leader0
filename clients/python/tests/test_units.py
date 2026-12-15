"""What the corpus and the fake nodes leave out: an install without zstd, every length branch of
xxh3, the tail as an async iterator, the blocking client's close."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from leader0_client import Client, codec, errors, sync
from leader0_client.codec import Codec, EventIn

from .conftest import fixture
from .fakenode import FakeNode, Reply, acks_ok


def test_without_zstd_a_zstd_batch_is_unsupported_and_none_is_written(monkeypatch: pytest.MonkeyPatch) -> None:
    pcz5 = bytes.fromhex(fixture("batch.json")["PCZ5"]["hex"])
    monkeypatch.setattr(codec, "_unzstd", None)
    monkeypatch.setattr(codec, "_zstd", None)
    with pytest.raises(errors.Unsupported):
        codec.decode_batch(pcz5)
    with pytest.raises(errors.Unsupported):
        codec.encode_batch("s", "w", 1, 0, [EventIn(1)], Codec.ZSTD)
    # (a damaged frame is refused before the module is asked)
    odd = bytes.fromhex(fixture("wire.json")["pcz3_odd"]["two frames"])
    with pytest.raises(errors.ProtocolError):
        codec.decode_batch(odd)


def test_a_zstd_module_that_fails_is_a_damaged_block(monkeypatch: pytest.MonkeyPatch) -> None:
    pcz5 = bytes.fromhex(fixture("batch.json")["PCZ5"]["hex"])

    def boom(b: bytes, n: int) -> bytes:
        raise RuntimeError("bad block")

    monkeypatch.setattr(codec, "_unzstd", boom)
    with pytest.raises(errors.ProtocolError, match="bad block"):
        codec.decode_batch(pcz5)
    monkeypatch.setattr(codec, "_unzstd", lambda b, n: b"short")
    with pytest.raises(errors.ProtocolError):
        codec.decode_batch(pcz5)


def test_zstd_frame_headers_refused() -> None:
    good = bytes.fromhex("28b52ffd" + "20" + "03" + "190000")  # (single segment, size 3, a raw block)
    assert codec.zstd_frame_size(good[:9] + b"abc") == (3, 12)
    for bad in [
        b"\x28\xb5\x2f\xfd",  # cut
        bytes.fromhex("28b52ffd" + "28" + "03"),  # reserved bit
        bytes.fromhex("28b52ffd" + "20" + "03" + "070000"),  # reserved block type
        bytes.fromhex("28b52ffd" + "20" + "03" + "510000" + "616263"),  # a block past the end
        bytes.fromhex("28b52ffd" + "24" + "03" + "190000" + "616263"),  # its checksum missing
        bytes.fromhex("28b52ffd" + "20" + "03" + "00"),  # a block header cut
    ]:
        with pytest.raises(errors.ProtocolError):
            codec.zstd_frame_size(bad)
    # a two-byte content size adds 256; a window byte and a dictionary id are skipped
    two = bytes.fromhex("28b52ffd" + "41" + "00" + "11" + "0001" + "010000")
    assert codec.zstd_frame_size(two) == (512, len(two))


def test_xxh3_every_length_branch() -> None:
    xxhash = pytest.importorskip("xxhash")
    for n in [*range(0, 260), 1000, 1024, 1025, 2048, 5000]:
        b = bytes((i * 31 + n) & 0xFF for i in range(n))
        assert codec.xxh3_64(b) == xxhash.xxh3_64_intdigest(b), n
        assert codec.xxh3_128(b) == xxhash.xxh3_128_intdigest(b), n


def test_cursor_shape() -> None:
    c = codec.Cursor({("w", 1): 3})
    assert ("w", 1) in c and repr(c) == "Cursor([('w', 1, 3)])" and c != 3
    with pytest.raises(errors.InvalidArgument):
        c.set("w", -1, 0)
    with pytest.raises(errors.ProtocolError):
        codec.Cursor.from_json([["", 1, 2]])
    with pytest.raises(errors.ProtocolError):
        codec.Cursor.from_json({"w": 1})


def test_json_and_owner_answers() -> None:
    with pytest.raises(errors.ProtocolError):
        codec.parse_json(b"\xff")
    with pytest.raises(errors.ProtocolError):
        codec.owner_answer(b"\x05\x00\x00\x00{}")
    with pytest.raises(errors.ProtocolError):
        codec.owner_answer(b"\x02\x00\x00\x00{}")
    with pytest.raises(errors.InvalidArgument):
        codec.encode_control_event(codec.ControlEvent("other"))
    assert codec.parse_control_event(b'{"type":"handoff","from":1}') is None
    assert codec.parse_control_event(b"[1]") is None
    with pytest.raises(errors.ProtocolError):
        codec.decode_batch(b"XXXX" + bytes(28) + codec.crc32c(b"XXXX" + bytes(28)).to_bytes(4, "little"))
    with pytest.raises(errors.ProtocolError):
        codec.lz4_decode(b"", 1)
    assert codec.lz4_decode(b"", 0) == b""
    # a name that is not UTF-8 is refused
    b = bytearray(codec.encode_batch("s", "w", 1, 0, [EventIn(1)]))
    b[6] = 0xFF
    b[-4:] = codec.crc32c(b[:-4]).to_bytes(4, "little")
    with pytest.raises(errors.ProtocolError):
        codec.decode_batch(bytes(b))


def test_tail_as_an_async_iterator() -> None:
    batch = codec.encode_batch("s", "w", 1, 0, [EventIn(1, b"", b"a")])

    def on(n: FakeNode, k: int, b: bytes) -> Reply:
        if k == codec.K_SUBSCRIBE:
            return [(codec.K_PUSH, b""), (codec.K_PUSH, batch)]
        return acks_ok(n, k, b)

    async def go() -> None:
        n = await FakeNode(on).start()
        async with Client([n.addr], "t", rpc_timeout=0.5) as c:
            async with await c.tail("s") as t:
                async for evs in t:
                    assert [e.payload for e in evs] == [b"a"]
                    break
        await n.stop()

    asyncio.run(go())


def test_blocking_client_closes_what_runs_on_its_loop() -> None:
    def on(n: FakeNode, k: int, b: bytes) -> Reply:
        return acks_ok(n, k, b)

    loop = asyncio.new_event_loop()
    n = loop.run_until_complete(FakeNode(on).start())
    import threading

    t = threading.Thread(target=loop.run_forever, daemon=True)
    t.start()
    try:
        c = sync.Client([n.addr], "t", rpc_timeout=0.5)
        p = c.producer("s", "w")
        p.send(1, b"", b"x")
        p.flush()  # (its connection's reader runs on the client's loop)
        p.close()
        c.close()
        with pytest.raises(errors.Closed):
            c.append("s", "w", 1, 0, [EventIn(1)])
        c.close()  # (twice: nothing)
    finally:

        async def down() -> None:
            await n.stop()

        asyncio.run_coroutine_threadsafe(down(), loop).result()
        loop.call_soon_threadsafe(loop.stop)
        t.join()
        loop.close()


def test_options_reach_the_client() -> None:
    kw: dict[str, Any] = {"rpc_timeout": 0.1, "append_deadline": 0.2, "server_name": "x"}
    c = Client(["tls://127.0.0.1:1"], "t", **kw)
    assert c.nodes == ["tls://127.0.0.1:1"] and c.rpc_timeout == 0.1
    with pytest.raises(errors.InvalidArgument):
        Client("tcp://a:1", "t")
