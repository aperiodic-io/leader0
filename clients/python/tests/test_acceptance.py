"""The client end to end against real leader0-node processes on loopback, as the Go and Rust
SDKs' acceptance tests run them: what an application sees across a node killed mid-append, a
node that took a request and died before answering, a tail's node restarted, a token refused,
replicas' duplicates, large events, an owned stream taken over, and TLS.

Needs leader0-node: $LEADER0_NODE (CI sets it), else skipped. On the Community node, which runs
alone, the scenarios of several nodes are skipped, saying so."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any, TypeVar

import pytest

from leader0_client import Changed, Client, OwnedEvent, Producer, Start, Tail, codec, errors, sync
from leader0_client.codec import Codec, Cursor, EventIn

pytestmark = pytest.mark.acceptance
T = TypeVar("T")
BIN = os.environ.get("LEADER0_NODE", "")


def run(f: Callable[[], Awaitable[T]]) -> T:
    return asyncio.run(asyncio.wait_for(f(), 240))


def _port_free(p: int) -> bool:
    with socket.socket() as s:
        try:
            s.bind(("127.0.0.1", p))
            return True
        except OSError:
            return False


def _free_base() -> int:
    # (below the kernel's ephemeral range, clear of 10200..12000 and the acceptance
    # shards' 12100 on)
    base = 13000 + 3 * (os.getpid() % 300)
    for _ in range(300):
        if all(_port_free(base + i) for i in range(3)):
            return base
        base = 13000 + (base - 13000 + 3) % 900
    raise RuntimeError("no three free ports")


def running(stat: Path) -> bool:
    """Whether the thread of this /proc stat file is not stopped (one that ended is not running)."""
    try:
        return stat.read_text().rsplit(")", 1)[1].split()[0] != "T"
    except OSError:
        return False


class Cluster:
    def __init__(self, n: int, tls: bool = False) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="leader0-py-"))
        self.tls = tls
        out = subprocess.run(
            [
                BIN,
                "init",
                "--nodes",
                str(n),
                "--dir",
                str(self.dir),
                "--base-port",
                str(_free_base()),
                "--segment-mb",
                "4",  # (a batch is at most half a segment: C06 sends 900 KiB)
            ],
            capture_output=True,
            text=True,
        )
        if out.returncode != 0:
            if n > 1 and "this binary runs one node" in out.stdout + out.stderr:
                raise pytest.skip.Exception("the Community node runs alone")
            raise RuntimeError(out.stdout + out.stderr)
        c = json.loads((self.dir / "cluster.json").read_text())
        self.token: str = c["token"]
        self.addrs: list[str] = c["nodes"]
        self.procs: list[subprocess.Popen[bytes] | None] = [None] * n
        if tls:
            self._certs()

    def _certs(self) -> None:
        d = str(self.dir)
        ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
        for cmd in [
            [
                "openssl",
                "req",
                "-x509",
                *ec,
                "-keyout",
                "ca.key",
                "-out",
                "ca.pem",
                "-days",
                "1",
                "-subj",
                "/CN=test-ca",
            ],
            ["openssl", "req", *ec, "-keyout", "node.key", "-out", "node.csr", "-subj", "/CN=node"],
        ]:
            subprocess.run(cmd, cwd=d, check=True, capture_output=True)
        (self.dir / "ext").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n")
        subprocess.run(
            ["openssl", "x509", "-req", "-in", "node.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial"]
            + ["-out", "node.pem", "-days", "1", "-extfile", "ext"],
            cwd=d,
            check=True,
            capture_output=True,
        )

    @property
    def urls(self) -> list[str]:
        return [("tls://" + a[6:]) if self.tls else a for a in self.addrs]

    def start(self, i: int) -> None:
        """Starts node i, its config as an operator writes it with the scenarios' overrides, and
        waits till it listens."""
        path = self.dir / f"node-{i}.json"
        cfg: dict[str, Any] = json.loads(path.read_text())
        # (a peer's time spans its fsyncs: at 300 ms, 100 ms more for each, as on a busy runner,
        # failed a claim, which needs every node of a new stream)
        cfg.update(dedup_window_ms=300000, rpc_timeout_ms=1000)
        if self.tls:
            cfg["tls"] = {"cert": f"{self.dir}/node.pem", "key": f"{self.dir}/node.key", "ca": f"{self.dir}/ca.pem"}
        text = json.dumps(cfg)
        if self.tls:  # (its peers at their tls:// addresses)
            text = text.replace('"tcp://', '"tls://')
        path.write_text(text)
        log = open(self.dir / f"n{i}.log", "ab")
        self.procs[i] = subprocess.Popen(
            [BIN, "serve", "--config", str(path), "--threads", "2"],
            stdout=log,
            stderr=subprocess.STDOUT,
            env={**os.environ, "RUST_LOG": "warn"},
        )
        host, port = self.addrs[i][6:].rsplit(":", 1)
        until = time.monotonic() + 60
        while time.monotonic() < until:
            p = self.procs[i]
            if p is not None and p.poll() is not None:
                raise RuntimeError(f"node {i} exited before it listened:\n{(self.dir / f'n{i}.log').read_text()}")
            with socket.socket() as s:
                if s.connect_ex((host, int(port))) == 0:
                    return
            time.sleep(0.02)
        raise RuntimeError(f"node {i} did not listen")

    def kill(self, i: int) -> None:
        p = self.procs[i]
        if p is not None:
            p.kill()
            p.wait()
            self.procs[i] = None

    def freeze(self, i: int) -> None:
        """Stops node i where it is (SIGSTOP): it takes bytes into its socket and answers none."""
        p = self.procs[i]
        assert p is not None
        p.send_signal(signal.SIGSTOP)
        # (the signal returns before every thread has stopped: one still running on a busy machine
        # took a batch and answered it)
        while any(running(f) for f in Path(f"/proc/{p.pid}/task").glob("*/stat")):
            time.sleep(0.001)

    def thaw(self, i: int) -> None:
        """Lets a frozen node i run again (SIGCONT)."""
        p = self.procs[i]
        assert p is not None
        p.send_signal(signal.SIGCONT)

    def stop(self) -> None:
        for i in range(len(self.procs)):
            p = self.procs[i]
            if p is not None:
                p.send_signal(signal.SIGCONT)
            self.kill(i)
        shutil.rmtree(self.dir, ignore_errors=True)

    def client(self, token: str | None = None, nodes: list[int] | None = None, **kw: Any) -> Client:
        urls = self.urls if nodes is None else [self.urls[i] for i in nodes]
        if self.tls:
            kw.setdefault("ca_file", str(self.dir / "ca.pem"))
        return Client(urls, token or self.token, **kw)


@pytest.fixture(scope="module")
def cluster() -> Iterator[Cluster]:
    if not BIN:
        pytest.skip("no leader0-node: set LEADER0_NODE")
    try:
        c = Cluster(3)
    except pytest.skip.Exception:
        c = Cluster(1)
    for i in range(len(c.addrs)):
        c.start(i)
    yield c
    c.stop()


def three(c: Cluster) -> None:
    if len(c.addrs) < 3:
        pytest.skip("the Community node runs alone: a scenario of several nodes")


async def drain(cl: Client, stream: str) -> list[bytes]:
    """Every event of the stream from the start, till caught up: their payloads."""
    r = await cl.consumer(stream)
    out: list[bytes] = []
    tries = 0
    while True:
        try:
            evs = await r.poll(1 << 20)
        except errors.Leader0Error:
            tries += 1
            assert tries < 100, "a read failed"
            await asyncio.sleep(0.05)
            continue
        if not evs:
            return out
        out += [e.payload for e in evs]


def numbered(a: int, b: int) -> list[bytes]:
    return [f"e{i}".encode() for i in range(a, b)]


def send_numbered(p: Producer, a: int, b: int) -> None:
    for i in range(a, b):
        e = f"e{i}".encode()
        p.send(i, e, e)


async def flush_sync(p: Producer) -> None:
    await p.flush()
    await p.sync()


def test_c01_append_and_read_back(cluster: Cluster) -> None:
    """R1, R17: 100 numbered events with dedup ids, flushed and synced in two halves, read once each
    in order; the producer's next sequence is 100."""

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.c01", "feed-a")
            send_numbered(p, 0, 50)
            await flush_sync(p)
            send_numbered(p, 50, 100)
            await flush_sync(p)
            assert p.next_seq == 100
            assert await drain(cl, "py.c01") == numbered(0, 100)

    run(go)


def test_a_write_through_any_node_is_read_through_every_node(cluster: Cluster) -> None:
    """Why: a client sends every request to one node and no other while it answers (no stream is
    routed by a hash of its name any more): a write acknowledged through any node of a cell is what
    a read through any other sees at once. Events, a commit and a delete, each through node w, read
    through node r by a client given that node alone: the events are all there and a poll is empty
    only past them, the end is past them, the position is the last one committed, and the floor is
    the delete's."""
    three(cluster)

    async def go() -> None:
        written: list[bytes] = []
        for w in range(3):
            async with cluster.client(nodes=[w]) as writer:
                p = writer.producer("py.any", f"w{w}")
                for i in range(3):
                    e = f"e{w}-{i}".encode()
                    p.send(i, e, e)
                    written.append(e)
                await p.sync()
                at = await writer.consumer("py.any", "g")
                while await at.poll(1 << 20):
                    pass
                await at.commit()
            for r in range(3):
                async with cluster.client(nodes=[r]) as reader:
                    cr = await reader.consumer("py.any", "x")
                    got: list[bytes] = []
                    while evs := await cr.poll(1 << 20):
                        got += [e.payload for e in evs]
                    assert sorted(got) == sorted(written), f"written through {w}, read through {r}"
                    end = await reader.consumer("py.any", None, Start.END)
                    assert end.cursor == cr.cursor, f"the end, through {r}"
                    assert await reader.position("py.any", "g") == at.cursor, f"the position, through {r}"
        for w in range(3):
            s = f"py.gone{w}"
            async with cluster.client(nodes=[w]) as writer:
                p = writer.producer(s, "w")
                p.send(0, b"", b"x")
                await p.sync()
                below = await writer.delete(s)
                assert below > 0
            for r in range(3):
                async with cluster.client(nodes=[r]) as reader:
                    assert await reader.deleted_below(s) == below, f"deleted through {w}, asked through {r}"

    run(go)


def test_c02_a_groups_position_resumes_through_another_client(cluster: Cluster) -> None:
    """R11: a group that read part of a stream and committed, opened from its position through
    another client, reads the rest: every event once."""

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as other:
            p = cl.producer("py.c02", "w")
            for i in range(0, 100, 10):  # (batches of 10: a poll of 200 bytes stops among them)
                send_numbered(p, i, i + 10)
                await p.flush()
            await p.sync()
            r = await cl.consumer("py.c02", "g", Start.COMMITTED_OR_BEGINNING)
            first: list[bytes] = []
            while len(first) < 30 and (evs := await r.poll(200)):
                first += [e.payload for e in evs]
            assert 0 < len(first) < 100
            await r.commit()
            r = await other.consumer("py.c02", "g", Start.COMMITTED_OR_BEGINNING)
            rest: list[bytes] = []
            while evs := await r.poll():
                rest += [e.payload for e in evs]
            assert first + rest == numbered(0, 100)

    run(go)


def test_c03_a_reader_from_the_end(cluster: Cluster) -> None:
    """R11: a reader opened at the end of a stream with events: its first poll is empty."""

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.c03", "w")
            send_numbered(p, 0, 10)
            await flush_sync(p)
            assert await (await cl.consumer("py.c03", "h", Start.END)).poll() == []

    run(go)


@pytest.mark.skip(reason="a cell has no compacted streams yet")
def test_c04_the_newest_value_of_each_key(cluster: Cluster) -> None:
    """R15: a compacted stream (streams.state.compacted) put k1=old, k2=v2, k1=new: latest is
    [k1=new, k2=v2], by key."""

    async def go() -> None:
        async with cluster.client() as cl:
            s = cl.producer("state", "w")
            s.put(1, b"k1", b"old")
            s.put(2, b"k2", b"v2")
            s.put(3, b"k1", b"new")
            await flush_sync(s)
            assert await cl.latest("state") == [(b"k1", b"new"), (b"k2", b"v2")]

    run(go)


def test_c05_streams_listed_and_one_deleted(cluster: Cluster) -> None:
    """R6: the list by prefix names the stream; the delete's floor is above 0 and deleted_below
    says the same; a read from the beginning is empty."""

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.c05", "w")
            send_numbered(p, 0, 10)
            await flush_sync(p)
            assert await cl.streams("py.c05") == ["py.c05"]
            below = await cl.delete("py.c05")
            assert below > 0 and await cl.deleted_below("py.c05") == below
            assert await drain(cl, "py.c05") == []

    run(go)


def test_c06_large_events(cluster: Cluster) -> None:
    """R1: an event of 900 KiB reads back byte for byte; one of 9 MiB is InvalidArgument, sent to
    no node."""

    async def go() -> None:
        async with cluster.client() as cl:
            big = bytes((i * 7 + i // 251) & 0xFF for i in range(900 << 10))
            await cl.append("py.c06", "w", 1, 0, [EventIn(1, b"", big)])
            evs = await (await cl.consumer("py.c06")).poll(1 << 20)
            assert len(evs) == 1 and evs[0].payload == big
            with pytest.raises(errors.InvalidArgument):
                await cl.append("py.c06", "w", 1, 1, [EventIn(1, b"", bytes(9 << 20))])

    run(go)


@pytest.mark.parametrize("name", ["none", "zstd", "lz4"])
def test_c07_each_codec_the_client_writes_reads_back(cluster: Cluster, name: str) -> None:
    """R14: a producer of each codec this client writes, 1000 numbered events each, read back once
    each in order: none (PCB4) and zstd (PCZ7). lz4 is skipped by name: this client writes none,
    it reads PCZ6 (ARCHITECTURE.md G14)."""
    if name == "lz4":
        pytest.skip("this client writes no lz4 batches (G14, leader0#21): it reads them")
    if name == "zstd" and not codec.HAS_ZSTD:
        pytest.skip("no zstd module in this install (pip install leader0-client[zstd])")
    c = Codec.ZSTD if name == "zstd" else Codec.NONE

    async def go() -> None:
        async with cluster.client() as cl:
            stream = f"py.c07.{name}"
            p = cl.producer(stream, "w")
            p.codec = c
            send_numbered(p, 0, 1000)
            await flush_sync(p)
            assert await drain(cl, stream) == numbered(0, 1000)

    run(go)


def test_c08_a_refused_token(cluster: Cluster) -> None:
    """R5: an append with a token the nodes do not take is NotSent, naming the token or the
    refusal; a client with the right token reads nothing of it."""

    async def go() -> None:
        async with cluster.client("not-the-token", append_deadline=1.0) as bad:
            with pytest.raises(errors.NotSent, match=r"token|refused") as e:
                await bad.append("py.c08", "w", 1, 0, [EventIn(1, b"", b"x")])
            assert not e.value.sent
            with pytest.raises(errors.NotSent):
                await bad.deleted_below("py.c08")
        async with cluster.client() as cl:
            assert await drain(cl, "py.c08") == []

    run(go)


def test_c22_a_refused_token_a_producer(cluster: Cluster) -> None:
    """R5, R9: a producer with a token the nodes do not take: its sync is StillInFlight at the
    append deadline (the batch is kept and sent again, so it is not NotSent), its message naming
    the token or the refusal; a client with the right token reads nothing of it."""

    async def go() -> None:
        async with cluster.client("not-the-token", rpc_timeout=0.5, append_deadline=1.5) as bad:
            p = bad.producer("py.c22", "w")
            send_numbered(p, 0, 1)
            await p.flush()
            with pytest.raises(errors.StillInFlight, match=r"token|refused"):
                await p.sync()
        async with cluster.client() as cl:
            assert await drain(cl, "py.c22") == []

    run(go)


def test_c09_dedup_on_retry(cluster: Cluster) -> None:
    """R1, R16: two writers of one stream send the same events with the same dedup ids: each is
    read once. A batch's byte-identical retry is acked; another batch of its identity is Refused
    (conflict)."""

    async def go() -> None:
        async with cluster.client() as cl:
            a, b = cl.producer("py.c09", "replica-a"), cl.producer("py.c09", "replica-b")
            send_numbered(a, 0, 20)
            send_numbered(b, 0, 20)
            await flush_sync(a)
            await flush_sync(b)
            ev = [EventIn(1, b"x-1", b"x")]
            await cl.append("py.c09", "retry", 7, 0, ev)
            await cl.append("py.c09", "retry", 7, 0, ev)
            with pytest.raises(errors.Refused) as r:
                await cl.append("py.c09", "retry", 7, 0, [EventIn(1, b"x-2", b"y")])
            assert r.value.reason == "conflict"
            assert sorted(await drain(cl, "py.c09")) == sorted([*numbered(0, 20), b"x"])

    run(go)


def test_c10_an_owned_stream_taken_over(cluster: Cluster) -> None:
    """R7, R8: an owner appends 3 events, a checkpoint and a handoff, and tells; another client
    owns the stream: its next number is 5, it is handed the checkpoint (3) and the handoff (4);
    the old owner's append is Refused (fenced, the new epoch), storing nothing; the new owner
    appends at 5."""

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as other:
            a = await cl.own("py.c10")
            assert a.len == 0
            assert await a.append([OwnedEvent(1, b"a0"), OwnedEvent(2, b"a1"), OwnedEvent(3, b"a2")]) == 0
            assert await a.checkpoint(4, {"pos": 3}) == 3
            assert await a.handoff(5, "owner-b", "rolling") == 4
            await a.told()
            b = await other.own("py.c10")
            assert b.epoch > a.epoch and b.len == 5 and b.checkpoint_seq == 3
            assert await b.read_checkpoint() == (3, {"pos": 3})
            h = await b.last_handoff()
            assert h is not None and (h.seq, h.from_epoch, h.to, h.note) == (4, a.epoch, "owner-b", "rolling")
            with pytest.raises(errors.OwnerRefused) as r:
                await a.append([OwnedEvent(6, b"late")])
            assert r.value.reason == "fenced" and r.value.epoch == b.epoch
            assert await b.append([OwnedEvent(6, b"b0")]) == 5
            evs = await b.read(0)
            assert [e.payload for e in evs][:3] == [b"a0", b"a1", b"a2"] and evs[-1].seq == 5

    run(go)


def test_c11_a_node_killed_between_appends(cluster: Cluster) -> None:
    """R2: the producer's home killed (SIGKILL) after a sync; more sent and synced on the
    nodes left; every event read once, in order, with the node down and again with it back."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.c11", "w")
            send_numbered(p, 0, 10)
            await flush_sync(p)
            pref = p._moves.at
            cluster.kill(pref)
            try:
                send_numbered(p, 10, 20)
                await flush_sync(p)
                assert await drain(cl, "py.c11") == numbered(0, 20)
            finally:
                cluster.start(pref)
            assert await drain(cl, "py.c11") == numbered(0, 20)

    run(go)


def test_an_owner_after_one_whose_clock_ran_ahead_claims_past_its_fence(cluster: Cluster) -> None:
    """The OwnedClockAhead model: an owner takes over at the clock + 1h (the low-level takeover),
    fencing the nodes; ``own`` is refused fenced above its clock, claims again past the fence and
    is the owner, at a higher epoch."""

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as other:
            ahead = codec.epoch_now() + 3_600 * 10**9
            a = await cl.takeover("py.ahead", ahead)
            b = await other.own("py.ahead")
            assert b.epoch == ahead + 1 or b.epoch > ahead
            assert await b.append([OwnedEvent(1, b"b0")]) == a.len
            with pytest.raises(errors.OwnerRefused):
                await a.append([OwnedEvent(1, b"late")])

    run(go)


def test_c13_outcome_unknown_at_a_stalled_node_a_producers_batch(cluster: Cluster) -> None:
    """R9: the producer's node stopped (SIGSTOP); a flush and a sync: StillInFlight, sent (it may
    be stored), the batch kept in flight; the node continued (SIGCONT), the next sync settles it;
    every event reads once. (Through a client of that node alone: with the others the batch
    settles there.)"""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            node = cl._first()
        async with cluster.client(nodes=[node], rpc_timeout=0.5, append_deadline=1.5) as one:
            p = one.producer("py.c13", "w")
            send_numbered(p, 0, 5)
            await flush_sync(p)
            # (every node: a cell tells a client of its leader, where the batch would settle)
            for i in range(3):
                cluster.freeze(i)
            try:
                send_numbered(p, 5, 10)
                await p.flush()
                with pytest.raises(errors.StillInFlight) as e:
                    await p.sync()
                assert e.value.sent and p.in_flight == 1
            finally:
                for i in range(3):
                    cluster.thaw(i)
            await p.sync()
            assert p.in_flight == 0
            await p.close()
        async with cluster.client() as cl:
            assert await drain(cl, "py.c13") == numbered(0, 10)

    run(go)


def test_c14_outcome_unknown_at_a_stalled_node_a_delete(cluster: Cluster) -> None:
    """R6: the stream's node stopped (SIGSTOP), the delete sent to it over its open connection:
    OutcomeUnknown (the floor asked of another node has not risen); continued, deleted_below rises
    above 0."""
    three(cluster)

    async def go() -> None:
        async with cluster.client(rpc_timeout=0.5) as cl:
            p = cl.producer("py.c14", "w")
            send_numbered(p, 0, 5)
            await flush_sync(p)
            node = cl._first()
            assert await cl.deleted_below("py.c14") == 0  # (its connection to the delete's node open)
            cluster.freeze(node)
            try:
                with pytest.raises(errors.OutcomeUnknown, match="deleted below 0"):
                    await cl.delete("py.c14")
            finally:
                cluster.thaw(node)
            until = time.monotonic() + 30
            while await cl.deleted_below("py.c14") == 0:
                assert time.monotonic() < until, "the delete never took effect"
                await asyncio.sleep(0.1)

    run(go)


def test_c15_a_delete_whose_node_is_down(cluster: Cluster) -> None:
    """R5, R6: the node a client asks first killed; the delete goes to the next node and takes
    effect: its floor above 0, a read empty."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.c15", "w")
            send_numbered(p, 0, 5)
            await flush_sync(p)
            node = cl._first()
        cluster.kill(node)
        try:
            async with cluster.client() as cl:
                assert await cl.delete("py.c15") > 0
                assert await drain(cl, "py.c15") == []
        finally:
            cluster.start(node)

    run(go)


def test_c16_outcome_unknown_at_a_stalled_node_an_owners_append(cluster: Cluster) -> None:
    """R7: the owner's node stopped (SIGSTOP): its append is OutcomeUnknown; continued, the next
    is OutcomeUnknown too, unsent (an earlier one's outcome unknown); the stream owned again reads
    1 or 2 events, numbered densely, and appends after them."""
    three(cluster)

    async def go() -> None:
        async with cluster.client(rpc_timeout=2.0) as cl:
            o = await cl.own("py.c16")
            await o.append([OwnedEvent(1, b"o0")])
            node = o._node
            cluster.freeze(node)
            try:
                with pytest.raises(errors.OutcomeUnknown):
                    await o.append([OwnedEvent(2, b"o1")])
            finally:
                cluster.thaw(node)
            with pytest.raises(errors.OutcomeUnknown, match="take over again"):
                await o.append([OwnedEvent(3, b"o2")])
        async with cluster.client() as cl:
            o2 = await cl.own("py.c16")
            assert o2.len in (1, 2)
            evs = await o2.read(0)
            assert [e.seq for e in evs] == list(range(o2.len)) and evs[0].payload == b"o0"
            assert await o2.append([OwnedEvent(4, b"o3")]) == o2.len - 1

    run(go)


def test_a_claim_waits_out_peers_that_stall_for_a_moment(cluster: Cluster) -> None:
    """The cluster's own bound, which every claim above relies on: a claim waits
    ``rpc_timeout_ms`` for its peers' promises, and a busy runner stalls a node for hundreds of
    ms (claims took up to 0.46 s on a loaded one). Peers stopped for 0.35 s: a new stream's
    claim (every node) with one of them stopped, then a later one (a majority) with both."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            node = cl._first()

            async def claim_past_a_stall(*after: int) -> None:
                peers = [(node + k) % 3 for k in after]
                for p in peers:
                    cluster.freeze(p)
                claim = asyncio.create_task(cl.own("py.stall"))
                try:
                    await asyncio.sleep(0.35)
                finally:
                    for p in peers:
                        cluster.thaw(p)
                await (await claim).append([OwnedEvent(1, b"e")])

            await claim_past_a_stall(1)
            await claim_past_a_stall(1, 2)

    run(go)


def test_c17_an_owner_whose_node_was_killed(cluster: Cluster) -> None:
    """R8: the owner's node killed; its append goes to the next node. A cell's holds the claim:
    stored. A node that holds none (releases up to 0.10) answers Reclaim (or Refused, fenced),
    storing nothing. Owned again, the next number is after what was stored."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            o = await cl.own("py.c17")
            await o.append([OwnedEvent(1, b"o0")])
            node = o._node
            cluster.kill(node)
            # (a node that died before the append: its connection seen closed. One killed in the
            # very instant of a write is a write that may have reached it, OutcomeUnknown: R7)
            await asyncio.sleep(0.2)
            try:
                stored = 1
                try:
                    assert await o.append([OwnedEvent(2, b"o1")]) == 1
                    stored = 2
                except (errors.Reclaim, errors.OwnerRefused):
                    pass
                o2 = await cl.own("py.c17")
                assert o2.len == stored
                assert await o2.append([OwnedEvent(3, b"o2")]) == stored
            finally:
                cluster.start(node)

    run(go)


def test_a_node_dead_when_dialled_was_sent_nothing(cluster: Cluster) -> None:
    """R5 (beside the scenarios): a client of one node, killed: an append is NotSent, never
    OutcomeUnknown."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            node = cl._first()
        cluster.kill(node)
        try:
            async with cluster.client(nodes=[node], append_deadline=0.5) as one:
                with pytest.raises(errors.NotSent):
                    await one.append("py.dead", "w", 1, 0, [EventIn(1, b"", b"x")])
        finally:
            cluster.start(node)

    run(go)


async def opened(cl: Client, stream: str, cursor: Cursor | None = None) -> Tail:
    """A tail from the cursor, asked again while no node takes it."""
    while True:
        try:
            return await cl.tail(stream, cursor)
        except errors.Leader0Error:
            await asyncio.sleep(0.05)


async def read_on(cl: Client, t: Tail, n: int) -> tuple[Tail, list[bytes]]:
    """The next n events of a tail. A node cut off from its peers for its lease ends its tails (a
    busy runner's stall does it): another is opened from the cursor, as an application does (R13)."""
    got: list[bytes] = []
    while len(got) < n:
        try:
            got += [e.payload for e in await t.next(5)]
        except errors.TransportError:
            t = await opened(cl, t.stream, t.cursor)
    return t, got


def node_of(c: Cluster, t: Tail) -> int:
    """The node a tail is on: the one that answered the client last, or the next that took it."""
    assert t._w is not None
    port = t._w.get_extra_info("peername")[1]
    return next(i for i, a in enumerate(c.addrs) if a.endswith(f":{port}"))


def test_c18_a_tail_across_its_nodes_kill(cluster: Cluster) -> None:
    """A tail gets each event as it is appended; its node killed, the tail ends, and one opened
    again from its cursor, on another node, goes on with neither a loss nor a repeat."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as pc:
            p = pc.producer("py.tail", "w")
            t = await opened(cl, "py.tail")
            assert await t.next(0.1) == []
            send_numbered(p, 0, 5)
            await flush_sync(p)
            t, got = await read_on(cl, t, 5)
            assert got == numbered(0, 5)
            node = node_of(cluster, t)
            cluster.kill(node)
            try:
                with pytest.raises(errors.Leader0Error):
                    while True:
                        assert await t.next(5) is not None
                at = t.cursor
                await t.close()
                send_numbered(p, 5, 10)
                await flush_sync(p)
                t, got = await read_on(cl, await opened(cl, "py.tail", at), 5)
                assert got == numbered(5, 10)
                await t.close()
            finally:
                cluster.start(node)
            t, got = await read_on(cl, await opened(cl, "py.tail"), 10)
            assert got == numbered(0, 10)
            await t.close()

    run(go)


def test_c12_the_producers_window_across_its_nodes_kill(cluster: Cluster) -> None:
    """A producer keeps a window of batches out: its home node killed while 200 are out, the sync
    settles every one on the nodes left, each read once, in order."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.window", "w")
            p.codec = Codec.NONE
            pref = -1
            try:
                for i in range(200):
                    send_numbered(p, i, i + 1)
                    await p.flush()
                    if i == 100:
                        pref = p._moves.at
                        cluster.kill(pref)
                await p.sync()
                assert p.in_flight == 0
                assert await drain(cl, "py.window") == numbered(0, 200)
            finally:
                if pref >= 0:
                    cluster.start(pref)

    run(go)


def test_c19_a_follow_of_a_set_across_a_parts_nodes_kill(cluster: Cluster) -> None:
    """A feed of a set of streams: each stream's events as they are appended; its node
    killed, the feed ends, and one opened again from its members goes on."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as pc:
            a = "py.set.0"
            b = "py.set.1"
            f = await cl.follow([a, b])
            added = 0
            while added < 2:
                x = await f.next(5)
                if isinstance(x, Changed):
                    added += len(x.added)
            for s in (a, b):
                await pc.append(s, "w", 1, 0, [EventIn(1, b"", b"x")])
            seen = 0
            while seen < 2:
                x = await f.next(5)
                if isinstance(x, list):
                    seen += len(x)
            members = f.members
            assert members == sorted([a, b])
            node = f._node
            cluster.kill(node)
            try:
                with pytest.raises(errors.Leader0Error):
                    while True:
                        await f.next(5)
                await f.close()
                # (a cell that lost its leader refuses for an election, and one whose other node only
                # just restarted for 10 s more: asked again)
                until = time.monotonic() + 30
                while True:
                    try:
                        f = await cl.follow(members)
                        added = 0
                        while added < 2:
                            x = await f.next(5)
                            if isinstance(x, Changed):
                                added += len(x.added)
                        break
                    except errors.Leader0Error:
                        if time.monotonic() > until:
                            raise
                        await asyncio.sleep(0.1)
                await pc.append(a, "w", 1, 1, [EventIn(2, b"", b"y")])
                # (a feed has no position: one opened again may give again what the last gave)
                got: list[bytes] = []
                while b"y" not in got:
                    x = await f.next(5)
                    assert x is not None, "no y within 5 s"
                    if isinstance(x, list):
                        got += [e.payload for e in x]
                assert set(got) <= {b"x", b"y"}
                await f.close()
            finally:
                cluster.start(node)

    run(go)


def test_c21_a_producer_behind_a_clock_ahead(cluster: Cluster) -> None:
    """R9, R18: a producer of a writer at an epoch an hour ahead of the clock (as one whose clock
    ran ahead takes) syncs a batch; a producer of the same writer at the clock's epoch is Refused
    (rejected) once, goes past the epoch ahead, and its next batch is acknowledged and read after
    the first producer's event."""

    async def go() -> None:
        async with cluster.client() as cl:
            ahead = codec.epoch_now() + 3600 * 10**9
            a = cl.producer("py.c21", "w", epoch=ahead)
            a.send(1, b"", b"ahead")
            await flush_sync(a)
            p = cl.producer("py.c21", "w")
            assert p.epoch < ahead
            p.send(2, b"", b"refused")
            with pytest.raises(errors.Refused) as r:
                await flush_sync(p)
            assert r.value.reason == "rejected"
            assert p.epoch > ahead and p.next_seq == 0
            p.send(3, b"", b"taken")
            await flush_sync(p)
            assert await drain(cl, "py.c21") == [b"ahead", b"taken"]

    run(go)


def test_the_blocking_client(cluster: Cluster) -> None:
    with sync.Client(cluster.urls, cluster.token) as cl:
        p = cl.producer("py.sync", "w")
        send_numbered_sync = [(i, f"e{i}".encode()) for i in range(10)]
        for i, e in send_numbered_sync:
            p.send(i, e, e)
        p.flush()
        p.sync()
        r = cl.consumer("py.sync", "g")
        got = [e.payload for e in r.poll()]
        r.commit()
        assert got == numbered(0, 10) and cl.position("py.sync", "g") == Cursor([("w", p.epoch, 10)])


def test_c20_a_cluster_over_tls() -> None:
    """A cluster whose nodes serve TLS, written and read at its tls:// addresses, the nodes'
    certificate checked against the CA given; a client without that CA is refused, saying why."""
    if not BIN:
        pytest.skip("no leader0-node: set LEADER0_NODE")
    if shutil.which("openssl") is None:
        pytest.skip("no openssl to make certificates")
    try:
        c = Cluster(3, tls=True)
    except pytest.skip.Exception:
        c = Cluster(1, tls=True)
    try:
        for i in range(len(c.addrs)):
            c.start(i)

        async def go() -> None:
            async with c.client() as cl:
                p = cl.producer("py.tls", "w")
                send_numbered(p, 0, 10)
                await flush_sync(p)
                assert await drain(cl, "py.tls") == numbered(0, 10)
            async with Client([c.urls[0]], c.token) as bad:
                with pytest.raises(errors.NotSent, match="TLS"):
                    await bad.deleted_below("py.tls")

        run(go)
    finally:
        c.stop()
