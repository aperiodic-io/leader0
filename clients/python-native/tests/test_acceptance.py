"""The client end to end against real leader0-node processes on loopback, as the C, Go and Rust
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

from leader0_native import Client, Start, errors, sync
from leader0_native.client import Changed, OwnedEvent, Producer
from leader0_native.wire import Codec, Cursor, EventIn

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
    # (below the kernel's ephemeral range, clear of the C tests' 10200..12000 and the acceptance
    # shards' 12100 on)
    base = 13000 + 3 * (os.getpid() % 300)
    for _ in range(300):
        if all(_port_free(base + i) for i in range(3)):
            return base
        base = 13000 + (base - 13000 + 3) % 900
    raise RuntimeError("no three free ports")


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
                "1",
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
        cfg.update(streams={"state": {"compacted": True}}, dedup_window_ms=300000, rpc_timeout_ms=300)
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


def test_round_trip_groups_latest_streams_delete(cluster: Cluster) -> None:
    """Written and read back in order; a committed position resumes a group through another
    client; the end reads nothing; a compacted stream's newest values; the streams listed and one
    deleted: gone from a read, its floor the delete's."""

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as other:
            p = cl.producer("py.trades", "feed-a")
            send_numbered(p, 0, 50)
            await flush_sync(p)
            send_numbered(p, 50, 100)
            await flush_sync(p)
            assert p.next_seq == 100
            assert await drain(cl, "py.trades") == numbered(0, 100)

            r = await cl.consumer("py.trades", "g", Start.COMMITTED_OR_BEGINNING)
            read = 0
            while read < 30 and (evs := await r.poll(200)):
                read += len(evs)
            assert 0 < read < 100
            await r.commit()
            r = await other.consumer("py.trades", "g", Start.COMMITTED_OR_BEGINNING)
            rest = 0
            while evs := await r.poll():
                rest += len(evs)
            assert read + rest == 100
            assert await (await other.consumer("py.trades", "h", Start.END)).poll() == []

            s = cl.producer("state", "w")
            s.put(1, b"k1", b"old")
            s.put(2, b"k2", b"v2")
            s.put(3, b"k1", b"new")
            await flush_sync(s)
            assert await cl.latest("state") == [(b"k1", b"new"), (b"k2", b"v2")]

            assert await cl.streams("py.") == ["py.trades"]
            below = await cl.delete("py.trades")
            assert below > 0 and await cl.deleted_below("py.trades") == below
            assert await drain(cl, "py.trades") == []

    run(go)


def test_large_events(cluster: Cluster) -> None:
    """An event of 900 KiB and a batch of a thousand small ones, read back byte for byte; past
    8 MiB a batch is refused here, before it is sent."""

    async def go() -> None:
        async with cluster.client() as cl:
            big = bytes((i * 7 + i // 251) & 0xFF for i in range(900 << 10))
            await cl.append("py.big", "w", 1, 0, [EventIn(1, b"", big)])
            r = await cl.consumer("py.big")
            evs = await r.poll(1 << 20)
            assert len(evs) == 1 and evs[0].payload == big
            with pytest.raises(errors.InvalidArgument):
                await cl.append("py.big", "w", 1, 1, [EventIn(1, b"", bytes(9 << 20))])
            p = cl.producer("py.many", "w")
            send_numbered(p, 0, 1000)
            await flush_sync(p)
            assert await drain(cl, "py.many") == numbered(0, 1000)

    run(go)


def test_a_refused_token_is_refused_at_once_and_stores_nothing(cluster: Cluster) -> None:
    async def go() -> None:
        async with cluster.client("not-the-token", append_deadline=1.0) as bad:
            with pytest.raises(errors.NotSent, match=r"token|refused") as e:
                await bad.append("py.auth", "w", 1, 0, [EventIn(1, b"", b"x")])
            assert not e.value.sent
            with pytest.raises(errors.NotSent):
                await bad.deleted_below("py.auth")
        async with cluster.client() as cl:
            assert await drain(cl, "py.auth") == []

    run(go)


def test_dedup_on_retry_and_across_replicas(cluster: Cluster) -> None:
    """Two replicas of a feed handler send the same events with the same dedup ids, each its own
    writer: a reader sees each event once. A retry of a batch, its very bytes, is a duplicate; the
    same identity with other bytes is refused."""

    async def go() -> None:
        async with cluster.client() as cl:
            a, b = cl.producer("py.dedup", "replica-a"), cl.producer("py.dedup", "replica-b")
            send_numbered(a, 0, 20)
            send_numbered(b, 0, 20)
            await flush_sync(a)
            await flush_sync(b)
            ev = [EventIn(1, b"x-1", b"x")]
            await cl.append("py.dedup", "retry", 7, 0, ev)
            await cl.append("py.dedup", "retry", 7, 0, ev)
            with pytest.raises(errors.Refused):
                await cl.append("py.dedup", "retry", 7, 0, [EventIn(1, b"x-2", b"y")])
            got = await drain(cl, "py.dedup")
            assert sorted(got) == sorted([*numbered(0, 20), b"x"])

    run(go)


def test_an_owned_stream_taken_over_fences_the_old_owner(cluster: Cluster) -> None:
    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as other:
            a = await cl.own("py.owned")
            assert a.len == 0
            assert await a.append([OwnedEvent(1, b"a0"), OwnedEvent(2, b"a1"), OwnedEvent(3, b"a2")]) == 0
            assert await a.checkpoint(4, {"pos": 3}) == 3
            assert await a.handoff(5, "owner-b", "rolling") == 4
            await a.told()
            b = await other.own("py.owned")
            assert b.epoch > a.epoch and b.len == 5 and b.checkpoint_seq == 3
            assert await b.read_checkpoint() == (3, {"pos": 3})
            h = await b.last_handoff()
            assert h is not None and (h.seq, h.from_epoch, h.to, h.note) == (4, a.epoch, "owner-b", "rolling")
            with pytest.raises(errors.OwnerRefused) as r:
                await a.append([OwnedEvent(6, b"late")])
            assert r.value.kind == "fenced" and r.value.epoch == b.epoch
            assert await b.append([OwnedEvent(6, b"b0")]) == 5
            evs = await b.read(0)
            assert evs[0].seq == 0 and evs[0].payload == b"a0"

    run(go)


def test_the_streams_node_killed_between_appends(cluster: Cluster) -> None:
    """The stream's preferred node killed between appends: the next is acknowledged by the
    others, and every event is read, from the nodes left, and once with it back."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.kill", "w")
            send_numbered(p, 0, 10)
            await flush_sync(p)
            pref = cl.preferred("py.kill")
            cluster.kill(pref)
            try:
                send_numbered(p, 10, 20)
                await flush_sync(p)
                assert await drain(cl, "py.kill") == numbered(0, 20)
            finally:
                cluster.start(pref)
            assert await drain(cl, "py.kill") == numbered(0, 20)

    run(go)


def test_outcome_unknown_when_a_node_took_it_and_died(cluster: Cluster) -> None:
    """A node that took an append and died before it answered: the append's outcome is unknown
    (it may be stored), not refused and not "not sent"; so is a delete it took, and an owner's
    append (darkfiber#965), after which the owner takes no other until taken over again. A node
    already dead when dialled was sent nothing: NotSent."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            node = cl.preferred("py.unknown")
            o = await cl.own("py.unknown.owned")
        # (clients whose connection to that node is open: one each, as a request timed out drops
        # its connection, and one dialled again to a node that does not answer was sent nothing)
        opts: dict[str, Any] = {"rpc_timeout": 0.5, "append_deadline": 1.5}
        async with (
            cluster.client(nodes=[node], **opts) as one,
            cluster.client(nodes=[node], **opts) as owner,
            cluster.client(**opts) as all_,
        ):
            await one.append("py.unknown", "w", 1, 0, [EventIn(1, b"", b"x")])
            own = await owner.takeover("py.unknown.owned", o.epoch + 1)
            await own.append([OwnedEvent(1, b"o0")])
            await all_.deleted_below("py.unknown")  # (its connection to the stream's node)
            cluster.freeze(node)
            try:
                with pytest.raises(errors.OutcomeUnknown):
                    await one.append("py.unknown", "w", 1, 1, [EventIn(2, b"", b"y")])
                with pytest.raises(errors.OutcomeUnknown):
                    await own.append([OwnedEvent(2, b"o1")])
                with pytest.raises(errors.OutcomeUnknown, match="take over again"):
                    await own.append([OwnedEvent(3, b"o2")])
                with pytest.raises(errors.OutcomeUnknown, match="deleted below"):
                    await all_.delete("py.unknown")
            finally:
                cluster.kill(node)
            # dead when dialled: sent nothing
            with pytest.raises(errors.NotSent):
                await one.append("py.unknown", "w", 1, 1, [EventIn(2, b"", b"y")])
        cluster.start(node)
        async with cluster.client() as cl:
            got = await drain(cl, "py.unknown")
            assert got in ([], [b"x"], [b"x", b"y"])  # (y stored or not; the delete taken or not)
            o2 = await cl.own("py.unknown.owned")
            assert o2.len in (1, 2)  # (o1 stored, or not: either way the new owner goes on after it)
            assert await o2.append([OwnedEvent(4, b"o3")]) == o2.len - 1

    run(go)


def test_tail_across_its_nodes_restart(cluster: Cluster) -> None:
    """A tail gets each event as it is appended; its node killed, the tail ends, and one opened
    again from its cursor, on another node, goes on with neither a loss nor a repeat."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as pc:
            p = pc.producer("py.tail", "w")
            t = await cl.tail("py.tail")
            assert await t.next(0.1) == []
            send_numbered(p, 0, 5)
            await flush_sync(p)
            seen = 0
            while seen < 5:
                seen += len(await t.next(5))
            pref = cl.preferred("py.tail")
            cluster.kill(pref)
            try:
                with pytest.raises(errors.Leader0Error):
                    while True:
                        assert await t.next(5) is not None
                at = t.cursor
                await t.close()
                send_numbered(p, 5, 10)
                await flush_sync(p)
                t = await cl.tail("py.tail", at)
                got: list[bytes] = []
                while len(got) < 5:
                    got += [e.payload for e in await t.next(5)]
                assert got == numbered(5, 10)
                await t.close()
            finally:
                cluster.start(pref)
            async with await cl.tail("py.tail") as t:
                n = 0
                while n < 10:
                    n += len(await t.next(5))
                assert n == 10

    run(go)


def test_a_producers_window_across_a_kill(cluster: Cluster) -> None:
    """A producer keeps a window of batches out: its home node killed while 200 are out, the sync
    settles every one on the nodes left, each read once, in order."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl:
            p = cl.producer("py.window", "w")
            p.codec = Codec.NONE
            pref = cl.preferred("py.window")
            try:
                for i in range(200):
                    send_numbered(p, i, i + 1)
                    await p.flush()
                    if i == 100:
                        cluster.kill(pref)
                await p.sync()
                assert p.in_flight == 0
                assert await drain(cl, "py.window") == numbered(0, 200)
            finally:
                cluster.start(pref)

    run(go)


def test_follow_a_set_across_a_kill(cluster: Cluster) -> None:
    """A feed of a set of streams: each stream's events as they are appended; a part's node
    killed, the feed ends, and one opened again from its members goes on."""
    three(cluster)

    async def go() -> None:
        async with cluster.client() as cl, cluster.client() as pc:
            a = "py.set.0"
            b = next(s for s in (f"py.set.{i}" for i in range(1, 100)) if cl.preferred(s) != cl.preferred(a))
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
            node = cl.preferred(a)
            cluster.kill(node)
            try:
                with pytest.raises(errors.Leader0Error):
                    while True:
                        await f.next(5)
                await f.close()
                f = await cl.follow(members)
                added = 0
                while added < 2:
                    x = await f.next(5)
                    if isinstance(x, Changed):
                        added += len(x.added)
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


def test_over_tls() -> None:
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
