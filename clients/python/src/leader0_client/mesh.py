"""The mesh layer (clients/ARCHITECTURE.md): the client's nodes. A stream goes to
xxh3_64(stream) % n first (R17); a stream's nodes are asked of a node (`nodes`); an append fails
over to the next node with its very bytes, backing off after each round, till its deadline (R1,
R2, R4); a request that reached no node is NotSent and never makes an outcome unknown (R5); a
refusal after an attempt that may have stored it is OutcomeUnknown (R3); quorums of
n - min(n, 2) + 1 (R11); an owner's request whose node cannot be dialled goes to the next (R8).
What each call does mirrors the C SDK's (clients/c/src/client.c) and the Go SDK's: the comments
name the function."""

from __future__ import annotations

import asyncio
import contextlib
import random
import socket
import ssl
from collections.abc import Coroutine, Sequence
from dataclasses import dataclass
from typing import Any

from . import codec, follow
from .codec import Cursor
from .connection import Link, close_writer, read_frame, split_addr, text
from .errors import (
    Closed,
    InvalidArgument,
    Leader0Error,
    NotSent,
    OldProtocol,
    OutcomeUnknown,
    OwnerAnswer,
    OwnerRefused,
    ProtocolError,
    Reclaim,
    Refused,
    RemoteError,
    Timeout,
    TransportError,
)

RPC_TIMEOUT = 1.5


APPEND_DEADLINE = 30.0
# how long appends that begin at a node go on at the one that took one in its place
AWAY_FOR = 10.0


def need_of(n: int) -> int:
    """As many of n nodes as meet every two a batch is acknowledged on."""
    return n - min(n, 2) + 1


@dataclass
class Tries:
    """An append's attempts so far: whether one may have stored it, why the last did not settle
    it, and whether its deadline passed unsettled."""

    attempt: int = 0
    unknown: bool = False
    expired: bool = False
    last: Leader0Error | None = None


def settle(t: Tries, err: Leader0Error | None, kind: int = 0, ack: bytes = b"") -> tuple[bool, Leader0Error | None]:
    """Takes an attempt's answer (``settle``): whether it settles the append, and its outcome."""
    if isinstance(err, (OldProtocol, Closed)):  # (a deployment to fix, or the client closed)
        return True, OutcomeUnknown(f"{err}; an attempt before may have stored it") if t.unknown else err
    if err is not None:
        t.unknown = t.unknown or not isinstance(err, NotSent)
        t.last = err
        return False, None
    if kind != codec.K_ACK or codec.ack_len(ack) != len(ack):
        t.last = ProtocolError(f"leader0: bad ack (kind {kind}, {len(ack)} bytes)")
        return False, None
    s = ack[0] & ~codec.ACK_BY_ID
    if s in (0, 1):  # Ok, Duplicate
        return True, None
    if s in (2, 4):  # Conflict, Rejected: none of it stored, unless an attempt before may have
        msg = f"leader0: append refused (status {s})"
        reason = "conflict" if s == 2 else "rejected"
        if t.unknown:
            return True, OutcomeUnknown(msg + " after an attempt whose outcome was unknown", reason)
        return True, Refused(msg, reason)
    t.unknown = True  # (Unknown: fewer copies than asked; retry)
    t.last = OutcomeUnknown(f"leader0: append outcome unknown (status {s}, {ack[1]} copies)")
    return False, None


@dataclass
class Answer:
    """What became of an append's attempts: the answer that counts (an error, or a frame), whose it
    is, and whether another attempt may have stored it."""

    node: int
    err: Leader0Error | None
    kind: int = 0
    ack: bytes = b""
    doubt: bool = False


class Outgoing:
    """A frame of appends on its way (``parts`` batches), and its answers, one a batch. A move puts it
    on its way to a second node beside the first: the answer that settles a batch first counts, as
    with a hedge (client/MC_hedge)."""

    def __init__(self, kind: int, body: bytes, parts: int = 1) -> None:
        self.kind, self.body, self.parts = kind, body, parts
        self.home = -1
        self.since = 0.0
        self.on: set[int] = set()  # the nodes that have not answered it
        self.tasks: list[asyncio.Task[tuple[int, bytes]]] = []
        self.done: asyncio.Future[list[Answer]] = asyncio.get_running_loop().create_future()
        self._stored: dict[int, Answer] = {}
        self._refused: dict[int, Answer] = {}  # (held while another may yet say it is stored)
        self._last: dict[int, Answer] = {}
        self._doubt = [False] * parts

    def sent(self, i: int) -> bool:
        """Node i is its home from now on: False if it is on its way there already."""
        self.home, self.since = i, asyncio.get_running_loop().time()
        if i in self.on:
            return False
        self.on.add(i)
        return True

    def take(self, i: int, err: Leader0Error | None, kind: int = 0, body: bytes = b"") -> None:
        """Node i's answer to its attempt. Told at once if every batch is stored; a refusal only
        when no other attempt may still say it is stored; else when it is the home's, or the
        last: what did not settle is then tried again."""
        self.on.discard(i)
        if self.done.done():
            return
        acks = [body] * self.parts
        if err is None and self.kind == codec.K_APPEND_MANY:
            try:
                if kind != codec.K_ACK:
                    raise ProtocolError(f"leader0: an answer of kind {kind} to appends")
                acks = codec.split_acks(body, self.parts)
            except Leader0Error as e:
                err = e
        for k in range(self.parts):
            t, a = Tries(), Answer(i, err, kind, acks[k])
            settled, out = settle(t, err, kind, acks[k])
            if settled:
                (self._stored if out is None else self._refused)[k] = a
            else:
                self._last[k] = a
                self._doubt[k] = self._doubt[k] or t.unknown
        waits = any(k not in self._stored for k in self._refused)
        if self.on and len(self._stored) < self.parts and (waits or i != self.home):
            return
        answers = []
        for k in range(self.parts):
            a = self._stored.get(k) or self._refused.get(k) or self._last[k]
            a.doubt = self._doubt[k] or bool(self.on)  # (tried again beside one that may store it)
            answers.append(a)
        self.done.set_result(answers)


async def backoff(round_: int, deadline: float) -> None:
    """The wait after ``round_`` rounds of an append's attempts over every node: 25 ms, doubled
    each round to 1 s, each drawn between half of it and all of it."""
    d = min(0.025 * (1 << min(max(round_ - 1, 0), 6)), 1.0)
    d = d / 2 + random.uniform(0, d / 2)
    left = deadline - asyncio.get_running_loop().time()
    await asyncio.sleep(max(min(d, left), 0))


class Mesh:
    """The nodes of a client, and the requests to them: what every layer above sends through."""

    def __init__(
        self,
        nodes: Sequence[str],
        token: str,
        *,
        rpc_timeout: float = RPC_TIMEOUT,
        append_deadline: float = APPEND_DEADLINE,
        ca_file: str | None = None,
        server_name: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        if isinstance(nodes, str) or not nodes:
            raise InvalidArgument("leader0: no nodes")
        self._addrs = [split_addr(a) for a in nodes]
        self._token = token
        self.rpc_timeout = rpc_timeout
        self.append_deadline = append_deadline
        self._ca_file, self._server_name, self._ssl = ca_file, server_name, ssl_context
        self._links: list[Link | None] = [None] * len(self._addrs)
        self._detours: dict[int, tuple[int, float]] = {}  # preferred node -> (node, until)
        self._locks = [asyncio.Lock() for _ in self._addrs]
        self._closed = False
        # the appends on their way, by home and in their order; the homes watched for late ones; the
        # home that each one's appends moved to, and the connection left there and how much it had
        # said; until when no node is asked whom it follows (follow.py)
        self._out: list[dict[Outgoing, None]] = [{} for _ in self._addrs]
        self._watched: set[int] = set()
        self._moved: dict[int, int] = {}
        self._left: dict[int, tuple[Link, int]] = {}
        self._leaderless = 0.0
        self._tasks: set[asyncio.Task[Any]] = set()

    @property
    def nodes(self) -> list[str]:
        return [a.text for a in self._addrs]

    async def close(self) -> None:
        """Closes every connection of the client's: a request after it is :class:`Closed`. A
        producer's, a tail's and a feed's own connections are closed by their own ``close``."""
        self._closed = True
        tasks: list[asyncio.Task[Any]] = [t for t in self._tasks if t.cancel()]
        for i, link in enumerate(self._links):
            if link is not None:
                link.close()
                tasks.append(link.task)
                self._links[i] = None
        await asyncio.gather(*tasks, return_exceptions=True)

    def preferred(self, stream: str) -> int:
        """The node a stream's requests try first: xxh3(stream) % nodes, as every SDK picks it."""
        return codec.xxh3_64(stream.encode()) % len(self._addrs)

    def _tls(self) -> ssl.SSLContext:
        if self._ssl is None:
            ctx = ssl.create_default_context(cafile=self._ca_file)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            # (as the C and Go SDKs check a node's chain: Python 3.13's strict X.509 checks also
            # refuse a CA without a key usage extension, which they take)
            ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
            self._ssl = ctx
        return self._ssl

    async def _dial(self, i: int, deadline: float) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Opens node i and says hello (``dial``): the node answers an accepted hello with an Ack
        of its peer protocol, and closes the connection otherwise. Every failure here sent the
        request nothing: NotSent (or OldProtocol)."""
        if self._closed:
            raise Closed("leader0: client closed")
        a = self._addrs[i]
        loop = asyncio.get_running_loop()
        try:
            ctx = self._tls() if a.tls else None
            r, w = await asyncio.wait_for(
                asyncio.open_connection(
                    a.host, a.port, ssl=ctx, server_hostname=(self._server_name or a.host) if ctx else None
                ),
                max(deadline - loop.time(), 0.001),
            )
        except ssl.SSLError as e:
            raise NotSent(f"leader0: TLS to {a.text}: {e}") from None
        except asyncio.TimeoutError:
            raise NotSent(f"leader0: cannot connect to {a.text}: no answer in time") from None
        except OSError as e:
            raise NotSent(f"leader0: cannot connect to {a.text}: {e}") from None
        sock = w.get_extra_info("socket")
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            w.write(codec.encode_frame(codec.K_HELLO, 1, codec.ctl_hello(self._token)))
            kind, _, body = await asyncio.wait_for(read_frame(r), max(deadline - loop.time(), 0.001))
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError, ProtocolError) as e:
            close_writer(w)
            why = "no answer in time" if isinstance(e, asyncio.TimeoutError) else "connection closed"
            raise NotSent(
                f"leader0: hello to {a.text}: {why} (a token the node does not take closes the connection)"
            ) from None
        if kind == codec.K_ERROR:
            close_writer(w)
            raise NotSent(f"leader0: hello to {a.text} refused: {text(body)}")
        proto = int.from_bytes(body[:4], "little") if kind == codec.K_ACK and len(body) >= 4 else 0
        if proto < codec.OLDEST_PEER_PROTOCOL:
            close_writer(w)
            raise OldProtocol(
                f"leader0: an older node: {a.text}: a node of peer protocol {proto} "
                f"(0: its hello answer says none): this client speaks {codec.PEER_PROTOCOL}"
            )
        return r, w

    async def _link(self, i: int, deadline: float) -> Link:
        link = self._links[i]
        if link is not None and link.dead is None:
            return link
        async with self._locks[i]:
            link = self._links[i]
            if link is not None and link.dead is None:
                return link
            r, w = await self._dial(i, deadline)
            link = Link(r, w, self._addrs[i].text)
            self._links[i] = link
            return link

    def _drop(self, i: int, link: Link) -> None:
        link.close()
        if self._links[i] is link:
            self._links[i] = None

    async def _call(self, i: int, kind: int, body: bytes) -> tuple[int, bytes]:
        """One request to node i and its answer (``Client.call``); on any failure the link is
        dropped, so a hung connection is not reused. NotSent: it was sent nothing."""
        if self._closed:
            raise Closed("leader0: client closed")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.rpc_timeout
        link = await self._link(i, deadline)
        name = self._addrs[i].text
        try:
            f = link.start(kind, body)
            await asyncio.wait_for(link.w.drain(), max(deadline - loop.time(), 0.001))
            k, b = await asyncio.wait_for(f, max(deadline - loop.time(), 0.001))
        except asyncio.TimeoutError:
            self._drop(i, link)
            raise Timeout(f"leader0: {name}: no answer in time") from None
        except (TransportError, OSError):
            self._drop(i, link)
            if self._closed:
                raise Closed("leader0: client closed") from None
            raise TransportError(f"leader0: {name}: connection closed") from None
        if k == codec.K_ERROR:
            raise RemoteError(f"leader0: remote error from {name}: {text(b)}")
        return k, b

    async def _control(self, start: int, req: bytes) -> tuple[int, dict[str, Any]]:
        """A control request to the first node that answers, from ``start`` round-robin."""
        n = len(self._addrs)
        last: Leader0Error = NotSent("leader0: no node answered")
        for k in range(n):
            i = (start + k) % n
            try:
                kind, b = await self._call(i, codec.K_CONTROL, req)
                if kind != codec.K_CONTROL_RESP:
                    raise ProtocolError(f"leader0: {self._addrs[i].text}: an answer of frame kind {kind}")
                d = codec.parse_json(b)
                if not isinstance(d, dict):
                    raise ProtocolError(f"leader0: {self._addrs[i].text}: an answer that does not read")
                return i, d
            except Closed:
                raise
            except Leader0Error as e:
                last = e
        raise last

    def _from(self, preferred: int) -> int:
        """The node an append that begins at ``preferred`` is sent to first: a node that did not
        settle one lately is left for the one that did (a node cut off from its cluster answers
        only after its timeout, if it does)."""
        node, until = self._detours.get(preferred, (preferred, 0.0))
        return self._home(node if asyncio.get_running_loop().time() < until else preferred)

    def _home(self, i: int) -> int:
        """The node whose appends go first where node i was the first to try: i, or the leader they
        moved to."""
        while i in self._moved:  # (a move makes its target its own home, so the way ends)
            i = self._moved[i]
        return i

    def _left_silent(self, i: int) -> bool:
        """Whether the client moved off node i, which has said nothing since: it is no home until
        then (rule heard). One whose connection went is dialled first, and its hello heard."""
        link, heard = self._left.get(i, (None, 0))
        return link is not None and link is self._links[i] and link.dead is None and link.heard == heard

    def _spawn(self, c: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        t = asyncio.get_running_loop().create_task(c)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        return t

    async def _send(self, i: int, kind: int, body: bytes, parts: int = 1) -> list[Answer]:
        """Sends a frame of appends to node i, and to the leader they move to if it stops
        answering: each batch's answer."""
        o = Outgoing(kind, body, parts)
        self._attempt(self._home(i) if self._left_silent(i) else i, o)
        try:
            return await o.done
        except asyncio.CancelledError:
            for t in o.tasks:
                t.cancel()
            raise
        finally:
            self._out[o.home].pop(o, None)

    def _attempt(self, i: int, o: Outgoing) -> None:
        """Puts ``o`` on its way to node i, its home from now on, unless it is already. (Tasks begin
        in the order they were made: appends leave in the order they are sent.)"""

        def ended(t: asyncio.Task[tuple[int, bytes]]) -> None:
            # (however it ended: a task cancelled before its first step runs none of its code)
            if t.cancelled():
                o.take(i, Closed("leader0: client closed"))
            elif (e := t.exception()) is None:
                o.take(i, None, *t.result())
            elif isinstance(e, Leader0Error):
                o.take(i, e)
            elif not o.done.done():
                o.done.set_exception(e)

        if o.sent(i):
            t = self._spawn(self._call(i, o.kind, o.body))
            t.add_done_callback(ended)
            o.tasks.append(t)
        self._watch(i, o)

    def _watch(self, i: int, o: Outgoing) -> None:
        """Has ``o`` looked for once it is late: one task a home, not one an append."""
        self._out[i][o] = None
        if len(self._addrs) > 1 and i not in self._watched:
            self._watched.add(i)
            self._spawn(self._watching(i))

    def _late(self, i: int) -> tuple[float, Outgoing] | None:
        """The append of home i that is late first, and since when it was, or will be."""
        late = [(o.since + follow.late_after(len(o.body)), o) for o in self._out[i] if not o.done.done()]
        return min(late, key=lambda x: x[0], default=None)

    async def _watching(self, i: int) -> None:
        loop = asyncio.get_running_loop()
        try:
            while (first := self._late(i)) is not None:
                if first[0] > loop.time():
                    await asyncio.sleep(first[0] - loop.time())
                    continue
                if loop.time() >= self._leaderless:
                    await self._follow(i, first[1])
                await asyncio.sleep(follow.LATE / 1000)
        finally:
            self._watched.discard(i)

    async def _follow(self, i: int, o: Outgoing) -> None:
        """Asks node i and the others whom they follow, a round at a time (follow.Asking), once for
        all that waits on it, until it answers its appends or they moved to the leader another
        names. The nodes are asked of the stream of an append of theirs, which the token may
        write."""
        loop = asyncio.get_running_loop()
        began = loop.time()
        question = codec.ctl_stream("nodes", follow.stream_of(o.kind, o.body))

        def ms(t: float) -> int:
            return int((t - began) * 1000)

        a = follow.Asking(len(self._addrs), i)
        out: set[asyncio.Task[tuple[int, bool, follow.Said | None]]] = set()

        async def heard(wait: float) -> None:
            nonlocal out
            if not out:
                return await asyncio.sleep(wait)
            done, out = await asyncio.wait(out, timeout=wait, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                a.said(*t.result())

        try:
            while True:
                if a.leaderless:
                    self._leaderless = loop.time() + follow.LEADERLESS / 1000
                    return
                first = self._late(i)
                if first is None or first[0] > loop.time():  # (it answers them, or others have)
                    if a.led or not out:
                        return
                    # (what was asked is heard all the same, or a cluster that names no leader,
                    # slower than LATE, would be asked with every append)
                    await heard(follow.LATE / 1000)
                    continue
                out |= {self._spawn(self._whom(k, question)) for k in a.next(ms(loop.time()), ms(first[0]))}
                while True:
                    to = a.to(ms(loop.time()))
                    if to is not None and await self._move(i, to):
                        return
                    now = ms(loop.time())
                    if now >= a.round:
                        break
                    await heard((a.wake(now) - now) / 1000)
        finally:
            for t in out:
                t.cancel()

    async def _whom(self, i: int, question: bytes) -> tuple[int, bool, follow.Said | None]:
        """Asks node i whom it follows: whether it answered, and whom it named."""
        try:
            _, b = await self._call(i, codec.K_CONTROL, question)
            d = codec.parse_json(b)
        except (RemoteError, ProtocolError):
            return i, True, None  # (an answer that says nothing of a leader)
        except Leader0Error:
            return i, False, None
        return i, True, follow.follows(i, self.nodes, d)

    async def _move(self, i: int, to: int) -> bool:
        """Makes node ``to`` the home of every writer whose home node i was, and sends it what i has
        not answered, in its order, the same bytes, beside the attempts i still has. Not to a node
        that was left itself and has said nothing since, nor to one that cannot be reached soon
        (the home may answer meanwhile, or another be named): False."""
        if self._left_silent(to):
            return False
        soon = follow.SELDOM / 1000
        dial = self._spawn(self._link(to, asyncio.get_running_loop().time() + soon))
        await asyncio.wait({dial}, timeout=soon)
        if not dial.done() or dial.cancelled() or dial.exception() is not None or self._left_silent(to):
            return False
        moving = [o for o in self._out[i] if not o.done.done()]
        if not moving:
            return True  # (settled meanwhile: nothing to move for)
        link = self._links[i]
        if link is not None:
            self._left[i] = link, link.heard
        self._left.pop(to, None)
        self._moved.pop(to, None)
        self._moved[i] = to
        for o in moving:
            del self._out[i][o]
            self._attempt(to, o)
        return True

    def _after(self, home: int, sent_to: int) -> int:
        """Where the retries of a batch sent to ``sent_to`` begin: the node that has since taken
        one in ``home``'s place, else the next one."""
        node = self._from(home)
        return node if node != sent_to else sent_to + 1

    async def _append_from(
        self, node: int, body: bytes, t: Tries, deadline: float, home: int | None = None
    ) -> Leader0Error | None:
        """Sends an Append body (u8 copies | batch) from ``node`` on, round-robin, the same bytes,
        until it settles or the deadline (``appendQueued``)."""
        n = len(self._addrs)
        loop = asyncio.get_running_loop()
        # (``home``: the preferred node, where ``node`` is already the one after it)
        passed = home is not None  # (the preferred node was tried, and did not settle it)
        if home is None:
            home = node % n
            node = self._from(home)
        while True:
            t.attempt += 1
            (a,) = await self._send(node % n, codec.K_APPEND, body)
            node, t.unknown = a.node, t.unknown or a.doubt
            settled, out = settle(t, a.err, a.kind, a.ack)
            if settled:
                if out is None and (passed or t.attempt > 1):
                    if node % n == home:
                        self._detours.pop(home, None)
                    elif self._from(home) != node % n:  # (set once for its time, not renewed)
                        self._detours[home] = (node % n, loop.time() + AWAY_FOR)
                return out
            if loop.time() >= deadline:
                t.expired = True
                msg = f"leader0: append outcome unknown after {t.attempt} attempts: {t.last}"
                if t.unknown:
                    return OutcomeUnknown(msg)
                return NotSent(f"leader0: append not sent: no node took it in {t.attempt} attempts: {t.last}")
            node = (node + 1) % n
            if t.attempt % n == 0:
                await backoff(t.attempt // n, deadline)

    def _copies(self, copies: int) -> int:
        return copies if copies else min(len(self._addrs), 2)

    async def _readers(self, stream: str, start: int) -> tuple[list[int], int, bool, bool]:
        """The stream's nodes as the first node that answers from ``start`` has them (``nodesOf``),
        as this client's indexes, the one asked first first; how many the stream has (0: no
        node said); whether they keep a dedup window; whether a node named one this client has. If
        none did, every node from start."""
        n = len(self._addrs)
        its: list[int] = []
        total, dedup = 0, False
        try:
            asked, d = await self._control(start, codec.ctl_stream("nodes", stream))
        except Closed:
            raise
        except Leader0Error:
            d = {}
            asked = start
        ns = d.get("nodes")
        if d.get("op") == "nodes" and isinstance(ns, list):
            total = len(ns)
            dedup = isinstance(d.get("dedup"), list)
            for m in ns:
                a = m.get("addr") if isinstance(m, dict) else None
                if not isinstance(a, str) or len(its) >= n:
                    continue
                for i, mine in enumerate(self._addrs):
                    if (not a and i == asked) or (a and a == mine.text):
                        its.append(i)
                        break
        if not its:
            return [(start + i) % n for i in range(n)], total, False, False
        if start in its:
            k = its.index(start)
            its[0], its[k] = its[k], its[0]
        return its, total, dedup, True

    def _quorum(self, its: list[int], total: int) -> tuple[list[int], int, str]:
        """The nodes to ask for what every acknowledged batch is in, and how many must answer: of the
        stream's ``total`` nodes, all but one (0: no node said, and it is on as many as ``its``).
        ``its`` first; the client's others too, if the stream
        has more nodes than those (one this client was not given, or knows by another name): one that
        does not hold the stream passes a read on, and gives no "nothing more" and no newest values.
        Then an error says so too (the last)."""
        short = ""
        total = total or len(its)
        if len(its) < total:
            short = f" (the stream has {total} nodes, and this client was given the addresses of {len(its)})"
            its = its + [i for i in range(len(self._addrs)) if i not in its]
        return its, need_of(total), short

    async def _newest(self, stream: str, writer: str) -> int:
        """The newest epoch of ``writer`` the stream's nodes that answer ``Control::Ends`` name:
        the epoch below which they take no batch of it (``Client::newest``). A node that does not
        answer, or answers what does not read, is passed over; 0 if none answers. It raises
        nothing but a cancellation."""
        try:
            its, _, _, ok = await self._readers(stream, self.preferred(stream))
        except Exception:
            return 0
        if not ok:
            return 0
        req = codec.ctl_stream("ends", stream)

        async def of(i: int) -> int:
            try:
                kind, b = await self._call(i, codec.K_CONTROL, req)
                d = codec.parse_json(b) if kind == codec.K_CONTROL_RESP else None
            except Exception:
                return 0
            newest = d.get("newest") if isinstance(d, dict) and d.get("op") == "ends" else None
            if not isinstance(newest, list):
                return 0
            mine = [e[1] for e in newest if isinstance(e, list) and len(e) == 2 and e[0] == writer]
            return max((e for e in mine if codec.is_u64(e)), default=0)

        return max(await asyncio.gather(*(of(i) for i in its)))

    async def _position(self, stream: str, group: str) -> tuple[Cursor | None, int]:
        """The group's position from enough of the client's nodes (``position``), and its
        generation: None if none has one."""
        req = codec.ctl_position(group, stream)
        n, start = len(self._addrs), self.preferred(stream)
        need, answered = need_of(n), 0
        best: Cursor | None = None
        gen = 0
        bad: Leader0Error | None = None
        last: Leader0Error | None = None
        for k in range(n):
            if answered >= need:
                break
            try:
                kind, b = await self._call((start + k) % n, codec.K_CONTROL, req)
                d = codec.parse_json(b) if kind == codec.K_CONTROL_RESP else None
            except Closed:
                raise
            except Leader0Error as e:
                last = e
                continue
            if not isinstance(d, dict) or d.get("op") != "cursor":
                continue
            g = d.get("generation") or 0
            if not codec.is_u64(g):
                continue
            answered += 1
            if d.get("cursor") is None:
                continue
            try:
                x = Cursor.from_json(d["cursor"])
            except ProtocolError as e:
                bad = e
                continue
            if best is None or g > gen:
                best, gen = x, g
            elif g == gen:  # (the join of one generation's: per writer log the further)
                for w, ep, sq in x:
                    if (w, ep) not in best or sq > best.get(w, ep):
                        best.set(w, ep, sq)
        if bad is not None:
            raise bad
        if answered == 0:
            raise TransportError(f"leader0: no node answered for the position of {group} on {stream}: {last}")
        return best, gen

    async def _commit(self, node: int, stream: str, group: str, cursor: Cursor, gen: int) -> None:
        _, d = await self._control(node, codec.ctl_commit(group, stream, cursor, gen))
        if d.get("op") != "committed":
            raise ProtocolError(f"leader0: unexpected {d.get('op')!r} answer to a commit")

    async def _cursor_at(self, stream: str, time_ms: int) -> Cursor:
        """Where a reader that starts at a time starts (U64: the end; Rust's ``Client::cursor_at``),
        from as many of the stream's nodes as meet every two that acknowledged a batch: one node
        behind, or that holds nothing of the stream yet, answers a start before events logged long
        before that time (crates/models/src/start_time.rs, rule ``quorum``)."""
        its, total, _, _ = await self._readers(stream, self.preferred(stream))
        if not total:  # (no node said where the stream is: the request's own error, if it failed)
            await self._control(self.preferred(stream), codec.ctl_stream("nodes", stream))
            raise TransportError(f"leader0: where a reader of {stream} starts: no node says where the stream is")
        # (of the stream's nodes, not of those of them this client was given; with none of the names
        # its own, any address may not be the stream's)
        need = need_of(max(total, len(its)))
        if len(its) < need:
            try:  # (the names only help: without them the error is this one still)
                asked, said_of = await self._control(self.preferred(stream), codec.ctl_stream("nodes", stream))
                said = (m.get("addr") if isinstance(m, dict) else None for m in said_of.get("nodes") or [])
                names = ", ".join(str(a or self._addrs[asked].text) for a in said)
            except Leader0Error:
                names = "(none said)"
            raise TransportError(
                f"leader0: where a reader of {stream} starts needs {need} nodes, and this client was given the "
                f"addresses of {len(its)} of the stream's: spell them as the nodes name themselves: {names}"
            )
        req = codec.ctl_cursor_at(stream, time_ms)
        answers: list[tuple[Cursor, Cursor, Cursor]] = []
        last: Leader0Error = TransportError(f"leader0: no node answered where a start in {stream} is")
        for i in its:
            try:
                kind, b = await self._call(i, codec.K_CONTROL, req)
                d = codec.parse_json(b) if kind == codec.K_CONTROL_RESP else None
                if not isinstance(d, dict) or d.get("op") != "cursor":
                    raise ProtocolError("leader0: unexpected answer to cursor_at")
                at, gaps, taken = d.get("cursor"), d.get("gaps", []), d.get("taken", [])
                answers.append((Cursor.from_json(at), Cursor.from_json(gaps), Cursor.from_json(taken)))
            except Closed:
                raise
            except Leader0Error as e:
                last = e
            if len(answers) == need:
                return codec.start_at(answers)
        raise last  # (as it came: a caller tries again what did not answer, not a refusal)

    @staticmethod
    def _deleted_epoch(d: dict[str, Any]) -> int:
        if d.get("op") == "deleted" and codec.is_u64(d.get("epoch")):
            return int(d["epoch"])
        raise ProtocolError(f"leader0: unexpected answer: {str(d)[:100]}")

    async def _floor_at(self, start: int, stream: str) -> int:
        _, d = await self._control(start % len(self._addrs), codec.ctl_stream("floor", stream))
        return self._deleted_epoch(d)

    async def _owner(self, node: int, head: dict[str, Any], tail: bytes = b"") -> tuple[int, dict[str, Any], bytes]:
        """One owner request to ``node`` (or, if it cannot be dialled, sent nothing, the next): the
        node that answered, its answer's head and tail; a refusal as its error."""
        body = codec.owner_request(head, tail)
        n = len(self._addrs)
        err: Leader0Error = NotSent("leader0: no node")
        for k in range(n):
            i = (node + k) % n
            try:
                kind, b = await self._call(i, codec.K_OWNER, body)
                break
            except NotSent as e:  # (one not dialled was sent nothing: the next holds no owner of it)
                err = e
        else:
            raise err
        if kind != codec.K_OWNER:
            raise ProtocolError(f"leader0: an owner's answer of frame kind {kind}")
        h, t = codec.owner_answer(b)
        if h["is"] == "refused":
            code = h.get("code") if isinstance(h.get("code"), str) else ""
            at = h.get("at") if codec.is_u64(h.get("at")) else 0
            why = h.get("why") if isinstance(h.get("why"), str) else ""
            assert isinstance(code, str) and isinstance(at, int) and isinstance(why, str)
            if code in ("fenced", "deleted"):
                raise OwnerRefused(code, at, why)
            if code == "malformed":
                raise OwnerRefused(code, 0, why)
            if code == "unknown":
                raise OutcomeUnknown(f"leader0: unknown: {why}")
            if code == "reclaim":
                raise Reclaim(code, at, why)
            raise OwnerAnswer(code, at, why)
        return i, h, t
