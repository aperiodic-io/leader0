"""The mesh layer (clients/ARCHITECTURE.md): the client's nodes. A stream goes to
xxh3_64(stream) % n first (R17); a stream's nodes are asked of a node (`nodes`); an append fails
over to the next node with its very bytes, backing off after each round, till its deadline (R1,
R2, R4); a request that reached no node is NotSent and never makes an outcome unknown (R5); a
refusal after an attempt that may have stored it is OutcomeUnknown (R3); quorums of
n - min(n, 2) + 1 (R11); an owner's request whose node cannot be dialled goes to the next (R8).
What each call does mirrors the Go SDK's (clients/go/client.go), which mirrors the Rust SDK's: the
comments name the function."""

from __future__ import annotations

import asyncio
import contextlib
import random
import socket
import ssl
import weakref
from collections.abc import Coroutine, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

from . import codec
from .codec import Cursor
from .connection import Addr, Link, close_writer, read_frame, split_addr, text, within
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
from .follow import Following, follows

RPC_TIMEOUT = 1.5


APPEND_DEADLINE = 30.0
# how long appends that begin at a node go on at the one that took one in its place
AWAY_FOR = 10.0


def need_of(n: int) -> int:
    """As many of n nodes as meet every two a batch is acknowledged on."""
    return n - min(n, 2) + 1


@dataclass
class Tries:
    """An append's attempts so far: whether one may have stored it (only ever set, and after it the
    append is never told refused, or not sent), why the last did not settle it, whether its
    deadline passed unsettled, and the node it is tried at by itself, since when."""

    attempt: int = 0
    unknown: bool = False
    expired: bool = False
    last: Leader0Error | None = None
    at: tuple[int, float] | None = None


async def backoff(round_: int, deadline: float) -> None:
    """The wait after ``round_`` rounds of an append's attempts over every node: 25 ms, doubled
    each round to 1 s, each drawn between half of it and all of it."""
    d = min(0.025 * (1 << min(max(round_ - 1, 0), 6)), 1.0)
    d = d / 2 + random.uniform(0, d / 2)
    left = deadline - asyncio.get_running_loop().time()
    await asyncio.sleep(max(min(d, left), 0))


T = TypeVar("T")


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
        self._all: list[Addr] = list(self._addrs)  # those learnt from others' answers after them
        self._token = token
        self.rpc_timeout = rpc_timeout
        self.append_deadline = append_deadline
        self._ca_file, self._server_name, self._ssl = ca_file, server_name, ssl_context
        self._links: list[Link | None] = [None] * len(self._addrs)
        self._left: weakref.WeakSet[Link] = weakref.WeakSet()  # those kept for what waits on them only
        self._detours: dict[int, tuple[int, float]] = {}  # preferred node -> (node, until)
        self._locks = [asyncio.Lock() for _ in self._addrs]
        self._closed = False
        self._tasks: set[asyncio.Task[Any]] = set()
        self._follow = Following(self)

    @property
    def nodes(self) -> list[str]:
        return [a.text for a in self._addrs]

    async def close(self) -> None:
        """Closes every connection of the client's: a request after it is :class:`Closed`. A
        producer's, a tail's and a feed's own connections are closed by their own ``close``."""
        self._closed = True
        for h in list(self._follow.homes):
            h.end(Closed("leader0: client closed"))
        tasks = [t for t in self._tasks if t.cancel()]
        for link in (*self._links, *self._left):
            if link is not None:
                link.close()
                tasks.append(link.task)
        self._links = [None] * len(self._links)
        await asyncio.gather(*tasks, return_exceptions=True)

    def _spawn(self, c: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        """Runs ``c`` beside the caller, until the client is closed."""
        t = asyncio.get_running_loop().create_task(c)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        return t

    def preferred(self, stream: str) -> int:
        """The node a stream's requests try first: xxh3(stream) % nodes, as every SDK picks it."""
        return codec.xxh3_64(stream.encode()) % len(self._addrs)

    def _tls(self) -> ssl.SSLContext:
        if self._ssl is None:
            ctx = ssl.create_default_context(cafile=self._ca_file)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            # (as the Go SDK checks a node's chain: Python 3.13's strict X.509 checks also
            # refuse a CA without a key usage extension, which it takes)
            ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
            self._ssl = ctx
        return self._ssl

    async def _dial(self, i: int, deadline: float) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Opens node i and says hello (``dial``): the node answers an accepted hello with an Ack
        of its peer protocol, and closes the connection otherwise. Every failure here sent the
        request nothing: NotSent (or OldProtocol)."""
        if self._closed:
            raise Closed("leader0: client closed")
        a = self._all[i]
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
        except (OSError, UnicodeError) as e:  # (UnicodeError: a name that cannot be looked up)
            raise NotSent(f"leader0: cannot connect to {a.text}: {e}") from None
        sock = w.get_extra_info("socket")
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            w.write(codec.encode_frame(codec.K_HELLO, 1, codec.ctl_hello(self._token)))
            kind, _, body = await within(asyncio.ensure_future(read_frame(r)), max(deadline - loop.time(), 0.001))
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError, ProtocolError) as e:
            close_writer(w)
            why = "no answer in time" if isinstance(e, asyncio.TimeoutError) else "connection closed"
            raise NotSent(
                f"leader0: hello to {a.text}: {why} (a token the node does not take closes the connection)"
            ) from None
        except asyncio.CancelledError:
            close_writer(w)
            raise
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

    def _open(self, i: int) -> Link | None:
        """Node i's connection, if it has one open."""
        link = self._links[i]
        return link if link is not None and link.dead is None else None

    async def _link(self, i: int, deadline: float) -> Link:
        if (link := self._open(i)) is not None:
            return link
        async with self._locks[i]:
            if (link := self._open(i)) is not None:
                return link
            r, w = await self._dial(i, deadline)
            link = Link(r, w, self._all[i].text)
            self._links[i] = link
            return link

    def _leave(self, i: int, link: Link) -> None:
        """Sends no new request on a connection; what waits on it, a home's appends too, still may."""
        if self._links[i] is link:
            self._links[i] = None
        self._left.add(link)
        link.leave()

    def _drop(self, i: int, link: Link) -> None:
        link.w.transport.abort()  # (a frozen node never reads what waits to be written)
        link.close()
        if self._links[i] is link:
            self._links[i] = None

    async def _call(self, i: int, kind: int, body: bytes, t: Tries | None = None) -> tuple[int, bytes]:
        """One request to node i and its answer (``Client.call``); on any failure the link is
        dropped, so a hung connection is not reused; but where nodes name their leader, producers'
        homes may be on it: one that was heard since, or had not its whole time, is kept, and one
        that was silent is closed only once nothing waits on it.
        NotSent: it was sent nothing. ``t``: those of an append, which is told if this is given up
        on once it was sent."""
        if self._closed:
            raise Closed("leader0: client closed")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.rpc_timeout
        link = await self._link(i, deadline)
        name = self._all[i].text
        sent, heard, f = loop.time(), link.heard, None
        try:
            f = link.start(kind, body)
            k, b = await within(f, max(deadline - loop.time(), 0.001))
        except asyncio.TimeoutError:
            silent = link.heard == heard and loop.time() - sent > 0.9 * self.rpc_timeout
            if not self._follow.leads():
                self._drop(i, link)
            elif silent:
                self._leave(i, link)
            raise Timeout(f"leader0: {name}: no answer in time") from None
        except (TransportError, OSError):
            self._drop(i, link)
            if self._closed:
                closed = Closed("leader0: client closed")
                closed.sent = True
                raise closed from None
            raise TransportError(f"leader0: {name}: connection closed") from None
        except asyncio.CancelledError:
            if t is not None:
                t.unknown = True
            raise
        finally:
            if f is not None and not (f.done() and not f.cancelled()):
                link.forget(f)
        if k == codec.K_ERROR:
            raise RemoteError(f"leader0: remote error from {name}: {text(b)}")
        return k, b

    async def _ask(self, i: int, req: bytes) -> dict[str, Any]:
        """A control request to node i, and its answer."""
        kind, b = await self._call(i, codec.K_CONTROL, req)
        if kind != codec.K_CONTROL_RESP:
            raise ProtocolError(f"leader0: {self._all[i].text}: an answer of frame kind {kind}")
        d = codec.parse_json(b)
        if not isinstance(d, dict):
            raise ProtocolError(f"leader0: {self._all[i].text}: an answer that does not read")
        if d.get("op") == "nodes":
            self._follow.heard(follows(d) is not None)
        return d

    async def _control(self, start: int, req: bytes) -> tuple[int, dict[str, Any]]:
        """A control request to the first node that answers, from ``start`` round-robin."""
        n = len(self._addrs)
        last: Leader0Error = NotSent("leader0: no node answered")
        for k in range(n):
            i = (start + k) % n
            try:
                return i, await self._ask(i, req)
            except Closed:
                raise
            except Leader0Error as e:
                last = e
        raise last

    def _settle(
        self, t: Tries, err: Leader0Error | None, kind: int = 0, ack: bytes = b""
    ) -> tuple[bool, Leader0Error | None]:
        """Takes an attempt's answer (``settle``): whether it settles the append, and its outcome."""
        if isinstance(err, (OldProtocol, Closed)):  # (a deployment to fix, or the client closed)
            maybe = t.unknown or (isinstance(err, Closed) and err.sent)
            return True, OutcomeUnknown(f"{err}; an attempt may have stored it") if maybe else err
        if err is not None:
            t.unknown = t.unknown or not isinstance(err, NotSent)
            t.last = err
            return False, None
        if kind != codec.K_ACK or codec.ack_len(ack) != len(ack):
            t.unknown = True  # (what the node did with it is not known)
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

    def _from(self, preferred: int) -> int:
        """The node an append that begins at ``preferred`` is sent to first: a node that did not
        settle one lately is left for the one that did (a node cut off from its cluster answers
        only after its timeout, if it does)."""
        node, until = self._detours.get(preferred, (preferred, 0.0))
        return node if asyncio.get_running_loop().time() < until else preferred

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
        if t.at is not None:  # (a wait for it was given up: it has the rest of its time there, then goes on)
            node, since = t.at
            if loop.time() - since >= self.rpc_timeout:
                node, t.at = node + 1, None
        t.at = t.at or (node, loop.time())
        while True:
            t.attempt += 1
            try:
                kind, resp = await self._call(node % n, codec.K_APPEND, body, t)
                settled, out = self._settle(t, None, kind, resp)
            except Leader0Error as e:
                settled, out = self._settle(t, e)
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
            t.at = node, loop.time()
            if t.attempt % n == 0:
                await backoff(t.attempt // n, deadline)

    def _copies(self, copies: int) -> int:
        return copies if copies else min(len(self._addrs), 2)

    async def _readers(self, stream: str, start: int) -> tuple[list[int], int, bool, bool]:
        """The stream's nodes as the first node that answers from ``start`` has them (``nodesOf``),
        as this client's indexes, the one asked first first; how many the stream has (0: no
        node said); whether they keep a dedup window; whether a node named one this client has. If
        none did, every node from start."""
        try:
            asked, d = await self._control(start, codec.ctl_stream("nodes", stream))
        except Closed:
            raise
        except Leader0Error:
            d = {}
            asked = start
        return self._its(start, asked, d)

    def _its(self, start: int, asked: int, d: dict[str, Any]) -> tuple[list[int], int, bool, bool]:
        """``_readers``, as node ``asked`` answered ``d``."""
        n = len(self._addrs)
        its: list[int] = []
        total, dedup = 0, False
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
