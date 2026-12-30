"""A producer's appends go to their home, and move off one that stops answering to the leader that
another node names (``follows`` in the answer to ``nodes``): rule R21 of clients/ARCHITECTURE.md, the
Follow model (crates/models/src/follow.rs), and what crates/wire/src/client/follow.rs does. Where no
node says whom it follows, the producer sends as it always did (producer.Producer._launch)."""

from __future__ import annotations

import asyncio
import math
import weakref
from collections import OrderedDict
from typing import Any, NamedTuple

from . import codec, mesh  # (mesh: each uses the other, neither as it loads)
from .connection import Link, Request, split_addr, text
from .errors import (
    Closed,
    InvalidArgument,
    Leader0Error,
    NotSent,
    OutcomeUnknown,
    ProtocolError,
    Refused,
    RemoteError,
    Timeout,
)

#: how long (s) a home's appends wait, none of them stored, before it and another node are asked whom
#: they follow; and how long after each ask the next
LATE = 0.05
#: how long the home is given to answer an ask before it is taken for silent, and a node to say where
#: a stream is before the next is asked too
ANSWERS = 0.025
#: how long nodes that say nothing of a leader are not asked again
LEADERLESS = 10.0


def follows(d: dict[str, Any]) -> dict[str, Any] | None:
    """What an answer to where a stream is says of a leader, if it does."""
    f = d.get("follows")
    return f if isinstance(f, dict) and codec.is_u64(f.get("term")) else None


class Said(NamedTuple):
    """Whom a node says it follows: the leader by its index here (None: nobody), and its term."""

    leader: int | None
    term: int


def _turn(last: int, but: int, n: int) -> int:
    """The node after ``last`` in turn, of ``n``, ``but`` passed over."""
    to = (last + 1) % n
    return (to + 1) % n if to == but else to


class Stores:
    """Since when a home's appends have waited, none stored by the home (R21; the ``late`` runs of
    conformance/follow.json): from the oldest that waits, or the oldest that another node took since
    the home last stored one, whichever is older; and from no earlier than that store. One that
    another node took was not stored by the home: counted so, appends that other nodes took never
    waited ``LATE``, and a frozen home was never left. Those another node took are forgotten when the
    home moves, and when an append begins with none waiting (``begins``)."""

    def __init__(self) -> None:
        self.home = -math.inf  # when the home last stored one
        self.elsewhere = math.inf  # since when those another node took since then waited
        self.took = math.inf  # when another node last took one

    def stored(self, by_home: bool, since: float, now: float) -> None:
        """An append that waited since ``since`` was stored at ``now``, by the home or another node."""
        if by_home:
            self.home, self.elsewhere, self.took = now, math.inf, math.inf
        else:
            self.elsewhere, self.took = min(self.elsewhere, since), now

    def begins(self, now: float, quiet: float) -> None:
        """An append begins at ``now``, and none waits: those another node took are forgotten once
        none was taken in the ``quiet`` before (kept, the first append after a pause was late at
        once)."""
        if self.took + quiet <= now:
            self.moved()

    def moved(self) -> None:
        """The home moves: those another node took are forgotten."""
        self.elsewhere = self.took = math.inf

    def since(self, oldest: float | None) -> float | None:
        """Since when the appends waited, the oldest that waits since ``oldest`` (None: none waits)."""
        return None if oldest is None else max(self.home, min(oldest, self.elsewhere))


class Asking:
    """What the asks of one home gave, with no clock and no connection of its own: whom to ask next,
    and where its appends go. Times are ms on any one clock. Every SDK has it, held to
    the runs of conformance/follow.json."""

    def __init__(self, home: int) -> None:
        self.home = self.other = home
        self.asked = -math.inf  # when the home was asked last, and whether it answered that in time
        self.answered = False
        self.its: tuple[Said | None, float] = None, 0.0  # what the home said last, and when
        self.named: tuple[Said | None, float] = None, 0.0  # the leader another node named last

    def ask(self, now: float, n: int) -> int:
        """The home is asked at ``now``, and one other of the ``n`` nodes, the next in turn: which."""
        self.asked, self.answered = now, False
        self.other = _turn(self.other, self.home, n)
        return self.other

    def said(self, i: int, asked: float, now: float, said: Said | None) -> None:
        """Node i's answer at ``now`` to what it was asked at ``asked`` (None: nothing of a leader)."""
        if i == self.home:
            self.answered |= asked == self.asked and now <= asked + ANSWERS * 1000
            self.its = said, now
        elif said is not None and said.leader is not None:
            self.named = said, now

    def silent_at(self) -> float:
        """When the home is taken for silent, if it does not answer."""
        return self.asked + ANSWERS * 1000

    def to(self, now: float, since: float) -> int | None:
        """The leader that the appends whose home this is since ``since`` go to at ``now``, if they
        leave. What was said before that is forgotten."""
        named, at = self.named
        if named is None or at < since or named.leader == self.home:
            return None
        its, at = self.its
        silent = self.asked >= since and not self.answered and now >= self.silent_at()
        worse = its is not None and at >= since and (its.leader is None or its.term < named.term)
        return named.leader if silent or worse else None


class Following:
    """What the producers of one client share of whom its nodes follow."""

    def __init__(self, c: mesh.Mesh) -> None:
        self._c = c
        # when a node last said whom it follows, and when one last said nothing of it
        self._names = self._nothing = -math.inf
        self.ids: dict[int, int] = {}  # a node's id -> its index here
        self.homes: weakref.WeakSet[Home] = weakref.WeakSet()
        # the homes whose appends wait at a node, by the node, which share its asks; and what tells
        # those of an answer, or of one home more
        self._asks: dict[int, tuple[set[Home], asyncio.Queue[tuple[int, float, Said | None] | None]]] = {}

    def count(self) -> int:
        """How many nodes the client has, those learnt from others' answers included."""
        return len(self._c._all)

    def heard(self, follows: bool) -> None:
        """A node answered where a stream is, with whom it follows or without."""
        now = asyncio.get_running_loop().time()
        if follows:
            self._names = now
        else:
            self._nothing = now

    def leads(self) -> bool:
        """The nodes say whom they follow: one did lately, or was the last to answer."""
        lately = self._names > asyncio.get_running_loop().time() - LEADERLESS
        return lately or -math.inf < self._names >= self._nothing

    def unasked(self) -> float:
        """How long the nodes are not asked yet: they were lately, and none names a leader."""
        left = self._nothing + LEADERLESS - asyncio.get_running_loop().time()
        return 0.0 if left <= 0 or self.leads() else left

    def member(self, i: int, m: Any) -> int | None:
        """Where node ``m`` is here, as node i has it, learnt if it is new (None: it does not read).
        By its id: a node may be known here by another address than the others have. One that is
        not connected there may have moved, and is looked for at the address it has now."""
        c = self._c
        if not isinstance(m, dict) or not codec.is_u64(m.get("id")) or not isinstance(m.get("addr"), str):
            return None
        addr = m["addr"]
        at: int | None = i if addr == "" else self.ids.get(m["id"])
        if addr and (at is None or (c._all[at].text != addr and c._open(at) is None)):
            at = next((k for k, a in enumerate(c._all) if a.text == addr), None)
            if at is None:
                try:
                    c._all.append(split_addr(addr))
                except InvalidArgument:
                    return None
                c._links.append(None)
                c._locks.append(asyncio.Lock())
                at = len(c._all) - 1
        assert at is not None
        self.ids = {k: v for k, v in self.ids.items() if v != at}
        self.ids[m["id"]] = at
        return at

    def whom(self, i: int, d: dict[str, Any]) -> Said | None:
        """Whom node i follows, as its answer ``d`` to where a stream is says."""
        f, ns = follows(d), d.get("nodes")
        if f is None:
            return None
        leader = None
        for m in ns if isinstance(ns, list) else []:
            at = self.member(i, m)
            if at is not None and m["id"] == f.get("leader"):
                leader = at
        return Said(leader, f["term"])

    async def _nodes(self, i: int, question: bytes) -> tuple[int, dict[str, Any] | Leader0Error]:
        """Asks node i where a stream is, and so whom it follows."""
        try:
            return i, await self._c._ask(i, question)
        except Leader0Error as e:
            return i, e

    async def where(self, stream: str, start: int) -> tuple[int, dict[str, Any]]:
        """Asks where ``stream`` is, the nodes in turn from ``start``, the next once one failed or
        after ``ANSWERS`` without an answer: the node that answered first, and its answer."""
        c, n = self._c, len(self._c._addrs)
        question = codec.ctl_stream("nodes", stream)
        left = [(start + k) % n for k in range(n)]
        out: set[asyncio.Task[tuple[int, dict[str, Any] | Leader0Error]]] = set()
        last: Leader0Error = NotSent("leader0: no node answered")
        while left or out:
            if left:
                out.add(c._spawn(self._nodes(left.pop(0), question)))
            done, out = await asyncio.wait(out, timeout=ANSWERS if left else None, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                i, d = t.result() if not t.cancelled() else (0, Closed("leader0: client closed"))
                if isinstance(d, dict):
                    return i, d
                last = d
        raise last

    async def ask(self, i: int, stream: str) -> tuple[bool, Said | None]:
        """Whether node i answers whom it follows, and whom. A refusal names nobody; and it has
        nothing to say of a leader, unless some node ever had."""
        _, d = await self._nodes(i, codec.ctl_stream("nodes", stream))
        if isinstance(d, dict):
            return True, self.whom(i, d)
        if not isinstance(d, (RemoteError, ProtocolError)):
            return False, None
        if self._names == -math.inf:
            self.heard(False)
        return True, Said(None, 0)

    async def learn(self, stream: str, node: int, answer: asyncio.Future[Any]) -> None:
        """Has ``node`` and the next asked whom they follow, if an append there waits ``LATE`` for
        ``answer`` where no node named a leader when it was sent, and none was asked lately."""
        n = self.count()
        if n < 2 or answer.done():
            return
        await asyncio.wait({answer}, timeout=LATE)
        if answer.done() or self.unasked():
            return
        asks: set[asyncio.Future[Any]] = {self._c._spawn(self.ask(i, stream)) for i in (node, (node + 1) % n)}
        until = asyncio.get_running_loop().time() + LATE
        while asks and not answer.done() and not self.leads():
            left = until - asyncio.get_running_loop().time()
            done, _ = await asyncio.wait({answer, *asks}, timeout=left, return_when=asyncio.FIRST_COMPLETED)
            asks -= done
            if not done:
                return

    def wait(self, home: Home) -> None:
        """The appends of ``home`` are late: it waits with the others at its node for what the asks
        say, until they are not (``_ask_around``)."""
        if home.at not in self._asks:
            self._asks[home.at] = set(), asyncio.Queue()
            self._c._spawn(self._ask_around(home.at))
        homes, news = self._asks[home.at]
        homes.add(home)
        news.put_nowait(None)

    async def _ask_around(self, node: int) -> None:
        """Asks node ``node`` and another whom they follow, every ``LATE``, and moves the homes that
        wait there by what they say; over once none waits."""
        loop = asyncio.get_running_loop()
        homes, news = self._asks[node]
        a, again = Asking(node), 0.0

        async def ask(i: int, stream: str, asked: float) -> None:
            answers, said = await self.ask(i, stream)
            if answers:
                news.put_nowait((i, asked, said))

        while True:
            now, stream = loop.time() * 1000, ""
            for h in list(homes):
                waits = h.at == node and h.is_late() and not self.unasked()
                to = a.to(now, h.since * 1000) if waits else None
                if waits and to is None:
                    stream = h.stream
                    continue
                homes.discard(h)
                again_soon = to is not None and loop.time() - h.since < LATE
                if to is not None:
                    h.go(to)
                if again_soon:  # (nodes that contradict each other would have it go round and round)
                    loop.call_later(LATE, h.look)
                else:
                    h.look()  # (at once: the new home may be silent too)
            if not homes:
                del self._asks[node]
                return
            if now >= again:
                for i in (node, a.ask(now, self.count())):
                    self._c._spawn(ask(i, stream, now))
                again = now + LATE * 1000
            until = again if a.answered or a.silent_at() <= now else min(a.silent_at(), again)
            try:
                got = [await asyncio.wait_for(news.get(), max(until - now, 0.1) / 1000)]
            except asyncio.TimeoutError:
                got = []
                for _ in range(8):  # (the answers that have come by now are read: as ``within``)
                    await asyncio.sleep(0)
            at = min(loop.time() * 1000, until)
            while not news.empty():  # (the homes are looked at once for all of it)
                got.append(news.get_nowait())
            for said in got:
                if said is not None:
                    a.said(said[0], said[1], at, said[2])


class Out:
    """An append its home waits for: its attempts, each at a home, or those that go on by themselves
    from node to node (``Home._alone``)."""

    def __init__(self, body: bytes, tries: mesh.Tries) -> None:
        loop = asyncio.get_running_loop()
        self.body, self.tries, self.since = body, tries, loop.time()
        self.told: asyncio.Future[Leader0Error | None] = loop.create_future()  # its outcome
        self.flying = 0  # its attempts out
        self.refused: Leader0Error | None = None  # told once no attempt is out that may store it
        self.alone: set[asyncio.Task[None]] = set()
        self.steps = 0  # how often it went on by itself
        self.ended = False  # its producer closed (``Home.end``)

    def attempt(self) -> int:
        """An attempt begins: its number. The newest decides when the append goes on."""
        self.flying += 1
        self.tries.attempt += 1
        return self.tries.attempt


class Home:
    """Where the appends of a producer go, and those whose outcome is waited for, in their order."""

    def __init__(self, c: mesh.Mesh, stream: str, at: int, producer: object) -> None:
        self._c, self.stream, self._producer = c, stream, weakref.ref(producer)
        # (none is walked for one append: only a move, or the home's connection's end, goes over all)
        self.out: OrderedDict[Out, None] = OrderedDict()
        self._due: OrderedDict[Out, None] = OrderedDict()  # those to be sent to it, once it is reached
        self.count = -1  # which home this is, counted (0 once begun below: none begun by an answer yet)
        self.since = -math.inf  # since when it is
        self._stored = Stores()  # when it last stored an append, and what other nodes took
        self._own = False  # it stored one of its own appends since it became the home (listed)
        self._failed = 0  # how many homes in a row failed the appends, none answering one
        self._watched = False
        self.begin(at)

    def begin(self, at: int, link: Link | None = None) -> None:
        """Node ``at`` is the first home; ``link``: what the producer's appends went out on so far."""
        self.at = self._turn = at  # (_turn: the last home that ``_next`` chose)
        self._link = link  # what the appends go out on, once the home is reached
        self._dials = False
        self._rest = 0  # after how many rounds of nodes that failed them it is dialled
        # (a home of its own, as ``go`` makes one: a late ack of the one before is not its own,
        # nor is what another node took then)
        self.count += 1
        self._stored.moved()
        self._own = False

    def go(self, to: int, rest: int = 0) -> None:
        """Node ``to`` is the home from now on, and is sent all that is waited for."""
        self.at, self._link, self._dials, self._rest = to, None, False, rest
        self.count += 1
        self.since = asyncio.get_running_loop().time()
        self._stored.moved()
        self._own = False
        self._due = OrderedDict.fromkeys(o for o in self.out if o.refused is None)
        self._flush()

    def _took(self, by_home: bool, since: float, now: float) -> None:
        """An append that waited since ``since`` was stored at ``now``, by the home or another node."""
        self._stored.stored(by_home, since, now)
        self._own = self._own or by_home

    def listed(self, first: int) -> int:
        """The node the appends are to go to, now that an answer that names a leader lists ``first``
        first: the home if it stored one of its own appends since it became the home, else
        ``first`` (R21, rule 6). A home that fails is left by the rules of failure all the same."""
        return self.at if self._own else first

    def _next(self) -> None:
        """The home failed its appends: the next node in turn is the home, whoever leads, after the
        last that this chose, not after the home."""
        if self._dropped():
            return
        n = self._c._follow.count()
        self._failed += 1
        self._turn = _turn(self._turn, self.at, n)
        self.go(self._turn, 0 if self._failed % n else self._failed // n)

    def give(self, body: bytes, tries: mesh.Tries, answer: Request | None = None, more: bool = False) -> Out:
        """An append to wait for, sent to the home behind those before it; or that is out there
        already, on the link the home began with, for ``answer``. ``more`` follow at once: nothing is
        sent, and no home left, till the last is given."""
        o = Out(body, tries)
        if not self.out:
            self._stored.begins(o.since, LATE)
        self.out[o] = None
        self._c._follow.homes.add(self)
        if answer is not None:
            self._expect(o, answer)
        else:
            self._due[o] = None
        if self._due and not more:
            link = self._link  # (one that this client left did not fail)
            if link is not None and link.dead is not None and not link.left and self._c._follow.leads():
                self._next()
            else:
                self._flush()
        if not self._watched:
            self._watched = True
            asyncio.get_running_loop().call_later(LATE, self.look)
        return o

    def end(self, err: Leader0Error | None) -> None:
        """Waits for none of its appends any more, each told ``err`` (None: nothing), and lets go of
        the connection, which its producer may close. What is out yet, an attempt or a dial, acts on
        nothing: other producers may be on that connection."""
        self.count += 1
        for o in list(self.out):
            o.ended = True
            o.tries.unknown |= o.flying > 0
            self._tell(o, err or Closed("leader0: producer closed"))
        self._link, self._dials = None, False  # (a client closed has ended the dial)

    def _dropped(self) -> bool:
        """Its producer is gone, unclosed, and the last append past its deadline: sends none again."""
        last = next(reversed(self.out), None)
        until = math.inf if last is None or self._producer() else last.since + self._c.append_deadline
        if asyncio.get_running_loop().time() < until:
            return False
        self.end(None)
        return True

    def _flush(self) -> None:
        """Sends the home what is due, in its order; dials it first if it is not connected."""
        if not self._due:
            return
        if self._link is None or self._link.dead is not None:
            self._link = None if self._rest else self._c._open(self.at)
        if self._link is None:
            if not self._dials:
                self._dials = True
                self._c._spawn(self._dial(self.count))
            return
        while self._due:
            o, _ = self._due.popitem(last=False)
            self._expect(o, self._link.start(codec.K_APPEND, o.body))

    async def _dial(self, count: int) -> None:
        """Reaches the home, while it is the ``count``-th, for what is due there."""
        c, err = self._c, None
        if self._rest:
            await mesh.backoff(self._rest, math.inf)
        if self.count == count:
            try:
                await c._link(self.at, asyncio.get_running_loop().time() + c.rpc_timeout)
            except Leader0Error as e:
                err = e
        if self.count != count:  # (left meanwhile)
            return
        self._dials, self._rest = False, 0
        if err is None:
            self._flush()
        elif c._follow.leads() and not isinstance(err, Closed):
            for o in self.out:
                o.tries.last = err
            self._next()
        else:  # (each goes on by itself, or is told)
            due, self._due = self._due, OrderedDict()
            for o in due:
                self._ended(o, o.attempt(), self.at, count, False, err)

    def _expect(self, o: Out, answer: Request) -> None:
        """An attempt of ``o`` is out at the home: its end is the answer, its connection's, or its
        time's. A connection that said nothing in all that time is closed, with all that is on it, by an
        append that is waited for yet."""
        c, at, count, link, heard = self._c, self.at, self.count, answer.link, answer.link.heard
        k = o.attempt()

        def over() -> None:
            if link.heard == heard and not o.ended:
                c._drop(at, link)
            else:
                link.forget(answer)

        loop = asyncio.get_running_loop()  # (over: once what has come by then is read, as ``within``)
        timer = loop.call_later(c.rpc_timeout, loop.call_soon, over)

        def ended(f: Request) -> None:
            timer.cancel()
            if f.cancelled():
                self._ended(o, k, at, count, False, Timeout(f"leader0: {c._all[at].text}: no ack in time"))
            elif isinstance(e := f.exception(), Leader0Error):
                self._ended(o, k, at, count, True, e)
            else:
                self._ended(o, k, at, count, False, None, *f.result())

        # (what was read counts before anything is sent again; a connection's end, which may have the home
        # left, once all that waits has been given)
        if answer.done() and not answer.cancelled() and answer.exception() is None:
            ended(answer)
        else:
            answer.add_done_callback(ended)

    def _ended(
        self,
        o: Out,
        k: int,
        node: int,
        count: int,
        gone: bool,
        err: Leader0Error | None,
        kind: int = 0,
        ack: bytes = b"",
        own: int | None = None,
    ) -> None:
        """Attempt ``k`` of ``o``, at ``node``, the home counted ``count`` (-1: none), ended;
        ``gone``: with its connection, and the home, if it is that still, is left. An append whose
        newest attempt ends without an outcome goes on at once, whatever older ones wait for.
        ``own``: the home it was sent to, counted, if not ``count`` (-1: none)."""
        own = count if own is None else own
        # (the home's own: sent to the node that was the home then, and is still)
        by_home = own != -1 and own == self.count
        o.flying -= 1
        if err is None and kind == codec.K_ACK:
            self._failed = 0
        if err is None and kind == codec.K_ERROR:
            err = RemoteError(f"leader0: remote error: {text(ack)}")
        left = gone and count == self.count and self._c._follow.leads()
        if not o.told.done():
            settled, out = self._c._settle(o.tries, err, kind, ack)
            if settled and out is not None:
                o.refused = out  # (no attempt begins)
                self._due.pop(o, None)
            if settled and out is None:
                self._tell(o, None, by_home)
            elif o.refused is not None:
                if not o.flying:
                    self._tell(o, o.refused)
            elif k == o.tries.attempt and not left and o not in self._due:
                t = self._c._spawn(self._alone(o, k, node))
                o.alone.add(t)
                t.add_done_callback(o.alone.discard)
        elif by_home and self._c._settle(o.tries, err, kind, ack) == (True, None):
            now = asyncio.get_running_loop().time()  # (another node's ack told it first)
            self._took(True, now, now)
        if left:
            self._next()

    async def _alone(self, o: Out, k: int, node: int) -> None:
        """``o`` goes on by itself to the node after ``node``, where attempt ``k`` ended, the same
        bytes; each round of the nodes is waited after."""
        c = self._c
        n = c._follow.count()
        o.steps += 1
        if o.steps % n == 0:
            await mesh.backoff(o.steps // n, math.inf)
        if o.told.done() or o.refused is not None or k != o.tries.attempt or o in self._due:
            return  # (its home has it sent, or no attempt begins)
        if self._dropped():
            return
        k, node = o.attempt(), (node + 1) % n
        own = self.count if node == self.at else -1
        try:
            kind, ack = await c._call(node, codec.K_APPEND, o.body)
        except Leader0Error as e:
            self._ended(o, k, node, -1, False, e, own=own)
        else:
            self._ended(o, k, node, -1, False, None, kind, ack, own)

    def _tell(self, o: Out, out: Leader0Error | None, by_home: bool = False) -> None:
        """``o`` is told its outcome, and let go of; ``by_home``: the home's attempt stored it."""
        del self.out[o]
        self._due.pop(o, None)
        for t in list(o.alone):
            t.cancel()
        if out is None:
            self._took(by_home, o.since, asyncio.get_running_loop().time())
        elif o.tries.unknown and not isinstance(out, OutcomeUnknown):
            reason = out.reason if isinstance(out, Refused) else ""
            out = OutcomeUnknown(f"{out}, after an attempt whose outcome was unknown", reason)
        o.told.set_result(out)

    def _late(self) -> float | None:
        """When the appends have waited ``LATE``, none stored by the home in that time (None: none
        waits)."""
        first = next(iter(self.out), None)
        since = self._stored.since(None if first is None else first.since)
        return None if since is None else since + LATE

    def is_late(self) -> bool:
        late = self._late()
        return late is not None and late <= asyncio.get_running_loop().time()

    def look(self) -> None:
        """Has the nodes asked whom they follow once the appends are late."""
        late, f = self._late(), self._c._follow
        if late is None or f.count() < 2:
            self._watched = False  # (the next append has it look again)
            return
        loop = asyncio.get_running_loop()
        wait = LATE if f.unasked() else late - loop.time()
        if wait > 0:
            loop.call_later(wait, self.look)
        else:
            f.wait(self)
