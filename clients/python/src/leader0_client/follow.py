"""A client moves its appends off a node that stops answering, to the leader that another node
names (`follows` in the answer to `nodes`): the Follow model (crates/models/src/follow.rs), whose
rules the comments name, as every SDK does (clients/ARCHITECTURE.md, R21). This is the asking,
with no clock and no connection of its own; the mesh asks and moves (mesh.Mesh._follow)."""

from __future__ import annotations

import struct
from collections.abc import Sequence
from typing import Any, NamedTuple

from . import codec

# The times of it, in ms: an append unanswered for LATE, and its bytes at 4 MB/s on top, sets off
# a round of asking; the home has ANSWERS to say whom it follows; the next round comes AGAIN
# after, and twice as long each time, to SELDOM, once the append is OFTEN late; a cluster whose
# nodes name no leader is asked nothing for LEADERLESS.
LATE = 50
ANSWERS = 25
AGAIN = 25
OFTEN = 200
SELDOM = 400
LEADERLESS = 10_000


def late_after(size: int) -> float:
    """How long (s) an append of ``size`` bytes is out before it is late, as leader0's
    rpc::deadline gives them."""
    return LATE / 1000 + size / 4e6


class Said(NamedTuple):
    """Whom a node says it follows: a node's index here (None: nobody, or one this client was not
    given), and in which term."""

    leader: int | None
    term: int


def leaves(home: Said | None, term: int) -> bool:
    """Whether a client leaves its home, which said ``home`` (None: nothing, or not in time), for a
    leader of ``term`` that another node names: the home is silent, follows nobody, or follows a
    leader of an older term (rules silent, nobody, newer). One that follows a leader as new
    keeps its appends, however slow (rule by_term)."""
    return home is None or home.leader is None or home.term < term


class Asking:
    """The asking of one home, a round at a time: whom to ask, what they said, and where to move.
    Times are ms on any one clock."""

    def __init__(self, n: int, home: int) -> None:
        self.n, self.home, self.other = n, home, home
        self.round, self.pause = 0, AGAIN  # when the next round begins, and how long after the last
        self.asked: int | None = None  # the home's oldest question unanswered
        self.out = False  # one to the home is on its way
        self.at: Said | None = None  # what the home said last
        self.named: tuple[int, int] | None = None  # the newest leader another named in this round
        self.led = self.none = False  # a node said that it follows one, or nobody; left it out

    @property
    def leaderless(self) -> bool:
        """The round that ended found a cluster that names no leader."""
        return self.none and not self.led

    def next(self, now: int, late: int) -> list[int]:
        """Begins a round, the oldest append late since ``late``: the nodes to ask, the home unless
        a question to it is on its way, and one other, the next in turn."""
        ask = []
        if not self.out:
            if self.asked is None:
                self.asked = now
            self.out = True
            ask.append(self.home)
        self.named = None  # (what one said in a round before is old by now)
        self.other = (self.other + 1) % self.n
        if self.other == self.home:
            self.other = (self.other + 1) % self.n
        self.pause = AGAIN if now - late < OFTEN else min(2 * self.pause, SELDOM)
        self.round = now + self.pause
        return [*ask, self.other]

    def said(self, i: int, ok: bool, s: Said | None) -> None:
        """Takes node i's answer to its question (``ok``: it gave one; None: with no such field)."""
        self.led = self.led or (ok and s is not None)
        self.none = self.none or (ok and s is None)
        if i == self.home:
            self.out = False  # (without an answer: asked again next round, silent since the first)
            if ok:
                self.asked, self.at = None, s
        elif ok and s is not None and s.leader is not None and (self.named is None or s.term > self.named[1]):
            self.named = s.leader, s.term

    def to(self, now: int) -> int | None:
        """The node to move to at ``now``."""
        if self.named is None or self.named[0] == self.home:
            return None
        leader, term = self.named
        home = self.at
        if self.asked is not None:
            if now < self.asked + ANSWERS:
                return None  # (it has time yet)
            if home is not None and term < home.term:
                return None  # (it said better before it fell silent: the other is behind)
            home = None
        return leader if leaves(home, term) else None

    def wake(self, now: int) -> int:
        """When there is something to do though no node says a thing: the home's time to answer is
        over, or the round is."""
        if self.asked is not None and self.asked + ANSWERS > now:
            return min(self.asked + ANSWERS, self.round)
        return self.round


def follows(i: int, addrs: Sequence[str], d: Any) -> Said | None:
    """Whom node i's answer ``d`` names, by its index in ``addrs``. One not among them, or that is
    no node of the answer's, is nobody's to move to: read as nobody."""
    f = d.get("follows") if isinstance(d, dict) and d.get("op") == "nodes" else None
    if not isinstance(f, dict) or not codec.is_u64(f.get("term")):
        return None
    ns = d.get("nodes")
    for m in ns if isinstance(ns, list) else []:
        if isinstance(m, dict) and f.get("leader") is not None and m.get("id") == f["leader"]:
            a = m.get("addr")
            if a == "":  # (the node itself, under its config's list)
                return Said(i, f["term"])
            return Said(addrs.index(a) if a in addrs else None, f["term"])
    return Said(None, f["term"])


def stream_of(kind: int, body: bytes) -> str:
    """The stream of an append's (first) batch (u8 copies | 4 bytes of magic | u16 length | its
    name ...), its length before it in an AppendMany: empty if it does not read."""
    b = body[4:] if kind == codec.K_APPEND_MANY else body
    if len(b) < 7:
        return ""
    (n,) = struct.unpack_from("<H", b, 5)
    return bytes(b[7 : 7 + n]).decode(errors="replace")
