"""A JSON stream of the gateway's Durable Streams door (docs/DURABLE-STREAMS.md): what the stores
and savers built on one share. A program that keeps its state in a stream appends where it read
the stream to end (`expected`), and is refused (`Moved`) if another appended since."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from .gateway import Leader0, Leader0Error, _Expired


# What the door says (400) to a producer that a stream does not know, past its first batch.
_UNKNOWN = "Producer-Seq 0"


class Moved(Leader0Error):
    """The stream does not end where the append expected: nothing was stored, unless it is the
    same append sent again after its answer was lost."""


@dataclass
class Read:
    """Messages; the offset after them, and whether the stream ended there; the first one's
    number, if they were asked for by number; and the answer's status."""

    messages: list[Any]
    next: str
    end: bool
    first: int | None
    status: int = 200


def _read(res: Any) -> dict[str, Any]:
    h = res.headers
    first = h["Stream-Message"]
    messages = json.loads(res.read() or b"[]")
    up = h["Stream-Up-To-Date"] == "true"
    return {"read": Read(messages, h["Stream-Next-Offset"], up, first and int(first), res.status)}


class DurableStream:
    """The stream `name`, under the key's first prefix. Each request is sent again after no
    answer, 429, 502 and 503, for `wait_s` seconds at most: `TimeoutError` then. A delete after
    429 alone, or it could delete what another process has begun there since."""

    def __init__(self, leader0: Leader0, name: str, wait_s: float = 45.0) -> None:
        self._leader0, self.name, self._wait_s = leader0, name, wait_s

    def _ask(
        self,
        method: str,
        query: str = "",
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        deadline: float | None = None,
    ) -> Read:
        again = (429,) if method == "DELETE" else (0, 429, 502, 503)
        try:
            got: Read = self._leader0._ask(
                method,
                f"/v1/stream/{quote(self.name)}{query}",
                body,
                lambda status: status in again,
                {"Content-Type": "application/json", **(headers or {})},
                deadline=deadline or time.monotonic() + self._wait_s,
                take=_read,
            )["read"]
        except _Expired as e:
            raise TimeoutError(f"no answer to a {method} of {self.name} in {self._wait_s} s") from e
        return got

    def create(self, forked_from: str | None = None, deadline: float | None = None) -> None:
        """Creates it, or finds it there. `forked_from`: with the messages of that stream."""
        source = {} if forked_from is None else {"Stream-Forked-From": quote(forked_from)}
        self._ask("PUT", headers=source, deadline=deadline)

    def append(
        self,
        body: bytes,
        expected: str | None = None,
        headers: Mapping[str, str] | None = None,
        deadline: float | None = None,
        producer: tuple[str, int] | None = None,
    ) -> str:
        """Appends the JSON array `body`, all of its messages or none: where the stream ends then.
        `expected`: only if it ends there, else `Moved`. `producer`: `(id, seq)`, as the producer
        `id`'s batch `seq` (epoch 0), which is `Moved` too if a copy of it was stored before (204),
        or if the stream does not know `id` and `seq` is past 0 (400, which says so: any other
        400 is the request's), as one deleted and created again since that producer's last batch."""
        at = {} if expected is None else {"Stream-Expected-Offset": expected}
        if producer is not None:
            at |= {"Producer-Id": producer[0], "Producer-Epoch": "0", "Producer-Seq": str(producer[1])}
        try:
            got = self._ask("POST", "", body, {**(headers or {}), **at}, deadline)
        except Leader0Error as e:
            if expected is not None and e.status == 409 and e.headers.get("Stream-Closed") is None:
                raise Moved(e.status, str(e), e.code) from None
            if producer is not None and e.status == 400 and _UNKNOWN in str(e):
                raise Moved(e.status, str(e), e.code) from None
            raise
        if producer is not None and got.status == 204:
            raise Moved(204, "the batch was stored before", "duplicate")
        return got.next

    def read(self, at: str = "offset=-1") -> Read:
        """About a MiB of messages from `at`: `offset=<offset>`, `message=<number>` or `last=<n>`."""
        return self._ask("GET", f"?{at}")

    def read_on(self, at: str = "offset=-1") -> Read:
        """All of them from `at` to the stream's end."""
        got = self.read(at)
        while not got.end:
            more = self.read(f"offset={got.next}")
            got = Read(got.messages + more.messages, more.next, more.end, got.first)
        return got

    def delete(self) -> None:
        """Deletes it, if it is there."""
        try:
            self._ask("DELETE")
        except Leader0Error as e:
            if e.status != 404:
                raise
