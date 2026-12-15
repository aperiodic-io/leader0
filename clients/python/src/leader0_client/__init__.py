"""leader0-client: a pure-Python client of Leader0's native protocol (the nodes' binary wire over
TCP or TLS), asyncio first. :mod:`leader0_client.sync` is the same client, blocking.

    async with leader0_client.Client(["tcp://10.0.0.1:7000"], token) as c:
        p = c.producer("raw.trades.x", "feed-a")
        p.send(time_us, b"trade-1", payload)
        await p.flush()
        await p.sync()
"""

from . import codec, errors
from .client import BatchIn, Client
from .codec import Batch, Codec, ControlEvent, Cursor, Event, EventIn, dedup_key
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
    StillInFlight,
    Timeout,
    TransportError,
    Unsupported,
)
from .owner import Handoff, OwnedEvent, Owner
from .producer import Producer
from .reader import Changed, Consumer, Follow, Start, Tail

__version__ = "0.9.0"

__all__ = [
    "Batch",
    "BatchIn",
    "Changed",
    "Client",
    "Closed",
    "Codec",
    "Consumer",
    "ControlEvent",
    "Cursor",
    "Event",
    "EventIn",
    "Follow",
    "Handoff",
    "InvalidArgument",
    "Leader0Error",
    "NotSent",
    "OldProtocol",
    "OutcomeUnknown",
    "OwnedEvent",
    "Owner",
    "OwnerAnswer",
    "OwnerRefused",
    "Producer",
    "ProtocolError",
    "Reclaim",
    "Refused",
    "RemoteError",
    "Start",
    "StillInFlight",
    "Tail",
    "Timeout",
    "TransportError",
    "Unsupported",
    "codec",
    "dedup_key",
    "errors",
]
