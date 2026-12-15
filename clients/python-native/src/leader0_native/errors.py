"""The client's errors: the same classification as the Go, C and Rust SDKs.

==========================  ==========================  ======================  ========================
Python                      Go                          C                       Rust
==========================  ==========================  ======================  ========================
:class:`Refused`            ``ErrRefused``              ``L0_REFUSED``          ``append_refused()``
:class:`OwnerRefused`       ``*Refused``                ``L0_REFUSED`` + code   ``refused()``
:class:`OutcomeUnknown`     ``ErrOutcomeUnknown``       ``L0_OUTCOME_UNKNOWN``  ``outcome_unknown()``
:class:`StillInFlight`      ``ErrStillInFlight``        ``L0_OUTCOME_UNKNOWN``  (the batch kept)
:class:`NotSent`            ``notSent``                 ``L0_IO``, not sent     ``NotSent``
:class:`OldProtocol`        ``ErrOldProtocol``          ``L0_OLD_PROTOCOL``     the hello's error
:class:`Closed`             ``ErrClosed``               ``L0_CLOSED``
==========================  ==========================  ======================  ========================

The difference that matters most is between :class:`NotSent` and :class:`OutcomeUnknown`: a
request that never reached a node (it could not be dialled) did nothing, and may be sent to
another; one that was sent and not answered may have been applied.
"""

from __future__ import annotations


class Leader0Error(Exception):
    """Every error this client raises."""


class InvalidArgument(Leader0Error, ValueError):
    """A bad argument: a name of 0 or more than 255 bytes, a batch too large, no nodes."""


class TransportError(Leader0Error, ConnectionError):
    """A connection failed or closed before an answer (``L0_IO``)."""

    #: whether the request may have reached the node
    sent: bool = True


class NotSent(TransportError):
    """The node could not be dialled: the request was sent nothing, and did nothing."""

    sent = False


class Timeout(TransportError, TimeoutError):
    """No answer in time (``rpc_timeout``)."""


class ProtocolError(Leader0Error):
    """Bytes from a node that do not read: a frame, a batch, an answer."""


class RemoteError(Leader0Error):
    """The node answered with an error."""


class OwnerAnswer(RemoteError):
    """An owner's answer that is neither a refusal at a majority nor stored: ``code`` "reclaim"
    (the node holds no owner of the claim: take over again) or "seq_mismatch" (the owner's next
    sequence number is ``at``)."""

    def __init__(self, code: str, at: int, why: str) -> None:
        super().__init__(f"leader0: {code}: {why}")
        self.code, self.at, self.why = code, at, why


class OldProtocol(Leader0Error):
    """A node of a peer protocol older than this client takes."""


class Refused(Leader0Error):
    """An append refused (a conflict of its identity, or rejected): none of it is stored. A batch
    sent after a refused one in its epoch is told refused too: it lies past the gap."""


class OwnerRefused(Refused):
    """The nodes' refusal of an owner at a majority: ``kind`` "fenced" (an owner of ``epoch`` took
    over), "deleted" (the stream is deleted below ``epoch``) or "malformed"."""

    def __init__(self, kind: str, epoch: int, why: str = "") -> None:
        super().__init__(f"leader0: {kind}: {why}" if why else f"leader0: {kind}")
        self.kind, self.epoch = kind, epoch


class OutcomeUnknown(Leader0Error):
    """An append (or a delete) whose outcome cannot be known: it may be stored, or not. It is not
    sent again: refused after an attempt whose outcome was unknown, sent after such a batch in
    its epoch, an owner's append its node took and did not answer, or a delete not answered."""


class StillInFlight(Leader0Error):
    """A producer's oldest batch unsettled at its append deadline: it is kept, the oldest still,
    and the next ``flush`` or ``sync`` sends it again, its very bytes. ``sent`` says whether any
    attempt may have reached a node."""

    def __init__(self, msg: str, sent: bool) -> None:
        super().__init__(msg)
        self.sent = sent


class Unsupported(Leader0Error):
    """What this install cannot do: a zstd batch without a zstd module (``leader0-native[zstd]``)."""


class Closed(Leader0Error):
    """A request after ``close``, or of a feed after its end."""
