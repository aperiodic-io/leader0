// The client's errors. Each has a `code` naming the C client's status for it (L0_REFUSED, ...),
// and its class is the taxonomy's (clients/ARCHITECTURE.md), named as the other clients name it:
//
//   RefusedError         Go ErrRefused and *Refused, Rust Error::append_refused() and refused(), C L0_REFUSED
//   ReclaimError         Go *OwnerAnswer{reclaim}, Rust Error::reclaim()
//   OutcomeUnknownError  Go ErrOutcomeUnknown, Rust Error::outcome_unknown(), C L0_OUTCOME_UNKNOWN
//   StillInFlightError   Go ErrStillInFlight (a producer's oldest batch, kept and sent again)
//   NotSentError         Rust leader0_wire NotSent, Go's notSent: the request reached no node
//   OldProtocolError     Go ErrOldProtocol, C L0_OLD_PROTOCOL
//   ClosedError          Go ErrClosed, C L0_CLOSED

/** A status code as the C client names it. */
export type Code =
  | "L0_INVALID"
  | "L0_IO"
  | "L0_TIMEOUT"
  | "L0_PROTOCOL"
  | "L0_REMOTE"
  | "L0_OLD_PROTOCOL"
  | "L0_REFUSED"
  | "L0_OUTCOME_UNKNOWN"
  | "L0_UNSUPPORTED"
  | "L0_CLOSED";

/** Every error this client throws. */
export class Leader0Error extends Error {
  readonly code: Code;
  constructor(code: Code, message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.code = code;
    this.name = new.target.name;
  }
}

/** A bad argument: a name of 0 or more than 255 bytes, a batch too large, no nodes. */
export class InvalidArgumentError extends Leader0Error {
  constructor(message: string) {
    super("L0_INVALID", message);
  }
}

/**
 * Transport: the request's connection failed or closed before its answer, or its answer did not
 * come in time (Timeout); it may have reached the node, and been applied. NotSent, a kind of it,
 * reached no node.
 */
export class TransportError extends Leader0Error {
  constructor(message: string, options?: { cause?: unknown }, code: Code = "L0_IO") {
    super(code, message, options);
  }
}

/**
 * The request reached no node: its node could not be dialled (refused, unreachable, its hello
 * not answered or refused). Nothing was sent, so nothing was applied: a request that must go to
 * one node only (a delete, an owner's request) goes to the next.
 */
export class NotSentError extends TransportError {}

/** No answer in time (`rpcTimeoutMs`): the request may have been applied. A kind of Transport. */
export class TimeoutError extends TransportError {
  /** Whether its node was heard on the connection meanwhile. */
  heard = false;
  constructor(message: string) {
    super(message, undefined, "L0_TIMEOUT");
  }
}

/** Bytes from a node that do not read: a frame, a batch, an answer. */
export class ProtocolError extends Leader0Error {
  constructor(message: string) {
    super("L0_PROTOCOL", message);
  }
}

/** The node answered with an error frame: its text is the message. */
export class RemoteError extends Leader0Error {
  constructor(message: string) {
    super("L0_REMOTE", message);
  }
}

/**
 * An owned stream's node answered neither stored nor refused at a majority (Go's OwnerAnswer):
 * `answer` "reclaim" (the node holds no owner of the claim: take over again) or "seq_mismatch"
 * (the owner's next sequence number is `at`).
 */
export class OwnerAnswerError extends RemoteError {
  readonly answer: string;
  readonly at: bigint;
  constructor(answer: string, at: bigint, why: string) {
    super(`leader0: ${answer}: ${why}`);
    this.answer = answer;
    this.at = at;
  }
}

/**
 * Reclaim: the node that ran an owner's claim holds it no more (it restarted). Nothing is
 * stored: claim again (Client.own), which fences the old claim.
 */
export class ReclaimError extends OwnerAnswerError {}

/** A node of a peer protocol older than this client takes: a deployment to fix. */
export class OldProtocolError extends Leader0Error {
  constructor(message: string) {
    super("L0_OLD_PROTOCOL", message);
  }
}

/**
 * Why something was refused (clients/ARCHITECTURE.md, Refused): an append's ack `conflict`
 * (another batch holds its identity) or `rejected`; an owner `fenced` by a newer one or the stream
 * `deleted` below `epoch`; `malformed`, not a log of the owner's.
 */
export type RefusedReason = "conflict" | "rejected" | "fenced" | "deleted" | "malformed";

/** Refused: none of it is stored. `reason` says why; `epoch` names the owner or the delete that fenced it. */
export class RefusedError extends Leader0Error {
  readonly reason: RefusedReason;
  readonly epoch: bigint | undefined;
  constructor(message: string, reason: RefusedReason, epoch?: bigint) {
    super("L0_REFUSED", message);
    this.reason = reason;
    this.epoch = epoch;
  }
}

/**
 * An append (or a delete, an owner's append) whose outcome cannot be known, and that is not
 * sent again: it may be stored, or not.
 */
export class OutcomeUnknownError extends Leader0Error {
  /**
   * An append's: the reason a node refused it after an attempt whose outcome was unknown
   * (`conflict`, `rejected`), if one did. A producer refused by a node's fence goes past its
   * writer's newest epoch all the same (R18).
   */
  readonly refused: RefusedReason | undefined;
  constructor(message: string, options?: { cause?: unknown; refused?: RefusedReason }) {
    super("L0_OUTCOME_UNKNOWN", message, options);
    this.refused = options?.refused;
  }
}

/**
 * A producer's oldest batch not settled by its append deadline: it is kept, the oldest still,
 * and the next flush or sync sends it again (its very bytes). No batch after it is told
 * acknowledged first. `mayBeStored` is false if no attempt reached a node.
 */
export class StillInFlightError extends Leader0Error {
  readonly mayBeStored: boolean;
  constructor(message: string, mayBeStored: boolean, options?: { cause?: unknown }) {
    super(mayBeStored ? "L0_OUTCOME_UNKNOWN" : "L0_IO", message, options);
    this.mayBeStored = mayBeStored;
  }
}

/** What this runtime cannot do: zstd batches where its zlib has no zstd. */
export class UnsupportedError extends Leader0Error {
  constructor(message: string) {
    super("L0_UNSUPPORTED", message);
  }
}

/** A request after close, or of a tail or a feed after its end. */
export class ClosedError extends Leader0Error {
  /** `cause`: how a request that was sent ended with the client. */
  constructor(message = "leader0: client closed", options?: { cause?: unknown }) {
    super("L0_CLOSED", message, options);
  }
}

/** Whether a request's failure says it reached no node (sent nothing). */
export function notSent(e: unknown): boolean {
  return e instanceof NotSentError || e instanceof OldProtocolError || (e instanceof ClosedError && e.cause === undefined);
}
