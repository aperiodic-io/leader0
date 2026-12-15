// The client's errors. Each has a `code` naming the C client's status for it (L0_REFUSED, ...),
// and its class names what the Go and Rust SDKs' errors name:
//
//   RefusedError         Go ErrRefused, Rust Error::append_refused(), C L0_REFUSED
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

/** A connection failed or closed before its answer: the request may have reached the node. */
export class ConnectionError extends Leader0Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super("L0_IO", message, options);
  }
}

/**
 * The request reached no node: its node could not be dialled (refused, unreachable, its hello
 * not answered or refused). Nothing was sent, so nothing was applied: a request that must go to
 * one node only (a delete, an owner's request) goes to the next.
 */
export class NotSentError extends ConnectionError {}

/** No answer in time (`rpcTimeoutMs`): the request may have been applied. */
export class TimeoutError extends Leader0Error {
  constructor(message: string) {
    super("L0_TIMEOUT", message);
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

/** A node of a peer protocol older than this client takes: a deployment to fix. */
export class OldProtocolError extends Leader0Error {
  constructor(message: string) {
    super("L0_OLD_PROTOCOL", message);
  }
}

/** The nodes' refusal of an owner (Go's Refused): an owner of `epoch` took over, or a delete. */
export interface Refusal {
  kind: "fenced" | "deleted" | "malformed";
  epoch: bigint;
}

/**
 * An append refused (a conflict of its identity, or rejected): none of it is stored. For an
 * owner, `refusal` says why: fenced by a newer owner, or the stream deleted.
 */
export class RefusedError extends Leader0Error {
  readonly refusal: Refusal | undefined;
  constructor(message: string, refusal?: Refusal) {
    super("L0_REFUSED", message);
    this.refusal = refusal;
  }
}

/**
 * An append (or a delete, an owner's append) whose outcome cannot be known, and that is not
 * sent again: it may be stored, or not.
 */
export class OutcomeUnknownError extends Leader0Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super("L0_OUTCOME_UNKNOWN", message, options);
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
  constructor(message = "leader0: client closed") {
    super("L0_CLOSED", message);
  }
}

/** Whether a request's failure says it reached no node (sent nothing). */
export function notSent(e: unknown): boolean {
  return e instanceof NotSentError || e instanceof OldProtocolError;
}
