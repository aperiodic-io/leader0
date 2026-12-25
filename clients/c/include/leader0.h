/* leader0.h: a C11 client for Leader0's native protocol (libleader0-client).
 *
 * A native implementation of the wire protocol the Rust and Go SDKs speak (leader0's
 * crates/wire/src/proto.rs): libc and POSIX sockets, nothing else. TLS (OpenSSL) and zstd
 * batches (libzstd) are optional, chosen when the library is built (LEADER0_TLS, LEADER0_ZSTD);
 * l0_features() says which this build has.
 *
 * Every call is synchronous. A client is not safe for concurrent use: give each thread its own
 * (connections are cheap, and a node serves many). Strings are NUL-terminated UTF-8; byte
 * strings are a pointer and a length.
 *
 * Errors: every call that can fail returns an l0_status, and the client keeps a message saying
 * why (l0_errmsg). The codes name what the Go and Rust SDKs' errors name: L0_REFUSED is
 * ErrRefused / append_refused(), L0_OUTCOME_UNKNOWN ErrOutcomeUnknown / outcome_unknown(),
 * L0_OLD_PROTOCOL ErrOldProtocol, L0_CLOSED ErrClosed.
 */
#ifndef LEADER0_H
#define LEADER0_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define LEADER0_VERSION "0.9.0"

typedef enum l0_status {
    L0_OK = 0,
    /* a bad argument: a name of 0 or more than 255 bytes, a batch too large, no nodes */
    L0_INVALID = 1,
    L0_NOMEM = 2,
    /* a connection failed or closed (nothing was answered) */
    L0_IO = 3,
    /* no answer in time (rpc_timeout_ms) */
    L0_TIMEOUT = 4,
    /* bytes from a node that do not read: a frame, a batch, an answer */
    L0_PROTOCOL = 5,
    /* the node answered with an error (its text in l0_errmsg) */
    L0_REMOTE = 6,
    /* a node of a peer protocol older than this client takes */
    L0_OLD_PROTOCOL = 7,
    /* an append refused (a conflict of its identity, or rejected): none of it is stored */
    L0_REFUSED = 8,
    /* an append whose outcome cannot be known: it may be stored, or not */
    L0_OUTCOME_UNKNOWN = 9,
    /* what this build cannot do: a zstd batch without LEADER0_ZSTD, tls:// without LEADER0_TLS */
    L0_UNSUPPORTED = 10,
    /* a request after l0_close, or of a tail after its end */
    L0_CLOSED = 11,
    /* no such thing: no position committed, nothing past the cursor in time */
    L0_NOT_FOUND = 12
} l0_status;

/* The status's name ("L0_REFUSED"). */
const char *l0_status_name(l0_status s);

/* What this build has: L0_FEATURE_TLS, L0_FEATURE_ZSTD. */
#define L0_FEATURE_TLS 1u
#define L0_FEATURE_ZSTD 2u
unsigned l0_features(void);

/* ---- the client ---- */

typedef struct l0_client l0_client;

typedef struct l0_options {
    /* how long a request waits for its node's answer, and a connection for its node (ms; 0: 1500) */
    uint32_t rpc_timeout_ms;
    /* how long an append is tried on the nodes in turn before its outcome is unknown (ms; 0: 30000) */
    uint32_t append_deadline_ms;
    /* tls:// nodes: the CA file (PEM) their certificates are checked against (NULL: the system's) */
    const char *ca_file;
    /* tls:// nodes: the name their certificate is checked for (NULL: the address's host) */
    const char *server_name;
} l0_options;

/* A client of the nodes at `nodes` (tcp://host:port, or tls://host:port), presenting `token`.
 * It dials nothing yet. `opts` may be NULL. On L0_OK, *out is the client (l0_close frees it). */
l0_status l0_connect(const char *const *nodes, size_t n, const char *token, const l0_options *opts,
                     l0_client **out);
/* Closes every connection and frees the client. NULL is ignored. */
void l0_close(l0_client *c);
/* Why the client's last call failed (empty if it did not). Valid until the next call. */
const char *l0_errmsg(const l0_client *c);
/* The node a stream's requests try first: xxh3(stream) % nodes, as every SDK picks it. */
size_t l0_preferred(const l0_client *c, const char *stream);

/* ---- appends ---- */

/* An event to append: its time (us), its key (a dedup id as l0_dedup_key makes it, or a
 * compacted stream's key; empty: none) and its payload. */
typedef struct l0_event_in {
    uint64_t time_us;
    const uint8_t *key;
    size_t key_len;
    const uint8_t *payload;
    size_t payload_len;
} l0_event_in;

/* How a batch's payloads are compressed: none (PCB4), or zstd (PCZ7, with LEADER0_ZSTD). */
typedef enum l0_codec { L0_CODEC_NONE = 0, L0_CODEC_ZSTD = 2 } l0_codec;

/* A dedup id as it travels (every SDK's dedup_key): itself up to 1024 bytes, a longer one its
 * 16-byte xxh3-128. out holds 1024 bytes; returns the key's length. */
size_t l0_dedup_key(const uint8_t *id, size_t len, uint8_t out[1024]);

/* Appends one batch of writer log (stream, writer, epoch), its events numbered from first_seq:
 * its identity. Durable on `copies` nodes (0: two, or one with one node) once L0_OK. Tried on
 * the stream's preferred node, then the next, with the same bytes (a retry the node takes as
 * a duplicate) until append_deadline_ms. L0_REFUSED: none of it is stored (its identity is
 * another batch's, or the node rejected it); L0_OUTCOME_UNKNOWN: it may be. */
l0_status l0_append(l0_client *c, const char *stream, const char *writer, uint64_t epoch,
                    uint64_t first_seq, const l0_event_in *events, size_t n, l0_codec codec,
                    uint8_t copies);

/* One batch of l0_append_many, and its outcome. */
typedef struct l0_batch_in {
    const char *stream;
    const char *writer;
    uint64_t epoch;
    uint64_t first_seq;
    const l0_event_in *events;
    size_t n;
    l0_status status; /* set by l0_append_many */
} l0_batch_in;

/* Appends several batches: those of one preferred node in one AppendMany frame (an ack each),
 * each one that does not settle there retried alone as l0_append retries. Each batch's outcome
 * is its `status`; the result is L0_OK if all are, else the first that is not. */
l0_status l0_append_many(l0_client *c, l0_batch_in *batches, size_t n, l0_codec codec, uint8_t copies);

/* A producer: one writer log of a stream, at a new epoch (the clock in ns, above every one this
 * process took), numbering its events from 0. */
typedef struct l0_producer l0_producer;
l0_status l0_producer_new(l0_client *c, const char *stream, const char *writer, l0_producer **out);
/* A producer of a log the caller numbers: (stream, writer, epoch) from next_seq. */
l0_status l0_producer_at(l0_client *c, const char *stream, const char *writer, uint64_t epoch,
                         uint64_t next_seq, l0_producer **out);
void l0_producer_free(l0_producer *p);
/* Buffers an event with its dedup id (empty: never deduplicated), sent as l0_dedup_key says. */
l0_status l0_producer_send(l0_producer *p, uint64_t time_us, const void *id, size_t id_len,
                           const void *payload, size_t len);
/* Buffers an event of a compacted stream: key is its compaction key, kept as it is. */
l0_status l0_producer_put(l0_producer *p, uint64_t time_us, const void *key, size_t key_len,
                          const void *payload, size_t len);
/* Whether the buffered events make a full batch (4096 events or 1 MiB): flush. */
int l0_producer_full(const l0_producer *p);
/* Sends the buffered events as one batch and numbers on past them, without waiting for its ack:
 * up to 128 batches (8 MiB) wait for theirs at once, on a connection of the producer's own, and
 * past that a flush waits for the oldest. Its result is that of the batches it waited for (L0_OK
 * if none); one of them refused (L0_REFUSED, as l0_producer_sync says), the flush's own events go
 * in the new epoch, sent. l0_producer_sync waits for every one. */
l0_status l0_producer_flush(l0_producer *p);
/* Flushes what is buffered (as l0_producer_flush), then waits for every batch flushed to settle,
 * oldest first, each retried with its very bytes on the
 * next node as l0_append retries. L0_OUTCOME_UNKNOWN (or L0_IO if never sent) at the oldest's
 * deadline: it is kept, the oldest still, and the next flush or sync sends it again in its place;
 * no batch after it is told acknowledged first. L0_REFUSED: a batch was refused, and every batch
 * after it in its epoch with it (they lie past its gap, never read), told once. The producer goes
 * on in a new epoch from 0, and what is sent after is acknowledged there: an epoch past the clock
 * and its own; and if a node's fence refused it (an epoch below the newest of its writer there, as
 * a producer whose clock ran ahead leaves), past the newest epoch of its writer the stream's nodes
 * that answer name. */
l0_status l0_producer_sync(l0_producer *p);
/* The batches flushed and not yet settled. */
size_t l0_producer_in_flight(const l0_producer *p);
void l0_producer_set_codec(l0_producer *p, l0_codec codec);
uint64_t l0_producer_epoch(const l0_producer *p);
uint64_t l0_producer_next_seq(const l0_producer *p);

/* ---- reads ---- */

/* An event read. Its strings and bytes live as long as the l0_events it is in. */
typedef struct l0_event {
    const char *stream;
    const char *writer;
    uint64_t epoch;
    uint64_t seq;
    uint64_t time_us;
    const uint8_t *key;
    size_t key_len;
    const uint8_t *payload;
    size_t payload_len;
} l0_event;

/* A read's events. Zero it before its first use; each read replaces what it holds. */
typedef struct l0_events {
    l0_event *ev;
    size_t n;
    void *mem_; /* the bytes the events point into */
} l0_events;
void l0_events_free(l0_events *e);

/* A position in a stream: per writer log (writer, epoch), the next sequence to read. */
typedef struct l0_cursor l0_cursor;
l0_cursor *l0_cursor_new(void);
l0_cursor *l0_cursor_clone(const l0_cursor *c);
void l0_cursor_free(l0_cursor *c);
size_t l0_cursor_len(const l0_cursor *c);
/* The i-th entry, in no particular order. */
void l0_cursor_entry(const l0_cursor *c, size_t i, const char **writer, uint64_t *epoch, uint64_t *seq);
/* 0 if the cursor names no such log (*seq is then 0). */
int l0_cursor_get(const l0_cursor *c, const char *writer, uint64_t epoch, uint64_t *seq);
l0_status l0_cursor_set(l0_cursor *c, const char *writer, uint64_t epoch, uint64_t seq);

/* Where a consumer starts. */
typedef enum l0_start {
    L0_START_BEGINNING = 0,
    L0_START_END = 1,
    L0_START_TIME = 2,                /* the first batch logged at or after time_ms */
    L0_START_COMMITTED_OR_BEGINNING = 3, /* the group's committed position, else the beginning */
    L0_START_COMMITTED_OR_END = 4
} l0_start;

typedef struct l0_consumer l0_consumer;
/* A reader of `stream` for `group` (NULL: none, it commits nowhere) from `start`. */
l0_status l0_consumer_open(l0_client *c, const char *stream, const char *group, l0_start start,
                           uint64_t time_ms, l0_consumer **out);
/* A reader from a cursor the caller kept (NULL: the beginning); it has no group. */
l0_status l0_consumer_at(l0_client *c, const char *stream, const l0_cursor *cursor, l0_consumer **out);
void l0_consumer_free(l0_consumer *r);
/* The events past the cursor, at most about max_bytes of batches, and the cursor past them.
 * None: caught up, as enough of the stream's nodes say (one holds every acknowledged batch). */
l0_status l0_consumer_poll(l0_consumer *r, uint32_t max_bytes, l0_events *out);
const l0_cursor *l0_consumer_cursor(const l0_consumer *r);
/* Stores the cursor as the group's position (after what was read is made durable). */
l0_status l0_consumer_commit(l0_consumer *r);

/* A group's committed position on a stream: L0_NOT_FOUND if none. *out is a new cursor. It is
 * read from the nodes this client was given, not the stream's: give it every node. */
l0_status l0_position(l0_client *c, const char *stream, const char *group, l0_cursor **out);
/* Takes a group back to `cursor` on purpose (NULL: the start), as a commit of its next
 * generation, which every node keeps over any of the one before. */
l0_status l0_rewind(l0_client *c, const char *stream, const char *group, const l0_cursor *cursor);

/* A live feed of one stream from a cursor, on a connection of its own. */
typedef struct l0_tail l0_tail;
/* Opens it from `from` (NULL: the stream's start) on the preferred node or the next that takes it. */
l0_status l0_tail_open(l0_client *c, const char *stream, const l0_cursor *from, l0_tail **out);
/* Waits up to timeout_ms (<0: for ever) for events past the tail's cursor, and moves it past
 * them. L0_TIMEOUT: none yet (the tail is open still). Any other error ends the tail: open
 * another from l0_tail_cursor, on any node, and nothing is lost or given twice. */
l0_status l0_tail_next(l0_tail *t, int timeout_ms, l0_events *out);
const l0_cursor *l0_tail_cursor(const l0_tail *t);
void l0_tail_close(l0_tail *t);

/* A live feed of a set of streams (Go's Follow, Rust's subscribe_many): a feed of each stream on its
 * preferred node (or the next that takes it), one connection a node, merged here. A feed is live
 * and has no position: one opened again starts from now, so it can miss what was written while
 * none was open, and give again an event the last gave; read with a consumer for every event once.
 * Events of one stream come in order; of two, in no order. */
typedef struct l0_follow l0_follow;
/* A change's answer, in parts (one a node): the streams added, removed, and refused with why. */
typedef struct l0_changed {
    char **added;
    size_t n_added;
    char **removed;
    size_t n_removed;
    char **refused;
    char **why;
    size_t n_refused;
} l0_changed;
void l0_changed_free(l0_changed *ch);
l0_status l0_follow_open(l0_client *c, const char *const *streams, size_t n, l0_follow **out);
/* Adds and removes streams (removes first, per node); l0_follow_next gives its answer's parts. */
l0_status l0_follow_change(l0_follow *f, const char *const *add, size_t n_add, const char *const *remove,
                           size_t n_remove);
/* Waits up to timeout_ms (<0: for ever) for the next batch of one stream's events (into *out) or
 * a part of a change's answer (into *changed, which is freed and set; *changed_got 1): one of the
 * two. L0_TIMEOUT: neither yet. Any other error ends the feed: open another with its members. */
l0_status l0_follow_next(l0_follow *f, int timeout_ms, l0_events *out, l0_changed *changed, int *changed_got);
/* The feed's set as its answers so far say, sorted: *names an array of *n (l0_strings_free). */
l0_status l0_follow_members(const l0_follow *f, char ***names, size_t *n);
void l0_follow_close(l0_follow *f);

/* ---- streams ---- */

/* A compacted stream's key and newest value. */
typedef struct l0_entry {
    const uint8_t *key;
    size_t key_len;
    const uint8_t *value;
    size_t value_len;
} l0_entry;
typedef struct l0_entries {
    l0_entry *e;
    size_t n;
    void *mem_;
} l0_entries;
void l0_entries_free(l0_entries *e);
/* A compacted stream's newest value of every key, by key, merged from enough of its nodes. */
l0_status l0_latest(l0_client *c, const char *stream, l0_entries *out);

/* The names of the streams with `prefix` that hold something, in order: *names an array of
 * *n strings (l0_strings_free frees it). */
l0_status l0_streams(l0_client *c, const char *prefix, char ***names, size_t *n);
void l0_strings_free(char **names, size_t n);
/* Deletes the stream, every writer log of it on every node: *below is the epoch a new writer of
 * the name needs (at or above it). Sent to one node: L0_OUTCOME_UNKNOWN if it did not answer
 * and the floor did not rise (l0_deleted_below tells later). */
l0_status l0_delete(l0_client *c, const char *stream, uint64_t *below);
/* The epoch the stream is deleted below (0: never). */
l0_status l0_deleted_below(l0_client *c, const char *stream, uint64_t *below);

/* ---- owned streams ---- */

/* An owned stream's owner at one epoch, on the node that runs it: one owner a stream numbers its
 * events densely, and one that takes over fences the one before (the Go
 * and Rust SDKs' Owner). Not for concurrent use.
 * Refusals: L0_REFUSED with the nodes' reason in l0_owner_refusal ("fenced": an owner of `at`
 * took over; "deleted": the stream is deleted below `at`; "malformed"); L0_REMOTE with "reclaim"
 * (the node holds no owner of the claim: take over again) or "seq_mismatch" (the next sequence
 * number is `at`); L0_OUTCOME_UNKNOWN: an append's outcome is not known, and the owner takes no
 * other until it is taken over again (and read). */
typedef struct l0_owner l0_owner;
/* Takes the stream over at a new epoch (the clock in ns, above every one this process took). */
l0_status l0_own(l0_client *c, const char *stream, l0_owner **out);
/* Takes it over at `epoch`, above every owner before it: a majority of its nodes promise. */
l0_status l0_takeover(l0_client *c, const char *stream, uint64_t epoch, l0_owner **out);
void l0_owner_free(l0_owner *o);
uint64_t l0_owner_epoch(const l0_owner *o);
/* The sequence number the next event takes: every one below it is acknowledged. */
uint64_t l0_owner_len(const l0_owner *o);
/* The latest checkpoint's sequence number the owner knows: 0 if none. */
int l0_owner_checkpoint_seq(const l0_owner *o, uint64_t *seq);
/* The code and number of the client's last refusal of an owner ("" if none). */
const char *l0_owner_refusal(const l0_client *c, uint64_t *at);
/* Appends events (their keys must be empty) at the next sequence numbers: *first the first, once
 * a majority of the stream's nodes hold the log through it. */
l0_status l0_owner_append(l0_owner *o, const l0_event_in *events, size_t n, uint64_t *first);
/* Appends a checkpoint of `state` (JSON): once acknowledged the stream's latest, handed to the
 * next owner. *seq its number. */
l0_status l0_owner_checkpoint(l0_owner *o, uint64_t time_us, const char *state, uint64_t *seq);
/* Appends a handoff to `to` with `note` (advisory: it fences no one). *seq its number. */
l0_status l0_owner_handoff(l0_owner *o, uint64_t time_us, const char *to, const char *note, uint64_t *seq);
/* The log's events from sequence number `from`, about max_bytes of them at most. */
l0_status l0_owner_read(l0_owner *o, uint64_t from, uint32_t max_bytes, l0_events *out);
/* Tells every node what the owner knows acknowledged (best effort, half a second at most): a
 * reader of each node that answered then reads through its last append. */
l0_status l0_owner_told(l0_owner *o);
/* The latest checkpoint: its number and state (JSON, malloc'd); L0_NOT_FOUND if none. */
l0_status l0_owner_read_checkpoint(l0_owner *o, uint64_t *seq, char **state);
/* The stream's last event if a handoff: its number, the epoch it is from, to whom and its note
 * (malloc'd); L0_NOT_FOUND if none. */
l0_status l0_owner_last_handoff(l0_owner *o, uint64_t *seq, uint64_t *from, char **to, char **note);

/* ---- wire codecs (for tests and tools; the client uses them) ---- */

/* A batch read from bytes: what l0_batch_decode gives. */
typedef struct l0_batch {
    char stream[256];
    char writer[256];
    uint64_t epoch;
    uint64_t first_seq;
    uint32_t count; /* its events, those dropped included: it ends at first_seq + count */
    l0_events events; /* those not dropped */
} l0_batch;
/* Reads a batch (PCB4, PCZ6 lz4, PCZ7 zstd), its checksum and every bound checked. */
l0_status l0_batch_decode(const uint8_t *b, size_t len, l0_batch *out);
void l0_batch_free(l0_batch *b);
/* Encodes a batch as l0_append sends it: *out malloc'd, *len its length. */
l0_status l0_batch_encode(const char *stream, const char *writer, uint64_t epoch, uint64_t first_seq,
                          const l0_event_in *events, size_t n, l0_codec codec, uint8_t **out,
                          size_t *len);
/* xxh3-64 and xxh3-128 (seed 0), as every SDK routes and keys by. */
uint64_t l0_xxh3_64(const void *p, size_t len);
void l0_xxh3_128(const void *p, size_t len, uint64_t *lo, uint64_t *hi);

#ifdef __cplusplus
}
#endif
#endif
