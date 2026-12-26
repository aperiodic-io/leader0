/* What the library's files share: not installed. */
#ifndef LEADER0_INTERNAL_H
#define LEADER0_INTERNAL_H

#include "leader0.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* frame kinds (leader0's proto.rs, Kind) */
enum {
    K_HELLO = 1,
    K_APPEND = 2,
    K_ACK = 4,
    K_CONTROL = 5,
    K_CONTROL_RESP = 6,
    K_ERROR = 7,
    K_BATCHES = 8,
    K_SUBSCRIBE = 9,
    K_PUSH = 10,
    K_SUBSCRIBE_MANY = 12,
    K_APPEND_MANY = 14,
    K_TIMED_BATCHES = 17,
    K_OWNER = 19
};

/* the peer protocol this client speaks, and the oldest it takes (the Go SDK's, wire.go) */
#define PEER_PROTOCOL 19u
#define OLDEST_PEER_PROTOCOL 18u
#define MAX_FRAME_BYTES (16u << 20)
#define MAX_BATCH_BYTES (8u << 20)
#define MAX_EVENTS 65536u
#define MAX_KEY 1024u
#define MAX_NAME 255u
#define MAX_PARTS_PER_FRAME 4096u
#define MAX_CURSOR_LOGS 4096u

static inline uint16_t rd16(const uint8_t *p) { return (uint16_t)(p[0] | p[1] << 8); }
static inline uint32_t rd32(const uint8_t *p) {
    return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}
static inline uint64_t rd64(const uint8_t *p) { return (uint64_t)rd32(p) | (uint64_t)rd32(p + 4) << 32; }

/* A growable byte buffer: a failed growth sets oom and every later append does nothing. */
typedef struct buf {
    uint8_t *p;
    size_t len, cap;
    bool oom;
} buf;
void buf_free(buf *b);
bool buf_reserve(buf *b, size_t more);
void buf_put(buf *b, const void *p, size_t n);
void buf_u8(buf *b, uint8_t v);
void buf_u16(buf *b, uint16_t v);
void buf_u32(buf *b, uint32_t v);
void buf_u64(buf *b, uint64_t v);
void buf_str(buf *b, const char *s);
/* s as a JSON string, as serde_json writes it */
void buf_json_str(buf *b, const char *s, size_t n);
void buf_json_u64(buf *b, uint64_t v);

uint32_t crc32c(const uint8_t *p, size_t n);

/* frame := u32 len | u8 kind | u64 req_id | body (len covers kind..body) */
void frame_encode(buf *b, uint8_t kind, uint64_t id, const uint8_t *body, size_t n);
/* A frame's header: its length (9 + body), refused outside 9..MAX_FRAME_BYTES. */
l0_status frame_header(const uint8_t h[13], uint8_t *kind, uint64_t *id, uint32_t *body_len);

/* LZ4 block: decodes exactly out_len bytes from src, or fails. */
bool lz4_decode(const uint8_t *src, size_t n, uint8_t *out, size_t out_len);

/* ---- JSON: a parse into a tree, for the nodes' answers ---- */
typedef enum { J_NULL, J_BOOL, J_NUM, J_STR, J_ARR, J_OBJ } jtype;
typedef struct jval jval;
struct jval {
    jtype t;
    bool b;
    const char *s; /* J_STR: the string (NUL-terminated, unescaped); J_NUM: its text */
    size_t len;    /* J_STR: its bytes; J_NUM: its text's */
    jval *kids;    /* J_ARR, J_OBJ: their values */
    const char **keys; /* J_OBJ: each value's key */
    size_t n;
};
typedef struct jdoc {
    jval root;
    void *arena;
} jdoc;
/* Parses n bytes of JSON (at most 64 deep): false if they are not one JSON value. */
bool json_parse(const char *text, size_t n, jdoc *out);
void json_free(jdoc *d);
const jval *json_get(const jval *obj, const char *key);
/* a number that is a whole u64 */
bool json_u64(const jval *v, uint64_t *out);
/* a string's value, or NULL */
const char *json_str(const jval *v);
/* serde's Vec<u8>: an array of numbers 0..255, written to *out (malloc'd) */
bool json_bytes(const jval *v, uint8_t **out, size_t *len);

/* ---- cursors ---- */
typedef struct centry {
    char *writer;
    uint64_t epoch, seq;
} centry;
struct l0_cursor {
    centry *e;
    size_t n, cap;
};
centry *cursor_find(const l0_cursor *c, const char *writer, size_t wlen, uint64_t epoch);
/* the cursor as JSON: [[writer, epoch, seq], ...] */
void cursor_json(buf *b, const l0_cursor *c);
/* a cursor from JSON (an array of [writer, epoch, seq]) */
bool cursor_from_json(const jval *v, l0_cursor *out);
void cursor_clear(l0_cursor *c);
/* A node's answer to a time: its position; the first sequence it lacks of each log it lacks the one
 * just before that of; and the logs whose batch before either place its retention took. */
typedef struct {
    l0_cursor at, gaps, taken;
} start_said;
void start_clear(start_said *s);
l0_status start_at(const start_said *said, size_t n, l0_cursor *out);

/* ---- batches ---- */
/* Reads the batches of a Batches body (repeated u32 len | batch), or of a TimedBatches body
 * (u32 n | n u64 times | the same), into out, keeping each event past `skip`'s position and moving
 * `skip` past each batch; *batches their number. */
l0_status batches_take(const uint8_t *body, size_t n, bool timed, l0_cursor *skip, l0_events *out,
                       size_t *batches);
/* set in the first byte of an ack that names its nodes by id (peer protocol 12); the rest of that
 * byte is its status */
#define ACK_BY_ID 0x80u
/* The length of the ack b begins with, 0 if it begins with none (leader0's `ack_len`): u8 status |
 * u8 copies, then from a node before peer protocol 12 a bit for each node below 32 and the batch's
 * CRC (10 bytes in all), else the CRC, a u16 count and as many u32 node ids, in ascending order. */
size_t ack_len(const uint8_t *b, size_t n);
/* Whether an AppendMany's answer is n acks, one after another, and no more. */
bool acks_split(const uint8_t *body, size_t len, size_t n);

/* a JSON object's parts as serde writes them: {"op":name, ,"k":"v" ,"k":n */
void ctl_op(buf *b, const char *name);
void ctl_str(buf *b, const char *k, const char *v);
void ctl_u64(buf *b, const char *k, uint64_t v);

/* ---- control requests, byte for byte as serde writes leader0's proto.rs Control ---- */
void ctl_hello(buf *b, const char *token);
/* {"op":op,"stream":stream}: latest, nodes, ends, floor, delete */
void ctl_stream(buf *b, const char *op, const char *stream);
void ctl_cursor_at(buf *b, const char *stream, uint64_t time_ms);
void ctl_position(buf *b, const char *group, const char *stream);
void ctl_commit(buf *b, const char *group, const char *stream, const l0_cursor *c, uint64_t generation);
void ctl_read_cursor(buf *b, const char *stream, const l0_cursor *c, uint32_t max_bytes, bool times);
void ctl_streams(buf *b, const char *prefix, const char *after, uint32_t limit);
void ctl_subscribe(buf *b, const char *stream, const l0_cursor *c);
/* an owner's request (proto's encode_owner): u32 len | its JSON head | tail */
void owner_req(buf *b, const char *head, size_t n, const uint8_t *tail, size_t tn);

/* ---- following the leader (follow.c) ---- */
/* The times of it: an append unanswered for LATE, and its bytes at 4 MB/s on top, sets off a round
 * of asking; the home has ANSWERS to say whom it follows; the next round comes AGAIN after, and
 * twice as long each time, to SELDOM, once the append is OFTEN late; a cluster whose nodes name no
 * leader is asked nothing for LEADERLESS. */
#define FOLLOW_LATE_MS 50
#define FOLLOW_ANSWERS_MS 25
#define FOLLOW_AGAIN_MS 25
#define FOLLOW_OFTEN_MS 200
#define FOLLOW_SELDOM_MS 400
#define FOLLOW_LEADERLESS_MS 10000

/* Whom a node says it follows, and in which term: a node's index here; NOBODY, or one this client
 * was not given; SAYS_NOTHING, the field left out. */
#define NOBODY (-1)
#define SAYS_NOTHING (-2)
typedef struct follow_said {
    int64_t leader;
    uint64_t term;
} follow_said;

/* The asking of one home, a round at a time: whom to ask, what they said, and where to move. Times
 * are ms on any one clock. */
typedef struct asking {
    size_t n, home, other;
    int64_t round, pause; /* when the next round begins, and how long after the last */
    int64_t asked;        /* the home's oldest question unanswered (-1: none) */
    bool out;             /* one to the home is on its way */
    follow_said at;              /* what the home said last */
    follow_said named;           /* the newest leader another named in this round */
    bool led, none;       /* a node said that it follows one, or nobody; one left the field out */
} asking;
void asking_init(asking *a, size_t n, size_t home);
/* the round that ended found a cluster that names no leader */
bool asking_leaderless(const asking *a);
/* begins a round, the oldest append late since `late`: the nodes to ask, one or two: the home unless
 * a question to it is on its way, and one other, the next in turn */
size_t asking_next(asking *a, int64_t now, int64_t late, size_t ask[2]);
/* takes node i's answer to its question (ok: it gave one) */
void asking_said(asking *a, size_t i, bool ok, follow_said s);
/* the node to move to, or -1 */
int64_t asking_to(const asking *a, int64_t now);
/* when there is something to do though no node says a thing */
int64_t asking_wake(const asking *a, int64_t now);
/* Whom node i's answer names, by its index in addrs. One not among them, or that is no node of the
 * answer's, is nobody's to move to: NOBODY. */
follow_said follows_of(const jdoc *d, size_t i, char *const *addrs, size_t n);
/* the stream of an Append's batch, or an AppendMany's first: empty if it does not read */
void stream_of(uint8_t kind, const uint8_t *body, size_t n, char out[MAX_NAME + 1]);

/* What became of a batch on its way to a node, or to two after a move: the answer that settles it
 * first counts, as with a hedge (client/MC_hedge). */
#define ACK_NONE 0xfeu /* no ack came */
#define ACK_BAD 0xffu  /* one that does not read */
typedef struct outcome {
    uint8_t out;    /* a bit an attempt (a lane) that has no answer yet */
    bool done;      /* `ack` is what became of it */
    bool held;      /* ... refused, unless another attempt says that it is stored */
    bool doubt;     /* an attempt that did not settle it may have stored it */
    uint8_t ack[2]; /* its status and copies */
} outcome;
/* Takes attempt `lane`'s answer (home: the batch's home's): its status and copies, or NULL: none
 * (maybe: it may be stored). Done once it is stored; refused only when no other attempt may say it
 * is stored; else when it is the home's, or the last: it is then tried again. */
void outcome_take(outcome *o, size_t lane, bool home, const uint8_t *ack, bool maybe);

l0_status latest_merge(const jdoc *docs, size_t n, l0_entries *out);

/* the clock as a producer's epoch: ns, above every epoch this process took */
uint64_t epoch_now(void);
/* A producer's epoch after a refusal: past its own (old) and past newest, the newest epoch of its
 * writer a node fences below (0: none known), and at least the clock (now); UINT64_MAX at most
 * (the CursorBound model, crates/models/src/cursor.rs, NewestPlusOne). An owner's claim after a
 * refusal is one of no old, past the fence named (the OwnedClockAhead model, crates/models/src/
 * owned.rs, past_fence). */
uint64_t next_epoch(uint64_t now, uint64_t old, uint64_t newest);

/* sets a client's message */
void seterr(l0_client *c, const char *fmt, ...)
#if defined(__GNUC__)
    __attribute__((format(printf, 2, 3)))
#endif
    ;

#endif
