/* The client against fake nodes in this process: what it sends, and what it makes of every
 * answer a node can give (an ack of each status, an error, silence, a closed connection). */
#include "../src/internal.h"
#include "check.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

/* what a fake node does with a request */
typedef enum { REPLY, HANG, CLOSE } action;

typedef struct fake fake;
/* answers a frame: its kind and body into *kind and out, or another action */
typedef action (*handler)(fake *f, uint8_t kind, const uint8_t *body, size_t n, uint8_t *rkind, buf *out);

struct fake {
    int lfd;
    uint16_t port;
    char addr[32];
    uint32_t proto;    /* the hello's answer (0: close the connection) */
    handler on;
    pthread_mutex_t mu;
    int appends;       /* Append and AppendMany frames taken */
    uint8_t kinds[64]; /* their kinds, in order */
    buf bodies[64];    /* their bodies */
    int state;         /* the test's */
    int asked;         /* the control requests it was sent */
    const char *json;  /* a control answer */
    int pushes;        /* a tail: batches to push after its confirmation */
    buf push[4];
    uint64_t ahead;    /* an owner's node: the fence it refuses claims below */
    bool always;       /* ... or every claim */
    bool lose;         /* ... and its next taken claim is recorded, its answer lost (connection closed) */
    uint64_t claimed[8]; /* the epochs claimed, in order */
    int claims;
};

static bool rd_all(int fd, uint8_t *p, size_t n) {
    while (n) {
        ssize_t r = read(fd, p, n);
        if (r <= 0) return false;
        p += r;
        n -= (size_t)r;
    }
    return true;
}

static void wr_frame(int fd, uint8_t kind, uint64_t id, const uint8_t *body, size_t n) {
    buf f = {0};
    frame_encode(&f, kind, id, body, n);
    if (write(fd, f.p, f.len) != (ssize_t)f.len) {
    }
    buf_free(&f);
}

typedef struct cargs {
    fake *f;
    int fd;
} cargs;

static void *serve_conn(void *arg) {
    cargs a = *(cargs *)arg;
    free(arg);
    fake *f = a.f;
    buf body = {0}, out = {0};
    for (;;) {
        uint8_t h[13], kind;
        uint64_t id;
        uint32_t n;
        if (!rd_all(a.fd, h, 13) || frame_header(h, &kind, &id, &n)) break;
        body.len = 0;
        buf_reserve(&body, n + 1);
        if (!rd_all(a.fd, body.p, n)) break;
        body.len = n;
        if (kind == K_HELLO) {
            if (!f->proto) break;
            uint8_t p[4] = {(uint8_t)f->proto, (uint8_t)(f->proto >> 8), 0, 0};
            wr_frame(a.fd, K_ACK, id, p, 4);
            continue;
        }
        if (kind == K_SUBSCRIBE_MANY) {
            /* a change's answer, its adds and removes taken; then the node's pushes, once */
            jdoc d;
            buf ans = {0};
            REQUIRE(json_parse((const char *)body.p, body.len, &d));
            buf_str(&ans, "{\"added\":");
            const jval *add = json_get(&d.root, "add"), *rem = json_get(&d.root, "remove");
            buf_u8(&ans, '[');
            for (size_t i = 0; add && i < add->n; i++) {
                if (i) buf_u8(&ans, ',');
                buf_json_str(&ans, add->kids[i].s, add->kids[i].len);
            }
            buf_str(&ans, "],\"removed\":[");
            for (size_t i = 0; rem && i < rem->n; i++) {
                if (i) buf_u8(&ans, ',');
                buf_json_str(&ans, rem->kids[i].s, rem->kids[i].len);
            }
            buf_str(&ans, "]}");
            json_free(&d);
            pthread_mutex_lock(&f->mu);
            f->appends++; /* (the changes it was sent, for the test) */
            pthread_mutex_unlock(&f->mu);
            wr_frame(a.fd, K_CONTROL_RESP, id, ans.p, ans.len);
            buf_free(&ans);
            for (int i = 0; i < f->pushes; i++) wr_frame(a.fd, K_PUSH, id, f->push[i].p, f->push[i].len);
            f->pushes = 0;
            if (f->state == 1) break; /* (the node dies after its pushes) */
            continue;
        }
        if (kind == K_SUBSCRIBE) {
            wr_frame(a.fd, f->json ? K_ERROR : K_PUSH, id, (const uint8_t *)f->json, f->json ? strlen(f->json) : 0);
            if (f->json) continue;
            for (int i = 0; i < f->pushes; i++) wr_frame(a.fd, K_PUSH, id, f->push[i].p, f->push[i].len);
            if (f->state == 1) break; /* (the node dies after its pushes) */
            continue;
        }
        pthread_mutex_lock(&f->mu);
        if (kind == K_APPEND || kind == K_APPEND_MANY) {
            if (f->appends < 64) {
                f->kinds[f->appends] = kind;
                f->bodies[f->appends].len = 0;
                buf_put(&f->bodies[f->appends], body.p, body.len);
            }
            f->appends++;
        }
        if (kind == K_CONTROL) f->asked++;
        uint8_t rkind = K_CONTROL_RESP;
        out.len = 0;
        action act = f->on(f, kind, body.p, body.len, &rkind, &out);
        pthread_mutex_unlock(&f->mu);
        if (act == CLOSE) break;
        if (act == HANG) continue;
        wr_frame(a.fd, rkind, id, out.p, out.len);
    }
    close(a.fd);
    buf_free(&body);
    buf_free(&out);
    return NULL;
}

static void *accept_loop(void *arg) {
    fake *f = arg;
    for (;;) {
        int fd = accept(f->lfd, NULL, NULL);
        if (fd < 0) return NULL;
        cargs *a = malloc(sizeof *a);
        *a = (cargs){f, fd};
        pthread_t t;
        pthread_create(&t, NULL, serve_conn, a);
        pthread_detach(t);
    }
}

static fake *fake_new(handler on) {
    fake *f = calloc(1, sizeof *f);
    f->on = on;
    f->proto = PEER_PROTOCOL;
    pthread_mutex_init(&f->mu, NULL);
    f->lfd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {0};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    REQUIRE(bind(f->lfd, (struct sockaddr *)&sa, sizeof sa) == 0 && listen(f->lfd, 16) == 0);
    socklen_t sl = sizeof sa;
    getsockname(f->lfd, (struct sockaddr *)&sa, &sl);
    f->port = ntohs(sa.sin_port);
    snprintf(f->addr, sizeof f->addr, "tcp://127.0.0.1:%u", f->port);
    pthread_t t;
    pthread_create(&t, NULL, accept_loop, f);
    pthread_detach(t);
    return f;
}

/* (the listener stays open till the process ends: a node's accept thread holds it) */

/* An ack as a node of peer protocol 12 sends it, held by nodes 1 and 40; as one before it sends it,
 * held by nodes 0 and 1. */
static void ack(buf *out, uint8_t status) {
    uint8_t a[16] = {0x80 | status, 2, 0, 0, 0, 0, 2, 0, 1, 0, 0, 0, 40, 0, 0, 0};
    buf_put(out, a, 16);
}
static void old_ack(buf *out, uint8_t status) {
    uint8_t a[10] = {status, 2, 3, 0, 0, 0, 0, 0, 0, 0};
    buf_put(out, a, 10);
}

static action acks_ok(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f;
    if (kind == K_CONTROL) {
        buf_str(out, "{\"op\":\"nodes\",\"nodes\":[]}");
        return REPLY;
    }
    *rk = K_ACK;
    if (kind == K_APPEND_MANY) {
        size_t parts = 0;
        for (size_t at = 0; at + 4 <= n; at += 4 + rd32(b + at)) parts++;
        for (size_t i = 0; i < parts; i++) ack(out, 0);
    } else {
        ack(out, 0);
    }
    return REPLY;
}
/* (its answer to where a stream is, the test's) */
static action acks_named(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (kind != K_CONTROL) return acks_ok(f, kind, b, n, rk, out);
    buf_str(out, f->json);
    return REPLY;
}
/* (one ack in each layout) */
static action acks_old_then_ok(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (kind == K_CONTROL) return acks_ok(f, kind, b, n, rk, out);
    *rk = K_ACK;
    old_ack(out, 0);
    if (kind == K_APPEND_MANY) ack(out, 1);
    return REPLY;
}
static action acks_old_conflict(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)kind, (void)b, (void)n;
    *rk = K_ACK;
    old_ack(out, 2);
    return REPLY;
}
static action acks_unknown(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)kind, (void)b, (void)n;
    *rk = K_ACK;
    ack(out, 3);
    return REPLY;
}
static action acks_duplicate(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)kind, (void)b, (void)n;
    *rk = K_ACK;
    ack(out, 1);
    return REPLY;
}
static action acks_conflict(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)kind, (void)b, (void)n;
    *rk = K_ACK;
    ack(out, 2);
    return REPLY;
}
static action hangs(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)kind, (void)b, (void)n, (void)rk, (void)out;
    return HANG;
}
static action closes(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)kind, (void)b, (void)n, (void)rk, (void)out;
    return CLOSE;
}
/* a control answer: f->json; an Error frame if it starts with '!' */
static action answers(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)kind, (void)b, (void)n;
    if (!f->json) return HANG;
    if (f->json[0] == '!') {
        *rk = K_ERROR;
        buf_str(out, f->json + 1);
    } else {
        buf_str(out, f->json);
    }
    return REPLY;
}

static l0_client *client_of(fake **fs, size_t n, uint32_t rpc_ms, uint32_t append_ms) {
    const char *addrs[8];
    for (size_t i = 0; i < n; i++) addrs[i] = fs[i]->addr;
    l0_options o = {rpc_ms, append_ms, NULL, NULL};
    l0_client *c;
    REQUIRE(l0_connect(addrs, n, "tok", &o, &c) == L0_OK);
    return c;
}

static const l0_event_in EV = {7, (const uint8_t *)"id-1", 4, (const uint8_t *)"hello", 5};

/* the stream whose preferred node, of n, is `node` */
static const char *stream_at(l0_client *c, size_t node) {
    static char s[32];
    for (int i = 0;; i++) {
        snprintf(s, sizeof s, "s%d", i);
        if (l0_preferred(c, s) == node) return s;
    }
}

static void connect_and_hello(void) {
    const char *bad[] = {"127.0.0.1:1", "http://x:1", "tcp://:1", "tcp://h:", "tcp://h:x", "tcp://[::1:1"};
    l0_client *c;
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) CHECK(l0_connect(&bad[i], 1, "t", NULL, &c) == L0_INVALID);
    CHECK(l0_connect(bad, 0, "t", NULL, &c) == L0_INVALID);
    const char *v6 = "tcp://[::1]:1";
    REQUIRE(l0_connect(&v6, 1, "t", NULL, &c) == L0_OK);
    l0_close(c);

    fake *old = fake_new(acks_ok);
    old->proto = 8;
    c = client_of(&old, 1, 500, 500);
    CHECK(l0_append(c, "s", "w", 1, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_OLD_PROTOCOL);
    CHECK(strstr(l0_errmsg(c), "older node") != NULL);
    l0_close(c);

    fake *shut = fake_new(acks_ok);
    shut->proto = 0; /* (a token the node does not take: it closes the connection) */
    c = client_of(&shut, 1, 300, 300);
    uint64_t below;
    CHECK(l0_deleted_below(c, "s", &below) == L0_IO);
    CHECK(strstr(l0_errmsg(c), "token") != NULL);
    l0_close(c);

    /* nobody listening: never sent, so not unknown */
    const char *dead = "tcp://127.0.0.1:1";
    l0_options o = {100, 300, NULL, NULL};
    REQUIRE(l0_connect(&dead, 1, "t", &o, &c) == L0_OK);
    CHECK(l0_append(c, "s", "w", 1, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_IO);
    l0_close(c);
#ifndef LEADER0_TLS_TESTED
    if (!(l0_features() & L0_FEATURE_TLS)) {
        const char *t = "tls://127.0.0.1:1";
        CHECK(l0_connect(&t, 1, "t", NULL, &c) == L0_UNSUPPORTED);
    }
#endif
    CHECK(strcmp(l0_status_name(L0_REFUSED), "L0_REFUSED") == 0);
    CHECK(strcmp(l0_status_name((l0_status)99), "L0_UNKNOWN_STATUS") == 0);
}

/* A failed attempt is sent again, the very bytes, to the next node: a retry the node takes as a
 * duplicate; a refusal settles it, unless an attempt before may have stored it. */
static void append_retries(void) {
    fake *fs[3] = {fake_new(acks_unknown), fake_new(acks_duplicate), fake_new(acks_ok)};
    l0_client *c = client_of(fs, 3, 500, 5000);
    const char *s = stream_at(c, 0);
    CHECK(l0_append(c, s, "w", 9, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_OK);
    CHECK(fs[0]->appends == 1 && fs[1]->appends == 1 && fs[2]->appends == 0);
    CHECK(fs[0]->bodies[0].len == fs[1]->bodies[0].len &&
          !memcmp(fs[0]->bodies[0].p, fs[1]->bodies[0].p, fs[0]->bodies[0].len));
    CHECK(fs[0]->bodies[0].p[0] == 2); /* (two copies) */
    l0_close(c);

    fake *ref[2] = {fake_new(acks_conflict), fake_new(acks_ok)};
    c = client_of(ref, 2, 500, 5000);
    CHECK(l0_append(c, stream_at(c, 0), "w", 9, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_REFUSED);
    CHECK(ref[1]->appends == 0);
    l0_close(c);

    /* a connection closed once the append was sent: it may be stored, so a refusal after is unknown */
    fake *unk[2] = {fake_new(closes), fake_new(acks_conflict)};
    c = client_of(unk, 2, 500, 5000);
    CHECK(l0_append(c, stream_at(c, 0), "w", 9, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_OUTCOME_UNKNOWN);
    CHECK(strstr(l0_errmsg(c), "outcome was unknown") != NULL);
    l0_close(c);

    /* no answer from any node: unknown at the deadline */
    fake *mute[2] = {fake_new(hangs), fake_new(hangs)};
    c = client_of(mute, 2, 100, 400);
    CHECK(l0_append(c, "s", "w", 9, 0, &EV, 1, L0_CODEC_NONE, 1) == L0_OUTCOME_UNKNOWN);
    CHECK(mute[0]->appends + mute[1]->appends >= 2);
    l0_close(c);

    c = client_of(fs, 1, 100, 100);
    CHECK(l0_append(c, "", "w", 1, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_INVALID);
    l0_close(c);
}

/* Batches of one node go in one AppendMany frame, an ack each; one not settled there is retried
 * alone on the next node. */
static action many_ok_then_unknown(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)f, (void)b, (void)n;
    *rk = K_ACK;
    if (kind == K_APPEND_MANY) {
        ack(out, 0);
        ack(out, 3);
    } else {
        ack(out, 0);
    }
    return REPLY;
}

/* a log's batches, one event each: one behind a gap is answered unknown till it is filled */
static action gap_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (kind == K_CONTROL) return acks_ok(f, kind, b, n, rk, out);
    *rk = K_ACK;
    if (kind == K_APPEND_MANY) {
        ack(out, 3);
        ack(out, 3);
        return REPLY;
    }
    l0_batch batch;
    CHECK(l0_batch_decode(b + 1, n - 1, &batch) == L0_OK);
    bool next = batch.first_seq <= (uint64_t)f->state;
    if (next && batch.first_seq == (uint64_t)f->state) f->state++;
    l0_batch_free(&batch);
    ack(out, next ? 0 : 3);
    return REPLY;
}

/* writer "a" is stuck; any other is taken at its fourth try alone */
static action stuck_a_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (kind == K_CONTROL) return acks_ok(f, kind, b, n, rk, out);
    *rk = K_ACK;
    if (kind == K_APPEND_MANY) {
        ack(out, 3);
        ack(out, 3);
        return REPLY;
    }
    l0_batch batch;
    CHECK(l0_batch_decode(b + 1, n - 1, &batch) == L0_OK);
    bool stuck = strcmp(batch.writer, "a") == 0;
    l0_batch_free(&batch);
    ack(out, !stuck && ++f->state > 3 ? 0 : 3);
    return REPLY;
}

static void append_many(void) {
    fake *fs[2] = {fake_new(many_ok_then_unknown), fake_new(acks_ok)};
    l0_client *c = client_of(fs, 2, 500, 5000);
    const char *s = stream_at(c, 0);
    char s0[32];
    strcpy(s0, s);
    l0_batch_in b[3] = {{s0, "a", 1, 0, &EV, 1, L0_OK}, {s0, "b", 1, 0, &EV, 1, L0_OK}, {"", "c", 1, 0, &EV, 1, L0_OK}};
    CHECK(l0_append_many(c, b, 3, L0_CODEC_NONE, 0) == L0_INVALID);
    CHECK(b[0].status == L0_OK && b[1].status == L0_OK && b[2].status == L0_INVALID);
    CHECK(fs[0]->appends == 1 && fs[0]->kinds[0] == K_APPEND_MANY);
    CHECK(fs[1]->appends == 1 && fs[1]->kinds[0] == K_APPEND);
    /* (the retry is the second part's bytes) */
    const buf *m = &fs[0]->bodies[0];
    size_t first = rd32(m->p);
    CHECK(rd32(m->p + 4 + first) == fs[1]->bodies[0].len &&
          !memcmp(m->p + 8 + first, fs[1]->bodies[0].p, fs[1]->bodies[0].len));
    l0_close(c);

    fake *bad[2] = {fake_new(acks_unknown), fake_new(acks_ok)};
    c = client_of(bad, 2, 500, 5000);
    s = stream_at(c, 0);
    strcpy(s0, s);
    l0_batch_in two[2] = {{s0, "a", 1, 0, &EV, 1, L0_OK}, {s0, "b", 1, 0, &EV, 1, L0_OK}};
    /* (one ack for two appends: refused whole, each retried) */
    CHECK(l0_append_many(c, two, 2, L0_CODEC_NONE, 0) == L0_OK);
    CHECK(bad[1]->appends == 2);
    l0_close(c);

    /* what did not settle is retried in each log's sequence order, not the caller's: a later
     * batch retried first would use the deadline up while the one before it is never sent */
    fake *gap[2] = {fake_new(gap_node), fake_new(gap_node)};
    c = client_of(gap, 1, 500, 2000);
    l0_batch_in back[2] = {{s0, "g", 1, 1, &EV, 1, L0_OK}, {s0, "g", 1, 0, &EV, 1, L0_OK}};
    CHECK(l0_append_many(c, back, 2, L0_CODEC_NONE, 0) == L0_OK);
    l0_close(c);

    /* logs are retried in the caller's order: one stuck, sorted ahead by its name, would use
     * the shared deadline up before a log listed first is tried again */
    fake *stuck[1] = {fake_new(stuck_a_node)};
    c = client_of(stuck, 1, 500, 2000);
    l0_batch_in zs[2] = {{s0, "z", 1, 0, &EV, 1, L0_OK}, {s0, "a", 1, 5, &EV, 1, L0_OK}};
    CHECK(l0_append_many(c, zs, 2, L0_CODEC_NONE, 0) == L0_OUTCOME_UNKNOWN);
    CHECK(zs[0].status == L0_OK && zs[1].status == L0_OUTCOME_UNKNOWN);
    l0_close(c);

    /* the acks of a node before peer protocol 12, and of one of it, in one frame and alone */
    fake *old[1] = {fake_new(acks_old_then_ok)};
    c = client_of(old, 1, 500, 5000);
    CHECK(l0_append_many(c, two, 2, L0_CODEC_NONE, 0) == L0_OK && old[0]->appends == 1);
    CHECK(l0_append(c, s0, "w", 9, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_OK && old[0]->appends == 2);
    l0_producer *p;
    CHECK(l0_producer_new(c, s0, "p", &p) == L0_OK && l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_OK && old[0]->appends == 3);
    l0_producer_free(p);
    l0_close(c);
    fake *no[1] = {fake_new(acks_old_conflict)};
    c = client_of(no, 1, 500, 5000);
    CHECK(l0_append(c, s0, "w", 9, 0, &EV, 1, L0_CODEC_NONE, 0) == L0_REFUSED && no[0]->appends == 1);
    l0_close(c);
}

/* A producer numbers its batches on; one refused stops its log; one unknown at its deadline is
 * sent again, the same bytes, by the next flush. */
static uint64_t fence_at;
static action producer_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (kind == K_CONTROL) {
        char j[256];
        snprintf(j, sizeof j, "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"a\",\"addr\":\"\"}],\"dedup\":[1000,10]}");
        buf_str(out, j);
        return REPLY;
    }
    *rk = K_ACK;
    switch (f->state) {
    case 1: return HANG;
    case 3: { /* (a fence: a batch of an epoch up to fence_at rejected) */
        l0_batch bt = {0};
        bool below = kind == K_APPEND && l0_batch_decode(b + 1, n - 1, &bt) == L0_OK && bt.epoch <= fence_at;
        l0_batch_free(&bt);
        ack(out, below ? 4 : 0);
        break;
    }
    case 5: { /* (the fence of 3, and a batch above it never answered) */
        l0_batch bt = {0};
        bool below = kind == K_APPEND && l0_batch_decode(b + 1, n - 1, &bt) == L0_OK && bt.epoch <= fence_at;
        l0_batch_free(&bt);
        if (!below) return HANG;
        ack(out, 4);
        break;
    }
    case 6: f->state = 3; return CLOSE; /* (the first append's connection lost, then the fence of 3) */
    case 2: ack(out, 2); break;
    default: ack(out, 0);
    }
    return REPLY;
}

static uint64_t ms_now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

static void producers(void) {
    fake *f = fake_new(producer_node);
    l0_client *c = client_of(&f, 1, 100, 300);
    l0_producer *p;
    CHECK(l0_producer_new(c, "", "w", &p) == L0_INVALID);
    REQUIRE(l0_producer_new(c, "s", "w", &p) == L0_OK);
    uint64_t e = l0_producer_epoch(p);
    l0_producer *q;
    REQUIRE(l0_producer_new(c, "s", "w", &q) == L0_OK);
    CHECK(l0_producer_epoch(q) > e); /* (two producers never share an epoch) */
    l0_producer_free(q);
    l0_producer_set_codec(p, L0_CODEC_NONE);
    CHECK(l0_producer_flush(p) == L0_OK && l0_producer_next_seq(p) == 0 && l0_producer_sync(p) == L0_OK);
    for (int i = 0; i < 3; i++) CHECK(l0_producer_send(p, 1, "id", 2, "x", 1) == L0_OK);
    CHECK(!l0_producer_full(p));
    /* a flush numbers on at once and does not wait for its ack; a sync waits for every one */
    CHECK(l0_producer_flush(p) == L0_OK && l0_producer_next_seq(p) == 3);
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0);
    /* (a copy for a stream of one node: the nodes said so) */
    CHECK(f->bodies[0].p[0] == 1);
    /* a window of batches out at once: each in order, each acknowledged */
    int before = f->appends;
    for (int i = 0; i < 300; i++) {
        CHECK(l0_producer_put(p, 1, "k", 1, "v", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
        CHECK(l0_producer_in_flight(p) <= 128);
    }
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_next_seq(p) == 303 && f->appends == before + 300);
    for (int i = 0; i < 300 && before + i < 64; i++) {
        l0_batch bt;
        REQUIRE(l0_batch_decode(f->bodies[before + i].p + 1, f->bodies[before + i].len - 1, &bt) == L0_OK);
        CHECK(bt.first_seq == 3u + (uint64_t)i);
        l0_batch_free(&bt);
    }
    /* unanswered: the flush returns at once, the sync says unknown at its deadline and keeps it,
     * and the next sends it again, the same bytes */
    f->state = 1;
    CHECK(l0_producer_put(p, 1, "k", 1, "v", 1) == L0_OK);
    uint64_t t0 = ms_now();
    CHECK(l0_producer_flush(p) == L0_OK && ms_now() - t0 < 100 && l0_producer_in_flight(p) == 1);
    CHECK(l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && l0_producer_in_flight(p) == 1);
    int sent = f->appends;
    f->state = 0;
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_next_seq(p) == 304 && l0_producer_in_flight(p) == 0);
    CHECK(f->appends == sent + 1 && f->bodies[sent < 64 ? sent : 63].len > 0);
    /* refused: the sync says so, once, of every batch of its epoch in flight (past the refused one
     * they lie past its gap, never read); the producer goes on in a new epoch from 0, and a batch
     * after it is acknowledged there (R9) */
    f->state = 2;
    uint64_t old = l0_producer_epoch(p);
    for (int i = 0; i < 3; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
    }
    CHECK(l0_producer_in_flight(p) == 3);
    CHECK(l0_producer_sync(p) == L0_REFUSED && l0_producer_in_flight(p) == 0);
    CHECK(l0_producer_epoch(p) > old && l0_producer_next_seq(p) == 0);
    f->state = 0;
    CHECK(l0_producer_sync(p) == L0_OK); /* (told once) */
    CHECK(l0_producer_send(p, 1, NULL, 0, "y", 1) == L0_OK);
    CHECK(l0_producer_flush(p) == L0_OK && l0_producer_sync(p) == L0_OK && l0_producer_next_seq(p) == 1);
    /* a sync alone sends what send buffered, as every client's sync does */
    int was = f->appends;
    CHECK(l0_producer_send(p, 1, NULL, 0, "z", 1) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_next_seq(p) == 2 && f->appends == was + 1);
    uint8_t big[1025];
    CHECK(l0_producer_put(p, 1, big, sizeof big, NULL, 0) == L0_INVALID);
    l0_producer_free(p);
    REQUIRE(l0_producer_at(c, "s", "w", 5, 100, &p) == L0_OK);
    for (int i = 0; i < 4096; i++) l0_producer_put(p, 1, NULL, 0, NULL, 0);
    CHECK(l0_producer_full(p));
    CHECK(l0_producer_flush(p) == L0_OK && l0_producer_sync(p) == L0_OK && l0_producer_next_seq(p) == 4196);
    l0_producer_free(p);
    l0_close(c);
    /* nobody there: unknown is never said of what was never sent; kept for the next sync */
    const char *dead = "tcp://127.0.0.1:1";
    l0_options o = {100, 300, NULL, NULL};
    REQUIRE(l0_connect(&dead, 1, "t", &o, &c) == L0_OK);
    REQUIRE(l0_producer_new(c, "s", "w", &p) == L0_OK);
    CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
    CHECK(l0_producer_flush(p) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_IO && l0_producer_in_flight(p) == 1);
    l0_producer_free(p);
    l0_close(c);
}

/* Why: a refusal a flush learns of, waiting for room in the window, tells every batch of the old
 * epoch refused, once (R9); the flush's own events, buffered when it came, go in the new epoch
 * from 0 and are acknowledged there: nothing the caller sent after the refusal is lost to it. */
static void producer_refused_in_a_flush(void) {
    fake *f = fake_new(producer_node);
    l0_client *c = client_of(&f, 1, 300, 2000);
    l0_producer *p;
    REQUIRE(l0_producer_new(c, "s", "w", &p) == L0_OK);
    l0_producer_set_codec(p, L0_CODEC_NONE);
    uint64_t old = l0_producer_epoch(p);
    fence_at = old;
    f->state = 3;
    for (int i = 0; i < 128; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
    }
    CHECK(l0_producer_in_flight(p) == 128);
    CHECK(l0_producer_send(p, 1, NULL, 0, "n", 1) == L0_OK);
    CHECK(l0_producer_flush(p) == L0_REFUSED);
    CHECK(l0_producer_in_flight(p) <= 1 && l0_producer_epoch(p) > old && l0_producer_next_seq(p) == 1);
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0);
    /* the same in a sync's own flush: refused is told, and its events, in the new epoch, waited for */
    old = l0_producer_epoch(p);
    fence_at = old;
    for (int i = 0; i < 128; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
    }
    CHECK(l0_producer_send(p, 1, NULL, 0, "n", 1) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_REFUSED && l0_producer_in_flight(p) == 0);
    CHECK(l0_producer_epoch(p) > old && l0_producer_next_seq(p) == 1);
    CHECK(l0_producer_sync(p) == L0_OK); /* (told once) */
    l0_producer_free(p);
    l0_close(c);
}

/* A refusal in a sync's own flush is told by that sync, whatever its own batch's outcome, and
 * its own batch is waited for, whichever refusal it was. */
static void producer_sync_tells_its_flush_refusal(void) {
    fake *f = fake_new(producer_node);
    l0_client *c = client_of(&f, 1, 300, 1000);
    l0_producer *p;
    REQUIRE(l0_producer_new(c, "s", "w", &p) == L0_OK);
    l0_producer_set_codec(p, L0_CODEC_NONE);
    /* refused, and the flush's batch in the new epoch unanswered at its deadline: still refused */
    uint64_t old = l0_producer_epoch(p);
    fence_at = old;
    f->state = 5;
    for (int i = 0; i < 128; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
    }
    CHECK(l0_producer_send(p, 1, NULL, 0, "n", 1) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_REFUSED && l0_producer_in_flight(p) == 1);
    CHECK(l0_producer_epoch(p) > old);
    f->state = 0;
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0); /* (the kept one, sent again) */
    /* refused after an attempt whose outcome was unknown: the flush's own batch is waited for too */
    old = l0_producer_epoch(p);
    fence_at = old;
    f->state = 6;
    for (int i = 0; i < 128; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
    }
    CHECK(l0_producer_send(p, 1, NULL, 0, "n", 1) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && l0_producer_in_flight(p) == 0);
    CHECK(l0_producer_epoch(p) > old && l0_producer_next_seq(p) == 1);
    /* the flush's wait for room kept the oldest at its deadline, its events still buffered: told
     * at once, with no second deadline waited for */
    f->state = 1;
    for (int i = 0; i < 128; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_flush(p) == L0_OK);
    }
    CHECK(l0_producer_send(p, 1, NULL, 0, "n", 1) == L0_OK);
    uint64_t t0 = ms_now();
    l0_status st = l0_producer_sync(p);
    CHECK((st == L0_OUTCOME_UNKNOWN || st == L0_IO) && ms_now() - t0 < 1800 && l0_producer_in_flight(p) == 128);
    l0_producer_free(p);
    l0_close(c);
}

/* A node with a fence: Nodes answers fenced_nodes; Ends answers f->json (an Error frame if it
 * starts with '!'); an append is acked f->state (4: Rejected, 2: Conflict). */
static char fenced_nodes[256];
static action fenced_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (kind != K_CONTROL) {
        *rk = K_ACK;
        ack(out, (uint8_t)f->state);
        return REPLY;
    }
    char req[512];
    snprintf(req, sizeof req, "%.*s", (int)n, (const char *)b);
    if (strstr(req, "\"op\":\"nodes\"")) {
        buf_str(out, fenced_nodes);
        return REPLY;
    }
    REQUIRE(strstr(req, "\"op\":\"ends\"") && strstr(req, "\"stream\":\"s\""));
    if (f->json[0] == '!') {
        *rk = K_ERROR;
        buf_str(out, f->json + 1);
    } else {
        buf_str(out, f->json);
    }
    return REPLY;
}

/* a producer of (s, writer) whose batch is acked `status`: its epoch after the refusal */
static uint64_t refused_epoch(l0_client *c, const char *writer, uint64_t *before) {
    l0_producer *p;
    REQUIRE(l0_producer_new(c, "s", writer, &p) == L0_OK);
    *before = l0_producer_epoch(p);
    CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK && l0_producer_flush(p) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_REFUSED);
    CHECK(strstr(l0_errmsg(c), "refused") != NULL); /* (the refusal's, not an Ends request's) */
    CHECK(l0_producer_next_seq(p) == 0);
    uint64_t e = l0_producer_epoch(p);
    l0_producer_free(p);
    return e;
}

/* Why: a node refuses a batch of an epoch below its writer's newest there (ack Rejected). A
 * producer that re-epoched to its own clock alone (max(now, old + 1)) was refused for as long as
 * another producer of the writer name had a clock ahead of its own: hours, for a clock that ran
 * ahead by hours. Refused, it asks the stream's nodes that answer Ends for its writer's newest
 * epoch and goes past it (the CursorBound model in crates/models/src/cursor.rs, NewestPlusOne,
 * WriterResumes): another writer's newest is not its fence. A refusal of another kind (Conflict),
 * or no node answering, leaves it to its clock. */
static void producer_fenced(void) {
    const uint64_t ahead = UINT64_MAX / 2;
    char ends[256];
    snprintf(ends, sizeof ends, "{\"op\":\"ends\",\"ends\":[],\"newest\":[[\"w\",%llu],[\"other\",%llu]]}",
             (unsigned long long)ahead, (unsigned long long)(UINT64_MAX - 1));
    snprintf(fenced_nodes, sizeof fenced_nodes,
             "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"a\",\"addr\":\"\"}],\"dedup\":[1000,10]}");
    fake *f = fake_new(fenced_node);
    f->json = ends;
    f->state = 4;
    l0_client *c = client_of(&f, 1, 300, 1000);
    uint64_t mine, e;
    /* rejected: past the newest of its own writer */
    e = refused_epoch(c, "w", &mine);
    CHECK(e == ahead + 1);
    /* (a writer the node names nothing of: its clock's, past its own) */
    e = refused_epoch(c, "x", &mine);
    CHECK(e > mine && e < ahead);
    /* a conflict is no fence: its clock's */
    f->state = 2;
    e = refused_epoch(c, "w", &mine);
    CHECK(e > mine && e < ahead);
    /* rejected, and no node answers Ends: its clock's */
    f->state = 4;
    f->json = "!no ends here";
    e = refused_epoch(c, "w", &mine);
    CHECK(e > mine && e < ahead);
    /* (an answer of another kind, or entries that are not (writer, epoch) of its own: nothing) */
    const char *damaged[] = {
        "{\"op\":\"committed\"}",
        "{\"op\":\"ends\",\"ends\":[],\"newest\":{\"w\":4611686018427387903}}",
        "{\"op\":\"ends\",\"ends\":[],\"newest\":[[\"w\"],[\"w\",\"9\"],[9,9],\"w\",[\"w\",-1],"
        "[\"ww\",4611686018427387903],[\"\",4611686018427387903],[\"w\",1,2]]}",
        "not json",
    };
    for (size_t i = 0; i < sizeof damaged / sizeof *damaged; i++) {
        f->json = damaged[i];
        e = refused_epoch(c, "w", &mine);
        CHECK(e > mine && e < ahead);
    }
    l0_close(c);

    /* two nodes: one does not answer Ends, the other's newest is taken */
    fake *two[2] = {fake_new(fenced_node), fake_new(fenced_node)};
    snprintf(fenced_nodes, sizeof fenced_nodes,
             "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"a\",\"addr\":\"%s\"},"
             "{\"id\":1,\"domain\":\"b\",\"addr\":\"%s\"}],\"dedup\":[1000,10]}",
             two[0]->addr, two[1]->addr);
    two[0]->json = "!no ends here";
    two[1]->json = ends;
    two[0]->state = two[1]->state = 4;
    c = client_of(two, 2, 300, 1000);
    e = refused_epoch(c, "w", &mine);
    CHECK(e == ahead + 1);
    l0_close(c);
}

/* reads: answers of a stream's nodes, batches from some */
static uint8_t *one_batch(const char *writer, uint64_t first, size_t n, size_t *len) {
    l0_event_in ev[8];
    for (size_t i = 0; i < n; i++) ev[i] = (l0_event_in){100 + i, NULL, 0, (const uint8_t *)"p", 1};
    uint8_t *b;
    REQUIRE(l0_batch_encode("s", writer, 1, first, ev, n, L0_CODEC_NONE, &b, len) == L0_OK);
    return b;
}

static action reader_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)kind;
    if (f->state == 9) return CLOSE;
    jdoc d;
    REQUIRE(json_parse((const char *)b, n, &d));
    const char *op = json_str(json_get(&d.root, "op"));
    if (!strcmp(op, "nodes")) {
        buf_str(out, f->json);
    } else if (f->state == 8) { /* it does not hold the stream */
        f->appends++;
        *rk = K_ERROR;
        buf_str(out, "not this one");
    } else if (!strcmp(op, "read_cursor")) {
        *rk = K_BATCHES;
        if (f->state == 1 && json_get(&d.root, "cursor")->n == 0) {
            size_t len;
            uint8_t *bt = one_batch("w", 0, 3, &len);
            buf_u32(out, (uint32_t)len);
            buf_put(out, bt, len);
            free(bt);
        }
    } else if (!strcmp(op, "latest")) {
        buf_str(out, "{\"op\":\"latest\",\"entries\":[],\"order\":[],\"floor\":0}");
    } else if (!strcmp(op, "cursor_at")) {
        /* (3: a node behind; 4: an answer that does not read; 5: one that lacks what the others
         * logged since; 6: one whose retention took it) */
        buf_str(out, f->state == 3   ? "{\"op\":\"cursor\",\"cursor\":[]}"
                     : f->state == 5 ? "{\"op\":\"cursor\",\"cursor\":[[\"w\",1,9]],\"gaps\":[[\"w\",1,3]]}"
                     : f->state == 6 ? "{\"op\":\"cursor\",\"cursor\":[[\"w\",1,9]],\"taken\":[[\"w\",1,9]]}"
                     : f->state == 4 ? "{\"op\":\"cursor\",\"cursor\":7}"
                                     : "{\"op\":\"cursor\",\"cursor\":[[\"w\",1,3]]}");
    } else if (!strcmp(op, "position")) {
        buf_str(out, f->state == 2 ? "{\"op\":\"cursor\",\"cursor\":[[\"w\",1,2]],\"generation\":4}"
                                   : "{\"op\":\"cursor\",\"cursor\":null}");
    } else if (!strcmp(op, "commit")) {
        uint64_t g = 0;
        json_u64(json_get(&d.root, "generation"), &g);
        f->appends = (int)g; /* (the generation committed, for the test) */
        buf_str(out, "{\"op\":\"committed\"}");
    }
    json_free(&d);
    return REPLY;
}

static void consumers(void) {
    fake *fs[3] = {fake_new(reader_node), fake_new(reader_node), fake_new(reader_node)};
    char nodes[512];
    snprintf(nodes, sizeof nodes,
             "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"a\",\"addr\":\"%s\"},{\"id\":1,\"domain\":\"b\",\"addr\":\"%s\"},"
             "{\"id\":2,\"domain\":\"c\",\"addr\":\"%s\"}]}",
             fs[0]->addr, fs[1]->addr, fs[2]->addr);
    for (int i = 0; i < 3; i++) fs[i]->json = nodes;
    l0_client *c = client_of(fs, 3, 200, 1000);
    l0_consumer *r;
    l0_events ev = {0};
    REQUIRE(l0_consumer_open(c, "s", "g", L0_START_BEGINNING, 0, &r) == L0_OK);
    /* every node empty: caught up */
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 0);
    /* one node of three with the batch: read from it, whichever is asked first */
    fs[2]->state = 1;
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 3 && ev.ev[2].seq == 2 && ev.ev[0].time_us == 100);
    uint64_t seq;
    CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
    /* the cursor past it: none of it again */
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 0);
    /* two of three down: one empty answer is not the end */
    fs[0]->state = fs[1]->state = 9;
    fs[2]->state = 0;
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) != L0_OK);
    CHECK(strstr(l0_errmsg(c), "needs 2 nodes") != NULL);
    fs[0]->state = fs[1]->state = 0;
    /* a commit: under the generation the nodes have (none committed: 0) */
    CHECK(l0_consumer_commit(r) == L0_OK);
    l0_consumer_free(r);
    REQUIRE(l0_consumer_at(c, "s", NULL, &r) == L0_OK);
    CHECK(l0_consumer_commit(r) == L0_INVALID);
    l0_consumer_free(r);
    /* copies raised while it keeps where the stream is (ListChange rule asks_again,
     * crates/models/src/lists.rs): one "nothing more" of the nodes it kept is not the end */
    char one[256];
    snprintf(one, sizeof one, "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"a\",\"addr\":\"%s\"}]}", fs[0]->addr);
    for (int i = 0; i < 3; i++) fs[i]->json = one;
    fs[0]->state = 1;
    REQUIRE(l0_consumer_at(c, "s", NULL, &r) == L0_OK);
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 3);
    for (int i = 0; i < 3; i++) fs[i]->json = nodes;
    fs[1]->state = fs[2]->state = 9;
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) != L0_OK);
    fs[1]->state = fs[2]->state = 0;
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 0);
    l0_consumer_free(r);
    fs[0]->state = 0;
    /* a client not given one of the stream's nodes counts it all the same (R11): one of the two it
     * has is not enough, for the end or for the newest values */
    l0_client *two = client_of(fs, 2, 200, 1000);
    l0_entries es = {0};
    fs[0]->state = 9;
    REQUIRE(l0_consumer_at(two, "s", NULL, &r) == L0_OK);
    const char *given = "(the stream has 3 nodes, and this client was given the addresses of 2)";
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) != L0_OK && strstr(l0_errmsg(two), given));
    CHECK(l0_latest(two, "s", &es) != L0_OK && strstr(l0_errmsg(two), given));
    fs[0]->state = 0;
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 0);
    CHECK(l0_latest(two, "s", &es) == L0_OK && es.n == 0);
    l0_consumer_free(r);
    l0_close(two);
    /* nodes that name each other as this client does not (inside a network, by a mapped port) say
     * which is themselves and no address of the others: it asks every node it has */
    for (int i = 0; i < 3; i++)
        fs[i]->json = "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"\",\"addr\":\"\"},{\"id\":1,\"domain\":\"\","
                      "\"addr\":\"tcp://in:1\"},{\"id\":2,\"domain\":\"\",\"addr\":\"tcp://in:2\"}]}";
    REQUIRE(l0_consumer_at(c, "s", NULL, &r) == L0_OK);
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 0);
    CHECK(l0_latest(c, "s", &es) == L0_OK && es.n == 0);
    /* ... or which names none this client has (R11): the stream is on as many nodes as they say. Of
     * two addresses, one "nothing more" was enough; of five, it waited for two that hold none of it */
    fake *five[5] = {fs[0], fs[1], fs[2], fake_new(reader_node), fake_new(reader_node)};
    for (int i = 0; i < 5; i++)
        five[i]->json = "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"\",\"addr\":\"tcp://in:0\"},{\"id\":1,"
                        "\"domain\":\"\",\"addr\":\"tcp://in:1\"},{\"id\":2,\"domain\":\"\",\"addr\":\"tcp://in:2\"}]}";
    l0_consumer *u;
    two = client_of(five, 2, 200, 1000);
    five[0]->state = 9;
    five[3]->state = five[4]->state = 8;
    REQUIRE(l0_consumer_at(two, "s", NULL, &u) == L0_OK);
    CHECK(l0_consumer_poll(u, 1 << 20, &ev) != L0_OK);
    CHECK(l0_latest(two, "s", &es) != L0_OK);
    l0_consumer_free(u);
    l0_close(two);
    five[0]->state = 0;
    l0_client *all = client_of(five, 5, 200, 1000);
    /* ... and a start asks as many of those five as of a stream on five: any may not be its own */
    for (int i = 2; i < 5; i++) five[i]->state = 9;
    CHECK(l0_consumer_open(all, "s", "g", L0_START_END, 0, &u) != L0_OK && !u);
    five[2]->state = 0;
    five[3]->state = five[4]->state = 8;
    REQUIRE(l0_consumer_at(all, "s", NULL, &u) == L0_OK);
    CHECK(l0_consumer_poll(u, 1 << 20, &ev) == L0_OK && ev.n == 0);
    CHECK(l0_latest(all, "s", &es) == L0_OK && es.n == 0);
    l0_consumer_free(u);
    /* ... and a producer asks two copies of it, though given one address: a batch on one node alone is
     * one a reader caught up by the two others never gets */
    fake *one_of = fake_new(acks_named);
    one_of->json = five[0]->json;
    l0_client *alone = client_of(&one_of, 1, 200, 1000);
    l0_producer *pr;
    REQUIRE(l0_producer_new(alone, "s", "w", &pr) == L0_OK);
    CHECK(l0_producer_send(pr, 1, NULL, 0, (const uint8_t *)"x", 1) == L0_OK && l0_producer_flush(pr) == L0_OK);
    CHECK(l0_producer_sync(pr) == L0_OK && one_of->appends == 1 && one_of->bodies[0].p[0] == 2);
    one_of->json = "{\"op\":\"none\"}"; /* (and what a node said stands while none says) */
    CHECK(l0_producer_send(pr, 1, NULL, 0, (const uint8_t *)"x", 1) == L0_OK && l0_producer_flush(pr) == L0_OK);
    CHECK(l0_producer_sync(pr) == L0_OK && one_of->appends == 2 && one_of->bodies[1].p[0] == 2);
    l0_producer_free(pr);
    l0_close(alone);
    /* its other nodes are asked only while too few of the stream's answered: each may be slow */
    char some[512];
    snprintf(some, sizeof some,
             "{\"op\":\"nodes\",\"nodes\":[{\"id\":0,\"domain\":\"\",\"addr\":\"%s\"},{\"id\":1,\"domain\":\"\",\"addr\":\"%s\"},"
             "{\"id\":2,\"domain\":\"\",\"addr\":\"tcp://in:2\"}]}",
             five[0]->addr, five[1]->addr);
    for (int i = 0; i < 5; i++) five[i]->json = some;
    five[2]->state = 8;
    for (int i = 0; i < 5; i++) five[i]->appends = 0;
    REQUIRE(l0_consumer_at(all, "s", NULL, &u) == L0_OK);
    CHECK(l0_consumer_poll(u, 1 << 20, &ev) == L0_OK && ev.n == 0);
    CHECK(five[2]->appends + five[3]->appends + five[4]->appends == 0);
    l0_consumer_free(u);
    l0_close(all);
    five[2]->state = 0;
    for (int i = 0; i < 3; i++) fs[i]->json = nodes;
    l0_entries_free(&es);
    l0_consumer_free(r);
    /* the end, a time, a committed position of generation 4, a rewind to 5 */
    REQUIRE(l0_consumer_open(c, "s", "g", L0_START_END, 0, &r) == L0_OK);
    CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
    l0_consumer_free(r);
    REQUIRE(l0_consumer_open(c, "s", "g", L0_START_TIME, 5, &r) == L0_OK);
    l0_consumer_free(r);
    REQUIRE(l0_consumer_open(c, "s", "g", L0_START_COMMITTED_OR_END, 0, &r) == L0_OK);
    CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
    l0_consumer_free(r);
    /* Why (crates/models/src/start_time.rs, MC_start_one_node): a node that holds nothing of the
     * stream answers a time with less than the others, and a reader that asked it alone read events
     * logged before that time. Enough of the stream's nodes are asked and the furthest taken,
     * wherever the node behind is, for the end too; with too few that answer, opening fails. */
    for (int i = 0; i < 3; i++) {
        fs[i]->state = 3;
        REQUIRE(l0_consumer_open(c, "s", "g", L0_START_TIME, 5, &r) == L0_OK);
        CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
        l0_consumer_free(r);
        REQUIRE(l0_consumer_open(c, "s", "g", L0_START_END, 0, &r) == L0_OK);
        CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
        l0_consumer_free(r);
        for (int odd = 5; odd <= 6; odd++) {
            fs[i]->state = odd;
            REQUIRE(l0_consumer_open(c, "s", "g", L0_START_TIME, 5, &r) == L0_OK);
            CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
            l0_consumer_free(r);
        }
        fs[i]->state = 3;
        /* (no node says where the stream is: an error) */
        for (int k = 0; k < 3; k++) fs[k]->json = "{\"op\":\"none\"}";
        l0_client *unsaid = client_of(fs, 3, 300, 1000);
        CHECK(l0_consumer_open(unsaid, "s", "g", L0_START_TIME, 5, &r) != L0_OK && !r);
        CHECK(strstr(l0_errmsg(unsaid), "where a reader of s starts") != NULL);
        l0_close(unsaid);
        for (int k = 0; k < 3; k++) fs[k]->json = nodes;
        /* (one address of three is not enough of them) */
        l0_client *one = client_of(fs + (i + 1) % 3, 1, 300, 1000);
        CHECK(l0_consumer_open(one, "s", "g", L0_START_TIME, 5, &r) != L0_OK && !r);
        CHECK(strstr(l0_errmsg(one), "given the addresses of 1") != NULL);
        /* (and it says how the others are named, to be spelled so) */
        char named[400];
        snprintf(named, sizeof named, "as the nodes name themselves: %s, %s, %s", fs[0]->addr, fs[1]->addr, fs[2]->addr);
        CHECK(strstr(l0_errmsg(one), named) != NULL);
        l0_close(one);
        /* (a client given two of the stream's three nodes asks both) */
        l0_client *two = client_of(fs, 2, 300, 1000);
        REQUIRE(l0_consumer_open(two, "s", "g", L0_START_TIME, 5, &r) == L0_OK);
        CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 3);
        l0_consumer_free(r);
        l0_close(two);
        fs[i]->state = 4;
        fs[(i + 1) % 3]->state = 9;
        CHECK(l0_consumer_open(c, "s", "g", L0_START_TIME, 5, &r) != L0_OK && !r);
        fs[i]->state = fs[(i + 1) % 3]->state = 0;
    }
    for (int i = 0; i < 3; i++) fs[i]->state = 2;
    REQUIRE(l0_consumer_open(c, "s", "g", L0_START_COMMITTED_OR_BEGINNING, 0, &r) == L0_OK);
    CHECK(l0_cursor_get(l0_consumer_cursor(r), "w", 1, &seq) && seq == 2);
    CHECK(l0_consumer_commit(r) == L0_OK);
    int committed = fs[0]->appends + fs[1]->appends + fs[2]->appends;
    CHECK(committed == 4);
    l0_consumer_free(r);
    l0_cursor *pos;
    CHECK(l0_position(c, "s", "g", &pos) == L0_OK && l0_cursor_len(pos) == 1);
    l0_cursor_free(pos);
    for (int i = 0; i < 3; i++) fs[i]->appends = 0;
    CHECK(l0_rewind(c, "s", "g", NULL) == L0_OK);
    CHECK(fs[0]->appends + fs[1]->appends + fs[2]->appends == 5);
    for (int i = 0; i < 3; i++) fs[i]->state = 0;
    CHECK(l0_position(c, "s", "g", &pos) == L0_NOT_FOUND);
    CHECK(l0_consumer_open(c, "s", NULL, L0_START_COMMITTED_OR_END, 0, &r) == L0_INVALID);
    CHECK(l0_consumer_open(c, "s", "g", (l0_start)42, 0, &r) == L0_INVALID);
    l0_events_free(&ev);
    l0_close(c);
}

/* A tail: confirmed by an empty push, then each push's events past its cursor; its end an error,
 * its cursor kept to open another from. */
static void start_refused(void) {
    fake *f = fake_new(answers);
    f->json = "!forbidden";
    l0_client *c = client_of(&f, 1, 200, 1000);
    l0_consumer *r;
    CHECK(l0_consumer_open(c, "s", NULL, L0_START_END, 0, &r) == L0_REMOTE && !r);
    CHECK(strstr(l0_errmsg(c), "forbidden") != NULL);
    l0_close(c);
}

static void tails(void) {
    fake *f = fake_new(acks_ok);
    l0_client *c = client_of(&f, 1, 300, 300);
    size_t len;
    uint8_t *b = one_batch("w", 0, 3, &len);
    buf_put(&f->push[0], b, len);
    free(b);
    b = one_batch("w", 2, 2, &len); /* (one of it seen already) */
    buf_put(&f->push[1], b, len);
    free(b);
    f->pushes = 2;
    f->state = 1;
    l0_tail *t;
    l0_events ev = {0};
    REQUIRE(l0_tail_open(c, "s", NULL, &t) == L0_OK);
    CHECK(l0_tail_next(t, 2000, &ev) == L0_OK && ev.n == 3);
    CHECK(l0_tail_next(t, 2000, &ev) == L0_OK && ev.n == 0 + 1 && ev.ev[0].seq == 3);
    CHECK(l0_tail_next(t, 2000, &ev) == L0_IO); /* (the node closed the feed) */
    uint64_t seq;
    CHECK(l0_cursor_get(l0_tail_cursor(t), "w", 1, &seq) && seq == 4);
    CHECK(l0_tail_next(t, 10, &ev) == L0_CLOSED);
    l0_tail_close(t);
    /* a quiet tail times out and stays open */
    f->state = 0;
    f->pushes = 0;
    REQUIRE(l0_tail_open(c, "s", NULL, &t) == L0_OK);
    CHECK(l0_tail_next(t, 50, &ev) == L0_TIMEOUT);
    l0_tail_close(t);
    /* refused */
    f->json = "a feed is of one stream from a cursor";
    CHECK(l0_tail_open(c, "s", NULL, &t) == L0_REMOTE);
    CHECK(strstr(l0_errmsg(c), "refused the tail") != NULL);
    l0_events_free(&ev);
    l0_close(c);
}

/* streams: pages; delete: once, its floor asked when it does not answer; latest: merged */
static int deleted; /* a delete's node closed the connection having applied it */
static action stream_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)kind, (void)rk;
    jdoc d;
    REQUIRE(json_parse((const char *)b, n, &d));
    const char *op = json_str(json_get(&d.root, "op"));
    action a = REPLY;
    if (!strcmp(op, "streams")) {
        bool first = !strcmp(json_str(json_get(&d.root, "after")), "");
        buf_str(out, first ? "{\"op\":\"streams\",\"names\":[\"a\",\"b\"],\"more\":true}"
                           : "{\"op\":\"streams\",\"names\":[\"c\"],\"more\":false}");
    } else if (!strcmp(op, "floor")) {
        buf_str(out, deleted ? "{\"op\":\"deleted\",\"epoch\":77}" : "{\"op\":\"deleted\",\"epoch\":5}");
    } else if (!strcmp(op, "delete")) {
        if (f->state == 1) {
            buf_str(out, "{\"op\":\"deleted\",\"epoch\":77}");
        } else {
            deleted = f->state == 0;
            a = CLOSE;
        }
    } else if (!strcmp(op, "nodes")) {
        buf_str(out, "{\"op\":\"nodes\",\"nodes\":[]}");
    } else if (!strcmp(op, "latest")) {
        buf_str(out, f->json);
    }
    json_free(&d);
    return a;
}

static void streams(void) {
    fake *fs[2] = {fake_new(stream_node), fake_new(stream_node)};
    l0_client *c = client_of(fs, 2, 300, 300);
    char **names;
    size_t n;
    CHECK(l0_streams(c, "", &names, &n) == L0_OK && n == 3 && !strcmp(names[2], "c"));
    l0_strings_free(names, n);
    uint64_t below;
    fs[0]->state = fs[1]->state = 1;
    CHECK(l0_delete(c, "s", &below) == L0_OK && below == 77);
    /* its node closes on the delete; the other's floor rose: it took effect */
    fs[0]->state = fs[1]->state = 0;
    below = 0;
    CHECK(l0_delete(c, "s", &below) == L0_OK && below == 77);
    /* it did not rise: unknown, and said how to tell later */
    deleted = 0;
    fs[0]->state = fs[1]->state = 3;
    CHECK(l0_delete(c, "s", &below) == L0_OUTCOME_UNKNOWN && strstr(l0_errmsg(c), "deleted below 5") != NULL);
    CHECK(l0_deleted_below(c, "s", &below) == L0_OK && below == 5);
    l0_close(c);
    /* the stream's node cannot be dialled: sent nothing, so the next is sent it (as Rust's
     * MeshClient::once); with no node there at all it is never sent, so not unknown */
    fake *live = fake_new(stream_node);
    live->state = 1;
    const char *two[] = {"tcp://127.0.0.1:1", live->addr};
    l0_options o = {300, 300, NULL, NULL};
    REQUIRE(l0_connect(two, 2, "tok", &o, &c) == L0_OK);
    CHECK(l0_delete(c, stream_at(c, 0), &below) == L0_OK && below == 77);
    l0_close(c);
    const char *none[] = {"tcp://127.0.0.1:1"};
    REQUIRE(l0_connect(none, 1, "tok", &o, &c) == L0_OK);
    CHECK(l0_delete(c, "s", &below) == L0_IO);
    l0_close(c);
    /* latest: two of three nodes' answers (each acknowledged put is on two), merged */
    fake *ls[3] = {fake_new(stream_node), fake_new(stream_node), fake_new(stream_node)};
    c = client_of(ls, 3, 300, 300);
    size_t at = l0_preferred(c, "s");
    ls[at]->json = "{\"op\":\"latest\",\"entries\":[[[1],[9]],[[2],[1]]],\"order\":[[5,\"w\",1,1],[5,\"w\",1,1]],\"floor\":0}";
    ls[(at + 1) % 3]->json = "{\"op\":\"latest\",\"entries\":[[[1],[3]]],\"order\":[[6,\"w\",1,2]],\"floor\":0}";
    ls[(at + 2) % 3]->json = "!not asked";
    l0_entries e = {0};
    CHECK(l0_latest(c, "s", &e) == L0_OK);
    CHECK(e.n == 2 && e.e[0].key[0] == 1 && e.e[0].value[0] == 3 && e.e[1].key[0] == 2);
    ls[at]->json = ls[(at + 1) % 3]->json = "!no such stream";
    CHECK(l0_latest(c, "s", &e) == L0_IO);
    l0_entries_free(&e);
    l0_close(c);
    /* a node's Error frame to a control request */
    fake *err = fake_new(answers);
    err->json = "!refused: the key opens no such stream";
    c = client_of(&err, 1, 300, 300);
    CHECK(l0_deleted_below(c, "s", &below) == L0_REMOTE && strstr(l0_errmsg(c), "the key opens") != NULL);
    l0_close(c);
}

/* an owner's node: claims, appends (checking the number expected and the owner's log), reads,
 * control; f->state picks a refusal */
static void owner_answer(buf *out, const char *head, const uint8_t *tail, size_t tn) {
    buf_u32(out, (uint32_t)strlen(head));
    buf_str(out, head);
    buf_put(out, tail, tn);
}

static action owner_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    REQUIRE(kind == K_OWNER && n >= 4);
    *rk = K_OWNER;
    uint32_t hl = rd32(b);
    jdoc d;
    REQUIRE(json_parse((const char *)b + 4, hl, &d));
    const char *op = json_str(json_get(&d.root, "op"));
    uint64_t epoch = 0, expect = 0;
    json_u64(json_get(&d.root, "epoch"), &epoch);
    if (!strcmp(op, "claim")) {
        owner_answer(out, f->state == 3 ? "{\"is\":\"refused\",\"code\":\"fenced\",\"at\":99,\"why\":\"newer\"}"
                                        : "{\"is\":\"claimed\",\"epoch\":7,\"len\":5,\"ckpt\":null}",
                     NULL, 0);
    } else if (!strcmp(op, "append")) {
        l0_batch bt;
        REQUIRE(json_u64(json_get(&d.root, "expect"), &expect));
        REQUIRE(l0_batch_decode(b + 4 + hl, n - 4 - hl, &bt) == L0_OK);
        CHECK(!strcmp(bt.writer, "__owner") && bt.epoch == epoch && bt.first_seq == expect);
        l0_batch_free(&bt);
        char a[96];
        switch (f->state) {
        case 1: owner_answer(out, "{\"is\":\"refused\",\"code\":\"fenced\",\"at\":99,\"why\":\"an owner of 99\"}", NULL, 0); break;
        case 2: owner_answer(out, "{\"is\":\"refused\",\"code\":\"unknown\",\"why\":\"lost\"}", NULL, 0); break;
        case 4: owner_answer(out, "{\"is\":\"refused\",\"code\":\"seq_mismatch\",\"at\":3,\"why\":\"at 3\"}", NULL, 0); break;
        default:
            snprintf(a, sizeof a, "{\"is\":\"stored\",\"seq\":%llu}", (unsigned long long)expect);
            owner_answer(out, a, NULL, 0);
        }
    } else if (!strcmp(op, "read")) {
        size_t len;
        uint8_t *bt = one_batch("__owner", 5, 2, &len);
        owner_answer(out, "{\"is\":\"events\"}", f->state == 5 ? NULL : bt, f->state == 5 ? 0 : len);
        free(bt);
    } else if (!strcmp(op, "control")) {
        owner_answer(out, f->state == 5 ? "{\"is\":\"control\",\"ckpt\":null,\"handoff\":null}"
                                        : "{\"is\":\"control\",\"ckpt\":[6,{\"n\":[1,\"x\"]}],\"handoff\":[7,7,\"b\",\"bye\"]}",
                     NULL, 0);
    } else if (!strcmp(op, "current")) {
        owner_answer(out, "{\"is\":\"current\",\"owns\":true}", NULL, 0);
    }
    json_free(&d);
    return REPLY;
}

static void owners(void) {
    fake *f = fake_new(owner_node);
    l0_client *c = client_of(&f, 1, 300, 300);
    l0_owner *o;
    REQUIRE(l0_takeover(c, "o", 7, &o) == L0_OK);
    CHECK(l0_owner_epoch(o) == 7 && l0_owner_len(o) == 5);
    uint64_t seq, from;
    CHECK(!l0_owner_checkpoint_seq(o, &seq));
    l0_event_in ev[2] = {{1, NULL, 0, (const uint8_t *)"a", 1}, {2, NULL, 0, (const uint8_t *)"b", 1}};
    CHECK(l0_owner_append(o, ev, 2, &seq) == L0_OK && seq == 5 && l0_owner_len(o) == 7);
    CHECK(l0_owner_checkpoint(o, 3, "{\"n\":1}", &seq) == L0_OK && seq == 7 && l0_owner_checkpoint_seq(o, &seq) && seq == 7);
    CHECK(l0_owner_checkpoint(o, 3, "{not json", &seq) == L0_INVALID);
    CHECK(l0_owner_handoff(o, 4, "b", "bye \"now\"", &seq) == L0_OK && seq == 8);
    l0_event_in keyed = {1, (const uint8_t *)"k", 1, NULL, 0};
    CHECK(l0_owner_append(o, &keyed, 1, &seq) == L0_INVALID);
    l0_events out = {0};
    CHECK(l0_owner_read(o, 5, 1 << 20, &out) == L0_OK && out.n == 2 && out.ev[1].seq == 6);
    char *state, *to, *note;
    CHECK(l0_owner_read_checkpoint(o, &seq, &state) == L0_OK && seq == 6 && !strcmp(state, "{\"n\":[1,\"x\"]}"));
    free(state);
    CHECK(l0_owner_last_handoff(o, &seq, &from, &to, &note) == L0_OK && seq == 7 && from == 7 && !strcmp(to, "b") &&
          !strcmp(note, "bye"));
    free(to);
    free(note);
    CHECK(l0_owner_told(o) == L0_OK);
    /* a seq mismatch, then fenced: refused, nothing stored, and said why */
    f->state = 4;
    CHECK(l0_owner_append(o, ev, 1, &seq) == L0_REMOTE && !strcmp(l0_owner_refusal(c, &from), "seq_mismatch") && from == 3);
    f->state = 1;
    CHECK(l0_owner_append(o, ev, 1, &seq) == L0_REFUSED && !strcmp(l0_owner_refusal(c, &from), "fenced") && from == 99);
    /* unknown: no other append till taken over again */
    f->state = 2;
    CHECK(l0_owner_append(o, ev, 1, &seq) == L0_OUTCOME_UNKNOWN);
    f->state = 0;
    CHECK(l0_owner_append(o, ev, 1, &seq) == L0_OUTCOME_UNKNOWN && strstr(l0_errmsg(c), "take over again"));
    f->state = 5;
    CHECK(l0_owner_read(o, 9, 1 << 20, &out) == L0_OK && out.n == 0);
    CHECK(l0_owner_read_checkpoint(o, &seq, &state) == L0_NOT_FOUND);
    CHECK(l0_owner_last_handoff(o, &seq, &from, &to, &note) == L0_NOT_FOUND);
    l0_owner_free(o);
    f->state = 3;
    CHECK(l0_own(c, "o", &o) == L0_REFUSED && !strcmp(l0_owner_refusal(c, NULL), "fenced"));
    CHECK(l0_takeover(c, "", 1, &o) == L0_INVALID);
    l0_events_free(&out);
    l0_close(c);
}

/* an owner's node that fences: refuses (fenced, at f->ahead) every claim below f->ahead, or every
 * claim if f->always, and takes any other; the epochs claimed are recorded */
static action fencing_node(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    REQUIRE(kind == K_OWNER && n >= 4);
    *rk = K_OWNER;
    jdoc d;
    REQUIRE(json_parse((const char *)b + 4, rd32(b), &d));
    uint64_t epoch = 0;
    REQUIRE(json_u64(json_get(&d.root, "epoch"), &epoch));
    if (f->claims < 8) f->claimed[f->claims] = epoch;
    f->claims++;
    char a[160];
    if (f->lose && !f->always && epoch >= f->ahead) {
        f->lose = false;
        f->ahead = epoch + 1; /* the node took it: its fence is the epoch */
        json_free(&d);
        return CLOSE;
    }
    if (f->always || epoch < f->ahead)
        snprintf(a, sizeof a, "{\"is\":\"refused\",\"code\":\"fenced\",\"at\":%llu,\"why\":\"newer\"}",
                 (unsigned long long)f->ahead);
    else
        snprintf(a, sizeof a, "{\"is\":\"claimed\",\"epoch\":%llu,\"len\":0,\"ckpt\":null}", (unsigned long long)epoch);
    owner_answer(out, a, NULL, 0);
    json_free(&d);
    return REPLY;
}

/* Why: a claim is refused below a node's fence, and an owner whose clock ran ahead fenced the
 * nodes past what the clock of the owner after it reads: every claim of the later owner was
 * refused until its clock caught up. Refused fenced at f above the epoch claimed, l0_own claims
 * again, once, at max(clock, f + 1) (the OwnedClockAhead model in crates/models/src/owned.rs,
 * rule past_fence), whoever the fence is of; a second refusal is the answer, and a fence far below
 * the clock is not behind. */
static void own_past_a_fence(void) {
    uint64_t ahead = UINT64_MAX / 2;
    fake *f = fake_new(fencing_node);
    f->ahead = ahead;
    l0_client *c = client_of(&f, 1, 300, 300);
    l0_owner *o = NULL;
    CHECK(l0_own(c, "o", &o) == L0_OK);
    CHECK(f->claims == 2 && f->claimed[0] < ahead && f->claimed[1] == ahead + 1);
    if (o) CHECK(l0_owner_epoch(o) == ahead + 1);
    l0_owner_free(o);
    l0_close(c);
    /* a claim past the fence taken, its answer lost: the retry claims newer than the lost one, or
     * the node refuses it at the lost claim's own epoch and no other owner exists */
    fake *ks[2] = {fake_new(fencing_node), fake_new(fencing_node)};
    for (int i = 0; i < 2; i++) {
        ks[i]->ahead = ahead;
        ks[i]->lose = true;
    }
    c = client_of(ks, 2, 300, 300);
    CHECK(l0_own(c, "o", &o) == L0_OK);
    /* the stream's preferred node took the claims: its first, refused; its second, taken, lost; its third */
    fake *k = ks[0]->claims ? ks[0] : ks[1];
    CHECK(k->claims == 3 && k->claimed[0] < ahead && k->claimed[1] == ahead + 1 && k->claimed[2] > ahead + 1);
    if (o) CHECK(l0_owner_epoch(o) == k->claimed[2]);
    l0_owner_free(o);
    l0_close(c);
    /* a node that fences the second claim too (a newer owner is there): claimed twice, refused */
    fake *g = fake_new(fencing_node);
    g->ahead = UINT64_MAX;
    g->always = true;
    c = client_of(&g, 1, 300, 300);
    CHECK(l0_own(c, "o", &o) == L0_REFUSED && !strcmp(l0_owner_refusal(c, NULL), "fenced") && g->claims == 2);
    l0_close(c);
    /* a fence far below the clock (9) is not behind: claimed once, refused */
    fake *h = fake_new(fencing_node);
    h->ahead = 9;
    h->always = true;
    c = client_of(&h, 1, 300, 300);
    uint64_t at;
    CHECK(l0_own(c, "o", &o) == L0_REFUSED && !strcmp(l0_owner_refusal(c, &at), "fenced") && at == 9 && h->claims == 1);
    l0_close(c);
}

/* A feed of a set of streams: a part on each stream's preferred node, its answers and pushes
 * merged; a change goes to the part its stream was added to; a part's node gone ends the feed. */
static void follows(void) {
    fake *fs[2] = {fake_new(acks_ok), fake_new(acks_ok)};
    l0_client *c = client_of(fs, 2, 300, 300);
    char s0[32], s1[32];
    strcpy(s0, stream_at(c, 0));
    strcpy(s1, stream_at(c, 1));
    size_t len;
    uint8_t *b = one_batch("w", 0, 2, &len);
    buf_put(&fs[1]->push[0], b, len);
    free(b);
    fs[1]->pushes = 1;
    const char *both[] = {s0, s1};
    l0_follow *f;
    REQUIRE(l0_follow_open(c, both, 2, &f) == L0_OK);
    l0_events ev = {0};
    l0_changed ch = {0};
    int got, parts = 0, events = 0;
    for (int k = 0; k < 10 && (parts < 2 || events < 2); k++) {
        if (l0_follow_next(f, 2000, &ev, &ch, &got) != L0_OK) break;
        if (got) {
            parts++;
            CHECK(ch.n_added == 1);
        } else {
            events += (int)ev.n;
        }
    }
    CHECK(parts == 2 && events == 2);
    CHECK(fs[0]->appends == 1 && fs[1]->appends == 1); /* (a part a node, each answered) */
    char **m;
    size_t n;
    CHECK(l0_follow_members(f, &m, &n) == L0_OK && n == 2);
    l0_strings_free(m, n);
    /* a change: s0 out (its part), a new stream in (its preferred node's part) */
    const char *add[] = {"new-one"}, *rem[] = {s0};
    CHECK(l0_follow_change(f, add, 1, rem, 1) == L0_OK);
    for (int k = 0; k < 4; k++)
        if (l0_follow_next(f, 2000, &ev, &ch, &got) == L0_OK && got && ch.n_removed) break;
    CHECK(ch.n_removed == 1 && !strcmp(ch.removed[0], s0));
    CHECK(fs[0]->appends + fs[1]->appends >= 3);
    l0_follow_close(f);
    /* a part's node gone: the feed ends */
    fs[0]->state = 1;
    const char *one[] = {s0};
    REQUIRE(l0_follow_open(c, one, 1, &f) == L0_OK);
    l0_status st;
    while ((st = l0_follow_next(f, 2000, &ev, &ch, &got)) == L0_OK) {
    }
    CHECK(st == L0_IO);
    CHECK(l0_follow_next(f, 10, &ev, &ch, &got) == L0_CLOSED);
    l0_follow_close(f);
    /* an empty set: one part, which a change fills */
    fs[0]->state = 0;
    REQUIRE(l0_follow_open(c, NULL, 0, &f) == L0_OK);
    CHECK(l0_follow_next(f, 2000, &ev, &ch, &got) == L0_OK && got && ch.n_added == 0);
    CHECK(l0_follow_next(f, 50, &ev, &ch, &got) == L0_TIMEOUT);
    l0_follow_close(f);
    l0_changed_free(&ch);
    l0_events_free(&ev);
    l0_close(c);
}

/* Why: a node cut off from its cluster, which its clients still reach, takes each append and
 * answers nothing, or that it does not know, only after its timeout. Appends that begin at it
 * must not each wait that out: the node that took one last takes the next. */
static void appends_go_on_at_the_node_that_took_the_last_one(void) {
    handler cut[2] = {hangs, acks_unknown};
    for (size_t k = 0; k < 2; k++) {
        fake *fs[2] = {fake_new(cut[k]), fake_new(acks_ok)};
        l0_client *c = client_of(fs, 2, 100, 2000);
        char s[32];
        strcpy(s, stream_at(c, 0));
        for (uint64_t i = 0; i < 3; i++) CHECK(l0_append(c, s, "w", 1, i, &EV, 1, L0_CODEC_NONE, 1) == L0_OK);
        CHECK(fs[0]->appends == 1 && fs[1]->appends == 3);
        l0_batch_in b = {s, "a", 1, 0, &EV, 1, L0_OK};
        CHECK(l0_append_many(c, &b, 1, L0_CODEC_NONE, 1) == L0_OK && fs[0]->appends == 1);
        l0_producer *p;
        CHECK(l0_producer_new(c, s, "p", &p) == L0_OK && l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
        CHECK(l0_producer_sync(p) == L0_OK && fs[0]->appends == 1);
        l0_producer_free(p);
        l0_close(c);
    }
}

/* acks, or Unknown once the test sets `state`, or nothing once it sets 2 */
static action acks_until_cut(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    (void)kind, (void)b, (void)n;
    if (f->state == 2) return HANG;
    *rk = K_ACK;
    ack(out, f->state ? 3 : 0);
    return REPLY;
}

#define PUT() CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK && l0_producer_flush(p) == L0_OK)

/* Why: a producer keeps one connection, which a node cut off from its cluster does not close: it
 * must leave it for the node that took its batch, and send nothing back to it. */
static void a_producer_leaves_the_node_that_stops_saying(void) {
    fake *fs[2] = {fake_new(acks_until_cut), fake_new(acks_ok)};
    l0_client *c = client_of(fs, 2, 500, 5000);
    char s[32];
    strcpy(s, stream_at(c, 0));
    l0_producer *p;
    CHECK(l0_producer_new(c, s, "p", &p) == L0_OK);
    PUT();
    CHECK(l0_producer_sync(p) == L0_OK);
    fs[0]->state = 1;
    PUT();
    PUT();
    CHECK(l0_producer_sync(p) == L0_OK && fs[0]->appends == 3 && fs[1]->appends == 2);
    for (int i = 0; i < 2; i++) {
        PUT();
        CHECK(l0_producer_sync(p) == L0_OK);
    }
    CHECK(fs[0]->appends == 3 && fs[1]->appends == 4);
    l0_producer_free(p);
    l0_close(c);
}

/* Why: a writer's batches leave in sequence and without waiting for each other: one unanswered
 * append of some other writer must neither move a producer past its own batches in flight nor
 * make it wait for them. */
static void a_healthy_producer_keeps_sending_when_another_append_leaves_its_node(void) {
    fake *fs[2] = {fake_new(acks_until_cut), fake_new(acks_ok)};
    fs[0]->state = 2;
    l0_client *c = client_of(fs, 2, 500, 5000);
    char s[32];
    strcpy(s, stream_at(c, 0));
    l0_producer *p;
    CHECK(l0_producer_new(c, s, "p", &p) == L0_OK);
    PUT();
    CHECK(l0_append(c, s, "w", 1, 0, &EV, 1, L0_CODEC_NONE, 1) == L0_OK && fs[1]->appends == 1);
    PUT();
    nanosleep(&(struct timespec){0, 50000000}, NULL);
    CHECK(fs[0]->appends == 3 && fs[1]->appends == 1);
    CHECK(l0_producer_sync(p) == L0_OK);
    l0_producer_free(p);
    l0_close(c);
}

/* Why: a producer flushing without waiting keeps batches unanswered all along. One its node says
 * it does not know of must not make each later one wait to be settled alone. */
static void a_producer_that_never_waits_is_not_slowed_to_one_at_a_time(void) {
    fake *fs[2] = {fake_new(acks_until_cut), fake_new(acks_ok)};
    fs[0]->state = 1;
    l0_client *c = client_of(fs, 2, 500, 5000);
    char s[32];
    strcpy(s, stream_at(c, 0));
    l0_producer *p;
    CHECK(l0_producer_new(c, s, "p", &p) == L0_OK);
    for (int i = 0; i < 200; i++) PUT();
    nanosleep(&(struct timespec){0, 200000000}, NULL);
    CHECK(fs[0]->appends == 200);
    CHECK(l0_producer_sync(p) == L0_OK);
    l0_producer_free(p);
    l0_close(c);
}

/* ---- following the leader (clients/ARCHITECTURE.md, R21; crates/models/src/follow.rs) ---- */

static uint64_t ms(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000 + (uint64_t)t.tv_nsec / 1000000;
}
static void pause_ms(long n) { nanosleep(&(struct timespec){n / 1000, n % 1000 * 1000000}, NULL); }

/* A node that says whom it follows, by its `json`. Its `state`, SLOW: it answers its questions and no
 * append; FROZEN: nothing; REFUSES: every append. */
enum { WELL, SLOW, FROZEN, REFUSES };
static action elects(fake *f, uint8_t kind, const uint8_t *b, size_t n, uint8_t *rk, buf *out) {
    if (f->state == FROZEN || (f->state == SLOW && kind != K_CONTROL)) return HANG;
    if (f->state == REFUSES && kind != K_CONTROL) return acks_conflict(f, kind, b, n, rk, out);
    return acks_named(f, kind, b, n, rk, out);
}

/* what node i of fs says from now on: it follows `leader` (NOBODY: no node; SAYS_NOTHING: the field left
 * out) in `term` */
static void says(fake **fs, size_t n, size_t i, int leader, int term) {
    buf j = {0};
    char s[96];
    buf_str(&j, "{\"op\":\"nodes\",\"nodes\":[");
    for (size_t k = 0; k < n; k++) {
        snprintf(s, sizeof s, "%s{\"id\":%zu,\"addr\":\"%s\"}", k ? "," : "", 10 + k, k == i ? "" : fs[k]->addr);
        buf_str(&j, s);
    }
    if (leader == NOBODY) snprintf(s, sizeof s, "],\"follows\":{\"leader\":null,\"term\":%d}}", term);
    else snprintf(s, sizeof s, "],\"follows\":{\"leader\":%d,\"term\":%d}}", 10 + leader, term);
    buf_str(&j, leader == SAYS_NOTHING ? "]}" : s);
    buf_u8(&j, 0);
    pthread_mutex_lock(&fs[i]->mu);
    free((char *)fs[i]->json);
    fs[i]->json = (const char *)j.p;
    pthread_mutex_unlock(&fs[i]->mu);
}
static void state(fake *f, int s) {
    pthread_mutex_lock(&f->mu);
    f->state = s;
    pthread_mutex_unlock(&f->mu);
}

/* A client of three nodes that follow node 0 in term 1, connected to each, and the stream of node 0. */
static l0_client *electing(fake *fs[3], uint32_t rpc_ms, char s[32]) {
    for (size_t i = 0; i < 3; i++) fs[i] = fake_new(elects);
    for (size_t i = 0; i < 3; i++) says(fs, 3, i, 0, 1);
    l0_client *c = client_of(fs, 3, rpc_ms, 5000);
    for (size_t i = 0; i < 3; i++)
        CHECK(l0_append(c, stream_at(c, i), "warm", 1, 0, &EV, 1, L0_CODEC_NONE, 1) == L0_OK);
    for (size_t i = 0; i < 3; i++) fs[i]->appends = fs[i]->asked = 0;
    strcpy(s, stream_at(c, 0));
    return c;
}
/* Node 0 freezes, and the others follow node 1. */
static void elected(fake *fs[3]) {
    says(fs, 3, 1, 1, 2);
    says(fs, 3, 2, 1, 2);
    state(fs[0], FROZEN);
}

/* Why: a home that freezes used to hold an append for the client's timeout, though another node leads
 * by then. It moves, the same bytes, after a question or two to each node, and those after go to the
 * new home at once; a frame of several too. */
static void what_a_frozen_home_left_unanswered_moves(void) {
    for (size_t parts = 1; parts <= 3; parts += 2) {
        fake *fs[3];
        char s[32];
        l0_client *c = electing(fs, 1500, s);
        elected(fs);
        l0_batch_in b[3];
        for (size_t i = 0; i < 3; i++) b[i] = (l0_batch_in){s, "w", 1, i, &EV, 1, L0_IO};
        uint64_t began = ms();
        CHECK(l0_append_many(c, b, parts, L0_CODEC_NONE, 1) == L0_OK);
        CHECK(ms() - began >= 50 && ms() - began < 600);
        CHECK(fs[0]->appends == 1 && fs[1]->appends == 1 && fs[2]->appends == 0);
        CHECK(fs[0]->bodies[0].len == fs[1]->bodies[0].len &&
              !memcmp(fs[0]->bodies[0].p, fs[1]->bodies[0].p, fs[0]->bodies[0].len));
        CHECK(fs[0]->asked <= 2 && fs[1]->asked + fs[2]->asked <= 2);
        began = ms();
        for (uint64_t i = 3; i < 6; i++) CHECK(l0_append(c, s, "w", 1, i, &EV, 1, L0_CODEC_NONE, 1) == L0_OK);
        CHECK(ms() - began < 45 && fs[1]->appends == 4 && fs[0]->appends == 1);
        l0_close(c);
    }
}

/* Why: a producer's batches out at once must not wait out the timeout either: they move in their
 * order, and those it flushes after go to the leader behind them. */
static void a_producers_batches_move_in_their_order(void) {
    fake *fs[3];
    char s[32], w[16];
    l0_client *c = electing(fs, 1500, s);
    /* (a writer whose log is node 0's) */
    for (int i = 0;; i++) {
        char key[48];
        int n = snprintf(key, sizeof key, "%s%c%d", s, 0, i);
        snprintf(w, sizeof w, "%d", i);
        if (l0_xxh3_64(key, (size_t)n) % 3 == 0) break;
    }
    l0_producer *p;
    CHECK(l0_producer_at(c, s, w, 1, 0, &p) == L0_OK);
    PUT();
    CHECK(l0_producer_sync(p) == L0_OK && fs[0]->appends == 1);
    elected(fs);
    uint64_t began = ms();
    for (int i = 0; i < 10; i++) PUT();
    CHECK(l0_producer_sync(p) == L0_OK && ms() - began < 600);
    began = ms();
    for (int i = 0; i < 3; i++) {
        PUT();
        CHECK(l0_producer_sync(p) == L0_OK);
    }
    CHECK(ms() - began < 45);
    CHECK(fs[0]->appends == 11 && fs[1]->appends == 13 && fs[2]->appends == 0);
    for (int i = 0; i < 10; i++)
        CHECK(fs[0]->bodies[i + 1].len == fs[1]->bodies[i].len &&
              !memcmp(fs[0]->bodies[i + 1].p, fs[1]->bodies[i].p, fs[1]->bodies[i].len));
    /* (and again, the new home frozen in its turn, node 0 well) */
    state(fs[0], WELL);
    says(fs, 3, 0, 0, 3);
    says(fs, 3, 2, 0, 3);
    state(fs[1], FROZEN);
    for (int i = 0; i < 4; i++) PUT();
    began = ms();
    CHECK(l0_producer_sync(p) == L0_OK && ms() - began < 900);
    CHECK(fs[0]->appends == 15);
    l0_producer_free(p);
    l0_close(c);
}

/* Why: a slow leader still answers whom it follows: its appends are not sent twice, or a cluster under
 * load would be given more of it. The others are behind, and name another. */
static void a_slow_leader_that_answers_keeps_its_appends(void) {
    fake *fs[3];
    char s[32];
    l0_client *c = electing(fs, 400, s);
    says(fs, 3, 0, 0, 2);
    says(fs, 3, 1, 2, 1);
    says(fs, 3, 2, 2, 1);
    state(fs[0], SLOW);
    uint64_t began = ms();
    CHECK(l0_append(c, s, "w", 1, 0, &EV, 1, L0_CODEC_NONE, 1) == L0_OK);
    CHECK(ms() - began >= 400); /* (its timeout, then the next node, as before) */
    CHECK(fs[0]->appends == 1 && fs[1]->appends == 1 && fs[2]->appends == 0);
    CHECK(fs[0]->asked >= 2 && fs[1]->asked && fs[2]->asked);
    l0_close(c);
}

/* Why: a cluster whose nodes name no leader is used as before: no append moves, however long its node
 * is silent, and it is asked once, not with every append; one slower than that is given, too. */
static void a_cluster_that_names_no_leader_is_asked_once(void) {
    fake *fs[3];
    char s[32];
    l0_client *c = electing(fs, 300, s);
    for (size_t i = 0; i < 3; i++) says(fs, 3, i, SAYS_NOTHING, 0);
    state(fs[0], FROZEN);
    uint64_t began = ms();
    CHECK(l0_append(c, s, "w", 1, 0, &EV, 1, L0_CODEC_NONE, 1) == L0_OK && ms() - began >= 300);
    CHECK(fs[0]->asked == 1 && fs[1]->asked == 1 && fs[2]->asked == 0);
    state(fs[1], FROZEN);
    CHECK(l0_append(c, s, "w", 1, 1, &EV, 1, L0_CODEC_NONE, 1) == L0_OK);
    CHECK(fs[0]->asked == 1 && fs[1]->asked == 1 && fs[2]->asked == 0);
    l0_close(c);
}

/* Why: a refusal says that nothing of the batch is stored: with a copy at the leader it moved to, it is
 * told only once that one is not stored either. */
static void a_refusal_after_a_move_waits_for_the_other_copy(void) {
    for (int stored = 0; stored < 2; stored++) {
        fake *fs[3];
        char s[32];
        l0_client *c = electing(fs, 400, s);
        elected(fs);
        state(fs[1], stored ? SLOW : REFUSES);
        /* (the new home refuses and the old may have it: unknown; or neither says a thing) */
        uint64_t began = ms();
        l0_status st = l0_append(c, s, "w", 1, 0, &EV, 1, L0_CODEC_NONE, 1);
        if (stored) CHECK(st == L0_OK && fs[2]->appends == 1);
        else CHECK(st == L0_OUTCOME_UNKNOWN && ms() - began >= 390 && fs[2]->appends == 0);
        l0_close(c);
    }
}

/* Why: a node behind names the frozen node still, and would send every append back to it: it is no home
 * until it has said something since (rule heard). */
static void a_node_left_silent_is_no_home_until_it_speaks(void) {
    fake *fs[3];
    char s[32];
    l0_client *c = electing(fs, 400, s);
    elected(fs);
    CHECK(l0_append(c, s, "w", 1, 0, &EV, 1, L0_CODEC_NONE, 1) == L0_OK && fs[0]->appends == 1);
    state(fs[1], FROZEN); /* (the new home, and the third names the old one) */
    says(fs, 3, 2, 0, 3);
    CHECK(l0_append(c, s, "w", 1, 1, &EV, 1, L0_CODEC_NONE, 1) == L0_OK);
    CHECK(fs[0]->appends == 1 && fs[2]->appends == 1);
    /* (it speaks again, asked whom it follows: the home of the appends of a third that froze) */
    state(fs[0], WELL);
    says(fs, 3, 0, 0, 3);
    state(fs[2], FROZEN);
    uint64_t began = ms();
    CHECK(l0_append(c, s, "w", 1, 2, &EV, 1, L0_CODEC_NONE, 1) == L0_OK && ms() - began < 300);
    CHECK(fs[0]->appends == 2 && fs[1]->appends == 2);
    l0_close(c);
}

int main(void) {
    what_a_frozen_home_left_unanswered_moves();
    a_producers_batches_move_in_their_order();
    a_slow_leader_that_answers_keeps_its_appends();
    a_cluster_that_names_no_leader_is_asked_once();
    a_refusal_after_a_move_waits_for_the_other_copy();
    a_node_left_silent_is_no_home_until_it_speaks();
    a_producer_that_never_waits_is_not_slowed_to_one_at_a_time();
    a_producer_leaves_the_node_that_stops_saying();
    a_healthy_producer_keeps_sending_when_another_append_leaves_its_node();
    connect_and_hello();
    appends_go_on_at_the_node_that_took_the_last_one();
    follows();
    owners();
    own_past_a_fence();
    append_retries();
    append_many();
    producers();
    producer_fenced();
    producer_refused_in_a_flush();
    producer_sync_tells_its_flush_refusal();
    consumers();
    start_refused();
    tails();
    streams();
    if (check_failed) return 1;
    printf("test_client: ok\n");
    return 0;
}
