/* The client: a connection a node, opened on first use and dropped on any failure; every
 * request synchronous, each to its deadline. What each call does mirrors the Go SDK's
 * (clients/go/client.go), which mirrors the Rust SDK's: the comments name the function. */
#include "internal.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#ifdef LEADER0_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

#define RPC_TIMEOUT_MS 1500u
#define APPEND_DEADLINE_MS 30000u
#define NODES_AGE_MS 10000u
#define MAX_BATCH_EVENTS 4096u
#define MAX_PRODUCER_BYTES (1u << 20)
/* the batches a producer keeps waiting for their acks, and their bytes (Go's MaxInFlight) */
#define MAX_IN_FLIGHT 128u
#define MAX_IN_FLIGHT_BYTES (8u * MAX_PRODUCER_BYTES)
/* the nodes an append is on its way to at once, at most: past that it moves no more */
#define LANES 4u

typedef struct conn {
    int fd;
#ifdef LEADER0_TLS
    SSL *ssl;
#endif
    uint64_t next_id;
    uint64_t serial, heard; /* which of the client's it is, and the frames it said */
} conn;

struct l0_client {
    char **addrs;
    size_t n;
    char *token;
    uint32_t rpc_ms, append_ms;
    char *ca_file, *server_name;
    conn **links;
    /* for each node as a preferred one: the node that took an append in its place, till when */
    struct detour {
        size_t node;
        uint64_t until;
    } *detours;
    /* following the leader (hear): for each node, the one its appends moved to (1 + its index; 0:
     * none), the connection left there then and how much that had said; the question it was asked
     * last, and on which connection; and till when it is not dialled for one */
    struct peer {
        size_t moved;
        uint64_t left, heard;
        uint64_t question, on;
        uint64_t undialled;
    } *peers;
    asking ask;
    bool asks;           /* a round of it is under way, since `began` */
    uint64_t began;
    uint64_t leaderless; /* till when no node is asked: none names a leader */
    uint64_t serial;     /* the connections dialled */
    struct pollfd *polled;
    conn **waited;
    char err[512];
    /* the last refusal of an owner: its code and the number it names */
    char refusal[32];
    uint64_t refusal_at;
#ifdef LEADER0_TLS
    SSL_CTX *tls;
#endif
};

void seterr(l0_client *c, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(c->err, sizeof c->err, fmt, ap);
    va_end(ap);
}

const char *l0_errmsg(const l0_client *c) { return c ? c->err : "no client"; }

static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

static char *dupstr(const char *s) { return s ? strdup(s) : NULL; }

/* ---- addresses ---- */

/* "tcp://host:port" or "tls://host:port" ([v6]:port too): host and port into h and p */
static bool split_addr(const char *a, bool *tls, char *h, size_t hn, char *p, size_t pn) {
    if (strncmp(a, "tcp://", 6) == 0) *tls = false;
    else if (strncmp(a, "tls://", 6) == 0) *tls = true;
    else return false;
    a += 6;
    const char *colon = strrchr(a, ':');
    if (!colon || colon == a || !colon[1]) return false;
    const char *hs = a, *he = colon;
    if (*hs == '[') {
        if (he[-1] != ']') return false;
        hs++;
        he--;
    }
    size_t l = (size_t)(he - hs);
    if (l == 0 || l >= hn || strlen(colon + 1) >= pn) return false;
    for (const char *q = colon + 1; *q; q++)
        if (*q < '0' || *q > '9') return false;
    memcpy(h, hs, l);
    h[l] = 0;
    strcpy(p, colon + 1);
    return true;
}

size_t l0_preferred(const l0_client *c, const char *stream) {
    return (size_t)(l0_xxh3_64(stream, strlen(stream)) % c->n);
}

l0_status l0_connect(const char *const *nodes, size_t n, const char *token, const l0_options *opts,
                     l0_client **out) {
    *out = NULL;
    if (!nodes || n == 0 || !token) return L0_INVALID;
    for (size_t i = 0; i < n; i++) {
        char h[256], p[16];
        bool tls;
        if (!nodes[i] || !split_addr(nodes[i], &tls, h, sizeof h, p, sizeof p)) return L0_INVALID;
#ifndef LEADER0_TLS
        if (tls) return L0_UNSUPPORTED;
#endif
    }
    l0_client *c = calloc(1, sizeof *c);
    if (!c) return L0_NOMEM;
    c->n = n;
    c->addrs = calloc(n, sizeof *c->addrs);
    c->links = calloc(n, sizeof *c->links);
    c->detours = calloc(n, sizeof *c->detours);
    c->peers = calloc(n, sizeof *c->peers);
    c->polled = calloc(n + LANES, sizeof *c->polled);
    c->waited = calloc(n + LANES, sizeof *c->waited);
    c->token = dupstr(token);
    c->rpc_ms = opts && opts->rpc_timeout_ms ? opts->rpc_timeout_ms : RPC_TIMEOUT_MS;
    c->append_ms = opts && opts->append_deadline_ms ? opts->append_deadline_ms : APPEND_DEADLINE_MS;
    if (opts) {
        c->ca_file = dupstr(opts->ca_file);
        c->server_name = dupstr(opts->server_name);
    }
    bool ok = c->addrs && c->links && c->detours && c->peers && c->polled && c->waited && c->token && (!opts || !opts->ca_file || c->ca_file) &&
              (!opts || !opts->server_name || c->server_name);
    for (size_t i = 0; ok && i < n; i++) ok = (c->addrs[i] = strdup(nodes[i])) != NULL;
    if (!ok) {
        l0_close(c);
        return L0_NOMEM;
    }
    *out = c;
    return L0_OK;
}

/* ---- connections ---- */

static void conn_free(conn *k) {
    if (!k) return;
#ifdef LEADER0_TLS
    if (k->ssl) SSL_free(k->ssl);
#endif
    if (k->fd >= 0) close(k->fd);
    free(k);
}

void l0_close(l0_client *c) {
    if (!c) return;
    for (size_t i = 0; i < c->n; i++) {
        if (c->links) conn_free(c->links[i]);
        if (c->addrs) free(c->addrs[i]);
    }
    free(c->links);
    free(c->detours);
    free(c->peers);
    free(c->polled);
    free(c->waited);
    free(c->addrs);
    free(c->token);
    free(c->ca_file);
    free(c->server_name);
#ifdef LEADER0_TLS
    if (c->tls) SSL_CTX_free(c->tls);
#endif
    free(c);
}

/* waits for fd to be ready for `ev` until the deadline: L0_OK, L0_TIMEOUT or L0_IO */
static l0_status wait_fd(int fd, short ev, uint64_t deadline) {
    for (;;) {
        uint64_t now = now_ms();
        if (now >= deadline) return L0_TIMEOUT;
        struct pollfd p = {fd, ev, 0};
        uint64_t left = deadline - now;
        int r = poll(&p, 1, left > 60000 ? 60000 : (int)left);
        if (r > 0) return (p.revents & (ev | POLLHUP | POLLERR)) ? L0_OK : L0_IO;
        if (r < 0 && errno != EINTR) return L0_IO;
    }
}

static l0_status io_write(conn *k, const uint8_t *p, size_t n, uint64_t deadline) {
    while (n > 0) {
        ssize_t w;
        short ev = POLLOUT;
#ifdef LEADER0_TLS
        if (k->ssl) {
            int r = SSL_write(k->ssl, p, n > 1u << 30 ? 1 << 30 : (int)n);
            if (r > 0) {
                w = r;
            } else {
                int e = SSL_get_error(k->ssl, r);
                if (e == SSL_ERROR_WANT_READ) ev = POLLIN;
                else if (e != SSL_ERROR_WANT_WRITE) return L0_IO;
                l0_status st = wait_fd(k->fd, ev, deadline);
                if (st) return st;
                continue;
            }
        } else
#endif
        {
            w = send(k->fd, p, n, MSG_NOSIGNAL);
            if (w < 0) {
                if (errno == EINTR) continue;
                if (errno != EAGAIN && errno != EWOULDBLOCK) return L0_IO;
                l0_status st = wait_fd(k->fd, ev, deadline);
                if (st) return st;
                continue;
            }
        }
        p += w;
        n -= (size_t)w;
    }
    return L0_OK;
}

static l0_status io_read(conn *k, uint8_t *p, size_t n, uint64_t deadline) {
    while (n > 0) {
        ssize_t r;
        short ev = POLLIN;
#ifdef LEADER0_TLS
        if (k->ssl) {
            int x = SSL_read(k->ssl, p, n > 1u << 30 ? 1 << 30 : (int)n);
            if (x > 0) {
                r = x;
            } else {
                int e = SSL_get_error(k->ssl, x);
                if (e == SSL_ERROR_WANT_WRITE) ev = POLLOUT;
                else if (e != SSL_ERROR_WANT_READ) return L0_IO;
                l0_status st = wait_fd(k->fd, ev, deadline);
                if (st) return st;
                continue;
            }
        } else
#endif
        {
            r = recv(k->fd, p, n, 0);
            if (r == 0) return L0_IO;
            if (r < 0) {
                if (errno == EINTR) continue;
                if (errno != EAGAIN && errno != EWOULDBLOCK) return L0_IO;
                l0_status st = wait_fd(k->fd, ev, deadline);
                if (st) return st;
                continue;
            }
        }
        p += r;
        n -= (size_t)r;
    }
    return L0_OK;
}

/* whether a read would find bytes now (or the connection's end) */
static bool readable(conn *k) {
#ifdef LEADER0_TLS
    if (k->ssl && SSL_pending(k->ssl) > 0) return true;
#endif
    struct pollfd p = {k->fd, POLLIN, 0};
    return poll(&p, 1, 0) > 0;
}

static l0_status send_frame(conn *k, uint8_t kind, uint64_t id, const uint8_t *body, size_t n, uint64_t deadline) {
    buf f = {0};
    frame_encode(&f, kind, id, body, n);
    if (f.oom) return L0_NOMEM;
    l0_status st = io_write(k, f.p, f.len, deadline);
    buf_free(&f);
    return st;
}

static l0_status read_frame(conn *k, uint8_t *kind, uint64_t *id, buf *body, uint64_t deadline) {
    uint8_t h[13];
    uint32_t n;
    l0_status st = io_read(k, h, 13, deadline);
    if (st) return st;
    if ((st = frame_header(h, kind, id, &n))) return st;
    body->len = 0;
    if (!buf_reserve(body, n ? n : 1)) return L0_NOMEM;
    if ((st = io_read(k, body->p, n, deadline))) return st;
    body->len = n;
    k->heard++;
    return L0_OK;
}

#ifdef LEADER0_TLS
static l0_status tls_ctx(l0_client *c) {
    if (c->tls) return L0_OK;
    SSL_CTX *x = SSL_CTX_new(TLS_client_method());
    if (!x) return L0_NOMEM;
    SSL_CTX_set_min_proto_version(x, TLS1_2_VERSION);
    SSL_CTX_set_verify(x, SSL_VERIFY_PEER, NULL);
    int ok = c->ca_file ? SSL_CTX_load_verify_locations(x, c->ca_file, NULL) : SSL_CTX_set_default_verify_paths(x);
    if (ok != 1) {
        seterr(c, "leader0: TLS: cannot load the CA file %s", c->ca_file ? c->ca_file : "(system)");
        SSL_CTX_free(x);
        return L0_INVALID;
    }
    c->tls = x;
    return L0_OK;
}
#endif

/* Opens addr and says hello (`dial`): the node answers an accepted hello with an Ack of its
 * peer protocol, and closes the connection otherwise. */
static l0_status dial(l0_client *c, size_t i, uint64_t deadline, conn **out) {
    char host[256], port[16];
    bool tls = false;
    *out = NULL;
    split_addr(c->addrs[i], &tls, host, sizeof host, port, sizeof port);
    struct addrinfo hints = {0}, *res = NULL;
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    int gai = getaddrinfo(host, port, &hints, &res);
    if (gai) {
        seterr(c, "leader0: %s: %s", c->addrs[i], gai_strerror(gai));
        return L0_IO;
    }
    conn *k = calloc(1, sizeof *k);
    if (!k) {
        freeaddrinfo(res);
        return L0_NOMEM;
    }
    k->fd = -1;
    k->next_id = 1;
    k->serial = ++c->serial;
    l0_status st = L0_IO;
    for (struct addrinfo *a = res; a; a = a->ai_next) {
        int fd = socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC | SOCK_NONBLOCK, a->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, a->ai_addr, a->ai_addrlen) == 0 || errno == EINPROGRESS) {
            st = wait_fd(fd, POLLOUT, deadline);
            int e = 0;
            socklen_t el = sizeof e;
            if (st == L0_OK && (getsockopt(fd, SOL_SOCKET, SO_ERROR, &e, &el) || e)) st = L0_IO;
            if (st == L0_OK) {
                k->fd = fd;
                break;
            }
        }
        close(fd);
    }
    freeaddrinfo(res);
    if (k->fd < 0) {
        seterr(c, "leader0: cannot connect to %s%s", c->addrs[i], st == L0_TIMEOUT ? ": no answer in time" : "");
        conn_free(k);
        return st == L0_TIMEOUT ? L0_TIMEOUT : L0_IO;
    }
    int one = 1;
    setsockopt(k->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    if (tls) {
#ifdef LEADER0_TLS
        if ((st = tls_ctx(c)) || !(k->ssl = SSL_new(c->tls))) {
            conn_free(k);
            return st ? st : L0_NOMEM;
        }
        const char *name = c->server_name ? c->server_name : host;
        SSL_set_fd(k->ssl, k->fd);
        SSL_set_tlsext_host_name(k->ssl, name);
        X509_VERIFY_PARAM *vp = SSL_get0_param(k->ssl);
        if (!X509_VERIFY_PARAM_set1_ip_asc(vp, name)) SSL_set1_host(k->ssl, name);
        for (;;) {
            int r = SSL_connect(k->ssl);
            if (r == 1) break;
            int e = SSL_get_error(k->ssl, r);
            short ev = e == SSL_ERROR_WANT_READ ? POLLIN : e == SSL_ERROR_WANT_WRITE ? POLLOUT : 0;
            if (!ev || (st = wait_fd(k->fd, ev, deadline))) {
                long v = SSL_get_verify_result(k->ssl);
                seterr(c, "leader0: TLS to %s: %s", c->addrs[i],
                       v != X509_V_OK ? X509_verify_cert_error_string(v) : "handshake failed");
                conn_free(k);
                return ev ? st : L0_IO;
            }
        }
#else
        conn_free(k);
        return L0_UNSUPPORTED;
#endif
    }
    buf hello = {0}, ans = {0};
    ctl_hello(&hello, c->token);
    uint8_t kind;
    uint64_t id;
    st = hello.oom ? L0_NOMEM : send_frame(k, K_HELLO, k->next_id++, hello.p, hello.len, deadline);
    if (!st) st = read_frame(k, &kind, &id, &ans, deadline);
    buf_free(&hello);
    if (st) {
        seterr(c, "leader0: hello to %s: %s (a token the node does not take closes the connection)",
               c->addrs[i], st == L0_TIMEOUT ? "no answer in time" : "connection closed");
    } else if (kind == K_ERROR) {
        seterr(c, "leader0: hello to %s refused: %.*s", c->addrs[i], (int)ans.len, (const char *)ans.p);
        st = L0_REMOTE;
    } else {
        uint32_t proto = kind == K_ACK && ans.len >= 4 ? rd32(ans.p) : 0;
        if (proto < OLDEST_PEER_PROTOCOL) {
            seterr(c, "leader0: an older node: %s: a node of peer protocol %u (0: its hello answer says none): this client speaks %u",
                   c->addrs[i], proto, PEER_PROTOCOL);
            st = L0_OLD_PROTOCOL;
        }
    }
    buf_free(&ans);
    if (st) {
        conn_free(k);
        return st;
    }
    *out = k;
    return L0_OK;
}

static bool answers_question(l0_client *c, const conn *k, uint8_t kind, uint64_t id, const buf *ans);

static void drop(l0_client *c, size_t i) {
    conn_free(c->links[i]);
    c->links[i] = NULL;
}

/* One request to node i and its answer (`Client.call`); on any failure the link is dropped, so a
 * hung connection is not reused. *sent: whether the request may have reached the node. */
static l0_status call(l0_client *c, size_t i, uint8_t kind, const uint8_t *body, size_t n, uint8_t *rkind,
                      buf *resp, bool *sent) {
    uint64_t deadline = now_ms() + c->rpc_ms;
    *sent = false;
    l0_status st;
    if (!c->links[i] && (st = dial(c, i, deadline, &c->links[i]))) return st;
    conn *k = c->links[i];
    uint64_t id = k->next_id++, got;
    *sent = true;
    if ((st = send_frame(k, kind, id, body, n, deadline))) goto fail;
    do {
        if ((st = read_frame(k, rkind, &got, resp, deadline))) goto fail;
        /* (an answer to a request given up on before, or to a question no append waits for now) */
        if (got != id) answers_question(c, k, *rkind, got, resp);
    } while (got != id);
    if (*rkind == K_ERROR) {
        seterr(c, "leader0: remote error from %s: %.*s", c->addrs[i], (int)resp->len, (const char *)resp->p);
        return L0_REMOTE;
    }
    return L0_OK;
fail:
    seterr(c, "leader0: %s: %s", c->addrs[i], st == L0_TIMEOUT ? "no answer in time" : "connection closed");
    drop(c, i);
    return st;
}

/* A control request to the first node that answers, from `start` round-robin (`Client.control`). */
static l0_status control(l0_client *c, size_t start, const buf *req, jdoc *out, size_t *node) {
    l0_status st = L0_IO;
    buf resp = {0};
    if (req->oom) return L0_NOMEM;
    for (size_t k = 0; k < c->n; k++) {
        size_t i = (start + k) % c->n;
        uint8_t kind;
        bool sent;
        if ((st = call(c, i, K_CONTROL, req->p, req->len, &kind, &resp, &sent))) continue;
        if (kind != K_CONTROL_RESP || !json_parse((const char *)resp.p, resp.len, out)) {
            seterr(c, "leader0: %s: an answer that does not read (frame kind %u)", c->addrs[i], kind);
            st = L0_PROTOCOL;
            continue;
        }
        if (node) *node = i;
        buf_free(&resp);
        return L0_OK;
    }
    buf_free(&resp);
    return st;
}

static const char *op_of(const jdoc *d) { return json_str(json_get(&d->root, "op")); }

/* ---- appends ---- */

/* An append's attempts so far (`tries`): whether one may have stored it, and whether it is
 * settled. */
typedef struct tries {
    unsigned attempt;
    bool unknown;
    bool expired; /* not settled by its deadline: its bytes may be sent again */
    uint8_t refusal; /* the ack status that refused it (2 Conflict, 4 Rejected), 0 if none */
} tries;

/* Takes an ack, its status (of either layout) and copies: true if it settles the append, its
 * outcome in *out. */
static bool settle_ack(l0_client *c, tries *t, const uint8_t ack[2], l0_status *out) {
    uint8_t status = ack[0] & (uint8_t)~ACK_BY_ID;
    switch (status) {
    case 0: /* Ok */
    case 1: /* Duplicate */
        *out = L0_OK;
        return true;
    case 2: /* Conflict */
    case 4: /* Rejected: none of it stored, unless an attempt before may have stored it */
        t->refusal = status;
        seterr(c, "leader0: append refused (status %u)%s", status,
               t->unknown ? " after an attempt whose outcome was unknown" : "");
        *out = t->unknown ? L0_OUTCOME_UNKNOWN : L0_REFUSED;
        return true;
    default: /* Unknown: fewer copies than asked; retry */
        seterr(c, "leader0: append outcome unknown (status %u, %u copies)", status, ack[1]);
        t->unknown = true;
        return false;
    }
}

/* Takes what became of an attempt: true if it settles the append, its outcome in *out. st: the node
 * could not be dialled, and was sent nothing. */
static bool settle(l0_client *c, tries *t, l0_status st, const outcome *o, l0_status *out) {
    if (st == L0_OLD_PROTOCOL) { /* a deployment to fix */
        *out = t->unknown ? L0_OUTCOME_UNKNOWN : st;
        return true;
    }
    if (st) return false;
    t->unknown = t->unknown || o->doubt;
    if (o->ack[0] == ACK_NONE || o->ack[0] == ACK_BAD) return false; /* (the message is set) */
    return settle_ack(c, t, o->ack, out);
}

static void backoff(unsigned round, uint64_t deadline) {
    unsigned shift = round > 1 ? round - 1 : 0;
    uint64_t d = 25u << (shift > 6 ? 6 : shift);
    if (d > 1000) d = 1000;
    d = d / 2 + (uint64_t)rand() % (d / 2 + 1);
    uint64_t now = now_ms();
    if (now + d > deadline) d = deadline > now ? deadline - now : 0;
    struct timespec ts = {(time_t)(d / 1000), (long)(d % 1000) * 1000000};
    while (nanosleep(&ts, &ts) && errno == EINTR) {
    }
}

/* ---- following the leader (follow.c) ---- */

/* how long a node that is asked whom it follows is given to be dialled (the append that waits is not
 * read meanwhile), and how long one that could not be is not dialled for it again */
#define ASK_DIAL_MS 100u
#define ASK_UNDIALLED_MS 1000u

/* The node whose appends go first where node i was the first to try: i, or the leader they moved to
 * (a move makes its target its own home, so the way ends). */
static size_t home_of(const l0_client *c, size_t i) {
    while (c->peers[i].moved) i = c->peers[i].moved - 1;
    return i;
}

/* Whether the client moved off node i, which has said nothing since: it is no home until then (rule
 * heard). One whose connection went is dialled first, and its hello heard. */
static bool left_silent(const l0_client *c, size_t i) {
    const conn *k = c->links[i];
    return k && c->peers[i].left == k->serial && c->peers[i].heard == k->heard;
}

/* Node `to` is the home of every writer whose home node i was, from now on. */
static void moved(l0_client *c, size_t i, size_t to) {
    const conn *k = c->links[i];
    c->peers[to].left = 0;
    c->peers[to].moved = 0;
    if (i != to) {
        c->peers[i].left = k ? k->serial : 0;
        c->peers[i].heard = k ? k->heard : 0;
        c->peers[i].moved = to + 1;
    }
    c->asks = false;
}

/* when an append of n bytes sent now is late (leader0's rpc::deadline) */
static uint64_t late_at(size_t n) { return now_ms() + FOLLOW_LATE_MS + n / 4000; }

/* Whether frame `id` of k answers a question whom its node follows: then it is taken, though the
 * append it was asked for is settled (or a cluster that names no leader, slower than LATE, would be
 * asked with every append). */
static bool answers_question(l0_client *c, const conn *k, uint8_t kind, uint64_t id, const buf *ans) {
    for (size_t i = 0; i < c->n; i++) {
        struct peer *p = &c->peers[i];
        if (!p->question || p->question != id || p->on != k->serial) continue;
        p->question = 0;
        /* (an answer that says nothing of a leader, a refusal too, leaves the field out) */
        follow_said s = {SAYS_NOTHING, 0};
        jdoc d;
        if (kind == K_CONTROL_RESP && json_parse((const char *)ans->p, ans->len, &d)) {
            s = follows_of(&d, i, c->addrs, c->n);
            json_free(&d);
        }
        asking_said(&c->ask, i, true, s);
        if (!c->asks && asking_leaderless(&c->ask)) c->leaderless = now_ms() + FOLLOW_LEADERLESS_MS;
        return true;
    }
    return false;
}

/* The questions on k, which is gone, have no answer. */
static void unanswered(l0_client *c, const conn *k) {
    for (size_t i = 0; i < c->n; i++) {
        if (!c->peers[i].question || c->peers[i].on != k->serial) continue;
        c->peers[i].question = 0;
        asking_said(&c->ask, i, false, (follow_said){SAYS_NOTHING, 0});
    }
}

/* A round of asking: the home, on the connection its appends wait on, and one other. */
static void ask_round(l0_client *c, conn *home, const char *stream, int64_t now, int64_t late) {
    char why[sizeof c->err];
    memcpy(why, c->err, sizeof why);
    buf q = {0};
    ctl_stream(&q, "nodes", stream);
    size_t who[2], n = asking_next(&c->ask, now, late, who);
    for (size_t j = 0; j < n; j++) {
        size_t i = who[j];
        bool at_home = i == c->ask.home;
        struct peer *p = &c->peers[i];
        conn *k = at_home ? home : c->links[i];
        if (!at_home && !k && now_ms() >= p->undialled) {
            if (dial(c, i, now_ms() + ASK_DIAL_MS, &c->links[i])) p->undialled = now_ms() + ASK_UNDIALLED_MS;
            k = c->links[i];
        }
        /* (one that takes no more bytes does not answer: some of a frame would spoil the rest) */
        struct pollfd w = {k ? k->fd : -1, POLLOUT, 0};
        uint64_t id = k ? k->next_id++ : 0;
        if (!k || q.oom || poll(&w, 1, 0) <= 0 ||
            send_frame(k, K_CONTROL, id, q.p, q.len, now_ms() + ASK_DIAL_MS)) {
            asking_said(&c->ask, i, false, (follow_said){SAYS_NOTHING, 0});
            continue;
        }
        p->question = id;
        p->on = k->serial;
    }
    buf_free(&q);
    memcpy(c->err, why, sizeof why);
}

/* an attempt of what is waited for: the node, its connection (NULL: over), the request's id where it
 * is one, and till when it is given */
typedef struct lane {
    size_t node;
    conn *k;
    uint64_t id, deadline;
} lane;

typedef enum {
    H_FRAME, /* a frame of lane *at */
    H_LOST,  /* the connection of lane *at is gone */
    H_TIME,  /* lane *at's time is over */
    H_MOVE   /* the home is to be node *at (moved, or not_moved) */
} heard;

/* Waits for a frame on the lanes, the appends' home being lane h, their oldest late at `late`: from
 * then on it asks the home and the others whom they follow, a round at a time (asking), until the
 * home answers or another names the leader to move to. A frame begun is read whole. */
static heard hear(l0_client *c, const lane *l, size_t nl, size_t h, const char *stream, uint64_t late, size_t *at,
                  uint8_t *kind, uint64_t *id, buf *ans) {
    /* (what is there already is read before anything is late) */
    for (uint64_t wake = 0;;) {
        size_t n = 0, lanes;
        for (size_t i = 0; i < nl; i++)
            if (l[i].k) c->waited[n++] = l[i].k;
        lanes = n;
        for (size_t i = 0; i < c->n; i++) {
            conn *k = c->links[i];
            bool in = !k || !c->peers[i].question || c->peers[i].on != k->serial;
            for (size_t x = 0; x < lanes && !in; x++) in = c->waited[x] == k;
            if (!in) c->waited[n++] = k;
        }
        bool pending = false;
        for (size_t x = 0; x < n; x++) {
            c->polled[x] = (struct pollfd){c->waited[x]->fd, POLLIN, 0};
#ifdef LEADER0_TLS
            pending = pending || (c->waited[x]->ssl && SSL_pending(c->waited[x]->ssl) > 0);
#endif
        }
        uint64_t now = now_ms();
        poll(c->polled, (nfds_t)n, pending || wake <= now ? 0 : wake - now > 60000 ? 60000 : (int)(wake - now));
        size_t x = 0;
        while (x < n && !readable(c->waited[x])) x++;
        if (x < n) {
            conn *k = c->waited[x];
            l0_status st = read_frame(k, kind, id, ans, now_ms() + c->rpc_ms);
            if (!st && (answers_question(c, k, *kind, *id, ans) || x >= lanes)) continue;
            if (x < lanes) {
                for (*at = 0; l[*at].k != k; ++*at) {
                }
                if (st) unanswered(c, k);
                return st ? H_LOST : H_FRAME;
            }
            unanswered(c, k);
            for (size_t i = 0; i < c->n; i++)
                if (c->links[i] == k) {
                    drop(c, i);
                    break;
                }
            continue;
        }
        now = now_ms();
        wake = UINT64_MAX;
        for (size_t i = 0; i < nl; i++) {
            if (!l[i].k) continue;
            if (now >= l[i].deadline) {
                *at = i;
                return H_TIME;
            }
            if (l[i].deadline < wake) wake = l[i].deadline;
        }
        if (c->n < 2) continue;
        if (!c->asks) {
            uint64_t due = late > c->leaderless ? late : c->leaderless;
            if (now < due) {
                if (due < wake) wake = due;
                continue;
            }
            asking_init(&c->ask, c->n, l[h].node);
            for (size_t i = 0; i < c->n; i++) c->peers[i].question = 0;
            c->asks = true;
            c->began = now;
        }
        int64_t ms = (int64_t)(now - c->began), to = asking_to(&c->ask, ms);
        if (to >= 0 && !left_silent(c, (size_t)to)) {
            *at = (size_t)to;
            return H_MOVE;
        }
        if (ms >= c->ask.round) {
            /* (a whole round, so that whose answer comes first is no matter) */
            if (asking_leaderless(&c->ask)) {
                c->leaderless = now + FOLLOW_LEADERLESS_MS;
                c->asks = false;
            } else {
                ask_round(c, l[h].k, stream, ms, (int64_t)late - (int64_t)c->began);
            }
            wake = 0;
            continue;
        }
        uint64_t due = c->began + (uint64_t)asking_wake(&c->ask, ms);
        if (due < wake) wake = due;
    }
}

/* The node named cannot be reached: the home stays, unless one is named in a round to come. */
static void not_moved(l0_client *c) { c->ask.named.leader = NOBODY; }

/* Sends a frame of `parts` appends to node *node, and to the leader they move to if it stops
 * answering: the same bytes, beside the attempts that are out. What became of each in o; *node: whose
 * answer it is. Else why the node could not be dialled: it was sent nothing. */
static l0_status append_call(l0_client *c, size_t *node, uint8_t kind, const uint8_t *body, size_t n, outcome *o,
                             size_t parts) {
    size_t i = left_silent(c, *node) ? home_of(c, *node) : *node, nl = 0, home = 0, at = 0;
    lane l[LANES];
    char stream[MAX_NAME + 1];
    buf ans = {0};
    l0_status st;
    *node = i;
    memset(o, 0, parts * sizeof *o);
    stream_of(kind, body, n, stream);
    c->asks = false;
    uint64_t late = 0, id;
    if (!c->links[i] && (st = dial(c, i, now_ms() + c->rpc_ms, &c->links[i]))) return st;
    for (bool send = true, done = false; !done;) {
        uint8_t rkind = 0;
        heard was = H_LOST;
        if (send) { /* to node i, its home from now on */
            send = false;
            l[nl] = (lane){i, c->links[i], c->links[i]->next_id++, now_ms() + c->rpc_ms};
            at = home = nl++;
            for (size_t j = 0; j < parts; j++)
                if (!o[j].done) o[j].out |= (uint8_t)(1u << at);
            st = send_frame(l[at].k, kind, l[at].id, body, n, l[at].deadline);
            late = late_at(n);
            if (!st) continue;
            if (st == L0_TIMEOUT) was = H_TIME;
        } else {
            was = hear(c, l, nl, home, stream, late, &at, &rkind, &id, &ans);
        }
        if (was == H_MOVE) {
            size_t to = at, x = 0;
            while (x < nl && !(l[x].k && l[x].node == to)) x++;
            if (x < nl) { /* (it is on its way there already) */
                home = x;
                late = late_at(n);
                moved(c, i, to);
                i = to;
            } else if (nl < LANES && (c->links[to] || !dial(c, to, now_ms() + FOLLOW_SELDOM_MS, &c->links[to])) &&
                       !left_silent(c, to)) {
                moved(c, i, to);
                i = to;
                send = true;
            } else {
                not_moved(c);
            }
            continue;
        }
        const uint8_t *ack = NULL;
        size_t alen = 0;
        uint8_t bad[2] = {ACK_BAD, 0};
        if (was == H_FRAME) {
            if (id != l[at].id) continue; /* (an answer to a request given up on before) */
            if (rkind == K_ERROR) {
                seterr(c, "leader0: remote error from %s: %.*s", c->addrs[l[at].node], (int)ans.len, (const char *)ans.p);
            } else if (parts > 1 && (rkind != K_ACK || !acks_split(ans.p, ans.len, parts))) {
                seterr(c, "leader0: %zu bytes of acks for %zu appends", ans.len, parts);
            } else if (parts == 1 && (rkind != K_ACK || !ans.len || ack_len(ans.p, ans.len) != ans.len)) {
                seterr(c, "leader0: bad ack (kind %u, %zu bytes)", rkind, ans.len);
                ack = bad;
            } else {
                ack = ans.p;
            }
        } else {
            seterr(c, "leader0: %s: %s", c->addrs[l[at].node], was == H_TIME ? "no answer in time" : "connection closed");
            unanswered(c, l[at].k);
            drop(c, l[at].node); /* (a hung connection is not reused) */
            l[at].k = NULL;
        }
        done = true;
        bool stored = true;
        for (size_t j = 0; j < parts; j++) {
            if (ack && parts > 1) ack += alen, alen = ack_len(ack, ans.len - (size_t)(ack - ans.p));
            outcome_take(&o[j], at, at == home, ack, true);
            done = done && o[j].done;
            stored = stored && o[j].done && (o[j].ack[0] & (uint8_t)~ACK_BY_ID) <= 1;
        }
        *node = stored ? l[at].node : l[home].node;
    }
    c->asks = false;
    buf_free(&ans);
    return L0_OK;
}

/* ---- appends, till they settle ---- */

/* how long appends that begin at a node go on at the one that took one in its place */
#define AWAY_FOR_MS 10000u
/* `append_from`'s home: the node it begins at is the preferred one */
#define HOME SIZE_MAX

/* The node an append that begins at `preferred` is sent to first: a node that did not settle one
 * lately is left for the one that did (a node cut off from its cluster answers only after its
 * timeout, if it does). */
static size_t from_node(const l0_client *c, size_t preferred) {
    const struct detour *d = &c->detours[preferred];
    return home_of(c, now_ms() < d->until ? d->node : preferred);
}

/* Where the retries of a batch sent to `sent_to` begin: the node that has since taken one in
 * `home`'s place, else the next one. */
static size_t after_node(const l0_client *c, size_t home, size_t sent_to) {
    size_t node = from_node(c, home);
    return node != sent_to ? node : (sent_to + 1) % c->n;
}

/* Sends an Append body (u8 copies | batch) from node `node` on, round-robin, until it settles or
 * the deadline (`appendQueued`). `home`: the preferred node, where `node` is already one after it;
 * HOME: `node` is the preferred one. */
static l0_status append_from(l0_client *c, size_t node, const buf *body, tries *t, uint64_t deadline, size_t home) {
    bool passed = home != HOME;
    if (!passed) {
        home = node % c->n;
        node = from_node(c, home);
    }
    l0_status out = L0_OUTCOME_UNKNOWN;
    for (;;) {
        t->attempt++;
        outcome o;
        node %= c->n;
        l0_status st = append_call(c, &node, K_APPEND, body->p, body->len, &o, 1);
        if (settle(c, t, st, &o, &out)) {
            /* (set once for its time: a batch the node in its place takes does not renew it) */
            if (out == L0_OK && (passed || t->attempt > 1) && (node % c->n == home || from_node(c, home) != node % c->n))
                c->detours[home] = (struct detour){node % c->n, node % c->n == home ? 0 : now_ms() + AWAY_FOR_MS};
            break;
        }
        if (now_ms() >= deadline) {
            char why[sizeof c->err];
            memcpy(why, c->err, sizeof why);
            seterr(c, "leader0: append outcome unknown after %u attempts: %s", t->attempt, why);
            out = t->unknown ? L0_OUTCOME_UNKNOWN : L0_IO;
            t->expired = true;
            break;
        }
        node = (node + 1) % c->n;
        if (t->attempt % c->n == 0) backoff(t->attempt / (unsigned)c->n, deadline);
    }
    return out;
}

static uint8_t copies_of(const l0_client *c, uint8_t copies) {
    return copies ? copies : (uint8_t)(c->n < 2 ? c->n : 2);
}

/* l0_append of encoded bytes; *expired: not settled by its deadline (the producer sends the same
 * bytes again), else settled (stored, refused, or unknown for good) */
static l0_status append_bytes(l0_client *c, size_t node, const uint8_t *batch, size_t len, uint8_t copies,
                              bool *expired) {
    buf body = {0};
    buf_u8(&body, copies_of(c, copies));
    buf_put(&body, batch, len);
    if (body.oom) return L0_NOMEM;
    tries t = {0};
    l0_status st = append_from(c, node, &body, &t, now_ms() + c->append_ms, HOME);
    if (expired) *expired = t.expired;
    buf_free(&body);
    return st;
}

l0_status l0_append(l0_client *c, const char *stream, const char *writer, uint64_t epoch, uint64_t first_seq,
                    const l0_event_in *events, size_t n, l0_codec codec, uint8_t copies) {
    uint8_t *b;
    size_t len;
    c->err[0] = 0;
    l0_status st = l0_batch_encode(stream, writer, epoch, first_seq, events, n, codec, &b, &len);
    if (st) {
        seterr(c, "leader0: a batch that cannot be sent: %s", l0_status_name(st));
        return st;
    }
    st = append_bytes(c, l0_preferred(c, stream), b, len, copies, NULL);
    free(b);
    return st;
}

/* a batch to retry: its index, and the index of the first batch of its log */
typedef struct retry {
    const l0_batch_in *b;
    size_t i, log;
} retry;

static int by_log(const l0_batch_in *a, const l0_batch_in *b) {
    int d = strcmp(a->stream, b->stream);
    if (!d) d = strcmp(a->writer, b->writer);
    return d ? d : (a->epoch > b->epoch) - (a->epoch < b->epoch);
}

/* by place in the log, then as listed */
static int by_seq(const retry *x, const retry *y) {
    int d = (x->b->first_seq > y->b->first_seq) - (x->b->first_seq < y->b->first_seq);
    return d ? d : (x->i > y->i) - (x->i < y->i);
}
static int by_log_name(const void *x, const void *y) {
    int d = by_log(((const retry *)x)->b, ((const retry *)y)->b);
    return d ? d : by_seq(x, y);
}
static int by_listed(const void *x, const void *y) {
    const retry *a = x, *b = y;
    return a->log != b->log ? (a->log > b->log) - (a->log < b->log) : by_seq(a, b);
}

l0_status l0_append_many(l0_client *c, l0_batch_in *batches, size_t n, l0_codec codec, uint8_t copies) {
    c->err[0] = 0;
    if (!batches && n) return L0_INVALID;
    buf *bodies = calloc(n ? n : 1, sizeof *bodies);
    tries *t = calloc(n ? n : 1, sizeof *t);
    bool *done = calloc(n ? n : 1, sizeof *done);
    if (!bodies || !t || !done) {
        free(bodies);
        free(t);
        free(done);
        return L0_NOMEM;
    }
    uint64_t deadline = now_ms() + c->append_ms;
    for (size_t i = 0; i < n; i++) {
        l0_batch_in *b = &batches[i];
        uint8_t *enc;
        size_t len;
        b->status = l0_batch_encode(b->stream, b->writer, b->epoch, b->first_seq, b->events, b->n, codec, &enc, &len);
        if (b->status) {
            done[i] = true;
            continue;
        }
        buf_u8(&bodies[i], copies_of(c, copies));
        buf_put(&bodies[i], enc, len);
        free(enc);
        if (bodies[i].oom) {
            b->status = L0_NOMEM;
            done[i] = true;
        }
    }
    /* each preferred node's batches in frames of at most MAX_PARTS_PER_FRAME and of its bytes:
     * an ack each, in order (crates/models/src/append_many.rs) */
    buf frame = {0};
    outcome *o = calloc(MAX_PARTS_PER_FRAME, sizeof *o);
    size_t *sent_to = calloc(n ? n : 1, sizeof *sent_to);
    retry *left = calloc(n ? n : 1, sizeof *left); /* (now: after the sends it could say nothing) */
    if (!sent_to || !left || !o) {
        free(o);
        free(sent_to);
        free(left);
        for (size_t i = 0; i < n; i++) buf_free(&bodies[i]);
        free(bodies);
        free(t);
        free(done);
        return L0_NOMEM;
    }
    for (size_t node = 0; node < c->n; node++) {
        size_t i = 0;
        for (;;) {
            size_t parts[MAX_PARTS_PER_FRAME], k = 0, size = 0;
            frame.len = 0;
            for (; i < n && k < MAX_PARTS_PER_FRAME; i++) {
                if (done[i] || l0_preferred(c, batches[i].stream) != node) continue;
                if (k && size + 4 + bodies[i].len > MAX_FRAME_BYTES - 1024) break;
                buf_u32(&frame, (uint32_t)bodies[i].len);
                buf_put(&frame, bodies[i].p, bodies[i].len);
                size += 4 + bodies[i].len;
                parts[k++] = i;
            }
            if (k == 0) break;
            if (frame.oom) {
                for (size_t j = 0; j < k; j++) batches[parts[j]].status = L0_NOMEM, done[parts[j]] = true;
                continue;
            }
            const uint8_t *body = k == 1 ? bodies[parts[0]].p : frame.p;
            size_t blen = k == 1 ? bodies[parts[0]].len : frame.len;
            size_t to = from_node(c, node);
            l0_status st = append_call(c, &to, k == 1 ? K_APPEND : K_APPEND_MANY, body, blen, o, k);
            for (size_t j = 0; j < k; j++) {
                size_t b = parts[j];
                t[b].attempt = 1;
                sent_to[b] = to;
                done[b] = settle(c, &t[b], st, &o[j], &batches[b].status);
            }
        }
    }
    /* what did not settle there, alone, from the next node: the logs as the caller first names
     * them, each in sequence order, for one behind another of its log is acked only once that
     * one is stored */
    size_t k = 0;
    for (size_t i = 0; i < n; i++)
        if (!done[i]) left[k++] = (retry){&batches[i], i, i};
    if (k) qsort(left, k, sizeof *left, by_log_name);
    for (size_t j = 1; j < k; j++)
        if (!by_log(left[j].b, left[j - 1].b) && left[j - 1].log < left[j].log) left[j].log = left[j - 1].log;
    /* (a log's lowest index, carried back over what was before it) */
    for (size_t j = k; j-- > 1;)
        if (!by_log(left[j].b, left[j - 1].b)) left[j - 1].log = left[j].log;
    if (k) qsort(left, k, sizeof *left, by_listed);
    for (size_t j = 0; j < k; j++) {
        size_t i = left[j].i, home = l0_preferred(c, batches[i].stream);
        batches[i].status = append_from(c, after_node(c, home, sent_to[i]), &bodies[i], &t[i], deadline, home);
    }
    free(left);
    l0_status first = L0_OK;
    for (size_t i = 0; i < n; i++) {
        if (batches[i].status && !first) first = batches[i].status;
        buf_free(&bodies[i]);
    }
    buf_free(&frame);
    free(o);
    free(bodies);
    free(t);
    free(done);
    free(sent_to);
    return first;
}

/* ---- producers ---- */

static bool readers(l0_client *c, const char *stream, size_t start, size_t *its, size_t *k, size_t *total,
                    bool *dedup);

struct l0_producer {
    l0_client *c;
    size_t at; /* the node `pk` is to */
    char *stream, *writer;
    uint64_t epoch, next;
    l0_codec codec;
    /* the events buffered: their bytes, and (time, key at, key len, payload at, payload len) */
    buf mem;
    struct pend {
        uint64_t t;
        size_t k, kl, p, pl;
    } *ev;
    size_t n, cap;
    /* the batches flushed and not yet settled, oldest first (a ring of MAX_IN_FLIGHT): each its
     * Append body, its attempts, and whether it waits on `pk` for its ack or for a send */
    struct flight {
        buf body;
        uint64_t id, old_id, deadline;
        uint64_t late; /* when it is late for its ack (follow.c) */
        tries t;
        bool on_pk;
        outcome o; /* what became of it, on `pk` (lane 0, its home) and `old` (lane 1) */
    } fl[MAX_IN_FLIGHT];
    size_t head, nfl, fl_bytes;
    /* its own connection to its home node, which the window's batches go out on */
    conn *pk;
    /* the one before, to node old_at, whose batches unanswered moved to `pk`'s node: whichever
     * answers first counts */
    conn *old;
    size_t old_at;
    /* the node it sends to first, and the copies it asks for, once asked (home) */
    bool asked;
    size_t home;
    uint8_t copies;
};

l0_status l0_producer_at(l0_client *c, const char *stream, const char *writer, uint64_t epoch, uint64_t next_seq,
                         l0_producer **out) {
    *out = NULL;
    if (!c || !stream || !writer || !stream[0] || !writer[0] || strlen(stream) > MAX_NAME || strlen(writer) > MAX_NAME)
        return L0_INVALID;
    l0_producer *p = calloc(1, sizeof *p);
    if (!p || !(p->stream = strdup(stream)) || !(p->writer = strdup(writer))) {
        l0_producer_free(p);
        return L0_NOMEM;
    }
    p->c = c;
    p->epoch = epoch;
    p->next = next_seq;
    p->copies = copies_of(c, 0);
    p->codec = (l0_features() & L0_FEATURE_ZSTD) ? L0_CODEC_ZSTD : L0_CODEC_NONE;
    *out = p;
    return L0_OK;
}

l0_status l0_producer_new(l0_client *c, const char *stream, const char *writer, l0_producer **out) {
    return l0_producer_at(c, stream, writer, epoch_now(), 0, out);
}

void l0_producer_free(l0_producer *p) {
    if (!p) return;
    free(p->stream);
    free(p->writer);
    buf_free(&p->mem);
    free(p->ev);
    for (size_t i = 0; i < p->nfl; i++) buf_free(&p->fl[(p->head + i) % MAX_IN_FLIGHT].body);
    conn_free(p->pk);
    conn_free(p->old);
    free(p);
}

void l0_producer_set_codec(l0_producer *p, l0_codec codec) { p->codec = codec; }
uint64_t l0_producer_epoch(const l0_producer *p) { return p->epoch; }
uint64_t l0_producer_next_seq(const l0_producer *p) { return p->next; }
int l0_producer_full(const l0_producer *p) { return p->n >= MAX_BATCH_EVENTS || p->mem.len >= MAX_PRODUCER_BYTES; }

l0_status l0_producer_put(l0_producer *p, uint64_t time_us, const void *key, size_t key_len, const void *payload,
                          size_t len) {
    if (key_len > MAX_KEY || (key_len && !key) || (len && !payload) || p->n >= MAX_EVENTS) return L0_INVALID;
    if (p->n == p->cap) {
        size_t cap = p->cap ? 2 * p->cap : 64;
        struct pend *v = realloc(p->ev, cap * sizeof *v);
        if (!v) return L0_NOMEM;
        p->ev = v;
        p->cap = cap;
    }
    size_t k = p->mem.len;
    buf_put(&p->mem, key, key_len);
    size_t at = p->mem.len;
    buf_put(&p->mem, payload, len);
    if (p->mem.oom) return L0_NOMEM;
    p->ev[p->n++] = (struct pend){time_us, k, key_len, at, len};
    return L0_OK;
}

l0_status l0_producer_send(l0_producer *p, uint64_t time_us, const void *id, size_t id_len, const void *payload,
                           size_t len) {
    uint8_t key[MAX_KEY];
    size_t kl = l0_dedup_key(id, id_len, key);
    return l0_producer_put(p, time_us, key, kl, payload, len);
}

/* Once: the stream's nodes, and as many copies as they say, two at most (not the one of a client
 * given one node of many, nor more than a stream on one node takes). Without a dedup window a
 * writer's log goes to a node of its own among them (xxh3 of stream NUL writer); with one, every
 * writer's to the first, whose index meets each copy of an event (`Producer.Flush`). */
static void home(l0_producer *p) {
    l0_client *c = p->c;
    if (p->asked) return;
    p->home = l0_preferred(c, p->stream);
    size_t *its = calloc(c->n, sizeof *its), k, total;
    bool dedup;
    if (!its) return;
    bool named = readers(c, p->stream, p->home, its, &k, &total, &dedup);
    if (total) p->copies = (uint8_t)(total < 2 ? total : 2); /* (by whatever names; what a node said stands) */
    if (!named) {
        free(its);
        return; /* (asked again by the next flush) */
    }
    char key[2 * MAX_NAME + 2];
    size_t sl = strlen(p->stream), wl = strlen(p->writer);
    memcpy(key, p->stream, sl);
    key[sl] = 0;
    memcpy(key + sl + 1, p->writer, wl);
    p->home = dedup || k < 2 ? its[0] : its[l0_xxh3_64(key, sl + 1 + wl) % k];
    p->asked = true;
    free(its);
}

size_t l0_producer_in_flight(const l0_producer *p) { return p->nfl; }

static struct flight *oldest(l0_producer *p) { return &p->fl[p->head]; }

static void pop(l0_producer *p) {
    struct flight *f = oldest(p);
    p->fl_bytes -= f->body.len;
    buf_free(&f->body);
    p->head = (p->head + 1) % MAX_IN_FLIGHT;
    p->nfl--;
}

/* The newest epoch of `writer` the nodes of `stream` that answer Ends name: the epoch below which
 * they take no batch of it (`Client::newest`). 0 if none answers. Leaves the client's message as
 * it was (the refusal's). */
static uint64_t newest(l0_client *c, const char *stream, const char *writer) {
    char why[sizeof c->err];
    memcpy(why, c->err, sizeof why);
    size_t *its = calloc(c->n, sizeof *its), k = 0, total;
    uint64_t top = 0;
    buf req = {0}, resp = {0};
    if (its) readers(c, stream, l0_preferred(c, stream), its, &k, &total, NULL);
    ctl_stream(&req, "ends", stream);
    size_t wl = strlen(writer);
    for (size_t m = 0; m < k && !req.oom; m++) {
        uint8_t kind;
        bool sent;
        jdoc d;
        if (call(c, its[m], K_CONTROL, req.p, req.len, &kind, &resp, &sent) || kind != K_CONTROL_RESP ||
            !json_parse((const char *)resp.p, resp.len, &d))
            continue; /* (a node that does not answer names nothing) */
        const jval *nw = json_get(&d.root, "newest");
        if (op_of(&d) && strcmp(op_of(&d), "ends") == 0 && nw && nw->t == J_ARR)
            for (size_t i = 0; i < nw->n; i++) {
                const jval *e = &nw->kids[i];
                uint64_t at;
                if (e->t == J_ARR && e->n == 2 && json_str(&e->kids[0]) && e->kids[0].len == wl &&
                    !memcmp(e->kids[0].s, writer, wl) && json_u64(&e->kids[1], &at) && at > top)
                    top = at;
            }
        json_free(&d);
    }
    buf_free(&req);
    buf_free(&resp);
    free(its);
    memcpy(c->err, why, sizeof why);
    return top;
}

/* every batch the window holds told refused, with the oldest: each is of its epoch, and past a
 * refused batch of its epoch, stored or not, none is read (Go's gate, `Producer.finish`). The
 * producer goes on in a new epoch from 0 (Rust's `take_oldest`): past the clock and its own, and,
 * refused by a node's fence (Rejected), past the newest epoch of its writer the stream's nodes
 * name, which a producer whose clock is ahead of this one's may hold (CursorBound,
 * NewestPlusOne). */
static l0_status refuse_all(l0_producer *p, l0_status st, bool fenced) {
    while (p->nfl) pop(p);
    uint64_t top = fenced ? newest(p->c, p->stream, p->writer) : 0;
    p->epoch = next_epoch(epoch_now(), p->epoch, top);
    p->next = 0;
    return st;
}

/* The producer's connection of `lane` gone (0: `pk`, 1: `old`): each batch waiting on it for its ack
 * may be stored (it was sent), and is sent again alone, the same bytes, by settle, unless it is on
 * its way to its home still. */
static void pk_lost(l0_producer *p, size_t lane_) {
    conn **k = lane_ ? &p->old : &p->pk;
    if (*k) unanswered(p->c, *k);
    conn_free(*k);
    *k = NULL;
    for (size_t i = 0; i < p->nfl; i++) {
        struct flight *f = &p->fl[(p->head + i) % MAX_IN_FLIGHT];
        if (!f->on_pk || f->o.done) continue;
        outcome_take(&f->o, lane_, lane_ == 0, NULL, true);
        if (f->o.done && f->o.ack[0] == ACK_NONE) {
            f->on_pk = false;
            f->t.unknown = true;
        }
    }
}

/* Writes a batch on `pk`: false if it could not be (some of it may have gone). */
static bool pk_send(l0_producer *p, struct flight *f) {
    f->id = p->pk->next_id++;
    f->o.out |= 1;
    f->on_pk = true;
    bool ok = !send_frame(p->pk, K_APPEND, f->id, f->body.p, f->body.len, now_ms() + p->c->rpc_ms);
    f->late = late_at(f->body.len);
    return ok;
}

/* Node `to` is the producer's home now, and every other's whose home its node was: what is
 * unanswered goes there in its order, the same bytes, on a connection of its own. */
static void pk_move(l0_producer *p, size_t to) {
    l0_client *c = p->c;
    conn *k;
    char why[sizeof c->err];
    memcpy(why, c->err, sizeof why);
    if (dial(c, to, now_ms() + FOLLOW_SELDOM_MS, &k)) {
        memcpy(c->err, why, sizeof why);
        not_moved(c);
        return;
    }
    pk_lost(p, 1);
    p->old = p->pk;
    p->old_at = p->at;
    p->pk = k;
    p->at = to;
    moved(c, p->old_at, to);
    bool ok = true;
    for (size_t i = 0; i < p->nfl; i++) {
        struct flight *f = &p->fl[(p->head + i) % MAX_IN_FLIGHT];
        if (!f->on_pk || f->o.done || !(f->o.out & 1)) continue;
        f->o.out = 2;
        f->old_id = f->id;
        if (ok) ok = pk_send(p, f);
    }
    if (!ok) pk_lost(p, 0);
}

/* Reads the producer's connections till the oldest batch's ack is in (those of later ones kept). */
static void await_oldest(l0_producer *p) {
    l0_client *c = p->c;
    buf ans = {0};
    c->asks = false;
    while (oldest(p)->on_pk && !oldest(p)->o.done) {
        uint64_t deadline = now_ms() + c->rpc_ms, late = UINT64_MAX;
        lane l[2] = {{p->at, p->pk, 0, deadline}, {p->old_at, p->old, 0, deadline}};
        for (size_t i = 0; i < p->nfl; i++) {
            const struct flight *f = &p->fl[(p->head + i) % MAX_IN_FLIGHT];
            if (f->on_pk && (f->o.out & 1) && !f->o.done && f->late < late) late = f->late;
        }
        uint8_t kind;
        uint64_t id;
        size_t at;
        heard was = hear(c, l, 2, 0, p->stream, late, &at, &kind, &id, &ans);
        if (was == H_MOVE) {
            pk_move(p, at);
            continue;
        }
        if (was != H_FRAME) {
            seterr(c, "leader0: %s: no ack in time", c->addrs[l[at].node]);
            pk_lost(p, at);
            continue;
        }
        for (size_t i = 0; i < p->nfl; i++) {
            struct flight *f = &p->fl[(p->head + i) % MAX_IN_FLIGHT];
            if (!f->on_pk || !(f->o.out & (1u << at)) || (at ? f->old_id : f->id) != id) continue;
            /* (anything but one ack: settled as a bad ack, and retried) */
            uint8_t ack[2] = {ACK_BAD, 0};
            if (kind == K_ACK && ans.len && ack_len(ans.p, ans.len) == ans.len) memcpy(ack, ans.p, 2);
            outcome_take(&f->o, at, at == 0, ack, true);
            break;
        }
    }
    c->asks = false;
    buf_free(&ans);
}

/* Settles the oldest batch: its ack, else its attempts alone from the next node, the same bytes,
 * till its deadline (`appendQueued`). L0_OK: settled and gone; L0_REFUSED and L0_OUTCOME_UNKNOWN
 * (refused after an attempt that may have stored it): settled, and every one after with it (all
 * of its epoch), the producer in a new epoch from 0; L0_OUTCOME_UNKNOWN or L0_IO with the batch
 * kept: its deadline passed, unsettled. */
static l0_status settle_oldest(l0_producer *p) {
    l0_client *c = p->c;
    struct flight *f = oldest(p);
    await_oldest(p);
    l0_status out = L0_OK;
    if (f->on_pk) {
        f->t.attempt++;
        f->on_pk = false;
        if (f->o.ack[0] == ACK_BAD) seterr(c, "leader0: %s: a bad ack", c->addrs[p->at]);
        if (settle(c, &f->t, L0_OK, &f->o, &out)) goto settled;
    }
    if (now_ms() >= f->deadline) {
        /* (never answered on the window: unknown at its deadline, sent again by the next sync) */
        f->deadline = now_ms() + c->append_ms;
        return f->t.unknown ? L0_OUTCOME_UNKNOWN : L0_IO;
    }
    out = append_from(c, after_node(c, p->home, p->at), &f->body, &f->t, f->deadline, p->home);
    if (f->t.expired) {
        f->t.expired = false;
        f->deadline = now_ms() + c->append_ms; /* (its next try's) */
        return out;
    }
settled:
    if (out != L0_OK) return refuse_all(p, out, f->t.refusal == 4);
    pop(p);
    return L0_OK;
}

/* sends a batch's Append body on the producer's connection, or leaves it to settle's retries */
static void launch(l0_producer *p, struct flight *f) {
    l0_client *c = p->c;
    size_t node = from_node(c, p->home);
    if (p->pk && node != p->at) {
        /* (with batches unanswered on it, leaving would let this one overtake them: it moves once
         * none is) */
        bool waiting = false;
        for (size_t i = 0; i < p->nfl; i++) waiting = waiting || p->fl[(p->head + i) % MAX_IN_FLIGHT].on_pk;
        if (!waiting) {
            conn_free(p->pk);
            p->pk = NULL;
        }
    }
    if (!p->pk && dial(c, p->at = node, now_ms() + c->rpc_ms, &p->pk)) p->pk = NULL;
    if (!p->pk) return;
    if (!pk_send(p, f)) pk_lost(p, 0);
}

l0_status l0_producer_sync(l0_producer *p) {
    p->c->err[0] = 0;
    /* (what is buffered first. Its events still buffered, the flush sent nothing: its error. A
     * refusal it met, plain or after an unknown attempt, sent them in the new epoch: they are
     * waited for, and the refusal is told whatever their outcome; one kept is told by the next) */
    l0_status told = l0_producer_flush(p);
    if (told && p->n) return told;
    while (p->nfl) {
        l0_status st = settle_oldest(p);
        if (st) return told ? told : st;
    }
    return told;
}

l0_status l0_producer_flush(l0_producer *p) {
    l0_client *c = p->c;
    c->err[0] = 0;
    if (p->n == 0) return L0_OK;
    l0_event_in *in = malloc(p->n * sizeof *in);
    if (!in) return L0_NOMEM;
    static const uint8_t none[1];
    const uint8_t *base = p->mem.p ? p->mem.p : none; /* (every event empty: no bytes) */
    for (size_t i = 0; i < p->n; i++)
        in[i] = (l0_event_in){p->ev[i].t, base + p->ev[i].k, p->ev[i].kl, base + p->ev[i].p, p->ev[i].pl};
    uint8_t *b;
    size_t len;
    l0_status st, told = L0_OK;
    for (;;) {
        st = l0_batch_encode(p->stream, p->writer, p->epoch, p->next, in, p->n, p->codec, &b, &len);
        if (st) {
            free(in);
            seterr(c, "leader0: a batch that cannot be sent: %s", l0_status_name(st));
            return st;
        }
        home(p);
        /* (room in the window: the oldest settled first, as many as it takes) */
        while (p->nfl && (p->nfl == MAX_IN_FLIGHT || p->fl_bytes + len + 1 > MAX_IN_FLIGHT_BYTES))
            if ((st = settle_oldest(p))) break;
        if (!st) break;
        free(b);
        if (p->nfl) { /* (the oldest kept, unsettled at its deadline) */
            free(in);
            return st;
        }
        /* refused, and every batch of its epoch with it: these events go in the new one */
        told = st;
    }
    free(in);
    struct flight *f = &p->fl[(p->head + p->nfl) % MAX_IN_FLIGHT];
    memset(f, 0, sizeof *f);
    buf_u8(&f->body, p->copies);
    buf_put(&f->body, b, len);
    free(b);
    if (f->body.oom) {
        buf_free(&f->body);
        return L0_NOMEM;
    }
    f->deadline = now_ms() + c->append_ms;
    p->nfl++;
    p->fl_bytes += f->body.len;
    p->next += p->n;
    p->n = 0;
    p->mem.len = 0;
    /* (behind a batch waiting for a send, none goes ahead of it on the window) */
    bool behind = false;
    for (size_t i = 0; i + 1 < p->nfl; i++) behind = behind || !p->fl[(p->head + i) % MAX_IN_FLIGHT].on_pk;
    if (!behind) launch(p, f);
    return told;
}

/* ---- the stream's nodes ---- */

/* The stream's nodes as the first node that answers from `start` has them (`nodesOf`), as
 * indexes of this client's: into its[] (c->n of them at most), *k how many; *total how many the
 * stream has (0: no node said); *dedup whether they keep a dedup window. If none names one this
 * client has (false), every node of the client's, from start. */
static bool readers(l0_client *c, const char *stream, size_t start, size_t *its, size_t *k, size_t *total,
                    bool *dedup) {
    buf req = {0};
    jdoc d;
    size_t asked;
    *k = *total = 0;
    if (dedup) *dedup = false;
    ctl_stream(&req, "nodes", stream);
    if (control(c, start, &req, &d, &asked) == L0_OK) {
        const jval *ns = json_get(&d.root, "nodes");
        if (op_of(&d) && strcmp(op_of(&d), "nodes") == 0 && ns && ns->t == J_ARR) {
            *total = ns->n;
            const jval *dd = json_get(&d.root, "dedup");
            if (dedup) *dedup = dd && dd->t == J_ARR;
            for (size_t m = 0; m < ns->n && *k < c->n; m++) {
                const char *a = json_str(json_get(&ns->kids[m], "addr"));
                if (!a) continue;
                for (size_t i = 0; i < c->n; i++)
                    if ((!a[0] && i == asked) || (a[0] && strcmp(a, c->addrs[i]) == 0)) {
                        its[(*k)++] = i;
                        break;
                    }
            }
        }
        json_free(&d);
    }
    buf_free(&req);
    if (*k == 0) {
        for (size_t i = 0; i < c->n; i++) its[i] = (start + i) % c->n;
        *k = c->n;
        return false;
    }
    /* (the one asked first, first) */
    for (size_t i = 0; i < *k; i++)
        if (its[i] == start) {
            size_t tmp = its[0];
            its[0] = its[i];
            its[i] = tmp;
            break;
        }
    return true;
}

/* need: as many of n nodes as meet every two a batch is acknowledged on (n - min(n, 2) + 1) */
static size_t need_of(size_t n) { return n - (n < 2 ? n : 2) + 1; }

/* What an error says of a stream's nodes this client was not given, into s; nothing if it has all. */
static const char *not_given(char s[128], size_t known, size_t total) {
    s[0] = 0;
    if (known < total)
        snprintf(s, 128, " (the stream has %zu nodes, and this client was given the addresses of %zu)", total, known);
    return s;
}

/* The nodes to ask for what every acknowledged batch is in, and how many must answer (the return):
 * of the stream's `total` nodes, all but one (0: no node said, and it is on *k). its[] first; the client's others too, if the stream
 * has more nodes than those (one this client was not given, or knows by another name): one that does
 * not hold the stream passes a read on, and gives no "nothing more" and no newest values. */
static size_t quorum(const l0_client *c, size_t *its, size_t *k, size_t total) {
    for (size_t i = 0, known = *k; known < total && i < c->n; i++) {
        size_t j = 0;
        while (j < known && its[j] != i) j++;
        if (j == known && *k < c->n) its[(*k)++] = i;
    }
    return need_of(total ? total : *k);
}

/* ---- positions ---- */

/* the join of two of a group's positions (`joinPositions`): the higher generation's whole; of one,
 * per writer log the further */
static l0_status join(l0_cursor *best, uint64_t *bg, const l0_cursor *c, uint64_t g) {
    if (g < *bg) return L0_OK;
    if (g > *bg) {
        cursor_clear(best);
        *bg = g;
    }
    for (size_t i = 0; i < c->n; i++) {
        centry *e = cursor_find(best, c->e[i].writer, strlen(c->e[i].writer), c->e[i].epoch);
        if (!e) {
            l0_status st = l0_cursor_set(best, c->e[i].writer, c->e[i].epoch, c->e[i].seq);
            if (st) return st;
        } else if (c->e[i].seq > e->seq) {
            e->seq = c->e[i].seq;
        }
    }
    return L0_OK;
}

/* The group's position from enough of the client's nodes (`position`): L0_NOT_FOUND if none has one. */
static l0_status position(l0_client *c, const char *stream, const char *group, l0_cursor *out, uint64_t *gen) {
    buf req = {0}, resp = {0};
    ctl_position(&req, group, stream);
    if (req.oom) return L0_NOMEM;
    size_t start = l0_preferred(c, stream), need = need_of(c->n), answered = 0;
    bool found = false;
    l0_status st = L0_OK;
    *gen = 0;
    for (size_t k = 0; k < c->n && answered < need; k++) {
        size_t i = (start + k) % c->n;
        uint8_t kind;
        bool sent;
        jdoc d;
        if (call(c, i, K_CONTROL, req.p, req.len, &kind, &resp, &sent)) continue;
        if (kind != K_CONTROL_RESP || !json_parse((const char *)resp.p, resp.len, &d)) continue;
        const jval *cur = json_get(&d.root, "cursor");
        uint64_t g = 0;
        const jval *gv = json_get(&d.root, "generation");
        if (op_of(&d) && strcmp(op_of(&d), "cursor") == 0 && (!gv || json_u64(gv, &g))) {
            answered++;
            if (cur && cur->t == J_ARR) {
                l0_cursor x = {0};
                if (!cursor_from_json(cur, &x)) {
                    st = L0_PROTOCOL;
                } else {
                    if (!found) *gen = g;
                    st = join(out, gen, &x, g);
                }
                found = true;
                cursor_clear(&x);
            }
        }
        json_free(&d);
    }
    buf_free(&req);
    buf_free(&resp);
    if (st) return st;
    if (answered == 0) {
        seterr(c, "leader0: no node answered for the position of %s on %s", group, stream);
        return L0_IO;
    }
    return found ? L0_OK : L0_NOT_FOUND;
}

l0_status l0_position(l0_client *c, const char *stream, const char *group, l0_cursor **out) {
    uint64_t g;
    c->err[0] = 0;
    *out = l0_cursor_new();
    if (!*out) return L0_NOMEM;
    l0_status st = position(c, stream, group, *out, &g);
    if (st) {
        l0_cursor_free(*out);
        *out = NULL;
    }
    return st;
}

static l0_status commit(l0_client *c, size_t node, const char *stream, const char *group, const l0_cursor *cur,
                        uint64_t g) {
    buf req = {0};
    jdoc d;
    l0_cursor empty = {0};
    ctl_commit(&req, group, stream, cur ? cur : &empty, g);
    l0_status st = control(c, node, &req, &d, NULL);
    buf_free(&req);
    if (st) return st;
    if (!op_of(&d) || strcmp(op_of(&d), "committed") != 0) {
        seterr(c, "leader0: unexpected %s answer to a commit", op_of(&d) ? op_of(&d) : "?");
        st = L0_PROTOCOL;
    }
    json_free(&d);
    return st;
}

l0_status l0_rewind(l0_client *c, const char *stream, const char *group, const l0_cursor *cursor) {
    l0_cursor cur = {0};
    uint64_t g = 0;
    c->err[0] = 0;
    l0_status st = position(c, stream, group, &cur, &g);
    cursor_clear(&cur);
    if (st && st != L0_NOT_FOUND) return st;
    return commit(c, l0_preferred(c, stream), stream, group, cursor, g + 1);
}

/* ---- consumers ---- */

struct l0_consumer {
    l0_client *c;
    char *stream, *group;
    l0_cursor cursor;
    size_t node;
    uint64_t gen;
    bool has_gen;
    size_t its;                            /* how many of nodes, the first, the stream's nodes name */
    size_t *nodes, nn, known, total, need; /* the nodes asked (quorum), those of the stream it was given, how many must answer */
    uint64_t nodes_until;
};

l0_status l0_consumer_at(l0_client *c, const char *stream, const l0_cursor *cursor, l0_consumer **out) {
    *out = NULL;
    if (!c || !stream || !stream[0] || strlen(stream) > MAX_NAME) return L0_INVALID;
    l0_consumer *r = calloc(1, sizeof *r);
    if (!r || !(r->stream = strdup(stream)) || !(r->nodes = calloc(c->n, sizeof *r->nodes))) {
        l0_consumer_free(r);
        return L0_NOMEM;
    }
    r->c = c;
    r->node = l0_preferred(c, stream);
    for (size_t i = 0; cursor && i < cursor->n; i++)
        if (l0_cursor_set(&r->cursor, cursor->e[i].writer, cursor->e[i].epoch, cursor->e[i].seq)) {
            l0_consumer_free(r);
            return L0_NOMEM;
        }
    *out = r;
    return L0_OK;
}

void l0_consumer_free(l0_consumer *r) {
    if (!r) return;
    free(r->stream);
    free(r->group);
    free(r->nodes);
    cursor_clear(&r->cursor);
    free(r);
}

const l0_cursor *l0_consumer_cursor(const l0_consumer *r) { return &r->cursor; }

/* The stream's nodes by the names a node has for them, comma-separated into s (cut if too long);
 * the asked one's own, which it does not say, as this client has it. */
static void node_names(l0_client *c, const char *stream, char *s, size_t cap) {
    buf req = {0};
    jdoc d;
    size_t asked, len = 0;
    s[0] = 0;
    ctl_stream(&req, "nodes", stream);
    if (control(c, l0_preferred(c, stream), &req, &d, &asked) == L0_OK) {
        const jval *ns = json_get(&d.root, "nodes");
        for (size_t m = 0; ns && ns->t == J_ARR && m < ns->n && len < cap; m++) {
            const char *a = json_str(json_get(&ns->kids[m], "addr"));
            len += (size_t)snprintf(s + len, cap - len, "%s%s", m ? ", " : "", a && a[0] ? a : c->addrs[asked]);
        }
        json_free(&d);
    }
    buf_free(&req);
}

/* Where a reader that starts at a time starts (UINT64_MAX: the end; Rust's Client::cursor_at), from
 * as many of the stream's nodes as meet every two that acknowledged a batch: one node behind, or that
 * holds nothing of the stream yet, answers a start before events logged long before that time
 * (crates/models/src/start_time.rs, rule `quorum`). */
static l0_status cursor_at(l0_client *c, const char *stream, uint64_t time_ms, l0_cursor *out) {
    size_t *its = calloc(c->n, sizeof *its), k = 0, total, answered = 0;
    start_said *said = calloc(c->n, sizeof *said);
    buf req = {0}, resp = {0};
    l0_status st = L0_NOMEM, last = L0_IO;
    ctl_cursor_at(&req, stream, time_ms);
    if (!its || !said || req.oom) goto done;
    readers(c, stream, l0_preferred(c, stream), its, &k, &total, NULL);
    /* (no node said where the stream is: the request's own error, if it failed) */
    if (!total) {
        buf q = {0};
        jdoc d;
        size_t asked;
        ctl_stream(&q, "nodes", stream);
        st = control(c, l0_preferred(c, stream), &q, &d, &asked);
        buf_free(&q);
        if (st == L0_OK) {
            json_free(&d);
            seterr(c, "leader0: where a reader of %s starts: no node says where the stream is", stream);
            st = L0_IO;
        }
        goto done;
    }
    /* (of the stream's nodes, not of those of them this client was given; with none of the names its
     * own, any address may not be the stream's) */
    size_t need = need_of(total > k ? total : k);
    if (k < need) {
        char names[sizeof c->err / 2];
        node_names(c, stream, names, sizeof names);
        seterr(c,
               "leader0: where a reader of %s starts needs %zu nodes, and this client was given the addresses of %zu "
               "of the stream's: spell them as the nodes name themselves: %s",
               stream, need, k, names);
        st = L0_IO;
        goto done;
    }
    for (size_t i = 0; i < k && answered < need; i++) {
        uint8_t kind;
        bool sent;
        jdoc d;
        l0_status asked = call(c, its[i], K_CONTROL, req.p, req.len, &kind, &resp, &sent);
        if (asked) {
            last = asked;
            continue;
        }
        bool read = false;
        if (kind == K_CONTROL_RESP && json_parse((const char *)resp.p, resp.len, &d)) {
            const jval *g = json_get(&d.root, "gaps"), *t = json_get(&d.root, "taken");
            start_said *s = &said[answered];
            read = op_of(&d) && strcmp(op_of(&d), "cursor") == 0 &&
                   cursor_from_json(json_get(&d.root, "cursor"), &s->at) && (!g || cursor_from_json(g, &s->gaps)) &&
                   (!t || cursor_from_json(t, &s->taken));
            json_free(&d);
        }
        if (read) {
            answered++;
            continue;
        }
        start_clear(&said[answered]);
        seterr(c, "leader0: unexpected answer to cursor_at");
        last = L0_PROTOCOL;
    }
    if (answered == need) {
        st = start_at(said, answered, out);
    } else {
        char why[sizeof c->err];
        memcpy(why, c->err, sizeof why);
        seterr(c, "leader0: a start in %s needs %zu nodes, %zu answered: %s", stream, need, answered, why);
        st = last;
    }
done:
    for (size_t i = 0; said && i < c->n; i++) start_clear(&said[i]);
    free(said);
    free(its);
    buf_free(&req);
    buf_free(&resp);
    return st;
}

l0_status l0_consumer_open(l0_client *c, const char *stream, const char *group, l0_start start, uint64_t time_ms,
                           l0_consumer **out) {
    c->err[0] = 0;
    l0_status st = l0_consumer_at(c, stream, NULL, out);
    if (st) return st;
    l0_consumer *r = *out;
    if (group && !(r->group = strdup(group))) st = L0_NOMEM;
    if (!st && (start == L0_START_COMMITTED_OR_BEGINNING || start == L0_START_COMMITTED_OR_END)) {
        if (!group) st = L0_INVALID;
        else if ((st = position(c, stream, group, &r->cursor, &r->gen)) == L0_OK) r->has_gen = true;
        else if (st == L0_NOT_FOUND) {
            st = L0_OK;
            r->has_gen = true; /* (none committed: generation 0) */
            if (start == L0_START_COMMITTED_OR_END) st = cursor_at(c, stream, UINT64_MAX, &r->cursor);
        }
    } else if (!st && (start == L0_START_END || start == L0_START_TIME)) {
        st = cursor_at(c, stream, start == L0_START_END ? UINT64_MAX : time_ms, &r->cursor);
    } else if (!st && start != L0_START_BEGINNING) {
        st = L0_INVALID;
    }
    if (st) {
        l0_consumer_free(r);
        *out = NULL;
    }
    return st;
}

/* One read (`Consumer.poll`): from the stream's nodes, the one read last first; nothing past the
 * cursor is the end only when enough of them say so (EndCoversAcked). */
static l0_status poll_once(l0_consumer *r, uint32_t max_bytes, l0_events *out, size_t *batches) {
    l0_client *c = r->c;
    *batches = 0;
    if (r->cursor.n > MAX_CURSOR_LOGS) {
        seterr(c, "leader0: a cursor of %zu writer logs: more than a node reads from", r->cursor.n);
        return L0_INVALID;
    }
    bool asked = r->nn == 0 || now_ms() >= r->nodes_until;
    if (asked) {
        bool named = readers(c, r->stream, r->node, r->nodes, &r->nn, &r->total, NULL);
        r->known = r->nn;
        r->its = named ? r->nn : 0;
        r->need = quorum(c, r->nodes, &r->nn, r->total);
        r->nodes_until = now_ms() + NODES_AGE_MS;
    }
    buf req = {0}, resp = {0};
    ctl_read_cursor(&req, r->stream, &r->cursor, max_bytes, false);
    if (req.oom) return L0_NOMEM;
    size_t answered = 0, need = r->need;
    l0_status st = L0_OK, last = L0_IO;
    for (size_t k = 0; k < r->nn; k++) {
        if (k >= r->its && answered >= need) break; /* (the client's others: asked only for want of the stream's own) */
        size_t i = r->nodes[k];
        uint8_t kind;
        bool sent;
        if ((last = call(c, i, K_CONTROL, req.p, req.len, &kind, &resp, &sent))) continue;
        if (kind != K_BATCHES && kind != K_TIMED_BATCHES) {
            seterr(c, "leader0: unexpected frame kind %u to a read", kind);
            last = L0_PROTOCOL;
            continue;
        }
        answered++;
        st = batches_take(resp.p, resp.len, kind == K_TIMED_BATCHES, &r->cursor, out, batches);
        if (st) seterr(c, "leader0: a read's answer from %s does not read: %s", c->addrs[i], l0_status_name(st));
        if (st || *batches) {
            r->node = i;
            goto done;
        }
    }
    /* (the next read asks where the stream is. Caught up by nodes it was told of before this read, it
     * reads on, by one batch: the stream may be on more by now, and one of these be enough without
     * an acknowledged batch, ListChange rule asks_again in crates/models/src/lists.rs) */
    r->nn = 0;
    if (answered >= need) {
        l0_events_free(out);
        *batches = !asked;
    } else {
        char why[sizeof c->err], few[128];
        memcpy(why, c->err, sizeof why);
        seterr(c, "leader0: a read of %s needs %zu nodes, %zu answered%s: %s", r->stream, need, answered,
               not_given(few, r->known, r->total), why);
        st = last ? last : L0_IO;
    }
done:
    buf_free(&req);
    buf_free(&resp);
    return st;
}

l0_status l0_consumer_poll(l0_consumer *r, uint32_t max_bytes, l0_events *out) {
    r->c->err[0] = 0;
    /* a batch can hold no event for this reader (the cursor is past them): read on, so an empty
     * poll still means caught up */
    for (;;) {
        size_t batches;
        l0_status st = poll_once(r, max_bytes, out, &batches);
        if (st || out->n > 0 || batches == 0) return st;
    }
}

l0_status l0_consumer_commit(l0_consumer *r) {
    l0_client *c = r->c;
    c->err[0] = 0;
    if (!r->group) {
        seterr(c, "leader0: a consumer at a cursor has no group to commit to");
        return L0_INVALID;
    }
    if (!r->has_gen) {
        l0_cursor tmp = {0};
        l0_status st = position(c, r->stream, r->group, &tmp, &r->gen);
        cursor_clear(&tmp);
        if (st && st != L0_NOT_FOUND) return st;
        r->has_gen = true;
    }
    return commit(c, r->node, r->stream, r->group, &r->cursor, r->gen);
}

/* ---- tails ---- */

struct l0_tail {
    l0_client *c;
    conn *k;
    char *stream;
    uint64_t id;
    l0_cursor cursor;
    buf body;
};

l0_status l0_tail_open(l0_client *c, const char *stream, const l0_cursor *from, l0_tail **out) {
    *out = NULL;
    c->err[0] = 0;
    if (!stream || !stream[0] || strlen(stream) > MAX_NAME) return L0_INVALID;
    l0_tail *t = calloc(1, sizeof *t);
    if (!t || !(t->stream = strdup(stream))) {
        l0_tail_close(t);
        return L0_NOMEM;
    }
    t->c = c;
    for (size_t i = 0; from && i < from->n; i++)
        if (l0_cursor_set(&t->cursor, from->e[i].writer, from->e[i].epoch, from->e[i].seq)) {
            l0_tail_close(t);
            return L0_NOMEM;
        }
    buf req = {0};
    ctl_subscribe(&req, stream, &t->cursor);
    size_t first = l0_preferred(c, stream);
    l0_status st = L0_IO;
    for (size_t k = 0; k < c->n && !req.oom; k++) {
        size_t i = (first + k) % c->n;
        uint64_t deadline = now_ms() + c->rpc_ms;
        conn *kc;
        if ((st = dial(c, i, deadline, &kc))) continue;
        uint8_t kind;
        uint64_t id = kc->next_id++, got;
        if (!(st = send_frame(kc, K_SUBSCRIBE, id, req.p, req.len, deadline)))
            st = read_frame(kc, &kind, &got, &t->body, deadline);
        /* (the node's confirmation: an empty push; anything else its refusal) */
        if (!st && got == id && kind == K_PUSH && t->body.len == 0) {
            t->k = kc;
            t->id = id;
            break;
        }
        if (!st) {
            seterr(c, "leader0: %s refused the tail of %s: %.*s", c->addrs[i], stream, (int)t->body.len,
                   (const char *)t->body.p);
            st = L0_REMOTE;
        }
        conn_free(kc);
    }
    buf_free(&req);
    if (req.oom) st = L0_NOMEM;
    if (st) {
        l0_tail_close(t);
        return st;
    }
    *out = t;
    return L0_OK;
}

l0_status l0_tail_next(l0_tail *t, int timeout_ms, l0_events *out) {
    l0_client *c = t->c;
    c->err[0] = 0;
    if (!t->k) return L0_CLOSED;
    uint64_t until = timeout_ms < 0 ? UINT64_MAX : now_ms() + (uint64_t)timeout_ms;
    for (;;) {
        if (!readable(t->k)) {
            l0_status st = wait_fd(t->k->fd, POLLIN, until);
            if (st == L0_TIMEOUT) return L0_TIMEOUT;
        }
        uint8_t kind;
        uint64_t id;
        /* (a frame begun is read whole: a node sends it at once) */
        l0_status st = read_frame(t->k, &kind, &id, &t->body, now_ms() + c->rpc_ms + 30000);
        if (!st && id != t->id) continue;
        if (!st && kind != K_PUSH) {
            seterr(c, "leader0: the tail of %s ended: %.*s", t->stream, (int)t->body.len, (const char *)t->body.p);
            st = L0_REMOTE;
        }
        size_t batches;
        if (!st) {
            /* (a push is one raw batch) */
            buf one = {0};
            buf_u32(&one, (uint32_t)t->body.len);
            buf_put(&one, t->body.p, t->body.len);
            st = one.oom ? L0_NOMEM : batches_take(one.p, one.len, false, &t->cursor, out, &batches);
            buf_free(&one);
            if (st) seterr(c, "leader0: a push of the tail of %s does not read", t->stream);
        } else if (!c->err[0]) {
            seterr(c, "leader0: the tail of %s ended: its connection closed", t->stream);
        }
        if (st) {
            conn_free(t->k);
            t->k = NULL;
            return st;
        }
        if (out->n) return L0_OK;
    }
}

const l0_cursor *l0_tail_cursor(const l0_tail *t) { return &t->cursor; }

void l0_tail_close(l0_tail *t) {
    if (!t) return;
    conn_free(t->k);
    free(t->stream);
    cursor_clear(&t->cursor);
    buf_free(&t->body);
    free(t);
}

/* ---- streams ---- */

void l0_entries_free(l0_entries *e) {
    if (!e) return;
    free(e->e);
    free(e->mem_);
    *e = (l0_entries){0};
}

/* a value's order on its node: (time, writer, epoch, seq), newest last */
typedef struct ord {
    uint64_t time, epoch, seq;
    const char *writer;
} ord;

static int ord_cmp(const ord *a, const ord *b) {
    if (a->time != b->time) return a->time < b->time ? -1 : 1;
    int w = strcmp(a->writer, b->writer);
    if (w) return w < 0 ? -1 : 1;
    if (a->epoch != b->epoch) return a->epoch < b->epoch ? -1 : 1;
    if (a->seq != b->seq) return a->seq < b->seq ? -1 : 1;
    return 0;
}

static int bytes_cmp(const uint8_t *a, size_t an, const uint8_t *b, size_t bn) {
    int x = memcmp(a, b, an < bn ? an : bn);
    return x ? x : (an > bn) - (an < bn);
}

typedef struct lent {
    uint8_t *k, *v;
    size_t kn, vn;
    ord o;
} lent;

static int lent_by_key(const void *a, const void *b) {
    const lent *x = a, *y = b;
    return bytes_cmp(x->k, x->kn, y->k, y->kn);
}

/* Nodes' answers to latest merged (`mergeLatest`, crates/models/src/latest.rs): each key's newest
 * by the order its node answers with it, the smaller value of two of one order, none below the
 * highest floor among them; an answer without its order (a node before it) is taken alone. */
l0_status latest_merge(const jdoc *docs, size_t answered, l0_entries *out) {
    l0_status st = L0_OK;
    size_t use = answered;
    uint64_t floor = 0;
    for (size_t a = 0; a < answered; a++) {
        const jval *e = json_get(&docs[a].root, "entries"), *o = json_get(&docs[a].root, "order");
        if (!e || e->t != J_ARR || !o || o->t != J_ARR || o->n != e->n) use = 1;
    }
    for (size_t a = 0; a < use; a++) {
        uint64_t f = 0;
        const jval *fv = json_get(&docs[a].root, "floor");
        if (fv && !json_u64(fv, &f)) st = L0_PROTOCOL;
        if (f > floor) floor = f;
    }
    lent *all = NULL;
    size_t n = 0, cap = 0;
    for (size_t a = 0; a < use && !st; a++) {
        const jval *e = json_get(&docs[a].root, "entries"), *o = json_get(&docs[a].root, "order");
        if (!e || e->t != J_ARR) {
            st = L0_PROTOCOL;
            break;
        }
        bool ordered = o && o->t == J_ARR && o->n == e->n;
        for (size_t i = 0; i < e->n && !st; i++) {
            lent x = {0};
            const jval *kv = &e->kids[i];
            if (kv->t != J_ARR || kv->n != 2 || !json_bytes(&kv->kids[0], &x.k, &x.kn) ||
                !json_bytes(&kv->kids[1], &x.v, &x.vn)) {
                free(x.k);
                st = L0_PROTOCOL;
                break;
            }
            if (ordered) {
                const jval *ov = &o->kids[i];
                if (ov->t != J_ARR || ov->n != 4 || !json_u64(&ov->kids[0], &x.o.time) ||
                    !(x.o.writer = json_str(&ov->kids[1])) || !json_u64(&ov->kids[2], &x.o.epoch) ||
                    !json_u64(&ov->kids[3], &x.o.seq)) {
                    free(x.k);
                    free(x.v);
                    st = L0_PROTOCOL;
                    break;
                }
                if (x.o.epoch < floor) { /* a deleted value, from a node behind the delete */
                    free(x.k);
                    free(x.v);
                    continue;
                }
            } else {
                x.o.writer = "";
            }
            size_t j;
            for (j = 0; j < n; j++)
                if (bytes_cmp(all[j].k, all[j].kn, x.k, x.kn) == 0) break;
            if (j < n) {
                int cmp = ord_cmp(&all[j].o, &x.o);
                if (cmp < 0 || (cmp == 0 && bytes_cmp(x.v, x.vn, all[j].v, all[j].vn) < 0)) {
                    free(all[j].k);
                    free(all[j].v);
                    all[j] = x;
                } else {
                    free(x.k);
                    free(x.v);
                }
                continue;
            }
            if (n == cap) {
                cap = cap ? 2 * cap : 16;
                lent *v = realloc(all, cap * sizeof *v);
                if (!v) {
                    free(x.k);
                    free(x.v);
                    st = L0_NOMEM;
                    break;
                }
                all = v;
            }
            all[n++] = x;
        }
    }
    if (!st) {
        if (n) qsort(all, n, sizeof *all, lent_by_key);
        buf mem = {0};
        for (size_t i = 0; i < n; i++) {
            buf_put(&mem, all[i].k, all[i].kn);
            buf_put(&mem, all[i].v, all[i].vn);
        }
        l0_entry *e = calloc(n ? n : 1, sizeof *e);
        if (mem.oom || !e) {
            st = L0_NOMEM;
            free(e);
            buf_free(&mem);
        } else {
            size_t at = 0;
            for (size_t i = 0; i < n; i++) {
                e[i] = (l0_entry){mem.p + at, all[i].kn, mem.p + at + all[i].kn, all[i].vn};
                at += all[i].kn + all[i].vn;
            }
            l0_entries_free(out);
            out->e = e;
            out->n = n;
            out->mem_ = mem.p;
        }
    }
    for (size_t i = 0; i < n; i++) {
        free(all[i].k);
        free(all[i].v);
    }
    free(all);
    return st;
}

l0_status l0_latest(l0_client *c, const char *stream, l0_entries *out) {
    c->err[0] = 0;
    size_t *nodes = calloc(c->n, sizeof *nodes), nn, total;
    if (!nodes) return L0_NOMEM;
    size_t start = l0_preferred(c, stream);
    readers(c, stream, start, nodes, &nn, &total, NULL);
    size_t known = nn, need = quorum(c, nodes, &nn, total), answered = 0;
    buf req = {0}, resp = {0};
    ctl_stream(&req, "latest", stream);
    jdoc docs[64];
    for (size_t k = 0; k < nn && answered < need && answered < 64; k++) {
        uint8_t kind;
        bool sent;
        if (call(c, nodes[k], K_CONTROL, req.p, req.len, &kind, &resp, &sent)) continue;
        if (kind != K_CONTROL_RESP || !json_parse((const char *)resp.p, resp.len, &docs[answered])) continue;
        if (!op_of(&docs[answered]) || strcmp(op_of(&docs[answered]), "latest") != 0) {
            json_free(&docs[answered]);
            continue;
        }
        answered++;
    }
    free(nodes);
    buf_free(&req);
    buf_free(&resp);
    if (answered < need) {
        char few[128];
        seterr(c, "leader0: %zu of the %zu nodes needed answered for latest of %s%s", answered, need, stream,
               not_given(few, known, total));
        for (size_t a = 0; a < answered; a++) json_free(&docs[a]);
        return L0_IO;
    }
    l0_status st = latest_merge(docs, answered, out);
    if (st == L0_PROTOCOL) seterr(c, "leader0: an answer to latest that does not read");
    for (size_t a = 0; a < answered; a++) json_free(&docs[a]);
    return st;
}

void l0_strings_free(char **names, size_t n) {
    for (size_t i = 0; names && i < n; i++) free(names[i]);
    free(names);
}

l0_status l0_streams(l0_client *c, const char *prefix, char ***names, size_t *count) {
    c->err[0] = 0;
    *names = NULL;
    *count = 0;
    char *after = strdup("");
    size_t cap = 0;
    l0_status st = after ? L0_OK : L0_NOMEM;
    while (!st) {
        buf req = {0};
        jdoc d;
        ctl_streams(&req, prefix ? prefix : "", after, 1000);
        st = control(c, 0, &req, &d, NULL);
        buf_free(&req);
        if (st) break;
        const jval *ns = json_get(&d.root, "names"), *more = json_get(&d.root, "more");
        if (!op_of(&d) || strcmp(op_of(&d), "streams") != 0 || !ns || ns->t != J_ARR) {
            seterr(c, "leader0: unexpected answer to streams");
            st = L0_PROTOCOL;
        }
        for (size_t i = 0; !st && i < ns->n; i++) {
            const char *s = json_str(&ns->kids[i]);
            if (!s) {
                st = L0_PROTOCOL;
                break;
            }
            if (*count == cap) {
                cap = cap ? 2 * cap : 64;
                char **v = realloc(*names, cap * sizeof *v);
                if (!v) {
                    st = L0_NOMEM;
                    break;
                }
                *names = v;
            }
            if (!((*names)[*count] = strdup(s))) {
                st = L0_NOMEM;
                break;
            }
            ++*count;
        }
        bool again = !st && more && more->t == J_BOOL && more->b && ns->n > 0;
        if (again) {
            free(after);
            if (!(after = strdup((*names)[*count - 1]))) st = L0_NOMEM;
        }
        json_free(&d);
        if (!again) break;
    }
    free(after);
    if (st) {
        l0_strings_free(*names, *count);
        *names = NULL;
        *count = 0;
    }
    return st;
}

/* the epoch a `deleted` answer names */
static l0_status deleted_epoch(l0_client *c, const jdoc *d, uint64_t *below) {
    if (op_of(d) && strcmp(op_of(d), "deleted") == 0 && json_u64(json_get(&d->root, "epoch"), below)) return L0_OK;
    seterr(c, "leader0: unexpected %s answer", op_of(d) ? op_of(d) : "?");
    return L0_PROTOCOL;
}

static l0_status floor_at(l0_client *c, size_t start, const char *stream, uint64_t *below) {
    buf req = {0};
    jdoc d;
    ctl_stream(&req, "floor", stream);
    l0_status st = control(c, start % c->n, &req, &d, NULL);
    buf_free(&req);
    if (st) return st;
    st = deleted_epoch(c, &d, below);
    json_free(&d);
    return st;
}

l0_status l0_deleted_below(l0_client *c, const char *stream, uint64_t *below) {
    c->err[0] = 0;
    return floor_at(c, l0_preferred(c, stream), stream, below);
}

/* `delete_with`: sent to one node and no more, the first from the stream's that takes the dial (a
 * delete applied again would delete a writer that started in between); if it does not answer,
 * the floor rising since says it took effect */
l0_status l0_delete(l0_client *c, const char *stream, uint64_t *below) {
    c->err[0] = 0;
    size_t node = l0_preferred(c, stream);
    uint64_t before = 0, now;
    bool known = floor_at(c, node + 1, stream, &before) == L0_OK;
    buf req = {0}, resp = {0};
    ctl_stream(&req, "delete", stream);
    uint8_t kind = 0;
    bool sent;
    /* (a node that cannot be dialled was sent nothing: the next is, as Rust's MeshClient::once;
     * one sent it and not answering may have applied it, and no other is) */
    l0_status st = L0_NOMEM;
    sent = false;
    for (size_t k = 0; k < c->n && !req.oom; k++) {
        node = (l0_preferred(c, stream) + k) % c->n;
        st = call(c, node, K_CONTROL, req.p, req.len, &kind, &resp, &sent);
        if (st == L0_OK || sent) break;
    }
    buf_free(&req);
    if (st == L0_OK) {
        jdoc d;
        if (kind == K_CONTROL_RESP && json_parse((const char *)resp.p, resp.len, &d)) {
            st = deleted_epoch(c, &d, below);
            json_free(&d);
        } else {
            st = L0_PROTOCOL;
        }
    } else if (st != L0_REMOTE && st != L0_NOMEM) {
        if (known && floor_at(c, node + 1, stream, &now) == L0_OK && now > before) {
            *below = now;
            st = L0_OK;
        } else if (sent) {
            seterr(c, "leader0: delete of %s: no answer; the stream was deleted below %llu before: once "
                      "l0_deleted_below is above that, the delete took effect",
                   stream, (unsigned long long)before);
            st = L0_OUTCOME_UNKNOWN;
        }
    }
    buf_free(&resp);
    return st;
}

/* ---- owned streams (the Go SDK's owned.go, the Rust SDK's owned.rs) ---- */

#define OWNER_WRITER "__owner"

struct l0_owner {
    l0_client *c;
    size_t node;
    char *stream;
    uint64_t epoch, len, ckpt;
    bool has_ckpt;
    /* an append's outcome is unknown: no other until it is taken over again */
    bool poisoned;
};

const char *l0_owner_refusal(const l0_client *c, uint64_t *at) {
    if (at) *at = c->refusal_at;
    return c->refusal;
}

/* One owner request to node `node` (or, if it cannot be dialled, sent nothing, the next): its
 * answer's head in *d and its tail in *tail (resp's bytes); a refusal as its status. */
static l0_status owner_call(l0_client *c, size_t node, const buf *head, const uint8_t *tail, size_t tn, jdoc *d,
                            buf *resp, size_t *tail_at, size_t *answered) {
    buf body = {0};
    owner_req(&body, (const char *)head->p, head->len, tail, tn);
    if (body.oom || head->oom) {
        buf_free(&body);
        return L0_NOMEM;
    }
    l0_status st = L0_IO;
    uint8_t kind = 0;
    bool sent = false;
    for (size_t k = 0; k < c->n; k++) {
        size_t i = (node + k) % c->n;
        st = call(c, i, K_OWNER, body.p, body.len, &kind, resp, &sent);
        if (answered) *answered = i;
        if (st == L0_OK || sent) break; /* (one not dialled was sent nothing: the next holds no owner of it) */
    }
    buf_free(&body);
    if (st) return st;
    uint32_t n;
    if (kind != K_OWNER || resp->len < 4 || (n = rd32(resp->p)) > resp->len - 4 ||
        !json_parse((const char *)resp->p + 4, n, d)) {
        seterr(c, "leader0: an owner's answer that does not read (frame kind %u)", kind);
        return L0_PROTOCOL;
    }
    *tail_at = 4 + (size_t)n;
    const char *is = json_str(json_get(&d->root, "is"));
    if (is && !strcmp(is, "refused")) {
        const char *code = json_str(json_get(&d->root, "code")), *why = json_str(json_get(&d->root, "why"));
        uint64_t at = 0;
        json_u64(json_get(&d->root, "at"), &at);
        snprintf(c->refusal, sizeof c->refusal, "%s", code ? code : "");
        c->refusal_at = at;
        seterr(c, "leader0: %s: %s", c->refusal, why ? why : "");
        json_free(d);
        code = c->refusal; /* (the answer's freed: its copy) */
        if (!strcmp(code, "fenced") || !strcmp(code, "deleted") || !strcmp(code, "malformed")) return L0_REFUSED;
        if (!strcmp(code, "unknown")) return L0_OUTCOME_UNKNOWN;
        return L0_REMOTE;
    }
    if (!is) {
        json_free(d);
        seterr(c, "leader0: an owner's answer without what it is");
        return L0_PROTOCOL;
    }
    return L0_OK;
}

static bool is_answer(const jdoc *d, const char *what) {
    const char *is = json_str(json_get(&d->root, "is"));
    return is && !strcmp(is, what);
}

static void owner_head(buf *b, const char *op_name, const char *stream, uint64_t epoch) {
    ctl_op(b, op_name);
    ctl_str(b, "stream", stream);
    ctl_u64(b, "epoch", epoch);
}

l0_status l0_takeover(l0_client *c, const char *stream, uint64_t epoch, l0_owner **out) {
    *out = NULL;
    c->err[0] = 0;
    c->refusal[0] = 0;
    if (!stream || !stream[0] || strlen(stream) > MAX_NAME) return L0_INVALID;
    buf head = {0}, resp = {0};
    owner_head(&head, "claim", stream, epoch);
    buf_u8(&head, '}');
    jdoc d;
    size_t tail, node = l0_preferred(c, stream);
    l0_status st = owner_call(c, node, &head, NULL, 0, &d, &resp, &tail, &node);
    buf_free(&head);
    buf_free(&resp);
    if (st) return st;
    uint64_t len, ckpt = 0;
    const jval *cv = json_get(&d.root, "ckpt");
    bool has = cv && cv->t != J_NULL;
    if (!is_answer(&d, "claimed") || !json_u64(json_get(&d.root, "len"), &len) || (has && !json_u64(cv, &ckpt))) {
        seterr(c, "leader0: unexpected answer to a claim");
        json_free(&d);
        return L0_PROTOCOL;
    }
    json_free(&d);
    l0_owner *o = calloc(1, sizeof *o);
    if (!o || !(o->stream = strdup(stream))) {
        free(o);
        return L0_NOMEM;
    }
    *o = (l0_owner){c, node, o->stream, epoch, len, ckpt, has, false};
    *out = o;
    return L0_OK;
}

l0_status l0_own(l0_client *c, const char *stream, l0_owner **out) {
    /* a claim no node answered (its node gone mid-claim) is claimed again, newer than the lost one:
     * it may have been taken, and a newer claim fences whatever it did (crates/models/src/owner_rpc.rs,
     * Claim). Refused Fenced(f), claim again once at max(clock, f+1), whoever the fence is of: the
     * later claim takes the stream over, as any takeover does; a second refusal is the answer. An
     * answer naming a fence below the epoch claimed (a node does not say it) is not claimed past
     * (the OwnedClockAhead model in crates/models/src/owned.rs, past_fence). */
    l0_status st = L0_IO;
    bool fenced = false;
    uint64_t epoch = epoch_now();
    for (size_t left = c->n; left > 0;) {
        st = l0_takeover(c, stream, epoch, out);
        uint64_t at = 0;
        if (st == L0_REFUSED && !fenced && !strcmp(l0_owner_refusal(c, &at), "fenced") && at >= epoch) {
            fenced = true;
            epoch = next_epoch(epoch_now(), 0, at);
            continue;
        }
        if (st != L0_IO && st != L0_TIMEOUT) break;
        left--;
        epoch = next_epoch(epoch_now(), epoch, 0);
    }
    return st;
}

void l0_owner_free(l0_owner *o) {
    if (!o) return;
    free(o->stream);
    free(o);
}

uint64_t l0_owner_epoch(const l0_owner *o) { return o->epoch; }
uint64_t l0_owner_len(const l0_owner *o) { return o->len; }
int l0_owner_checkpoint_seq(const l0_owner *o, uint64_t *seq) {
    *seq = o->has_ckpt ? o->ckpt : 0;
    return o->has_ckpt;
}

static l0_status owner_append(l0_owner *o, const l0_event_in *ev, size_t n, bool ckpt, uint64_t *first) {
    l0_client *c = o->c;
    c->err[0] = 0;
    c->refusal[0] = 0;
    if (o->poisoned) {
        seterr(c, "leader0: an earlier append's outcome is unknown: take over again");
        return L0_OUTCOME_UNKNOWN;
    }
    for (size_t i = 0; i < n; i++)
        if (ev[i].key_len) return L0_INVALID;
    uint8_t *b;
    size_t len;
    l0_status st = l0_batch_encode(o->stream, OWNER_WRITER, o->epoch, o->len, ev, n, L0_CODEC_NONE, &b, &len);
    if (st) return st;
    /* (the number it expects: a batch sent again after a lost answer is stored there or not at
     * all, crates/models/src/owner_rpc.rs rule expect_seq) */
    buf head = {0}, resp = {0};
    owner_head(&head, "append", o->stream, o->epoch);
    ctl_u64(&head, "expect", o->len);
    buf_str(&head, ckpt ? ",\"ckpt\":true}" : ",\"ckpt\":false}");
    jdoc d;
    size_t tail;
    o->poisoned = true;
    st = owner_call(c, o->node, &head, b, len, &d, &resp, &tail, NULL);
    free(b);
    buf_free(&head);
    buf_free(&resp);
    if (st == L0_REFUSED || st == L0_REMOTE) o->poisoned = false; /* (refused: nothing stored) */
    if (st) return st;
    uint64_t seq;
    if (!is_answer(&d, "stored") || !json_u64(json_get(&d.root, "seq"), &seq)) {
        seterr(c, "leader0: unexpected answer to an owner's append");
        json_free(&d);
        return L0_PROTOCOL;
    }
    json_free(&d);
    o->len = seq + n;
    o->poisoned = false;
    if (ckpt) {
        o->ckpt = seq;
        o->has_ckpt = true;
    }
    if (first) *first = seq;
    return L0_OK;
}

l0_status l0_owner_append(l0_owner *o, const l0_event_in *events, size_t n, uint64_t *first) {
    return owner_append(o, events, n, false, first);
}

l0_status l0_owner_checkpoint(l0_owner *o, uint64_t time_us, const char *state, uint64_t *seq) {
    jdoc d;
    if (!state || !json_parse(state, strlen(state), &d)) return L0_INVALID;
    json_free(&d);
    buf p = {0};
    buf_str(&p, "{\"type\":\"checkpoint\",\"state\":");
    buf_str(&p, state);
    buf_u8(&p, '}');
    if (p.oom) return L0_NOMEM;
    l0_event_in ev = {time_us, NULL, 0, p.p, p.len};
    l0_status st = owner_append(o, &ev, 1, true, seq);
    buf_free(&p);
    return st;
}

l0_status l0_owner_handoff(l0_owner *o, uint64_t time_us, const char *to, const char *note, uint64_t *seq) {
    if (!to || !note) return L0_INVALID;
    buf p = {0};
    buf_str(&p, "{\"type\":\"handoff\",\"from\":");
    buf_json_u64(&p, o->epoch);
    buf_str(&p, ",\"to\":");
    buf_json_str(&p, to, strlen(to));
    buf_str(&p, ",\"note\":");
    buf_json_str(&p, note, strlen(note));
    buf_u8(&p, '}');
    if (p.oom) return L0_NOMEM;
    l0_event_in ev = {time_us, NULL, 0, p.p, p.len};
    l0_status st = owner_append(o, &ev, 1, false, seq);
    buf_free(&p);
    return st;
}

l0_status l0_owner_read(l0_owner *o, uint64_t from, uint32_t max_bytes, l0_events *out) {
    l0_client *c = o->c;
    c->err[0] = 0;
    buf head = {0}, resp = {0};
    owner_head(&head, "read", o->stream, o->epoch);
    ctl_u64(&head, "from", from);
    ctl_u64(&head, "max_bytes", max_bytes);
    buf_u8(&head, '}');
    jdoc d;
    size_t tail;
    l0_status st = owner_call(c, o->node, &head, NULL, 0, &d, &resp, &tail, NULL);
    buf_free(&head);
    if (!st) {
        if (!is_answer(&d, "events")) {
            seterr(c, "leader0: unexpected answer to an owner's read");
            st = L0_PROTOCOL;
        } else if (tail == resp.len) {
            l0_events_free(out);
        } else {
            /* (one batch, raw, as the node's owner answers) */
            l0_batch b;
            st = l0_batch_decode(resp.p + tail, resp.len - tail, &b);
            if (!st) {
                l0_events_free(out);
                *out = b.events;
            }
        }
        json_free(&d);
    }
    buf_free(&resp);
    return st;
}

l0_status l0_owner_told(l0_owner *o) {
    buf head = {0}, resp = {0};
    owner_head(&head, "current", o->stream, o->epoch);
    buf_str(&head, ",\"told\":true}");
    jdoc d;
    size_t tail;
    l0_status st = owner_call(o->c, o->node, &head, NULL, 0, &d, &resp, &tail, NULL);
    if (!st) json_free(&d);
    buf_free(&head);
    buf_free(&resp);
    return st;
}

/* the owner's control answer: the latest checkpoint and the last event if a handoff */
static l0_status owner_control(l0_owner *o, jdoc *d) {
    buf head = {0}, resp = {0};
    owner_head(&head, "control", o->stream, o->epoch);
    buf_u8(&head, '}');
    size_t tail;
    o->c->err[0] = 0;
    l0_status st = owner_call(o->c, o->node, &head, NULL, 0, d, &resp, &tail, NULL);
    buf_free(&head);
    buf_free(&resp);
    if (!st && !is_answer(d, "control")) {
        json_free(d);
        seterr(o->c, "leader0: unexpected answer to an owner's control");
        st = L0_PROTOCOL;
    }
    return st;
}

static char *json_text(const jval *v) {
    buf b = {0};
    /* (a value written back as JSON: what a checkpoint's state is) */
    switch (v->t) {
    case J_NULL: buf_str(&b, "null"); break;
    case J_BOOL: buf_str(&b, v->b ? "true" : "false"); break;
    case J_NUM: buf_put(&b, v->s, v->len); break;
    case J_STR: buf_json_str(&b, v->s, v->len); break;
    case J_ARR:
    case J_OBJ:
        buf_u8(&b, v->t == J_ARR ? '[' : '{');
        for (size_t i = 0; i < v->n; i++) {
            if (i) buf_u8(&b, ',');
            if (v->t == J_OBJ) {
                buf_json_str(&b, v->keys[i], strlen(v->keys[i]));
                buf_u8(&b, ':');
            }
            char *k = json_text(&v->kids[i]);
            if (k) buf_str(&b, k);
            else b.oom = true;
            free(k);
        }
        buf_u8(&b, v->t == J_ARR ? ']' : '}');
    }
    buf_u8(&b, 0);
    if (b.oom) {
        buf_free(&b);
        return NULL;
    }
    return (char *)b.p;
}

l0_status l0_owner_read_checkpoint(l0_owner *o, uint64_t *seq, char **state) {
    jdoc d;
    *state = NULL;
    l0_status st = owner_control(o, &d);
    if (st) return st;
    const jval *ck = json_get(&d.root, "ckpt");
    if (!ck || ck->t == J_NULL) st = L0_NOT_FOUND;
    else if (ck->t != J_ARR || ck->n != 2 || !json_u64(&ck->kids[0], seq)) st = L0_PROTOCOL;
    else if (!(*state = json_text(&ck->kids[1]))) st = L0_NOMEM;
    json_free(&d);
    return st;
}

l0_status l0_owner_last_handoff(l0_owner *o, uint64_t *seq, uint64_t *from, char **to, char **note) {
    jdoc d;
    *to = *note = NULL;
    l0_status st = owner_control(o, &d);
    if (st) return st;
    const jval *h = json_get(&d.root, "handoff");
    if (!h || h->t == J_NULL) st = L0_NOT_FOUND;
    else if (h->t != J_ARR || h->n != 4 || !json_u64(&h->kids[0], seq) || !json_u64(&h->kids[1], from) ||
             !json_str(&h->kids[2]) || !json_str(&h->kids[3]))
        st = L0_PROTOCOL;
    else if (!(*to = strdup(json_str(&h->kids[2]))) || !(*note = strdup(json_str(&h->kids[3])))) st = L0_NOMEM;
    if (st) {
        free(*to);
        *to = NULL;
    }
    json_free(&d);
    return st;
}

/* ---- a feed of a set of streams (the Go SDK's Follow) ---- */

typedef struct fpart {
    size_t node; /* the preferred node of its streams (where it was asked to open) */
    conn *k;
    uint64_t id;
} fpart;

typedef struct froute {
    char *stream;
    size_t part;
} froute;

struct l0_follow {
    l0_client *c;
    fpart *parts;
    size_t n_parts;
    froute *routes; /* each stream added, to its part: its changes go there */
    size_t n_routes;
    char **members;
    size_t n_members;
    bool ended;
    buf body;
};

void l0_changed_free(l0_changed *ch) {
    if (!ch) return;
    l0_strings_free(ch->added, ch->n_added);
    l0_strings_free(ch->removed, ch->n_removed);
    l0_strings_free(ch->refused, ch->n_refused);
    l0_strings_free(ch->why, ch->n_refused);
    memset(ch, 0, sizeof *ch);
}

static void follow_end(l0_follow *f) {
    for (size_t i = 0; i < f->n_parts; i++) {
        conn_free(f->parts[i].k);
        f->parts[i].k = NULL;
    }
    f->ended = true;
}

void l0_follow_close(l0_follow *f) {
    if (!f) return;
    follow_end(f);
    free(f->parts);
    for (size_t i = 0; i < f->n_routes; i++) free(f->routes[i].stream);
    free(f->routes);
    l0_strings_free(f->members, f->n_members);
    buf_free(&f->body);
    free(f);
}

/* a change (SubscribeMany: removes first): {"add":[..],"remove":[..]}, each left out if empty */
static void many_json(buf *b, const char *const *add, size_t na, const char *const *rem, size_t nr) {
    buf_u8(b, '{');
    if (na) {
        buf_str(b, "\"add\":[");
        for (size_t i = 0; i < na; i++) {
            if (i) buf_u8(b, ',');
            buf_json_str(b, add[i], strlen(add[i]));
        }
        buf_u8(b, ']');
    }
    if (nr) {
        buf_str(b, na ? ",\"remove\":[" : "\"remove\":[");
        for (size_t i = 0; i < nr; i++) {
            if (i) buf_u8(b, ',');
            buf_json_str(b, rem[i], strlen(rem[i]));
        }
        buf_u8(b, ']');
    }
    buf_u8(b, '}');
}

static l0_status route(l0_follow *f, const char *stream, size_t part) {
    for (size_t i = 0; i < f->n_routes; i++)
        if (!strcmp(f->routes[i].stream, stream)) {
            f->routes[i].part = part;
            return L0_OK;
        }
    froute *v = realloc(f->routes, (f->n_routes + 1) * sizeof *v);
    if (!v) return L0_NOMEM;
    f->routes = v;
    if (!(v[f->n_routes].stream = strdup(stream))) return L0_NOMEM;
    v[f->n_routes++].part = part;
    return L0_OK;
}

static bool routed(const l0_follow *f, const char *stream, size_t *part) {
    for (size_t i = 0; i < f->n_routes; i++)
        if (!strcmp(f->routes[i].stream, stream)) {
            *part = f->routes[i].part;
            return true;
        }
    return false;
}

/* opens a part for node `node`'s streams `add` there, or on the next node that takes it */
static l0_status follow_part(l0_follow *f, size_t node, const char *const *add, size_t na) {
    l0_client *c = f->c;
    buf req = {0};
    many_json(&req, add, na, NULL, 0);
    l0_status st = req.oom ? L0_NOMEM : L0_IO;
    for (size_t k = 0; k < c->n && !req.oom; k++) {
        conn *kc;
        uint64_t deadline = now_ms() + c->rpc_ms;
        if ((st = dial(c, (node + k) % c->n, deadline, &kc))) continue;
        uint64_t id = kc->next_id++;
        if ((st = send_frame(kc, K_SUBSCRIBE_MANY, id, req.p, req.len, deadline))) {
            conn_free(kc);
            continue;
        }
        fpart *v = realloc(f->parts, (f->n_parts + 1) * sizeof *v);
        if (!v) {
            conn_free(kc);
            st = L0_NOMEM;
            break;
        }
        f->parts = v;
        v[f->n_parts] = (fpart){node, kc, id};
        for (size_t i = 0; i < na && !st; i++) st = route(f, add[i], f->n_parts);
        f->n_parts++;
        break;
    }
    buf_free(&req);
    return st;
}

l0_status l0_follow_open(l0_client *c, const char *const *streams, size_t n, l0_follow **out) {
    *out = NULL;
    c->err[0] = 0;
    for (size_t i = 0; i < n; i++)
        if (!streams || !streams[i] || !streams[i][0] || strlen(streams[i]) > MAX_NAME) return L0_INVALID;
    l0_follow *f = calloc(1, sizeof *f);
    const char **group = calloc(n ? n : 1, sizeof *group);
    if (!f || !group) {
        free(f);
        free(group);
        return L0_NOMEM;
    }
    f->c = c;
    l0_status st = L0_OK;
    /* each stream on its preferred node: a part for each node that has some, in their order */
    for (size_t node = 0; node < c->n && !st; node++) {
        size_t k = 0;
        for (size_t i = 0; i < n; i++)
            if (l0_preferred(c, streams[i]) == node) group[k++] = streams[i];
        if (k) st = follow_part(f, node, group, k);
    }
    if (!st && f->n_parts == 0) st = follow_part(f, 0, NULL, 0); /* (an empty set: one, a change fills it) */
    free(group);
    if (st) {
        if (!c->err[0]) seterr(c, "leader0: no node took the feed");
        l0_follow_close(f);
        return st;
    }
    *out = f;
    return L0_OK;
}

l0_status l0_follow_change(l0_follow *f, const char *const *add, size_t na, const char *const *rem, size_t nr) {
    l0_client *c = f->c;
    c->err[0] = 0;
    if (f->ended) return L0_CLOSED; /* (a part opened now would outlive it) */
    for (size_t i = 0; i < na; i++)
        if (!add[i] || !add[i][0] || strlen(add[i]) > MAX_NAME) return L0_INVALID;
    for (size_t i = 0; i < nr; i++)
        if (!rem[i]) return L0_INVALID;
    /* per node: its streams' removes (any part answers one that is no member) and adds (a
     * stream's part, else its preferred node's) */
    const char **a = calloc(na ? na : 1, sizeof *a), **r = calloc(nr ? nr : 1, sizeof *r);
    l0_status st = a && r ? L0_OK : L0_NOMEM;
    for (size_t node = 0; node < c->n && !st; node++) {
        size_t ka = 0, kr = 0, part = 0;
        bool has = false;
        for (size_t p = 0; p < f->n_parts; p++)
            if (f->parts[p].node == node) {
                part = p;
                has = true;
                break;
            }
        for (size_t i = 0; i < nr; i++) {
            size_t p;
            if (routed(f, rem[i], &p) ? f->parts[p].node == node : node == f->parts[0].node) r[kr++] = rem[i];
        }
        for (size_t i = 0; i < na; i++) {
            size_t p;
            if (routed(f, add[i], &p) ? f->parts[p].node == node : l0_preferred(c, add[i]) == node) a[ka++] = add[i];
        }
        if (!ka && !kr) continue;
        if (!has) {
            st = ka ? follow_part(f, node, a, ka) : L0_OK;
            continue;
        }
        buf req = {0};
        many_json(&req, a, ka, r, kr);
        st = req.oom ? L0_NOMEM : send_frame(f->parts[part].k, K_SUBSCRIBE_MANY, f->parts[part].id, req.p, req.len,
                                            now_ms() + c->rpc_ms);
        buf_free(&req);
        for (size_t i = 0; i < ka && !st; i++) st = route(f, a[i], part);
        if (st == L0_IO || st == L0_TIMEOUT) {
            seterr(c, "leader0: a change of the feed: its connection to %s closed", c->addrs[f->parts[part].node]);
            follow_end(f);
        }
    }
    free(a);
    free(r);
    return st;
}

/* the strings of a JSON array into *out (malloc'd), or false */
static bool strings_of(const jval *v, char ***out, size_t *n) {
    *out = NULL;
    *n = 0;
    if (!v) return true;
    if (v->t != J_ARR) return false;
    char **s = calloc(v->n ? v->n : 1, sizeof *s);
    if (!s) return false;
    for (size_t i = 0; i < v->n; i++)
        if (!json_str(&v->kids[i]) || !(s[i] = strdup(json_str(&v->kids[i])))) {
            l0_strings_free(s, i);
            return false;
        }
    *out = s;
    *n = v->n;
    return true;
}

static int by_name(const void *a, const void *b) { return strcmp(*(char *const *)a, *(char *const *)b); }

/* the members after a change's answer: its removes out, its adds in */
static l0_status members_apply(l0_follow *f, const l0_changed *ch) {
    for (size_t i = 0; i < ch->n_removed; i++)
        for (size_t m = 0; m < f->n_members; m++)
            if (!strcmp(f->members[m], ch->removed[i])) {
                free(f->members[m]);
                f->members[m] = f->members[--f->n_members];
                break;
            }
    for (size_t i = 0; i < ch->n_added; i++) {
        bool have = false;
        for (size_t m = 0; m < f->n_members && !have; m++) have = !strcmp(f->members[m], ch->added[i]);
        if (have) continue;
        char **v = realloc(f->members, (f->n_members + 1) * sizeof *v);
        if (!v) return L0_NOMEM;
        f->members = v;
        if (!(v[f->n_members] = strdup(ch->added[i]))) return L0_NOMEM;
        f->n_members++;
    }
    return L0_OK;
}

l0_status l0_follow_next(l0_follow *f, int timeout_ms, l0_events *out, l0_changed *changed, int *changed_got) {
    l0_client *c = f->c;
    c->err[0] = 0;
    *changed_got = 0;
    if (f->ended) return L0_CLOSED;
    uint64_t until = timeout_ms < 0 ? UINT64_MAX : now_ms() + (uint64_t)timeout_ms;
    for (;;) {
        /* a part with bytes now, else wait on them all */
        size_t ready = f->n_parts;
        for (size_t p = 0; p < f->n_parts && ready == f->n_parts; p++)
            if (readable(f->parts[p].k)) ready = p;
        if (ready == f->n_parts) {
            struct pollfd fds[64];
            size_t n = f->n_parts < 64 ? f->n_parts : 64;
            for (size_t p = 0; p < n; p++) fds[p] = (struct pollfd){f->parts[p].k->fd, POLLIN, 0};
            uint64_t now = now_ms();
            if (now >= until) return L0_TIMEOUT;
            uint64_t left = until - now;
            int r = poll(fds, n, left > 60000 ? 60000 : (int)left);
            if (r < 0 && errno != EINTR) return L0_IO;
            for (size_t p = 0; r > 0 && p < n && ready == f->n_parts; p++)
                if (fds[p].revents) ready = p;
            if (ready == f->n_parts) continue;
        }
        fpart *pt = &f->parts[ready];
        uint8_t kind;
        uint64_t id;
        l0_status st = read_frame(pt->k, &kind, &id, &f->body, now_ms() + c->rpc_ms + 30000);
        if (st) {
            seterr(c, "leader0: the feed ended: its connection to %s closed", c->addrs[pt->node]);
            follow_end(f);
            return st;
        }
        if (id != pt->id) continue;
        if (kind == K_PUSH) {
            l0_batch b;
            if ((st = l0_batch_decode(f->body.p, f->body.len, &b))) {
                seterr(c, "leader0: a push of the feed does not read");
                follow_end(f);
                return st;
            }
            l0_events_free(out);
            *out = b.events;
            if (out->n) return L0_OK;
            continue;
        }
        jdoc d;
        if (kind != K_CONTROL_RESP || !json_parse((const char *)f->body.p, f->body.len, &d)) {
            seterr(c, "leader0: the feed ended: %.*s", (int)f->body.len, (const char *)f->body.p);
            follow_end(f);
            return kind == K_ERROR ? L0_REMOTE : L0_PROTOCOL;
        }
        l0_changed ch = {0};
        const jval *refused = json_get(&d.root, "refused");
        bool ok = strings_of(json_get(&d.root, "added"), &ch.added, &ch.n_added) &&
                  strings_of(json_get(&d.root, "removed"), &ch.removed, &ch.n_removed) &&
                  (!refused || refused->t == J_ARR);
        if (ok && refused && refused->n) {
            ch.refused = calloc(refused->n, sizeof *ch.refused);
            ch.why = calloc(refused->n, sizeof *ch.why);
            ok = ch.refused && ch.why;
            for (size_t i = 0; ok && i < refused->n; i++) {
                const jval *e = &refused->kids[i];
                ok = e->t == J_ARR && e->n == 2 && json_str(&e->kids[0]) && json_str(&e->kids[1]) &&
                     (ch.refused[i] = strdup(json_str(&e->kids[0]))) && (ch.why[i] = strdup(json_str(&e->kids[1])));
                if (ok) ch.n_refused = i + 1;
            }
            if (!ok) { /* (each pair freed by l0_changed_free: the counts say how many) */
                for (size_t i = ch.n_refused; i < refused->n; i++) {
                    free(ch.refused[i]);
                    free(ch.why[i]);
                }
            }
        }
        json_free(&d);
        if (!ok) {
            l0_changed_free(&ch);
            seterr(c, "leader0: a change's answer that does not read");
            follow_end(f);
            return L0_PROTOCOL;
        }
        if ((st = members_apply(f, &ch))) {
            l0_changed_free(&ch);
            return st;
        }
        l0_changed_free(changed);
        *changed = ch;
        *changed_got = 1;
        return L0_OK;
    }
}

l0_status l0_follow_members(const l0_follow *f, char ***names, size_t *n) {
    *names = calloc(f->n_members ? f->n_members : 1, sizeof **names);
    *n = 0;
    if (!*names) return L0_NOMEM;
    for (size_t i = 0; i < f->n_members; i++)
        if (!((*names)[i] = strdup(f->members[i]))) {
            l0_strings_free(*names, i);
            *names = NULL;
            return L0_NOMEM;
        }
    *n = f->n_members;
    qsort(*names, *n ? *n : 0, sizeof **names, by_name);
    return L0_OK;
}
