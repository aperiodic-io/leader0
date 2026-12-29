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
#include <sys/ioctl.h>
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

typedef struct conn {
    int fd;
#ifdef LEADER0_TLS
    SSL *ssl;
#endif
    uint64_t next_id;
    /* its dial (conn_begin, conn_step), not after `by`: the addresses left to try */
    enum { DIALS, SHAKES, GREETS, UP } state;
    struct addrinfo *res, *at;
    uint64_t by;
    /* one that no call blocks on: what is to be written of `out` (its hello, `hail` bytes, until it
     * is UP), the frame that is being read, and how many were; what a read and a write that do
     * nothing wait for */
    buf out, in;
    size_t out_at, hail, have, need;
    uint8_t h[13];
    uint64_t heard;
    short rd_ev, wr_ev;
    bool dead;
    uint64_t asked; /* a lane's: since when a question has no answer (0: none is out) */
    int64_t left; /* what a turn reads of it still: a node may send without end */
    unsigned *open; /* its node's, that it counts in since it is UP */
} conn;

/* a node, the learnt ones too: its id once a node said it; the connection it is asked on whom it
 * follows, and where a stream is; what the asks of the appends whose home it is gave */
struct node {
    bool has_id, up; /* up: a connection to it was opened, and none failed since */
    /* 1, and how many connections to it are open: the lane, the link, producers', readers'. The last
     * of them all frees it: a producer may be freed after its client */
    unsigned *open;
    uint64_t id;
    conn *lane;
    asking ask;
    bool waits; /* where_is waits for its answer */
};

struct l0_client {
    /* the nodes: the n given, then those learnt from others' answers (`all`), which producers'
     * appends alone go to */
    char **addrs;
    size_t n, all;
    struct node *nodes;
    struct pollfd *fds; /* (room for a lane and a producer's connection a node) */
    /* when a node last said whom it follows, and when one last said nothing of it (0: never); when
     * the lanes were last read to their end; the client's first ms */
    uint64_t names, nothing, listened, born;
    /* the question of where a stream is that waits for its first answer, and that */
    uint64_t start;
    bool started;
    size_t start_by;
    jdoc start_doc;
    char *token;
    uint32_t rpc_ms, append_ms;
    char *ca_file, *server_name;
    conn **links;
    /* for each node as a preferred one: the node that took an append in its place, till when */
    struct detour {
        size_t node;
        uint64_t until;
    } *detours;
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

static bool node_init(struct node *x, size_t i) {
    memset(x, 0, sizeof *x);
    asking_init(&x->ask, i);
    x->open = malloc(sizeof *x->open);
    if (x->open) *x->open = 1;
    return x->open;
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
    c->n = c->all = n;
    c->born = now_ms();
    c->addrs = calloc(n, sizeof *c->addrs);
    c->nodes = calloc(n, sizeof *c->nodes);
    c->fds = calloc(2 * n, sizeof *c->fds);
    bool ok = c->nodes != NULL;
    for (size_t i = 0; ok && i < n; i++) ok = node_init(&c->nodes[i], i);
    c->links = calloc(n, sizeof *c->links);
    c->detours = calloc(n, sizeof *c->detours);
    c->token = dupstr(token);
    c->rpc_ms = opts && opts->rpc_timeout_ms ? opts->rpc_timeout_ms : RPC_TIMEOUT_MS;
    c->append_ms = opts && opts->append_deadline_ms ? opts->append_deadline_ms : APPEND_DEADLINE_MS;
    if (opts) {
        c->ca_file = dupstr(opts->ca_file);
        c->server_name = dupstr(opts->server_name);
    }
    ok = ok && c->addrs && c->fds && c->links && c->detours && c->token && (!opts || !opts->ca_file || c->ca_file) &&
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

static void open_less(unsigned *open) {
    if (open && !--*open) free(open);
}

static void conn_free(conn *k) {
    if (!k) return;
    open_less(k->open);
#ifdef LEADER0_TLS
    if (k->ssl) SSL_free(k->ssl);
#endif
    if (k->fd >= 0) close(k->fd);
    if (k->res) freeaddrinfo(k->res);
    buf_free(&k->out);
    buf_free(&k->in);
    free(k);
}

void l0_close(l0_client *c) {
    if (!c) return;
    for (size_t i = 0; i < c->n; i++)
        if (c->links) conn_free(c->links[i]);
    for (size_t i = 0; i < c->all; i++) {
        if (c->nodes) conn_free(c->nodes[i].lane), open_less(c->nodes[i].open);
        if (c->addrs) free(c->addrs[i]);
    }
    free(c->nodes);
    free(c->fds);
    free(c->links);
    free(c->detours);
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

/* Reads or writes some of n bytes: how many; 0 if none now (k->rd_ev, wr_ev: what to wait for);
 * -1 if the connection is gone. */
static ssize_t io_some(conn *k, uint8_t *p, size_t n, bool wr) {
    short *ev = wr ? &k->wr_ev : &k->rd_ev;
    *ev = wr ? POLLOUT : POLLIN;
#ifdef LEADER0_TLS
    if (k->ssl) {
        int len = n > 1u << 30 ? 1 << 30 : (int)n;
        ERR_clear_error(); /* (another connection's failure is not this one's) */
        int r = wr ? SSL_write(k->ssl, p, len) : SSL_read(k->ssl, p, len);
        if (r > 0) return r;
        int e = SSL_get_error(k->ssl, r);
        *ev = e == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
        return e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE ? 0 : -1;
    }
#endif
    for (;;) {
        ssize_t r = wr ? send(k->fd, p, n, MSG_NOSIGNAL) : recv(k->fd, p, n, 0);
        if (r > 0) return r;
        if (r == 0) return -1;
        if (errno == EINTR) continue;
        return errno == EAGAIN || errno == EWOULDBLOCK ? 0 : -1;
    }
}

static l0_status io_all(conn *k, uint8_t *p, size_t n, bool wr, uint64_t deadline) {
    while (n > 0) {
        ssize_t r = io_some(k, p, n, wr);
        if (r < 0) return L0_IO;
        l0_status st = r ? L0_OK : wait_fd(k->fd, wr ? k->wr_ev : k->rd_ev, deadline);
        if (st) return st;
        p += r;
        n -= (size_t)r;
    }
    return L0_OK;
}

/* whether bytes were taken off its socket that no read has had: a poll does not tell of them */
static bool pending(const conn *k) {
#ifdef LEADER0_TLS
    return k->ssl && SSL_pending(k->ssl) > 0;
#else
    (void)k;
    return false;
#endif
}

/* how many bytes a connection holds that no read has had (over TLS, no fewer) */
static int64_t waiting(const conn *k) {
    int came = 0;
    if (ioctl(k->fd, FIONREAD, &came)) came = 0;
#ifdef LEADER0_TLS
    if (k->ssl) return (int64_t)came + SSL_pending(k->ssl);
#endif
    return came;
}

/* whether a read would find bytes now (or the connection's end) */
static bool readable(conn *k) {
    if (pending(k)) return true;
    struct pollfd p = {k->fd, POLLIN, 0};
    return poll(&p, 1, 0) > 0;
}

static l0_status send_frame(conn *k, uint8_t kind, uint64_t id, const uint8_t *body, size_t n, uint64_t deadline) {
    buf f = {0};
    frame_encode(&f, kind, id, body, n);
    if (f.oom) return L0_NOMEM;
    l0_status st = io_all(k, f.p, f.len, true, deadline);
    buf_free(&f);
    return st;
}

static l0_status read_frame(conn *k, uint8_t *kind, uint64_t *id, buf *body, uint64_t deadline) {
    uint8_t h[13];
    uint32_t n;
    l0_status st = io_all(k, h, 13, false, deadline);
    if (st) return st;
    if ((st = frame_header(h, kind, id, &n))) return st;
    body->len = 0;
    if (!buf_reserve(body, n ? n : 1)) return L0_NOMEM;
    if ((st = io_all(k, body->p, n, false, deadline))) return st;
    body->len = n;
    return L0_OK;
}

/* Queues a frame on a connection that no call blocks on: false, and nothing queued, if there is no
 * memory for it. */
static bool conn_queue(conn *k, uint8_t kind, uint64_t id, const uint8_t *body, size_t n) {
    if (k->out_at > k->out.len / 2) {
        memmove(k->out.p, k->out.p + k->out_at, k->out.len - k->out_at);
        k->out.len -= k->out_at;
        k->hail = k->hail > k->out_at ? k->hail - k->out_at : 0;
        k->out_at = 0;
    }
    if (!buf_reserve(&k->out, 13 + n)) {
        k->out.oom = false; /* (what it holds is whole still) */
        return false;
    }
    frame_encode(&k->out, kind, id, body, n);
    return true;
}

static bool conn_unsent(const conn *k) { return k->out_at < (k->state == UP ? k->out.len : k->hail); }

/* Writes what may be written now. */
static void conn_write(conn *k) {
    if (k->state < GREETS) return;
    while (!k->dead && conn_unsent(k)) {
        ssize_t w = io_some(k, k->out.p + k->out_at, (k->state == UP ? k->out.len : k->hail) - k->out_at, true);
        if (w == 0) return;
        if (w < 0) k->dead = true;
        else k->out_at += (size_t)w;
    }
}

/* Reads a frame into k->in: *got false if none is whole yet, or all that had come was read. */
static l0_status conn_frame(conn *k, uint8_t *kind, uint64_t *id, bool *got) {
    *got = false;
    for (;;) {
        bool head = k->have < 13;
        size_t want = head ? 13 : 13 + k->need;
        if (!head && k->have == want) break;
        if (k->left <= 0 && !pending(k)) return L0_OK;
        ssize_t r = io_some(k, head ? k->h + k->have : k->in.p + (k->have - 13), want - k->have, false);
        if (r <= 0) return r ? L0_IO : L0_OK;
        k->left -= r;
        k->have += (size_t)r;
        if (!head || k->have < 13) continue;
        uint32_t n;
        l0_status st = frame_header(k->h, kind, id, &n);
        if (st) return st;
        k->in.len = 0;
        k->need = n;
        if (!buf_reserve(&k->in, n ? n : 1)) return L0_NOMEM;
    }
    uint32_t n;
    frame_header(k->h, kind, id, &n);
    k->in.len = n;
    k->have = 0;
    k->heard++;
    *got = true;
    return L0_OK;
}

/* what a poll of it waits for */
static short conn_events(const conn *k) {
    if (k->state == DIALS) return POLLOUT;
    return (short)(POLLIN | k->rd_ev | (k->state == SHAKES || conn_unsent(k) ? k->wr_ev : 0));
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
    SSL_CTX_set_mode(x, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    c->tls = x;
    return L0_OK;
}
#endif

/* Connects to the next of the node's addresses that takes a connection: false if none does. */
static bool conn_next(conn *k) {
    if (k->fd >= 0) close(k->fd);
    k->fd = -1;
    for (struct addrinfo *a = k->at; a; a = a->ai_next) {
        int fd = socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC | SOCK_NONBLOCK, a->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, a->ai_addr, a->ai_addrlen) == 0 || errno == EINPROGRESS) {
            k->fd = fd;
            k->at = a->ai_next;
            return true;
        }
        close(fd);
    }
    return false;
}

/* Begins to dial node i, for conn_step to go on with: not after `by`. */
static l0_status conn_begin(l0_client *c, size_t i, uint64_t by, conn **out) {
    char host[256], port[16];
    bool tls = false;
    *out = NULL;
    split_addr(c->addrs[i], &tls, host, sizeof host, port, sizeof port);
    conn *k = calloc(1, sizeof *k);
    if (!k) return L0_NOMEM;
    k->fd = -1;
    k->next_id = 2;
    k->by = by;
    k->rd_ev = POLLIN;
    k->wr_ev = POLLOUT;
    buf hello = {0};
    ctl_hello(&hello, c->token);
    bool said = !hello.oom && conn_queue(k, K_HELLO, 1, hello.p, hello.len);
    buf_free(&hello);
    k->hail = k->out.len;
    struct addrinfo hints = {0};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    int gai = said ? getaddrinfo(host, port, &hints, &k->res) : 0;
    k->at = k->res;
    if (said && !gai && conn_next(k)) {
        *out = k;
        return L0_OK;
    }
    if (gai) seterr(c, "leader0: %s: %s", c->addrs[i], gai_strerror(gai));
    else if (said) seterr(c, "leader0: cannot connect to %s", c->addrs[i]);
    conn_free(k);
    return said ? L0_IO : L0_NOMEM;
}

#ifdef LEADER0_TLS
/* The handshake as far as it goes now: *done once it is over. */
static l0_status conn_shakes(l0_client *c, size_t i, conn *k, bool *done) {
    char host[256], port[16];
    bool tls;
    split_addr(c->addrs[i], &tls, host, sizeof host, port, sizeof port);
    if (!k->ssl) {
        l0_status st = tls_ctx(c);
        if (st || !(k->ssl = SSL_new(c->tls))) return st ? st : L0_NOMEM;
        const char *name = c->server_name ? c->server_name : host;
        SSL_set_fd(k->ssl, k->fd);
        SSL_set_tlsext_host_name(k->ssl, name);
        X509_VERIFY_PARAM *vp = SSL_get0_param(k->ssl);
        if (!X509_VERIFY_PARAM_set1_ip_asc(vp, name)) SSL_set1_host(k->ssl, name);
    }
    ERR_clear_error();
    int r = SSL_connect(k->ssl);
    if ((*done = r == 1)) return L0_OK;
    int e = SSL_get_error(k->ssl, r);
    k->rd_ev = k->wr_ev = e == SSL_ERROR_WANT_WRITE ? POLLOUT : POLLIN;
    if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) return L0_OK;
    long v = SSL_get_verify_result(k->ssl);
    seterr(c, "leader0: TLS to %s: %s", c->addrs[i],
           v != X509_V_OK ? X509_verify_cert_error_string(v) : "handshake failed");
    return L0_IO;
}
#endif

/* Node i took the hello of its connection k. */
static void greets(l0_client *c, size_t i, conn *k) {
    k->state = UP;
    k->heard = 0; /* (a hello answers no append) */
    c->nodes[i].up = true;
    k->open = c->nodes[i].open;
    ++*k->open;
}

/* whether a connection to node i is open, and none failed since the last was opened */
static bool connected(const l0_client *c, size_t i) { return c->nodes[i].up && *c->nodes[i].open > 1; }

/* Goes on with node i's connection k as far as it can now: its dial, its hello (the node answers an
 * accepted one with an Ack of its peer protocol, and closes the connection otherwise), and what is
 * to be written. An error is its end. */
static l0_status conn_step(l0_client *c, size_t i, conn *k) {
    int came = 0;
    k->left = ioctl(k->fd, FIONREAD, &came) ? 1 : (int64_t)came + 1; /* (its end too) */
    if (k->state == DIALS) {
        struct pollfd w = {k->fd, POLLOUT, 0};
        if (poll(&w, 1, 0) <= 0) return L0_OK;
        int e = 0, one = 1;
        socklen_t el = sizeof e;
        if (getsockopt(k->fd, SOL_SOCKET, SO_ERROR, &e, &el) || e) {
            if (conn_next(k)) return L0_OK;
            seterr(c, "leader0: cannot connect to %s", c->addrs[i]);
            return L0_IO;
        }
        setsockopt(k->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        k->state = strncmp(c->addrs[i], "tls://", 6) ? GREETS : SHAKES;
    }
#ifdef LEADER0_TLS
    if (k->state == SHAKES) {
        bool done;
        l0_status st = conn_shakes(c, i, k, &done);
        if (st || !done) return st;
        k->state = GREETS;
    }
#endif
    conn_write(k);
    if (k->state == GREETS) {
        uint8_t kind;
        uint64_t id;
        bool got = false;
        l0_status st = k->dead ? L0_IO : conn_frame(k, &kind, &id, &got);
        if (st) {
            seterr(c, "leader0: hello to %s: connection closed (a token the node does not take closes the connection)",
                   c->addrs[i]);
            return st;
        }
        if (!got) return L0_OK;
        if (kind == K_ERROR) {
            seterr(c, "leader0: hello to %s refused: %.*s", c->addrs[i], (int)k->in.len, (const char *)k->in.p);
            return L0_REMOTE;
        }
        uint32_t proto = kind == K_ACK && k->in.len >= 4 ? rd32(k->in.p) : 0;
        if (proto < OLDEST_PEER_PROTOCOL) {
            seterr(c, "leader0: an older node: %s: a node of peer protocol %u (0: its hello answer says none): this client speaks %u",
                   c->addrs[i], proto, PEER_PROTOCOL);
            return L0_OLD_PROTOCOL;
        }
        greets(c, i, k);
        conn_write(k);
    }
    if (k->dead) seterr(c, "leader0: %s: connection closed", c->addrs[i]);
    return k->dead ? L0_IO : L0_OK;
}

/* why a dial that is out of time failed */
static void dial_late(l0_client *c, size_t i, const conn *k) {
    if (k->state == DIALS) seterr(c, "leader0: cannot connect to %s: no answer in time", c->addrs[i]);
    else if (k->state == SHAKES) seterr(c, "leader0: TLS to %s: handshake failed", c->addrs[i]);
    else seterr(c, "leader0: hello to %s: no answer in time (a token the node does not take closes the connection)", c->addrs[i]);
}

/* Opens a connection to node i and says hello (`dial`). */
static l0_status dial(l0_client *c, size_t i, uint64_t deadline, conn **out) {
    conn *k;
    *out = NULL;
    l0_status st = conn_begin(c, i, deadline, &k);
    if (st) return st;
    while (!(st = conn_step(c, i, k)) && k->state != UP)
        if ((st = wait_fd(k->fd, conn_events(k), deadline))) {
            if (st == L0_TIMEOUT) dial_late(c, i, k);
            break;
        }
    if (st) {
        conn_free(k);
        return st;
    }
    *out = k;
    return L0_OK;
}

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
        if (!(st = read_frame(k, rkind, &got, resp, deadline)) && got != id && now_ms() >= deadline) st = L0_TIMEOUT;
        if (st) goto fail;
    } while (got != id); /* (an answer to a request given up on before) */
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

/* ---- whom the nodes follow (R21; the asking itself is follow.c's) ---- */

/* how long a node has to say where a stream is before the next is asked too */
#define ASKED_NEXT_MS 25u
/* how long nodes that say nothing of a leader are not asked again */
#define LEADERLESS_MS 10000u
/* a question's id on a lane: whom a node follows (with the home it is of, and when it was asked: ms
 * since the client's birth), or where a stream is */
#define ASK_ID (UINT64_C(1) << 63)
#define START_ID (UINT64_C(1) << 62)
#define ASKED_BITS 44

static uint64_t max64(uint64_t a, uint64_t b) { return a > b ? a : b; }
static uint64_t min64(uint64_t a, uint64_t b) { return a < b ? a : b; }

/* Whether the nodes say whom they follow: one did lately, or was the last to answer. */
static bool leads(const l0_client *c) {
    return c->names && (c->names >= c->nothing || now_ms() - c->names < LEADERLESS_MS);
}

/* till when the nodes are not asked: they were lately, and none names a leader */
static uint64_t unasked_till(const l0_client *c) {
    return c->nothing && !leads(c) ? c->nothing + LEADERLESS_MS : 0;
}

/* a node answered where a stream is, with whom it follows or without */
static void heard(l0_client *c, bool follows) { *(follows ? &c->names : &c->nothing) = now_ms(); }

static bool whom_in(const jdoc *d, uint64_t *term) {
    return json_u64(json_get(json_get(&d->root, "follows"), "term"), term);
}

/* how many nodes are learnt at most: an answer may list any number, and each is one more to poll */
#define LEARNT_MAX 256u

/* One more node, learnt: false if there is no memory for it. */
static bool learn(l0_client *c, const char *addr) {
    size_t n = c->all + 1;
    char **a = realloc(c->addrs, n * sizeof *a);
    if (a) c->addrs = a;
    struct node *v = realloc(c->nodes, n * sizeof *v);
    if (v) c->nodes = v;
    struct pollfd *f = realloc(c->fds, 2 * n * sizeof *f);
    if (f) c->fds = f;
    if (!a || !v || !f || !node_init(&v[n - 1], n - 1)) return false;
    if (!(a[n - 1] = strdup(addr))) {
        free(v[n - 1].open);
        return false;
    }
    c->all = n;
    return true;
}

/* A node that moved, with no room to learn one more: at its new address in a place that it was learnt
 * at before (-1: it has none). Whoever sends to that place means this node. False: no memory. */
static bool moves(l0_client *c, uint64_t id, const char *addr, int64_t *at) {
    for (size_t k = c->n; k < c->all && *at < 0; k++)
        if (c->nodes[k].id == id && !connected(c, k)) *at = (int64_t)k;
    if (*at < 0) return true;
    struct node *x = &c->nodes[*at];
    char *a = strdup(addr);
    if (!a) return false;
    free(c->addrs[*at]);
    c->addrs[*at] = a;
    if (x->lane && x->lane->state != UP) { /* (a dial of where it was) */
        conn_free(x->lane);
        x->lane = NULL;
    }
    return true;
}

/* Where the node m of node i's answer is here (*at; -1: it names no address that reads, or there is no
 * room for it), learnt if it is new. By its id: a node may be known here by another address than the
 * others have. One that is not connected there may have moved, and is looked for at the address it has
 * now. False: no memory. */
static bool member_at(l0_client *c, size_t i, const jval *m, int64_t *at) {
    const char *a = json_str(json_get(m, "addr"));
    char h[256], port[16];
    uint64_t id;
    bool tls;
    *at = -1;
    if (!a || !json_u64(json_get(m, "id"), &id)) return true;
    for (size_t k = 0; k < c->all && *at < 0; k++) {
        const struct node *x = &c->nodes[k];
        if (x->has_id && x->id == id && (connected(c, k) || !strcmp(c->addrs[k], a))) *at = (int64_t)k;
    }
    if (*at < 0 && !*a) *at = (int64_t)i; /* (the node itself) */
    for (size_t k = 0; k < c->all && *at < 0; k++)
        if (!strcmp(c->addrs[k], a)) *at = (int64_t)k;
    if (*at < 0) {
        if (!split_addr(a, &tls, h, sizeof h, port, sizeof port)) return true;
#ifndef LEADER0_TLS
        if (tls) return true;
#endif
        bool room = c->all < c->n + LEARNT_MAX;
        if (room ? !learn(c, a) : !moves(c, id, a, at)) return false;
        if (room) *at = (int64_t)c->all - 1;
        if (*at < 0) return true;
    }
    for (size_t k = 0; k < c->all; k++)
        if (c->nodes[k].id == id) c->nodes[k].has_id = false;
    c->nodes[*at].has_id = true;
    c->nodes[*at].id = id;
    return true;
}

/* Whom node i follows, as its answer says, and the first node it lists (-1: none). False: no memory
 * to learn a node of it (an answer to be asked for again: its leader may be that one). */
static bool whom(l0_client *c, size_t i, const jdoc *d, follow_said *s, int64_t *first) {
    const jval *ns = json_get(&d->root, "nodes"), *f = json_get(&d->root, "follows");
    uint64_t leader, id;
    *s = (follow_said){SAYS_NOTHING, 0};
    *first = -1;
    if (!whom_in(d, &s->term)) return true;
    s->leader = NOBODY;
    bool led = json_u64(json_get(f, "leader"), &leader);
    for (size_t k = 0; ns && ns->t == J_ARR && k < ns->n; k++) {
        int64_t at;
        if (!member_at(c, i, &ns->kids[k], &at)) return false;
        if (k == 0) *first = at;
        if (led && json_u64(json_get(&ns->kids[k], "id"), &id) && id == leader)
            s->leader = at < 0 ? SAYS_NOTHING : at; /* (it follows one, whom this client cannot reach) */
    }
    return true;
}

/* Takes a frame of node i's lane. */
static void lane_takes(l0_client *c, size_t i, uint8_t kind, uint64_t id, uint64_t now) {
    const buf *b = &c->nodes[i].lane->in;
    jdoc d;
    bool named = kind == K_CONTROL_RESP && json_parse((const char *)b->p, b->len, &d);
    if (named && (!op_of(&d) || strcmp(op_of(&d), "nodes"))) {
        json_free(&d);
        named = false;
    }
    uint64_t term;
    if (named) heard(c, whom_in(&d, &term));
    if (id & ASK_ID) {
        size_t home = (size_t)((id & ~ASK_ID) >> ASKED_BITS);
        int64_t asked = (int64_t)(id & ((UINT64_C(1) << ASKED_BITS) - 1)), first;
        follow_said s = {NOBODY, 0}; /* (a refusal names nobody; and it has nothing to say of a leader, */
        if (kind == K_ERROR && !c->names) heard(c, false); /* unless some node ever had) */
        if ((kind == K_ERROR || (named && whom(c, i, &d, &s, &first))) && home < c->all) { /* (a node says which) */
            /* (it came once the lanes were read before this: in time, if the caller was away since) */
            uint64_t came = i == home ? max64(c->listened, c->born + (uint64_t)asked) : now;
            asking_said(&c->nodes[home].ask, i, asked, (int64_t)(came - c->born), s);
        }
    } else if (id == c->start && c->nodes[i].waits) {
        c->nodes[i].waits = false;
        if (named && !c->started) {
            c->started = true;
            c->start_by = i;
            c->start_doc = d;
            return;
        }
    }
    if (named) json_free(&d);
}

/* Goes on with node i's lane, and takes what it said. */
static void lane_read(l0_client *c, size_t i, uint64_t now) {
    conn *k = c->nodes[i].lane;
    bool got = true;
    l0_status st = conn_step(c, i, k);
    while (!st && got && k->state == UP) {
        uint8_t kind;
        uint64_t id;
        st = conn_frame(k, &kind, &id, &got);
        if (st || !got) break;
        k->asked = 0;
        lane_takes(c, i, kind, id, now);
    }
    if (!st) return;
    conn_free(k);
    c->nodes[i].lane = NULL;
    c->nodes[i].up = false;
    c->nodes[i].waits = false;
}

/* Node i's lane, dialled if it has none: false if it cannot be. */
static bool lane_open(l0_client *c, size_t i, uint64_t now) {
    return c->nodes[i].lane || !conn_begin(c, i, now + c->rpc_ms, &c->nodes[i].lane);
}

/* Asks node i on its lane: false if it cannot be. A lane that took too long over an answer, or its
 * dial, is let go: the node may be back at another. */
static bool lane_ask(l0_client *c, size_t i, const buf *q, uint64_t id, uint64_t now) {
    conn *k = c->nodes[i].lane;
    if (k && ((k->state != UP && now >= k->by) || (k->asked && now - k->asked >= c->rpc_ms))) {
        conn_free(k);
        c->nodes[i].lane = NULL;
        c->nodes[i].up = false;
    }
    if (c->nodes[i].lane) lane_read(c, i, now);
    if (!lane_open(c, i, now)) return false;
    k = c->nodes[i].lane;
    if (k->state == UP && conn_unsent(k)) return true; /* (it reads nothing: no more is written) */
    if (q->oom || !conn_queue(k, K_CONTROL, id, q->p, q->len)) return false;
    if (!k->asked) k->asked = now;
    if (k->state == UP) conn_write(k);
    return true;
}

/* The lanes into c->fds, node i's at i; and those ready read. */
static void lanes_watch(l0_client *c) {
    for (size_t i = 0; i < c->all; i++) {
        const conn *k = c->nodes[i].lane;
        c->fds[i] = (struct pollfd){k ? k->fd : -1, k ? conn_events(k) : 0, 0};
    }
}
static void lanes_read(l0_client *c, size_t n, uint64_t now) {
    char why[sizeof c->err];
    bool did = false;
    for (size_t i = 0; i < n; i++) {
        if (!c->nodes[i].lane || !(c->fds[i].revents || c->nodes[i].lane->dead)) continue;
        if (!did) memcpy(why, c->err, sizeof why);
        did = true;
        lane_read(c, i, now);
    }
    if (did) memcpy(c->err, why, sizeof why); /* (what an ask met is no call's error) */
    c->listened = now;
}

/* Asks where `stream` is, the nodes given in turn from `start`, the next once those asked failed or
 * ASKED_NEXT_MS went by: the answer that came first (d, for the caller to free) and whose it is. */
static bool where_is(l0_client *c, const char *stream, size_t start, jdoc *d, size_t *by) {
    static const uint64_t mask = START_ID - 1;
    buf q = {0};
    ctl_stream(&q, "nodes", stream);
    c->start = START_ID | ((c->start + 1) & mask);
    c->started = false;
    uint64_t next = 0, limit = 0;
    for (size_t asked = 0; !c->started;) {
        uint64_t now = now_ms();
        bool out = false;
        for (size_t i = 0; i < c->n; i++) out = out || c->nodes[i].waits;
        if (asked < c->n && (!out || now >= next)) {
            size_t i = (start + asked++) % c->n;
            c->nodes[i].waits = lane_ask(c, i, &q, c->start, now);
            next = now + ASKED_NEXT_MS;
            limit = now + c->rpc_ms;
            continue;
        }
        if (!out || (asked == c->n && now >= limit)) break;
        lanes_watch(c);
        uint64_t till = asked < c->n ? next : limit;
        poll(c->fds, (nfds_t)c->all, till - now > 60000 ? 60000 : (int)(till - now));
        lanes_read(c, c->all, now_ms());
    }
    for (size_t i = 0; i < c->n; i++) c->nodes[i].waits = false;
    buf_free(&q);
    *d = c->start_doc;
    *by = c->start_by;
    return c->started;
}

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

/* Takes an attempt's answer: true if it settles the append, its outcome in *out. */
static bool settle(l0_client *c, tries *t, l0_status st, bool sent, uint8_t kind, const uint8_t *ack,
                   size_t alen, l0_status *out) {
    if (st == L0_OLD_PROTOCOL) { /* a deployment to fix: it was sent nothing */
        *out = t->unknown ? L0_OUTCOME_UNKNOWN : st;
        return true;
    }
    if (st) {
        t->unknown = t->unknown || sent;
        return false;
    }
    if (kind != K_ACK || !alen || ack_len(ack, alen) != alen) {
        seterr(c, "leader0: bad ack (kind %u, %zu bytes)", kind, alen);
        t->unknown = true; /* (of whatever it was to say) */
        return false;
    }
    return settle_ack(c, t, ack, out);
}

/* how long to wait after `round` rounds of the nodes */
static uint64_t backoff_ms(unsigned round) {
    unsigned shift = round > 1 ? round - 1 : 0;
    uint64_t d = 25u << (shift > 6 ? 6 : shift);
    if (d > 1000) d = 1000;
    return d / 2 + (uint64_t)rand() % (d / 2 + 1);
}

static void backoff(unsigned round, uint64_t deadline) {
    uint64_t d = backoff_ms(round), now = now_ms();
    if (now + d > deadline) d = deadline > now ? deadline - now : 0;
    struct timespec ts = {(time_t)(d / 1000), (long)(d % 1000) * 1000000};
    while (nanosleep(&ts, &ts) && errno == EINTR) {
    }
}

/* how long appends that begin at a node go on at the one that took one in its place */
#define AWAY_FOR_MS 10000u
/* `append_from`'s home: the node it begins at is the preferred one */
#define HOME SIZE_MAX

/* The node an append that begins at `preferred` is sent to first: a node that did not settle one
 * lately is left for the one that did (a node cut off from its cluster answers only after its
 * timeout, if it does). */
static size_t from_node(const l0_client *c, size_t preferred) {
    const struct detour *d = &c->detours[preferred];
    return now_ms() < d->until ? d->node : preferred;
}

/* Where the retries of a batch sent to `sent_to` begin: the node that has since taken one in
 * `home`'s place, else the next one. */
static size_t after_node(const l0_client *c, size_t home, size_t sent_to) {
    size_t node = from_node(c, home);
    return node != sent_to ? node : (sent_to + 1) % c->n;
}

/* Sends an Append body (u8 copies | batch) from node `node` on, round-robin, until it settles or
 * the deadline (`appendQueued`). `home`: the preferred node, where `node` is already one after it;
 * HOME: `node` is the preferred one. *last (if not NULL): the node it was sent to last. */
static l0_status append_from(l0_client *c, size_t node, const buf *body, tries *t, uint64_t deadline, size_t home,
                             size_t *last) {
    buf resp = {0};
    bool passed = home != HOME;
    if (!passed) {
        home = node % c->n;
        node = from_node(c, home);
    }
    l0_status out = L0_OUTCOME_UNKNOWN;
    for (;;) {
        t->attempt++;
        uint8_t kind = 0;
        bool sent;
        if (last) *last = node % c->n;
        l0_status st = call(c, node % c->n, K_APPEND, body->p, body->len, &kind, &resp, &sent);
        if (settle(c, t, st, sent, kind, resp.p, resp.len, &out)) {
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
    buf_free(&resp);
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
    l0_status st = append_from(c, node, &body, &t, now_ms() + c->append_ms, HOME, NULL);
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
    buf frame = {0}, resp = {0};
    size_t *sent_to = calloc(n ? n : 1, sizeof *sent_to);
    retry *left = calloc(n ? n : 1, sizeof *left); /* (now: after the sends it could say nothing) */
    if (!sent_to || !left) {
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
            uint8_t kind = 0;
            bool sent;
            const uint8_t *body = k == 1 ? bodies[parts[0]].p : frame.p;
            size_t blen = k == 1 ? bodies[parts[0]].len : frame.len;
            size_t to = from_node(c, node);
            l0_status st = call(c, to, k == 1 ? K_APPEND : K_APPEND_MANY, body, blen, &kind, &resp, &sent);
            if (!st && k > 1 && (kind != K_ACK || !acks_split(resp.p, resp.len, k))) {
                seterr(c, "leader0: %zu bytes of acks for %zu appends", resp.len, k);
                st = L0_PROTOCOL;
            }
            const uint8_t *ack = st ? NULL : resp.p;
            size_t alen = 0;
            for (size_t j = 0; j < k; j++) {
                size_t b = parts[j];
                t[b].attempt = 1;
                sent_to[b] = to;
                if (!st) ack += alen, alen = k == 1 ? resp.len : ack_len(ack, resp.len - (size_t)(ack - resp.p));
                done[b] = settle(c, &t[b], st, sent, kind, ack, alen, &batches[b].status);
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
        batches[i].status = append_from(c, after_node(c, home, sent_to[i]), &bodies[i], &t[i], deadline, home, NULL);
    }
    free(left);
    l0_status first = L0_OK;
    for (size_t i = 0; i < n; i++) {
        if (batches[i].status && !first) first = batches[i].status;
        buf_free(&bodies[i]);
    }
    buf_free(&frame);
    buf_free(&resp);
    free(bodies);
    free(t);
    free(done);
    free(sent_to);
    return first;
}

/* ---- producers ---- */

static bool readers(l0_client *c, const char *stream, size_t start, size_t *its, size_t *k, size_t *total,
                    bool *dedup);
static void listed(const l0_client *c, const jdoc *d, size_t asked, size_t start, size_t *its, size_t *k, size_t *total,
                   bool *dedup);

/* a producer's connection to a node, and its attempts out there, by the window's slot of their
 * batch: how many, the last one's number, since when it has waited, and the frames heard by then */
typedef struct way {
    struct way *next;
    size_t node;
    conn *k;
    bool ready; /* it is to be read (pass) */
    size_t nout;
    uint64_t due;    /* no attempt has waited its time before this */
    uint64_t drained; /* when a write that had blocked was last over */
    /* since when an attempt has waited whose batch was settled elsewhere, and the frames heard by
     * then (owes: 0, none has) */
    uint64_t owes, owes_mark;
    /* gone: the last one that was given up on: an answer to it, or one before, is none to a later */
    uint32_t out[MAX_IN_FLIGHT], last[MAX_IN_FLIGHT], gone[MAX_IN_FLIGHT];
    uint64_t at[MAX_IN_FLIGHT], mark[MAX_IN_FLIGHT];
    /* the last attempt sent while its node was the home, and that home's count + 1 (R21: the home's
     * own is an attempt sent to the node that was the home then, the appends not moved since) */
    uint64_t own[MAX_IN_FLIGHT], own_home[MAX_IN_FLIGHT];
} way;

struct l0_producer {
    l0_client *c;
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
    /* the batches flushed and not yet settled, oldest first, numbered from `head` to `tail`: number s
     * in slot s % MAX_IN_FLIGHT */
    struct flight {
        buf body;
        uint64_t start, deadline;
        tries t; /* (t.unknown: one may have stored it; only ever set) */
        enum {
            DUE,    /* to be sent to the home */
            OUT,    /* its newest attempt is out */
            SLEEPS, /* between rounds of the nodes, till `wake`: then node `node` */
            IDLE,   /* answered without an outcome: settle_oldest goes on with it, */
            LOST,   /* or its connection went, or it was never sent, and so do those after it */
            HELD,   /* refused; told once no attempt is out */
            DONE    /* its outcome is `outcome` */
        } state;
        l0_status outcome;
        uint32_t out, newest; /* its attempts out, and the newest's number */
        size_t node;          /* that one's node */
        unsigned turns, old;  /* the nodes it went on to by itself, and those of an old protocol in a row */
        bool all_old;         /* every node is: settle_oldest tells so */
        uint64_t wake;
    } fl[MAX_IN_FLIGHT];
    uint64_t head, tail;
    /* every batch before `first` is done, and none before `due` is due: what is begun, sent or
     * answered walks no more of them than it moved on */
    uint64_t first, due;
    size_t fl_bytes, lost; /* lost: how many are LOST */
    uint64_t wake;         /* no batch sleeps till before this (0: none does) */
    /* its own connections, one a node it sends to */
    way *ways;
    /* the node its appends go to, since when, and whether the nodes name their leader (led): then it
     * is their home (R21), else the one of from_node */
    size_t at;
    uint64_t since, homes; /* homes: how many it had, counted (home_to) */
    follow_stores stored;  /* when the home last stored a batch, and what other nodes took */
    uint64_t unasked;       /* till when no asks move its home again: they did twice within LATE_MS */
    bool led;
    /* the homes that failed in a row, the last that the appends then went to, how many in a row were
     * of an old protocol, and till when the next is let be: every node failed */
    unsigned failed, old;
    size_t turn;
    uint64_t rest;
    /* the node it sends to first where none names a leader, and the copies it asks for, once asked
     * (home) */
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
    p->at = l0_preferred(c, stream);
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
    for (uint64_t s = p->head; s < p->tail; s++) buf_free(&p->fl[s % MAX_IN_FLIGHT].body);
    for (way *w = p->ways; w;) {
        way *next = w->next;
        conn_free(w->k);
        free(w);
        w = next;
    }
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

size_t l0_producer_in_flight(const l0_producer *p) { return (size_t)(p->tail - p->head); }

static struct flight *nth(l0_producer *p, uint64_t s) { return &p->fl[s % MAX_IN_FLIGHT]; }
static uint64_t number(const l0_producer *p, const struct flight *f) {
    uint64_t slot = (uint64_t)(f - p->fl);
    return p->head + (slot + MAX_IN_FLIGHT - p->head % MAX_IN_FLIGHT) % MAX_IN_FLIGHT;
}

static void turns_to(l0_producer *p, struct flight *f, int state) {
    p->lost += (size_t)(state == LOST) - (size_t)(f->state == LOST);
    f->state = state;
}

static void pop(l0_producer *p) {
    struct flight *f = nth(p, p->head);
    size_t slot = p->head % MAX_IN_FLIGHT;
    turns_to(p, f, DONE);
    for (way *w = p->ways; w; w = w->next) { /* (what is out of it still says nothing of the slot's next) */
        w->gone[slot] = 0;
        if (!w->out[slot]) continue;
        w->out[slot] = 0;
        w->nout--;
        if (!w->owes || w->owes_mark != w->k->heard) {
            w->owes = w->at[slot];
            w->owes_mark = w->mark[slot];
        }
    }
    p->fl_bytes -= f->body.len;
    buf_free(&f->body);
    p->head++;
    p->first = max64(p->first, p->head);
    p->due = max64(p->due, p->head);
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
    while (p->head < p->tail) pop(p);
    uint64_t top = fenced ? newest(p->c, p->stream, p->writer) : 0;
    p->epoch = next_epoch(epoch_now(), p->epoch, top);
    p->next = 0;
    return st;
}

/* ---- a producer's batches on their way (R21; Go's follow.go, Rust's client/follow.rs) ----
 *
 * A batch's attempts are out at one node or more. It is stored once one says so; refused once one
 * does, unless another may have stored it. Nothing here blocks: a call that waits goes through `pass`
 * and `rest_till` until what it waits for is there. */

/* The oldest batch without an outcome, NULL if there is none. */
static struct flight *oldest_waiting(l0_producer *p) {
    while (p->first < p->tail && nth(p, p->first)->state == DONE) p->first++;
    return p->first < p->tail ? nth(p, p->first) : NULL;
}

/* The oldest batch that is due, NULL if none is. */
static struct flight *oldest_due(l0_producer *p) {
    while (p->due < p->tail && nth(p, p->due)->state != DUE) p->due++;
    return p->due < p->tail ? nth(p, p->due) : NULL;
}

/* by_home: the home's attempt had it stored */
static void finish_by(l0_producer *p, struct flight *f, l0_status st, uint64_t now, bool by_home) {
    turns_to(p, f, DONE);
    f->outcome = st;
    if (!st) stores_stored(&p->stored, by_home, (int64_t)f->start, (int64_t)now);
}

static void finish(l0_producer *p, struct flight *f, l0_status st, uint64_t now) { finish_by(p, f, st, now, false); }

follow_stores producer_stores(const l0_producer *p) { return p->stored; }

/* a refusal settles once no attempt is out: as an outcome unknown if one that ended may have stored
 * the batch */
static void held(l0_producer *p, struct flight *f, uint64_t now) {
    if (!f->out) finish(p, f, f->t.unknown ? L0_OUTCOME_UNKNOWN : L0_REFUSED, now);
    else turns_to(p, f, HELD);
}

static way *way_to(l0_producer *p, size_t node) {
    way *w = p->ways;
    while (w && w->node != node) w = w->next;
    return w;
}

/* The connection to a node, dialled if there is none: NULL if it cannot be. */
static way *way_open(l0_producer *p, size_t node, uint64_t now) {
    way *w = way_to(p, node);
    if (w || !(w = calloc(1, sizeof *w))) return w;
    if (conn_begin(p->c, node, now + p->c->rpc_ms, &w->k)) {
        free(w);
        return NULL;
    }
    w->node = node;
    w->next = p->ways;
    p->ways = w;
    return w;
}

static void way_unlink(l0_producer *p, way *w) {
    way **at = &p->ways;
    while (*at != w) at = &(*at)->next;
    *at = w->next;
}

/* an attempt's id: its batch's number and its own */
#define TRY_BITS 20
#define TRY_MASK ((1u << TRY_BITS) - 1)

/* Begins an attempt of f at w: false, and none begun, if there is no memory for it. */
static bool post(l0_producer *p, way *w, struct flight *f, uint64_t now) {
    uint64_t s = number(p, f);
    size_t slot = s % MAX_IN_FLIGHT;
    uint32_t no = (f->newest + 1) & TRY_MASK;
    if (!conn_queue(w->k, K_APPEND, s << TRY_BITS | no, f->body.p, f->body.len)) return false;
    if (!w->nout) w->due = now + p->c->rpc_ms;
    if (!w->out[slot]++) w->nout++;
    w->last[slot] = f->newest = no;
    w->at[slot] = now;
    w->mark[slot] = w->k->heard;
    if (w->node == p->at) w->own[slot] = s << TRY_BITS | no, w->own_home[slot] = p->homes + 1;
    f->out++;
    f->node = w->node;
    f->t.attempt++;
    turns_to(p, f, OUT);
    return true;
}

static void sleeps(l0_producer *p, struct flight *f, uint64_t till) {
    turns_to(p, f, SLEEPS);
    f->wake = till;
    p->wake = p->wake ? min64(p->wake, till) : till;
}

/* how long until what there was no memory for is tried again */
#define NOMEM_MS 25u

/* f, whose newest attempt ended without an outcome, goes on by itself to the next node in turn, one
 * where no attempt of it is out, and waits after each round of them; `slept`: it has, before f->node. */
static void go_on(l0_producer *p, struct flight *f, uint64_t now, bool slept) {
    size_t n = p->c->all, slot = (size_t)(f - p->fl);
    for (;; slept = false) {
        if (!slept) {
            f->node = (f->node + 1) % n;
            if (++f->turns % n == 0) {
                sleeps(p, f, now + backoff_ms(f->turns / (unsigned)n));
                return;
            }
        }
        way *w = way_to(p, f->node);
        if (w && w->out[slot]) {
            f->old = 0; /* (one passed over may be of this protocol) */
            continue;
        }
        if (!w && !(w = way_open(p, f->node, now))) {
            f->old = 0;
            continue;
        }
        if (!post(p, w, f, now)) sleeps(p, f, now + NOMEM_MS);
        else if (w->k->state == UP) conn_write(w->k);
        return;
    }
}

/* n attempts of f ended without an outcome, its newest too or not; `may`: they may have stored it. */
static void ended(l0_producer *p, struct flight *f, uint32_t n, bool newest, bool may, int then, uint64_t now) {
    f->out -= n;
    newest = newest || !f->out; /* (whatever its answers' ids said: none is left to wait for) */
    f->t.unknown = f->t.unknown || may;
    if (f->state == HELD) held(p, f, now);
    else if (f->state == OUT && newest && p->led && !f->all_old) go_on(p, f, now, false);
    else if (f->state == OUT && newest) turns_to(p, f, then);
}

/* Node `to` is the home, to be sent all that is unanswered, in its order. */
static void home_to(l0_producer *p, size_t to, uint64_t now) {
    p->at = to;
    p->since = now;
    p->homes++;
    stores_moved(&p->stored);
    p->rest = 0;
    p->old = 0;
    p->wake = 0;
    p->due = p->first;
    for (uint64_t s = p->first; s < p->tail; s++) {
        struct flight *f = nth(p, s);
        if (f->state != DONE && f->state != HELD) turns_to(p, f, DUE);
    }
    if (p->c->all > 1) lane_open(p->c, to, now); /* (so that it can answer an ask at once) */
}

/* Leaves a home that failed for the next node in turn, whoever leads: after the last that this chose,
 * not after the home. */
static void next_home(l0_producer *p, uint64_t now) {
    size_t n = p->c->all;
    home_to(p, next_of(p->turn, p->at, n), now);
    p->turn = p->at;
    if (++p->failed % n == 0) p->rest = now + backoff_ms(p->failed / (unsigned)n);
}

/* Sends the batches that are due to the node they go to, in their order. */
static void send_due(l0_producer *p, uint64_t now) {
    struct flight *f;
    while (p->rest <= now && (f = oldest_due(p))) {
        way *w = way_open(p, p->at, now);
        if (!w && p->led) next_home(p, now);
        else if (!w) turns_to(p, f, LOST);
        else if (!post(p, w, f, now)) p->rest = now + NOMEM_MS;
    }
    way *w = way_to(p, p->at);
    if (w && w->k->state == UP) conn_write(w->k);
}

/* The connection w is gone (st: why). What was on it may be stored if it was up; else it was sent
 * nothing. The home's end has another be it; elsewhere each batch goes on by itself. */
static void way_lost(l0_producer *p, way *w, l0_status st, uint64_t now) {
    bool up = w->k->state == UP, home = p->led && w->node == p->at;
    unsigned old = st == L0_OLD_PROTOCOL;
    bool all_old = home && old && p->old + 1 >= p->c->all;
    way_unlink(p, w);
    p->c->nodes[w->node].up = false;
    if (home && !all_old) {
        old = old ? p->old + 1 : 0;
        next_home(p, now);
        p->old = old;
    }
    for (uint64_t s = p->head; s < p->tail; s++) {
        struct flight *f = nth(p, s);
        size_t slot = s % MAX_IN_FLIGHT;
        if (!w->out[slot]) continue;
        bool newest = w->last[slot] == f->newest;
        if (!home && newest) f->old = old ? f->old + 1 : 0;
        f->all_old = f->all_old || all_old || f->old >= p->c->all;
        ended(p, f, w->out[slot], newest, up, LOST, now);
    }
    conn_free(w->k);
    free(w);
    send_due(p, now);
}

/* Takes an answer of w. */
static void takes(l0_producer *p, way *w, uint8_t kind, uint64_t id, uint64_t now) {
    l0_client *c = p->c;
    const buf *b = &w->k->in;
    uint64_t s = id >> TRY_BITS;
    size_t slot = s % MAX_IN_FLIGHT;
    bool reads = kind == K_ACK && b->len && ack_len(b->p, b->len) == b->len;
    uint8_t status = reads ? b->p[0] & (uint8_t)~ACK_BY_ID : 3;
    bool own = w->own[slot] == id && w->own_home[slot] == p->homes + 1;
    if (s >= p->tail) return;
    if (s < p->head || nth(p, s)->state == DONE) { /* (of a batch whose outcome was told) */
        if (own && status <= 1) stores_stored(&p->stored, true, (int64_t)now, (int64_t)now);
        if (s < p->head) return;
    }
    struct flight *f = nth(p, s);
    bool out = w->out[slot] && (((uint32_t)id - w->gone[slot]) & TRY_MASK) - 1 < TRY_MASK / 2, newest = (id & TRY_MASK) == f->newest;
    if (out && !--w->out[slot]) w->nout--;
    if (out) f->out--;
    if (kind == K_ACK) p->failed = 0;
    if (f->state == DONE) return;
    if (status <= 1) { /* (Ok or Duplicate; that of an attempt given up on too) */
        finish_by(p, f, L0_OK, now, own);
    } else if (out && (status == 2 || status == 4)) {
        f->t.refusal = status;
        held(p, f, now);
    } else if (out) {
        if (kind == K_ERROR) seterr(c, "leader0: remote error from %s: %.*s", c->addrs[w->node], (int)b->len, (const char *)b->p);
        else if (!reads) seterr(c, "leader0: %s: a bad ack", c->addrs[w->node]);
        else seterr(c, "leader0: append outcome unknown (status %u, %u copies)", status, b->p[1]);
        f->old = 0;
        ended(p, f, 0, newest, true, IDLE, now);
    }
}

/* The attempts out at w that began since a write of it was last over wait from now. */
static void restamp(l0_producer *p, way *w, uint64_t now) {
    for (size_t i = 0; i < MAX_IN_FLIGHT; i++)
        if (w->out[i] && w->at[i] >= w->drained) w->at[i] = now;
    if (w->owes >= w->drained && w->owes) w->owes = now;
    w->due = now + p->c->rpc_ms;
}

/* Goes on with w, and takes what it said: all that came, before its end counts. */
static void way_read(l0_producer *p, way *w, uint64_t now) {
    conn *k = w->k;
    bool was_up = k->state == UP, blocked = conn_unsent(k), got = true;
    l0_status st = conn_step(p->c, w->node, k), rd = L0_OK;
    while (k->state == UP && !rd && got) {
        uint8_t kind;
        uint64_t id;
        rd = conn_frame(k, &kind, &id, &got);
        if (!rd && got) takes(p, w, kind, id, now);
    }
    if (!st && rd) seterr(p->c, "leader0: %s: connection closed", p->c->addrs[w->node]);
    if (st || rd) {
        way_lost(p, w, st ? st : rd, now);
    } else if (k->state == UP && (!was_up || (blocked && !conn_unsent(k)))) {
        restamp(p, w, now);
        if (was_up) w->drained = now;
    }
}

/* Ends what is out of time at w: its dial, or attempts. An attempt that nothing was heard since is
 * the connection's end; else that batch alone goes on. Whether something ended. (settles: the caller
 * waits for the batches. Where no node leads, a flush alone goes on sending to a silent node.) */
static bool way_late(l0_producer *p, way *w, uint64_t now, bool settles) {
    l0_client *c = p->c;
    bool up = w->k->state == UP, silent = !up && now >= w->k->by, any = false;
    if (!up && silent) dial_late(c, w->node, w->k);
    if (up && w->owes && w->owes_mark == w->k->heard && now >= w->owes + c->rpc_ms) silent = true;
    if (up && w->nout && now >= w->due) {
        w->due = UINT64_MAX;
        for (size_t i = 0; i < MAX_IN_FLIGHT; i++) {
            if (!w->out[i]) continue;
            bool over = now - w->at[i] >= c->rpc_ms;
            silent = silent || (over && w->mark[i] == w->k->heard);
            any = any || over;
            if (!over) w->due = min64(w->due, w->at[i] + c->rpc_ms);
        }
        if (any) seterr(c, "leader0: %s: no answer in time", c->addrs[w->node]);
    }
    if (silent && up && !p->led && !settles) {
        w->owes = now - c->rpc_ms; /* (it ends once they are waited for) */
        w->owes_mark = w->k->heard;
        silent = false;
    }
    if (silent) {
        way_lost(p, w, L0_TIMEOUT, now);
        return true;
    }
    for (uint64_t s = p->head; any && s < p->tail; s++) {
        size_t slot = s % MAX_IN_FLIGHT;
        uint32_t n = w->out[slot];
        if (!n || now - w->at[slot] < c->rpc_ms) continue;
        w->out[slot] = 0;
        w->gone[slot] = w->last[slot];
        w->nout--;
        nth(p, s)->old = 0;
        ended(p, nth(p, s), n, w->last[slot] == nth(p, s)->newest, true, IDLE, now);
    }
    return any;
}

/* The nodes began to name their leader, or name none any more: the batches that settle_oldest would
 * go on with go to the home, or the other way round. */
static void leads_now(l0_producer *p) {
    if (leads(p->c) == p->led) return;
    p->led = !p->led;
    p->turn = p->at;
    p->failed = p->old = 0;
    p->due = p->first;
    for (uint64_t s = p->first; s < p->tail; s++) {
        struct flight *f = nth(p, s);
        if (p->led && (f->state == IDLE || f->state == LOST)) turns_to(p, f, DUE);
        else if (!p->led && f->state == SLEEPS) turns_to(p, f, LOST);
    }
}

/* From when on f, the oldest waiting, has waited, none stored since. */
static uint64_t waits_from(const l0_producer *p, const struct flight *f) {
    return (uint64_t)stores_from(&p->stored, (int64_t)f->start);
}

/* Once the appends are late: moves them by what the asks of their home gave, or asks it and another
 * node whom they follow. Whether it did either. */
static bool asks(l0_producer *p, uint64_t now) {
    l0_client *c = p->c;
    const struct flight *f = oldest_waiting(p);
    if (!f || c->all < 2 || now < waits_from(p, f) + LATE_MS || now < max64(p->unasked, unasked_till(c))) return false;
    asking *a = &c->nodes[p->at].ask;
    /* (what was asked before they waited was another wait's: it may be old) */
    int64_t ms = (int64_t)(now - c->born), since = (int64_t)(max64(p->since, waits_from(p, f)) - c->born);
    int64_t to = asking_to(a, ms, since);
    if (p->led && to >= 0) {
        /* (nodes that name each other would have it go to and fro as fast as they answer; an answer of
         * this very ms, to another producer's ask, counts as given since) */
        if (now - p->since < LATE_MS) p->unasked = now + LATE_MS;
        home_to(p, (size_t)to, now);
        send_due(p, now);
        return true;
    }
    if (a->asked != INT64_MIN && ms < a->asked + LATE_MS) return false;
    size_t who[2] = {p->at, asking_ask(a, ms, c->all)};
    char why[sizeof c->err];
    memcpy(why, c->err, sizeof why);
    buf q = {0};
    ctl_stream(&q, "nodes", p->stream);
    for (int i = 0; i < 2; i++) lane_ask(c, who[i], &q, ASK_ID | (uint64_t)p->at << ASKED_BITS | (uint64_t)ms, now);
    buf_free(&q);
    memcpy(c->err, why, sizeof why);
    return true;
}

/* the connections polled: the lanes, then the ways: how many */
static size_t watch(l0_producer *p) {
    size_t n = p->c->all;
    lanes_watch(p->c);
    for (way *w = p->ways; w; w = w->next) p->c->fds[n++] = (struct pollfd){w->k->fd, conn_events(w->k), 0};
    return n;
}

/* Takes what came, then does what is due by now, whatever may come meanwhile: false if nothing was.
 * (What came is read before any time counts as over: the caller may have been away.) */
static bool pass(l0_producer *p, bool settles) {
    l0_client *c = p->c;
    uint64_t now = now_ms();
    size_t lanes = c->all, i = lanes;
    poll(c->fds, (nfds_t)watch(p), 0);
    for (way *w = p->ways; w; w = w->next) w->ready = c->fds[i++].revents || w->k->dead;
    lanes_read(c, lanes, now);
    for (way *w = p->ways; w;) {
        bool ready = w->ready;
        w->ready = false;
        if (ready) way_read(p, w, now);
        w = ready ? p->ways : w->next; /* (the ways may be others now) */
    }
    leads_now(p);
    for (way *w = p->ways; w; w = w->next)
        if (way_late(p, w, now, settles)) return true;
    if (p->rest <= now && oldest_due(p)) {
        send_due(p, now);
        return true;
    }
    if (p->wake && now >= p->wake) {
        p->wake = 0;
        for (uint64_t s = p->first; s < p->tail; s++) {
            struct flight *f = nth(p, s);
            if (f->state != SLEEPS) continue;
            if (now >= f->wake) go_on(p, f, now, true);
            else sleeps(p, f, f->wake);
        }
        return true;
    }
    return asks(p, now);
}

/* Waits for something to come, for the next time something is due, or till `till`. */
static void rest_till(l0_producer *p, uint64_t till) {
    l0_client *c = p->c;
    uint64_t now = now_ms();
    for (way *w = p->ways; w; w = w->next) {
        if (w->k->state != UP) till = min64(till, w->k->by);
        else if (w->nout) till = min64(till, w->due);
    }
    if (oldest_due(p)) till = min64(till, p->rest);
    if (p->wake) till = min64(till, p->wake);
    const struct flight *f = oldest_waiting(p);
    if (f && c->all > 1) {
        const asking *a = &c->nodes[p->at].ask;
        uint64_t from = waits_from(p, f), late = max64(from + LATE_MS, max64(p->unasked, unasked_till(c)));
        if (a->asked != INT64_MIN) {
            uint64_t asked = c->born + (uint64_t)a->asked;
            bool answers = asked >= from && !a->answered && now < asked + ANSWERS_MS;
            late = max64(late, asked + (answers ? ANSWERS_MS : LATE_MS));
        }
        till = min64(till, late);
    }
    size_t n = watch(p);
    poll(c->fds, (nfds_t)n, till <= now ? 0 : till - now > 60000 ? 60000 : (int)(till - now));
}

/* whether an attempt of f is out that may store it */
static bool out_somewhere(const l0_producer *p, const struct flight *f) {
    for (const way *w = p->ways; w; w = w->next)
        if (w->out[f - p->fl] && w->k->state == UP) return true;
    return false;
}

/* Settles the oldest batch: its attempts out, and, where no node names a leader, those alone from the
 * next node, the same bytes, till its deadline (`appendQueued`). L0_OK: settled and gone; L0_REFUSED
 * and L0_OUTCOME_UNKNOWN (refused after an attempt that may have stored it): settled, and every one
 * after with it (all of its epoch), the producer in a new epoch from 0; L0_OUTCOME_UNKNOWN or L0_IO
 * with the batch kept: its deadline passed, unsettled. */
static l0_status settle_oldest(l0_producer *p) {
    l0_client *c = p->c;
    struct flight *f = nth(p, p->head);
    for (;;) {
        uint64_t now = now_ms(); /* (what came by the deadline is read before it counts as over) */
        bool did = f->state != DONE && pass(p, true);
        if (f->state == DONE) break;
        if (now >= f->deadline) {
            bool may = f->t.unknown || out_somewhere(p, f);
            if (f->state == HELD) { /* (others are out, or queued to go out once their node is up) */
                finish(p, f, L0_OUTCOME_UNKNOWN, now);
                break;
            }
            char why[sizeof c->err];
            memcpy(why, c->err, sizeof why);
            seterr(c, "leader0: append outcome unknown after %u attempts: %s", f->t.attempt, *why ? why : "no answer in time");
            f->start = now; /* (the next call goes on with it) */
            f->deadline = now + c->append_ms;
            return may ? L0_OUTCOME_UNKNOWN : L0_IO;
        }
        if (did) continue;
        if (f->state != IDLE && f->state != LOST) {
            rest_till(p, f->deadline);
            continue;
        }
        size_t node = f->t.expired ? f->node + 1 : after_node(c, p->home, p->at); /* (on round the nodes) */
        f->t.expired = false;
        f->t.unknown = f->t.unknown || f->out; /* (given up on, those that are queued still too) */
        uint64_t homes = p->homes;
        l0_status st = append_from(c, node, &f->body, &f->t, f->deadline, p->home, &f->node);
        if (f->t.expired) {
            f->deadline = now_ms() + c->append_ms; /* (its next try's) */
            return st;
        }
        finish_by(p, f, st, now_ms(), f->node == p->at && p->homes == homes); /* (the home's own) */
    }
    l0_status st = f->outcome;
    if (st == L0_OK) {
        pop(p);
        return st;
    }
    if (f->t.refusal)
        seterr(c, "leader0: append refused (status %u)%s", f->t.refusal,
               st == L0_OUTCOME_UNKNOWN ? " after an attempt whose outcome was unknown" : "");
    return refuse_all(p, st, f->t.refusal == 4);
}

/* Sends a batch just flushed, or leaves it to settle_oldest. */
static void launch(l0_producer *p, struct flight *f, uint64_t now) {
    leads_now(p);
    if (!p->led && p->lost) {
        turns_to(p, f, LOST); /* (behind one that waits for a send, none goes ahead of it) */
        return;
    }
    size_t node = p->led ? p->at : from_node(p->c, p->home);
    if (node != p->at && oldest_waiting(p) == f) {
        /* (with batches unanswered at the other, leaving would let this one overtake them: it moves
         * once none is) */
        way *w = way_to(p, p->at);
        if (w) {
            way_unlink(p, w);
            conn_free(w->k);
            free(w);
        }
        p->at = node;
        p->since = now;
        p->homes++;
        stores_moved(&p->stored);
    }
    turns_to(p, f, DUE);
    send_due(p, now);
}

/* whether f waits to be written, to a node that can be reached */
static bool unsent(l0_producer *p, const struct flight *f, uint64_t now) {
    if (f->state == DUE) return p->rest <= now;
    const way *w = f->state == OUT ? way_to(p, f->node) : NULL;
    return w && (w->k->state != UP || conn_unsent(w->k));
}

/* Where nodes name their leader, the producer's home is first the one that node `by`'s answer lists
 * first, whatever its writer (R21, rule 1). One that stored a batch stays. */
static void starts(l0_producer *p, const jdoc *d, size_t by) {
    follow_said s;
    int64_t first;
    leads_now(p);
    if (!whom(p->c, by, d, &s, &first) || first < 0 || !p->led || stores_ever(&p->stored)) return;
    if ((size_t)first != p->at) home_to(p, (size_t)first, now_ms());
    p->turn = p->at;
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
    jdoc d;
    size_t by;
    k = total = 0;
    if (where_is(c, p->stream, p->home, &d, &by)) {
        listed(c, &d, by, p->home, its, &k, &total, &dedup);
        starts(p, &d, by);
        json_free(&d);
    }
    if (total) p->copies = (uint8_t)(total < 2 ? total : 2); /* (by whatever names; what a node said stands) */
    if (k == 0) {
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

l0_status l0_producer_sync(l0_producer *p) {
    p->c->err[0] = 0;
    /* (what is buffered first. Its events still buffered, the flush sent nothing: its error. A
     * refusal it met, plain or after an unknown attempt, sent them in the new epoch: they are
     * waited for, and the refusal is told whatever their outcome; one kept is told by the next) */
    l0_status told = l0_producer_flush(p);
    if (told && p->n) return told;
    while (p->head < p->tail) {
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
        while (pass(p, false)) { /* (what came since the last call) */
        }
        home(p);
        /* (room in the window: the oldest settled first, as many as it takes) */
        while (p->head < p->tail && (p->tail - p->head == MAX_IN_FLIGHT || p->fl_bytes + len + 1 > MAX_IN_FLIGHT_BYTES))
            if ((st = settle_oldest(p))) break;
        if (!st) break;
        free(b);
        if (p->head < p->tail) { /* (the oldest kept, unsettled at its deadline) */
            free(in);
            return st;
        }
        /* refused, and every batch of its epoch with it: these events go in the new one */
        told = st;
    }
    free(in);
    struct flight *f = nth(p, p->tail);
    memset(f, 0, sizeof *f);
    buf_u8(&f->body, p->copies);
    buf_put(&f->body, b, len);
    free(b);
    if (f->body.oom) {
        buf_free(&f->body);
        return L0_NOMEM;
    }
    uint64_t now = now_ms(), till = now + c->rpc_ms;
    f->start = now;
    f->deadline = now + c->append_ms;
    if (!oldest_waiting(p)) stores_begins(&p->stored, (int64_t)now);
    p->tail++;
    p->fl_bytes += f->body.len;
    p->next += p->n;
    p->n = 0;
    p->mem.len = 0;
    launch(p, f, now);
    /* (written before this returns: the caller may be long to call again) */
    for (; unsent(p, f, now) && now < till; now = now_ms())
        if (!pass(p, false) && unsent(p, f, now_ms())) rest_till(p, till);
    return told;
}

/* ---- the stream's nodes ---- */

/* The stream's nodes as node `asked`'s answer has them, as indexes of this client's, `start` first if
 * it is one: into its[] (c->n of them at most), *k how many; *total how many the stream has (0: it
 * says none); *dedup whether they keep a dedup window. */
static void listed(const l0_client *c, const jdoc *d, size_t asked, size_t start, size_t *its, size_t *k, size_t *total,
                   bool *dedup) {
    const jval *ns = json_get(&d->root, "nodes"), *dd = json_get(&d->root, "dedup");
    *k = *total = 0;
    if (dedup) *dedup = false;
    if (!op_of(d) || strcmp(op_of(d), "nodes") || !ns || ns->t != J_ARR) return;
    *total = ns->n;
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
    for (size_t i = 0; i < *k; i++)
        if (its[i] == start) {
            size_t tmp = its[0];
            its[0] = its[i];
            its[i] = tmp;
            break;
        }
}

/* `listed` of the first node that answers from `start` (`nodesOf`). If none names one this client
 * has (false), every node of the client's, from start. */
static bool readers(l0_client *c, const char *stream, size_t start, size_t *its, size_t *k, size_t *total,
                    bool *dedup) {
    buf req = {0};
    jdoc d;
    size_t asked;
    uint64_t term;
    *k = *total = 0;
    if (dedup) *dedup = false;
    ctl_stream(&req, "nodes", stream);
    if (control(c, start, &req, &d, &asked) == L0_OK) {
        listed(c, &d, asked, start, its, k, total, dedup);
        if (*total) heard(c, whom_in(&d, &term));
        json_free(&d);
    }
    buf_free(&req);
    if (*k) return true;
    for (size_t i = 0; i < c->n; i++) its[i] = (start + i) % c->n;
    *k = c->n;
    return false;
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
    int64_t had = -1, read;
    do {
        if (!readable(t->k)) {
            l0_status st = wait_fd(t->k->fd, POLLIN, until);
            if (st == L0_TIMEOUT) return L0_TIMEOUT;
        }
        uint8_t kind;
        uint64_t id;
        /* (a frame begun is read whole: a node sends it at once) */
        l0_status st = read_frame(t->k, &kind, &id, &t->body, now_ms() + c->rpc_ms + 30000);
        read = 13 + (int64_t)t->body.len;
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
        /* (its time over, what had come by then is read still, no more: a node may send without end) */
    } while (now_ms() < until || (had = had < 0 ? waiting(t->k) : had - read) > 0);
    return L0_TIMEOUT;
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
    int64_t had; /* what it held once the time of a read was over, less what was read of it since */
} fpart;

typedef struct froute {
    char *stream;
    size_t part;
} froute;

struct l0_follow {
    l0_client *c;
    fpart *parts;
    size_t n_parts;
    size_t turn; /* the part looked at first: the one after that read last */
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
        v[f->n_parts] = (fpart){.node = node, .k = kc, .id = id};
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

/* Notes what each part holds now: whether any holds something. */
static bool parts_hold(l0_follow *f) {
    bool some = false;
    for (size_t p = 0; p < f->n_parts; p++) {
        f->parts[p].had = waiting(f->parts[p].k);
        some = some || f->parts[p].had > 0;
    }
    return some;
}

l0_status l0_follow_next(l0_follow *f, int timeout_ms, l0_events *out, l0_changed *changed, int *changed_got) {
    l0_client *c = f->c;
    c->err[0] = 0;
    *changed_got = 0;
    if (f->ended) return L0_CLOSED;
    uint64_t until = timeout_ms < 0 ? UINT64_MAX : now_ms() + (uint64_t)timeout_ms;
    bool over = false;
    do {
        /* a part with bytes now, in turn (one may send without end), else wait on them all */
        size_t ready = f->n_parts;
        for (size_t i = 0; i < f->n_parts && ready == f->n_parts; i++) {
            size_t p = (f->turn + i) % f->n_parts;
            if ((!over || f->parts[p].had > 0) && readable(f->parts[p].k)) ready = p;
        }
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
        f->turn = ready + 1;
        uint8_t kind;
        uint64_t id;
        l0_status st = read_frame(pt->k, &kind, &id, &f->body, now_ms() + c->rpc_ms + 30000);
        if (st) {
            seterr(c, "leader0: the feed ended: its connection to %s closed", c->addrs[pt->node]);
            follow_end(f);
            return st;
        }
        pt->had -= 13 + (int64_t)f->body.len;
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
        /* (its time over, what had come by then is read still, no more: a node may send without end) */
    } while (now_ms() < until || over || (over = parts_hold(f)));
    return L0_TIMEOUT;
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
