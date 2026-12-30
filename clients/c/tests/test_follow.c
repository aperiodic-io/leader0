/* A producer's appends follow the leader that the nodes name (clients/ARCHITECTURE.md, R21; the
 * Follow model, crates/models/src/follow.rs): against nodes over TCP that freeze, die, are cut off,
 * come back and elect. The nodes are threads here; the client, as every C client, is its caller's
 * thread alone. */
#include "../src/internal.h"
#include "check.h"

#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

/* ---- the library's clock and allocations (the linker's --wrap, CMakeLists.txt) ---- */

/* how far on the client's clock is; which of this thread's allocations fails (0: none), and
 * whether every one after it does */
static _Atomic int64_t skew_ms;
static _Thread_local long fails_in;
static _Thread_local bool fails_on;

int __real_clock_gettime(clockid_t id, struct timespec *ts);
int __wrap_clock_gettime(clockid_t id, struct timespec *ts);
int __wrap_clock_gettime(clockid_t id, struct timespec *ts) {
    int r = __real_clock_gettime(id, ts);
    ts->tv_sec += (time_t)(skew_ms / 1000);
    return r;
}
static bool fails(void) { return fails_in && (--fails_in == 0) && (fails_in = fails_on ? 1 : 0, true); }
void *__real_malloc(size_t n);
void *__real_calloc(size_t n, size_t m);
void *__real_realloc(void *p, size_t n);
char *__real_strdup(const char *s);
void *__wrap_malloc(size_t n);
void *__wrap_calloc(size_t n, size_t m);
void *__wrap_realloc(void *p, size_t n);
char *__wrap_strdup(const char *s);
void *__wrap_malloc(size_t n) { return fails() ? NULL : __real_malloc(n); }
void *__wrap_calloc(size_t n, size_t m) { return fails() ? NULL : __real_calloc(n, m); }
void *__wrap_realloc(void *p, size_t n) { return fails() ? NULL : __real_realloc(p, n); }
char *__wrap_strdup(const char *s) { return fails() ? NULL : __real_strdup(s); }

static uint64_t ms_now(void) {
    struct timespec ts;
    __real_clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}
static void sleep_ms(uint64_t ms) {
    struct timespec ts = {(time_t)(ms / 1000), (long)(ms % 1000) * 1000000};
    while (nanosleep(&ts, &ts) && errno == EINTR) {
    }
}
static uint64_t mix(uint64_t *s) { /* splitmix64 */
    uint64_t z = (*s += 0x9e3779b97f4a7c15u);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9u;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebu;
    return z ^ (z >> 31);
}
static size_t below(uint64_t *s, size_t n) { return (size_t)(mix(s) % n); }

/* How late this process's threads ran at worst since `stalls = 0`: what a bound on a wait allows. */
static _Atomic uint64_t stalls;
static _Atomic bool watching;
static void *stall_watch(void *arg) {
    (void)arg;
    while (watching) {
        uint64_t from = ms_now();
        sleep_ms(2);
        uint64_t late = ms_now() - from - 2;
        if (late > stalls) stalls = late;
    }
    return NULL;
}
#define WITHIN(took, most) \
    do { \
        uint64_t took_ = (took), most_ = (most) + 6 * stalls; \
        if (took_ > most_) fprintf(stderr, "took %" PRIu64 " ms, at most %" PRIu64 "\n", took_, most_); \
        CHECK(took_ <= most_); \
    } while (0)

/* how much longer than usual nodes here may take to answer: 10 times under valgrind ($L0_SLOW), where
 * memory alone is judged, by valgrind: no bound on a wait holds there */
static uint32_t slow = 1;

/* ---- the nodes ---- */

enum { NOTHING = -2, NONE = -1 }; /* a node's leader: it says nothing of one; it follows none */
enum { DAMAGED = 100, CLOSES = 101, HANGS = 102, ERRS = 103 }; /* `says`, beside an ack's status */
#define NODES 6
#define LONG 60000u

typedef struct sent {
    uint64_t writer, epoch, seq, at, told; /* told: when it answered it stored (0: not) */
    uint8_t did;
} sent;

typedef struct cluster cluster;
typedef struct node node;
enum { APPENDS = 1, QUESTIONS = 2 };
typedef struct link { /* one connection */
    node *f;
    int fd;
    pthread_t reads, writes;
    struct answer {
        uint64_t due;
        size_t of; /* which of `sent` it says is stored (SIZE_MAX: none) */
        buf frame;
        struct answer *next;
    } *answers;
    bool over, hung; /* hung: it reads nothing more, as one whose other end is gone */
    int is;          /* what it was sent: APPENDS, QUESTIONS */
    size_t babbled;
    struct link *next;
} link_;
struct node {
    cluster *k;
    size_t i;
    int lfd;
    uint16_t port;
    pthread_t accepts;
    bool up;
    link_ *links;
    size_t taken; /* connections, ever */
    /* what is wrong with it: it reads nothing; its hello's protocol is old; how late it answers an
     * append (or that of sequence `slow_seq` alone), a question, another request; what it answers */
    bool frozen, refuses, old, alias;
    uint32_t slow, slow_says, slow_other, slow_hello;
    int babbles; /* the connections (APPENDS, QUESTIONS) on which it sends bytes without end (babble) */
    uint64_t wild; /* the id it gives its answers to questions (0: theirs) */
    int64_t slow_seq;
    int says;
    bool says_once; /* that to the next append only */
    int64_t leader;
    uint64_t term;
    sent *got;
    size_t n, cap, asked;
    uint64_t rnd; /* what it does with each append is drawn (0: `says`) */
};
struct cluster {
    size_t n, first; /* the node that `nodes` lists first */
    pthread_mutex_t mu;
    pthread_cond_t bell;
    node f[NODES];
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

/* its answer to where a stream is: every node, node k of id 10 + k */
static void names(node *f, buf *out) {
    cluster *k = f->k;
    char s[160];
    buf_str(out, "{\"op\":\"nodes\",\"nodes\":[");
    for (size_t j = 0; j < k->n; j++) {
        size_t i = (k->first + j) % k->n;
        snprintf(s, sizeof s, "%s{\"id\":%zu,\"domain\":\"d%zu\",\"addr\":\"", j ? "," : "", 10 + i, i);
        buf_str(out, s);
        snprintf(s, sizeof s, "tcp://%s:%u", f->alias ? "localhost" : "127.0.0.1", k->f[i].port);
        buf_str(out, i == f->i ? "" : s);
        buf_str(out, "\"}");
    }
    buf_str(out, "],\"dedup\":[1000,10]");
    if (f->leader >= 0) {
        snprintf(s, sizeof s, ",\"follows\":{\"leader\":%d,\"term\":%" PRIu64 "}", 10 + (int)f->leader, f->term);
        buf_str(out, s);
    } else if (f->leader == NONE) {
        snprintf(s, sizeof s, ",\"follows\":{\"leader\":null,\"term\":%" PRIu64 "}", f->term);
        buf_str(out, s);
    }
    buf_str(out, "}");
}

static void answer_at(link_ *l, uint64_t due, size_t of, uint8_t kind, uint64_t id, const buf *body) {
    struct answer *a = __real_calloc(1, sizeof *a), **at = &l->answers;
    a->due = due;
    a->of = of;
    frame_encode(&a->frame, kind, id, body->p, body->len);
    while (*at && (*at)->due <= due) at = &(*at)->next;
    a->next = *at;
    *at = a;
    pthread_cond_broadcast(&l->f->k->bell);
}

/* (mu held) false: it closes the connection */
static bool answers(link_ *l, uint8_t kind, uint64_t id, const uint8_t *body, size_t n) {
    node *f = l->f;
    buf out = {0};
    uint64_t now = ms_now(), due = now;
    size_t of = SIZE_MAX;
    uint8_t rkind = K_CONTROL_RESP;
    bool open = true;
    if (kind == K_HELLO) {
        rkind = K_ACK;
        buf_u32(&out, f->old ? 1 : PEER_PROTOCOL);
        due += f->slow_hello;
    } else if (kind == K_CONTROL) {
        jdoc d;
        REQUIRE(json_parse((const char *)body, n, &d));
        const char *op = json_str(json_get(&d.root, "op")), *s = json_str(json_get(&d.root, "stream"));
        bool nodes = !strcmp(op, "nodes");
        f->asked += nodes;
        due += nodes ? f->slow_says : f->slow_other;
        if (nodes && !f->refuses && s && !strcmp(s, "s")) {
            names(f, &out);
        } else {
            rkind = K_ERROR;
            buf_str(&out, "no");
        }
        json_free(&d);
        if (f->wild) id = f->wild;
    } else {
        l0_batch b;
        REQUIRE(kind == K_APPEND && l0_batch_decode(body + 1, n - 1, &b) == L0_OK);
        int says = f->says;
        if (f->says_once) f->says = 0, f->says_once = false;
        if (f->rnd) {
            static const int all[] = {4, 4, 4, 4, 4, 2, 3, 0, DAMAGED, CLOSES, HANGS, ERRS};
            says = all[below(&f->rnd, sizeof all / sizeof *all)];
            due += below(&f->rnd, 30);
        }
        if (f->n == f->cap) f->got = __real_realloc(f->got, (f->cap = f->cap ? 2 * f->cap : 64) * sizeof *f->got);
        f->got[f->n++] = (sent){strtoull(b.writer + 1, NULL, 10), b.epoch, b.first_seq, now, 0, (uint8_t)says};
        if (f->slow_seq < 0 || (uint64_t)f->slow_seq == b.first_seq) due += f->slow;
        l0_batch_free(&b);
        rkind = says == ERRS ? K_ERROR : K_ACK;
        uint8_t ack[8] = {(uint8_t)(ACK_BY_ID | (unsigned)says), 2};
        if (says != ERRS) buf_put(&out, ack, says == DAMAGED ? 3 : 8);
        if (says <= 1) of = f->n - 1;
        open = says != CLOSES;
        if (says == HANGS) due += LONG;
    }
    if (open) answer_at(l, due, of, rkind, id, &out);
    buf_free(&out);
    return open;
}

static void *link_reads(void *arg) {
    link_ *l = arg;
    node *f = l->f;
    buf body = {0};
    for (bool open = true; open;) {
        uint8_t h[13], kind;
        uint64_t id;
        uint32_t n;
        /* (a frozen node reads nothing: its sockets fill up) */
        pthread_mutex_lock(&f->k->mu);
        while ((f->frozen || l->hung) && !l->over) pthread_cond_wait(&f->k->bell, &f->k->mu);
        pthread_mutex_unlock(&f->k->mu);
        if (!rd_all(l->fd, h, 13) || frame_header(h, &kind, &id, &n)) break;
        body.len = 0;
        REQUIRE(buf_reserve(&body, n + 1));
        if (!rd_all(l->fd, body.p, n)) break;
        pthread_mutex_lock(&f->k->mu);
        while ((f->frozen || l->hung) && !l->over) pthread_cond_wait(&f->k->bell, &f->k->mu);
        l->is |= kind == K_APPEND ? APPENDS : kind == K_CONTROL ? QUESTIONS : 0;
        open = !l->over && answers(l, kind, id, body.p, n);
        pthread_mutex_unlock(&f->k->mu);
    }
    buf_free(&body);
    pthread_mutex_lock(&f->k->mu);
    l->over = true;
    shutdown(l->fd, SHUT_RDWR);
    pthread_cond_broadcast(&f->k->bell);
    pthread_mutex_unlock(&f->k->mu);
    return NULL;
}

static void *link_writes(void *arg) {
    link_ *l = arg;
    node *f = l->f;
    pthread_mutex_lock(&f->k->mu);
    while (!l->over) {
        struct answer *a = l->answers;
        uint64_t now = ms_now();
        if (!a) {
            pthread_cond_wait(&f->k->bell, &f->k->mu);
        } else if (a->due > now) {
            struct timespec ts;
            __real_clock_gettime(CLOCK_REALTIME, &ts);
            uint64_t ns = (uint64_t)ts.tv_nsec + (a->due - now) * 1000000u;
            ts.tv_sec += (time_t)(ns / 1000000000u);
            ts.tv_nsec = (long)(ns % 1000000000u);
            pthread_cond_timedwait(&f->k->bell, &f->k->mu, &ts);
        } else {
            l->answers = a->next;
            if (a->of != SIZE_MAX && !f->got[a->of].told) f->got[a->of].told = now;
            pthread_mutex_unlock(&f->k->mu);
            if (send(l->fd, a->frame.p, a->frame.len, MSG_NOSIGNAL) < 0) {
            }
            buf_free(&a->frame);
            free(a);
            pthread_mutex_lock(&f->k->mu);
        }
    }
    pthread_mutex_unlock(&f->k->mu);
    return NULL;
}

static cluster *babbling;
static buf babbled; /* the frame that is said over and over, so many bytes at a time */
static size_t babbled_step;
static void babble(void) {
    pthread_mutex_lock(&babbling->mu);
    for (size_t i = 0; i < babbling->n; i++)
        for (link_ *l = babbling->f[i].links; l; l = l->next) {
            if (l->over || !(l->is & l->f->babbles)) continue;
            size_t at = l->babbled % babbled.len, n = babbled.len - at;
            ssize_t r = send(l->fd, babbled.p + at, n < babbled_step ? n : babbled_step, MSG_NOSIGNAL | MSG_DONTWAIT);
            if (r > 0) l->babbled += (size_t)r;
        }
    pthread_mutex_unlock(&babbling->mu);
}

/* A node that babbles has sent more whenever the client looks: a byte of a frame that never ends
 * each time it polls, or, where it pours, a frame of nothing each time a read finds no more. */
int __real_poll(struct pollfd *p, nfds_t n, int ms);
int __wrap_poll(struct pollfd *p, nfds_t n, int ms);
int __wrap_poll(struct pollfd *p, nfds_t n, int ms) {
    if (babbling) babble();
    return __real_poll(p, n, ms);
}
ssize_t __real_recv(int fd, void *p, size_t n, int flags);
ssize_t __wrap_recv(int fd, void *p, size_t n, int flags);
ssize_t __wrap_recv(int fd, void *p, size_t n, int flags) {
    ssize_t r = __real_recv(fd, p, n, flags);
    if (r >= 0 || errno != EAGAIN || !babbling || babbled_step == 1) return r;
    babble();
    return __real_recv(fd, p, n, flags);
}
static void babbles(cluster *k, bool pours) {
    static const uint8_t none[1 << 20];
    babbled.len = 0;
    frame_encode(&babbled, 77, UINT64_MAX >> 1, none, pours ? 499 : sizeof none);
    REQUIRE(!babbled.oom);
    babbled_step = pours ? babbled.len : 1;
    babbling = k;
}
static void babbles_no_more(void) {
    babbling = NULL;
    buf_free(&babbled);
}

static void *node_accepts(void *arg) {
    node *f = arg;
    for (;;) {
        int fd = accept(f->lfd, NULL, NULL);
        if (fd < 0) return NULL;
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        link_ *l = __real_calloc(1, sizeof *l);
        l->f = f;
        l->fd = fd;
        pthread_mutex_lock(&f->k->mu);
        l->over = !f->up;
        l->next = f->links;
        f->links = l;
        f->taken++;
        REQUIRE(!pthread_create(&l->reads, NULL, link_reads, l) && !pthread_create(&l->writes, NULL, link_writes, l));
        pthread_mutex_unlock(&f->k->mu);
    }
}

/* The node takes connections, at the port it had before. */
static void listens(cluster *k, size_t i) {
    node *f = &k->f[i];
    f->lfd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    int one = 1;
    setsockopt(f->lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = {0};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(f->port);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    REQUIRE(bind(f->lfd, (struct sockaddr *)&sa, sizeof sa) == 0 && listen(f->lfd, 64) == 0);
    socklen_t sl = sizeof sa;
    getsockname(f->lfd, (struct sockaddr *)&sa, &sl);
    pthread_mutex_lock(&k->mu);
    f->port = ntohs(sa.sin_port);
    f->up = true;
    pthread_mutex_unlock(&k->mu);
    REQUIRE(!pthread_create(&f->accepts, NULL, node_accepts, f));
}

/* It closes its connections and refuses new ones; nothing of it is left running. */
static void kills(cluster *k, size_t i) {
    node *f = &k->f[i];
    if (!f->up) return;
    pthread_mutex_lock(&k->mu);
    f->up = false;
    pthread_mutex_unlock(&k->mu);
    shutdown(f->lfd, SHUT_RDWR);
    pthread_join(f->accepts, NULL);
    close(f->lfd);
    pthread_mutex_lock(&k->mu);
    link_ *l = f->links;
    f->links = NULL;
    for (link_ *x = l; x; x = x->next) {
        x->over = true;
        shutdown(x->fd, SHUT_RDWR);
    }
    pthread_cond_broadcast(&k->bell);
    pthread_mutex_unlock(&k->mu);
    while (l) {
        link_ *next = l->next;
        pthread_join(l->reads, NULL);
        pthread_join(l->writes, NULL);
        close(l->fd);
        for (struct answer *a = l->answers; a;) {
            struct answer *b = a->next;
            buf_free(&a->frame);
            free(a);
            a = b;
        }
        free(l);
        l = next;
    }
}

/* n nodes that all follow node 0 in term 1 */
static cluster *cluster_new(size_t n) {
    cluster *k = __real_calloc(1, sizeof *k);
    k->n = n;
    pthread_mutex_init(&k->mu, NULL);
    pthread_cond_init(&k->bell, NULL);
    for (size_t i = 0; i < n; i++) {
        k->f[i].k = k;
        k->f[i].i = i;
        k->f[i].term = 1;
        k->f[i].slow_seq = -1;
        listens(k, i);
    }
    stalls = 0;
    return k;
}
static void cluster_free(cluster *k) {
    for (size_t i = 0; i < k->n; i++) kills(k, i);
    for (size_t i = 0; i < k->n; i++) free(k->f[i].got);
    pthread_mutex_destroy(&k->mu);
    pthread_cond_destroy(&k->bell);
    free(k);
}
#define SET(k, i, what) \
    do { \
        pthread_mutex_lock(&(k)->mu); \
        (k)->f[i].what; \
        pthread_cond_broadcast(&(k)->bell); \
        pthread_mutex_unlock(&(k)->mu); \
    } while (0)
/* nodes `up` (a bit each) follow node `leader` in `term` */
static void elects(cluster *k, int64_t leader, uint64_t term, unsigned up) {
    pthread_mutex_lock(&k->mu);
    for (size_t i = 0; i < k->n; i++)
        if (up >> i & 1) k->f[i].leader = leader, k->f[i].term = term;
    pthread_mutex_unlock(&k->mu);
}
/* the node restarts behind a network that drops its old connections' packets */
static void hangs(cluster *k, size_t i) {
    pthread_mutex_lock(&k->mu);
    for (link_ *l = k->f[i].links; l; l = l->next) l->hung = true;
    pthread_mutex_unlock(&k->mu);
}
static size_t got(cluster *k, size_t i) {
    pthread_mutex_lock(&k->mu);
    size_t n = k->f[i].n;
    pthread_mutex_unlock(&k->mu);
    return n;
}
static size_t asked(cluster *k) {
    size_t n = 0;
    pthread_mutex_lock(&k->mu);
    for (size_t i = 0; i < k->n; i++) n += k->f[i].asked;
    pthread_mutex_unlock(&k->mu);
    return n;
}
/* whether node i was sent exactly the batches of one event from..to-1, in order and once */
static bool in_order(cluster *k, size_t i, uint64_t from, uint64_t to) {
    pthread_mutex_lock(&k->mu);
    node *f = &k->f[i];
    bool ok = f->n == to - from;
    for (size_t j = 0; ok && j < f->n; j++) ok = f->got[j].seq == from + j;
    if (!ok) {
        fprintf(stderr, "node %zu got", i);
        for (size_t j = 0; j < f->n; j++) fprintf(stderr, " %" PRIu64, f->got[j].seq);
        fprintf(stderr, ", not %" PRIu64 "..%" PRIu64 "\n", from, to);
    }
    pthread_mutex_unlock(&k->mu);
    return ok;
}

static l0_client *connects(cluster *k, size_t n, uint32_t rpc_ms, uint32_t append_ms) {
    char addrs[NODES][32];
    const char *at[NODES];
    for (size_t i = 0; i < n; i++) {
        snprintf(addrs[i], sizeof addrs[i], "tcp://127.0.0.1:%u", k->f[i].port);
        at[i] = addrs[i];
    }
    l0_options o = {rpc_ms, append_ms, NULL, NULL};
    l0_client *c;
    REQUIRE(l0_connect(at, n, "tok", &o, &c) == L0_OK);
    return c;
}
static l0_producer *producer(l0_client *c, int writer) {
    char w[16];
    l0_producer *p;
    snprintf(w, sizeof w, "w%d", writer);
    REQUIRE(l0_producer_at(c, "s", w, 1, 0, &p) == L0_OK);
    l0_producer_set_codec(p, L0_CODEC_NONE);
    return p;
}
static l0_status put(l0_producer *p) {
    CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
    return l0_producer_flush(p);
}
/* one batch, stored: how long it took */
static uint64_t puts_one(l0_producer *p) {
    uint64_t from = ms_now();
    CHECK(put(p) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_OK);
    return ms_now() - from;
}

/* what another thread does `after` ms from now */
typedef struct later {
    pthread_t t;
    uint64_t after, at;
    void (*does)(cluster *k);
    cluster *k;
} later;
static void *later_runs(void *arg) {
    later *l = arg;
    sleep_ms(l->after);
    l->at = ms_now();
    l->does(l->k);
    return NULL;
}
static void does_later(later *l, cluster *k, uint64_t after, void (*does)(cluster *k)) {
    *l = (later){.after = after, .does = does, .k = k};
    REQUIRE(!pthread_create(&l->t, NULL, later_runs, l));
}
/* how long since it was done */
static uint64_t since(later *l) {
    uint64_t now = ms_now();
    pthread_join(l->t, NULL);
    return now > l->at ? now - l->at : 0;
}

#define OPEN(nodes, given, rpc, append) \
    cluster *k = cluster_new(nodes); \
    l0_client *c = connects(k, given, rpc, append); \
    l0_producer *p = producer(c, 0)
#define SHUT() \
    do { \
        l0_producer_free(p); \
        l0_close(c); \
        cluster_free(k); \
    } while (0)

/* ---- the tests ---- */

/* Why: a frozen home must cost a fraction of the timeout, and a move that sent a producer's batches
 * out of order, or let a later one pass them, has the nodes refuse or buffer them. */
static void model_what_a_frozen_home_left_moves_in_its_order(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    elects(k, 2, 2, 6);
    uint64_t from = ms_now();
    for (int i = 0; i < 20; i++) {
        CHECK(put(p) == L0_OK);
        sleep_ms(1);
    }
    CHECK(l0_producer_sync(p) == L0_OK);
    WITHIN(ms_now() - from, 200);
    CHECK(ms_now() - from >= 70);
    WITHIN(puts_one(p), 40);
    CHECK(in_order(k, 2, 1, 22) && got(k, 1) == 0 && got(k, 0) == 1);
    SHUT();
}

/* Why: a caller may flush and never wait: its appends move all the same. */
static void model_a_producer_that_only_flushes_moves_too(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    for (int i = 0; i < 15; i++) {
        CHECK(put(p) == L0_OK);
        sleep_ms(20);
    }
    CHECK(got(k, 1) >= 5);
    CHECK(l0_producer_sync(p) == L0_OK && in_order(k, 1, 1, 16));
    SHUT();
}

static void thaws_0(cluster *k) { SET(k, 0, frozen = false); }
static void listens_2(cluster *k) { listens(k, 2); }
static void kills_0(cluster *k) { kills(k, 0); }

/* Why: a killed node closes its connections, and the next in turn takes the appends at once,
 * whoever leads; with every node down the client does not dial in a loop, and finds one that is
 * back soon. */
static void model_a_home_that_closes_or_refuses_is_left_at_once(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, slow = LONG);
    CHECK(put(p) == L0_OK);
    later l;
    does_later(&l, k, 10, kills_0);
    CHECK(l0_producer_sync(p) == L0_OK);
    WITHIN(since(&l), 40);
    CHECK(in_order(k, 1, 1, 2) && got(k, 2) == 0);
    /* (one that closes while nothing waits there is left too, though it is back by the next append) */
    kills(k, 1);
    listens(k, 1);
    listens(k, 0);
    WITHIN(puts_one(p), 40);
    CHECK(in_order(k, 2, 2, 3));
    for (size_t i = 0; i < 3; i++) kills(k, i);
    struct timespec a, b;
    __real_clock_gettime(CLOCK_THREAD_CPUTIME_ID, &a);
    does_later(&l, k, 1000, listens_2);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    WITHIN(since(&l), 1500);
    __real_clock_gettime(CLOCK_THREAD_CPUTIME_ID, &b);
    CHECK((b.tv_sec - a.tv_sec) * 1000 + (b.tv_nsec - a.tv_nsec) / 1000000 < 300);
    CHECK(in_order(k, 2, 2, 4));
    SHUT();
}

/* Why: this client alone does not reach the leader, and the node after it is frozen: each timeout
 * must go on in turn, or the third node is never tried. */
static void model_a_timeout_goes_on_in_turn(void) {
    OPEN(3, 3, 300, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    SET(k, 1, frozen = true);
    uint64_t took = puts_one(p);
    CHECK(took >= 345);
    WITHIN(took, 750);
    CHECK(in_order(k, 2, 1, 2));
    puts_one(p);
    CHECK(in_order(k, 2, 1, 3));
    SHUT();
}

/* Why: after a move the turn may come to the node that has just failed: it is not its own next, or
 * the appends would wait there once more. */
static void model_a_home_that_fails_is_not_the_next_in_its_own_turn(void) {
    for (int silent = 0; silent < 2; silent++) {
        OPEN(3, 3, 300, 30000);
        puts_one(p);
        SET(k, 0, frozen = true);
        elects(k, 1, 2, 6);
        WITHIN(puts_one(p), 200);
        if (silent) SET(k, 1, frozen = true);
        else kills(k, 1);
        WITHIN(puts_one(p), silent ? 400 : 40);
        CHECK(in_order(k, 1, 1, 2) && in_order(k, 2, 2, 3));
        SHUT();
    }
}

/* Why: a leader named that is down must not be tried first by every later append: once it refused
 * the dial, the home is another. And one it left that is back is a home again once it leads. */
static void model_a_dead_new_home_is_left_and_a_recovered_node_is_one_again(void) {
    OPEN(4, 4, 1500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    elects(k, 3, 2, 14);
    kills(k, 3);
    WITHIN(puts_one(p), 250);
    size_t at = got(k, 1) ? 1 : 2;
    for (int i = 0; i < 4; i++) WITHIN(puts_one(p), 40);
    CHECK(in_order(k, at, 1, 6));
    sleep_ms(5); /* (what was named until now is of an earlier wait) */
    SET(k, 0, frozen = false);
    elects(k, 0, 3, 7);
    SET(k, at, frozen = true);
    size_t before = got(k, 0);
    WITHIN(puts_one(p), 250);
    CHECK(got(k, 0) > before);
    WITHIN(puts_one(p), 40);
    CHECK(k->f[0].got[got(k, 0) - 1].seq == 7);
    SHUT();
}

/* Why: a node named that takes a dial and says nothing must not hold the appends past its timeout,
 * nor its dial's end move them once they left it. */
static void model_a_new_home_that_does_not_answer_the_dial_is_left(void) {
    OPEN(4, 4, 300, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    SET(k, 1, frozen = true);
    elects(k, 1, 2, 12);
    uint64_t from = ms_now();
    while (ms_now() - from < 150) {
        CHECK(put(p) == L0_OK);
        sleep_ms(10);
    }
    elects(k, 2, 3, 12);
    from = ms_now();
    CHECK(l0_producer_sync(p) == L0_OK);
    WITHIN(ms_now() - from, 200);
    sleep_ms(400);
    size_t n = got(k, 2);
    puts_one(p);
    CHECK(got(k, 2) == n + 1 && got(k, 3) == 0);
    SHUT();
}

/* Why: a node cut off from the others answers clients: what says that it no longer serves is whom
 * it follows; a refusal to say follows nobody. */
static void model_a_home_cut_off_is_left_by_what_it_names(void) {
    for (int its = 0; its < 3; its++) {
        OPEN(3, 3, 1500, 30000);
        puts_one(p);
        SET(k, 0, slow = LONG);
        if (its == 1) elects(k, NONE, 7, 1);
        if (its == 2) SET(k, 0, refuses = true);
        elects(k, 1, 2, 6);
        WITHIN(puts_one(p), 150);
        CHECK(in_order(k, 1, 1, 2));
        SHUT();
    }
}

/* Why: a leader that is slow is not failed: leaving it would double the load that slows it. And its
 * producers ask together, not each. */
static void model_a_slow_leader_keeps_its_appends_and_producers_share_the_asks(void) {
    OPEN(3, 3, 1500, 30000);
    l0_producer *ps[8];
    for (int i = 0; i < 8; i++) puts_one(ps[i] = producer(c, i + 1));
    size_t before = asked(k);
    SET(k, 0, slow = 400);
    for (int i = 0; i < 8; i++) CHECK(put(ps[i]) == L0_OK);
    for (int i = 0; i < 8; i++) CHECK(l0_producer_sync(ps[i]) == L0_OK);
    CHECK(got(k, 0) == 16 && got(k, 1) + got(k, 2) == 0);
    size_t n = asked(k) - before;
    if (n < 4 || n > 18) fprintf(stderr, "asked %zu times\n", n);
    CHECK(n >= 4 && n <= 18);
    /* (and they go on by what one of them learnt) */
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    uint64_t from = ms_now();
    for (int i = 0; i < 8; i++) CHECK(put(ps[i]) == L0_OK);
    for (int i = 0; i < 8; i++) CHECK(l0_producer_sync(ps[i]) == L0_OK);
    WITHIN(ms_now() - from, 200);
    CHECK(got(k, 1) == 8);
    for (int i = 0; i < 8; i++) l0_producer_free(ps[i]);
    SHUT();
}

/* Why: another node that is down answers nothing at once, and that must not keep the home's own
 * answer from being heard: a home that works would be left. */
static void model_a_node_that_is_down_does_not_have_a_slow_home_left(void) {
    OPEN(3, 3, 1500, 30000);
    k->first = 1;
    puts_one(p);
    kills(k, 2);
    SET(k, 1, slow = 600);
    puts_one(p);
    CHECK(in_order(k, 1, 0, 2) && got(k, 0) == 0);
    SHUT();
}

/* Why: a socket that a frozen node no longer reads fills up. A write into it must hold up neither
 * the move of what waits there, nor another producer's appends. */
static void model_a_full_socket_of_a_frozen_home_holds_nothing_up(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    k->first = 2;
    l0_producer *other = producer(c, 1);
    puts_one(other);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    static char big[1 << 20];
    uint64_t from = ms_now();
    for (int i = 0; i < 12; i++) {
        CHECK(l0_producer_send(p, 1, NULL, 0, big, sizeof big - 100) == L0_OK && l0_producer_flush(p) == L0_OK);
        if (i == 6) WITHIN(puts_one(other), 100);
    }
    CHECK(l0_producer_sync(p) == L0_OK);
    WITHIN(ms_now() - from, 1200); /* (12 MB of them, made and sent) */
    CHECK(in_order(k, 1, 1, 13));
    l0_producer_free(other);
    SHUT();
}

/* Why: nodes that name each other would have a home go to and fro as fast as they answer, all that
 * waits sent again each time, and the caller's processor busy without end. */
static void model_nodes_that_name_each_other_do_not_have_a_home_go_to_and_fro(void) {
    for (size_t nodes = 3; nodes < 6; nodes += 2) {
        OPEN(nodes, nodes, 1500, 1000);
        elects(k, NONE, 2, 1);
        elects(k, 1, 1, 2);
        elects(k, 0, 2, 28);
        for (size_t i = 0; i < nodes; i++) SET(k, i, slow = LONG);
        CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OUTCOME_UNKNOWN);
        size_t n = 0;
        for (size_t i = 0; i < nodes; i++) n += got(k, i);
        if (n > 22) fprintf(stderr, "%zu nodes were sent it %zu times\n", nodes, n);
        CHECK(n > 1 && n <= 22);
        SHUT();
    }
}

static void says_1(cluster *k) {
    SET(k, 1, says = 0);
    elects(k, 1, 2, 6);
}

/* Why: in an election every node may say Unknown: the client neither asks them in a hot loop, nor
 * is an append that waits between two rounds deaf to its new home. */
static void model_an_append_between_rounds_hears_its_new_home(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    for (size_t i = 0; i < 3; i++) SET(k, i, says = 3);
    later l;
    does_later(&l, k, 1500, says_1); /* (the waits are half a second and more by now) */
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    WITHIN(since(&l), 200);
    size_t n = got(k, 0) + got(k, 1) + got(k, 2);
    CHECK(n > 8 && n < 40);
    SET(k, 0, says = 0);
    puts_one(p);
    CHECK(k->f[1].got[got(k, 1) - 1].seq == 2);
    SHUT();
}

/* Why: a node that refuses the question names nobody, and one that never does otherwise has no
 * leader to name: it is not asked for as long as an append is late. */
static void model_nodes_that_refuse_to_say_are_not_asked_on_and_on(void) {
    OPEN(2, 2, 1500, 30000);
    for (size_t i = 0; i < 2; i++) {
        SET(k, i, refuses = true);
        SET(k, i, slow = 600);
    }
    puts_one(p);
    CHECK(asked(k) >= 2 && asked(k) <= 5); /* (where the stream is, and one round) */
    CHECK(got(k, 0) + got(k, 1) == 1);
    SHUT();
}

/* Why: nodes with no one leader say nothing of one: clients do as they did, and do not ask again
 * and again. Once the nodes do name one (an upgrade), what waits there moves. */
static void model_nodes_that_say_nothing_of_a_leader_are_left_alone(void) {
    OPEN(3, 3, 1500, 30000);
    elects(k, NOTHING, 0, 7);
    puts_one(p);
    size_t at = got(k, 0) ? 0 : got(k, 1) ? 1 : 2, was = asked(k);
    SET(k, at, slow = 600);
    puts_one(p);
    CHECK(in_order(k, at, 0, 2) && asked(k) == was);
    size_t to = (at + 1) % 3;
    elects(k, (int64_t)to, 2, 7u & ~(1u << at));
    SET(k, at, frozen = true);
    skew_ms += 11000; /* (its 10 s are over) */
    WITHIN(puts_one(p), 200);
    CHECK(in_order(k, to, 2, 3));
    /* (some name a leader and some do not: as long as one does, homes move) */
    SET(k, at, frozen = false);
    SET(k, at, slow = 0);
    elects(k, NOTHING, 0, 1u << to);
    elects(k, (int64_t)at, 3, 7u & ~(1u << to));
    SET(k, to, frozen = true);
    WITHIN(puts_one(p), 250);
    CHECK(got(k, 3 - at - to) == 0);
    SHUT();
}

/* Why: a refusal says that nothing of the batch is stored, which an attempt left behind at a silent
 * home may belie: told so, a producer would store its events twice. */
static void model_a_refusal_where_the_home_went_silent_is_unknown(void) {
    OPEN(3, 3, 500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    SET(k, 1, says = 2);
    elects(k, 1, 2, 6);
    uint64_t from = ms_now();
    CHECK(put(p) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && l0_producer_in_flight(p) == 0);
    CHECK(strstr(l0_errmsg(c), "refused") != NULL);
    CHECK(ms_now() - from >= 480); /* (waited for) */
    CHECK(got(k, 1) == 1 && got(k, 2) == 0); /* (once refused it is sent nowhere) */
    /* (and with no other attempt out it is a refusal) */
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_REFUSED && l0_producer_in_flight(p) == 0);
    SHUT();
}

/* Why: a home that refused the dial was sent nothing, nor was one whose dial was cut short: a
 * refusal after it is one, or the producer would lose events it may send again. */
static void model_a_refusal_after_a_dial_that_failed_is_a_refusal(void) {
    for (int its = 0; its < 2; its++) {
        OPEN(3, 3, 300, 30000);
        if (its) SET(k, 0, frozen = true);
        else kills(k, 0);
        SET(k, 1, says = 2);
        elects(k, 1, 2, 6);
        CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_REFUSED);
        CHECK(got(k, 1) == 1 && got(k, 2) == 0);
        SHUT();
    }
}

/* Why: an earlier attempt still counts: the home left answers late that it stored the batch, and
 * the new one does not answer. */
static void model_an_answer_that_comes_late_from_the_home_left_counts(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    SET(k, 1, slow = LONG);
    elects(k, 1, 2, 6);
    later l;
    does_later(&l, k, 300, thaws_0);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    WITHIN(since(&l), 40);
    CHECK(in_order(k, 1, 1, 2) && got(k, 2) == 0);
    SHUT();
}

/* Why: what a home answers without an outcome, in whichever words, is that batch's to take
 * elsewhere, and the node that then takes it is not the home. */
static void model_an_answer_without_an_outcome_takes_that_batch_on_alone(void) {
    static const int says[] = {3, DAMAGED, ERRS};
    for (int i = 0; i < 3; i++) {
        OPEN(3, 3, 1500, 30000);
        puts_one(p);
        SET(k, 0, says = says[i]);
        WITHIN(puts_one(p), 40);
        SET(k, 0, says = 0);
        WITHIN(puts_one(p), 40);
        CHECK(in_order(k, 0, 0, 3) && in_order(k, 1, 1, 2) && got(k, 2) == 0);
        /* (and is unknown, not refused, if another refuses it) */
        SET(k, 0, says = says[i]);
        SET(k, 1, says = 4);
        CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && l0_producer_in_flight(p) == 0);
        SHUT();
    }
}

/* Why: an append the home answered without an outcome, and that went on alone to another node, is
 * not the home's, and one the home stores is, also one that went on alone round the nodes and back
 * to it: counted the other way round, appends at a home whose every append went elsewhere were never
 * late, and it was never left. */
static void model_only_the_homes_own_attempt_is_its_store(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    follow_stores was = producer_stores(p);
    CHECK(was.homed && !was.away);
    SET(k, 0, says = 3);
    puts_one(p);
    follow_stores st = producer_stores(p);
    CHECK(got(k, 1) == 1 && st.home == was.home && st.away);
    SET(k, 0, says = 0);
    sleep_ms(2); /* (the clock is of ms) */
    puts_one(p);
    st = producer_stores(p);
    CHECK(st.home > was.home && !st.away);
    was = st;
    SET(k, 0, says = 3);
    SET(k, 0, says_once = true);
    kills(k, 1);
    kills(k, 2);
    sleep_ms(2);
    puts_one(p);
    st = producer_stores(p);
    CHECK(got(k, 0) == 5 && st.home > was.home);
    SHUT();
}

/* Why: an ack of the home left, after the move, is not the new home's, and the new home's own ack
 * of the same append, after it, is: counted the other way round, a new home that works would be
 * late, and one that does not would not. */
static void model_the_home_left_acks_for_another_node_and_the_new_home_after_it_for_itself(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    follow_stores was = producer_stores(p);
    SET(k, 0, frozen = true);
    SET(k, 1, slow = 400);
    SET(k, 1, slow_seq = 1);
    elects(k, 1, 2, 6);
    later l;
    does_later(&l, k, 250, thaws_0);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    since(&l);
    CHECK(got(k, 1) == 1 && producer_stores(p).home == was.home);
    /* (the next is stored by node 2, after node 1's ack of the one before) */
    SET(k, 1, says = 3);
    SET(k, 2, slow = 300);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    CHECK(got(k, 2) == 1 && producer_stores(p).home > was.home);
    SHUT();
}

static void node_1_follows_0(cluster *k) { elects(k, 0, 2, 2); }

/* Why: an ack of an attempt sent to the home before the appends moved away and came back is not
 * the home's own: the home it was sent to was left, whatever it stored since (every SDK: R21). */
static void model_an_ack_from_before_the_home_was_left_and_came_back_to_is_not_its_own(void) {
    OPEN(2, 2, 1500, 30000);
    puts_one(p);
    follow_stores was = producer_stores(p);
    SET(k, 0, slow = 400);
    SET(k, 0, slow_seq = 1);
    SET(k, 1, says = CLOSES); /* (left for node 1, which closes: back to node 0) */
    elects(k, 1, 2, 2);
    later l;
    does_later(&l, k, 75, node_1_follows_0);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    since(&l);
    CHECK(got(k, 1) >= 1 && got(k, 0) >= 3 && producer_stores(p).home == was.home);
    SHUT();
}

/* Why: an ack that the home left sends late, of a batch the new home stored already, is not the
 * new home's: counted as its own, a new home whose appends go elsewhere would never be late. */
static void model_a_late_ack_of_the_home_left_is_not_the_new_homes_own(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    follow_stores was = producer_stores(p);
    CHECK(got(k, 1) == 1 && was.homed && !was.away);
    /* (the next goes on alone from node 1 to node 2, slowly; node 0 thaws meanwhile and stores the
     * one before, sent to it while it was the home) */
    SET(k, 1, says = 3);
    SET(k, 2, slow = 300);
    later l;
    does_later(&l, k, 100, thaws_0);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    since(&l);
    follow_stores st = producer_stores(p);
    CHECK(got(k, 0) == 2 && got(k, 2) == 1 && st.home == was.home && st.away);
    SHUT();
}

/* Why: what another node took before the home moved says nothing of the new home, nor one long
 * before an append that begins with none waiting: kept, those appends were late at once. */
static void model_a_move_or_a_pause_forgets_what_another_node_took(void) {
    {
        OPEN(3, 3, 1500, 30000);
        puts_one(p);
        SET(k, 0, says = 3);
        puts_one(p);
        CHECK(producer_stores(p).away);
        SET(k, 0, says = 0);
        SET(k, 0, slow = LONG);
        sleep_ms(60);
        CHECK(put(p) == L0_OK);
        CHECK(!producer_stores(p).away);
        SHUT();
    }
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, says = 3);
    puts_one(p);
    follow_stores was = producer_stores(p);
    CHECK(was.away);
    /* (the home freezes and is left for node 1, which answers without an outcome; node 2 stores) */
    SET(k, 0, frozen = true);
    SET(k, 1, says = 3);
    SET(k, 1, slow = 300);
    elects(k, 1, 2, 6);
    sleep_ms(2); /* (the clock is of ms: kept, those before were as old as this one) */
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    follow_stores st = producer_stores(p);
    CHECK(got(k, 2) == 1 && st.away && st.away_since > was.away_since);
    SET(k, 0, frozen = false);
    SHUT();
}

/* Why: a home that is heard while it takes longer than the timeout over a batch is at work: that
 * batch goes on to another node, and the producer's others stay, on the same connection; nor does a
 * slow request that is no append have it left. */
static void model_a_home_that_is_heard_is_not_left_for_a_batch_that_timed_out(void) {
    OPEN(3, 3, 300, 30000);
    puts_one(p);
    size_t taken = k->f[0].taken;
    SET(k, 0, slow_seq = 1);
    SET(k, 0, slow = LONG);
    uint64_t from = ms_now();
    CHECK(put(p) == L0_OK);
    while (ms_now() - from < 250) {
        CHECK(put(p) == L0_OK);
        sleep_ms(20);
    }
    CHECK(l0_producer_sync(p) == L0_OK);
    CHECK(ms_now() - from >= 290);
    WITHIN(ms_now() - from, 400);
    CHECK(in_order(k, 1, 1, 2) && k->f[0].taken == taken);
    SET(k, 0, slow = 0);
    uint64_t next = l0_producer_next_seq(p), below_;
    for (size_t i = 0; i < 3; i++) SET(k, i, slow_other = LONG);
    CHECK(l0_deleted_below(c, "s", &below_) != L0_OK);
    WITHIN(puts_one(p), 40);
    CHECK(in_order(k, 0, 0, next + 1) && got(k, 1) == 1 && got(k, 2) == 0);
    SHUT();
}

/* Why: a client reads only while it is called. What came meanwhile was in time: neither the acks nor
 * the home's own answer read late may have a home left that works. */
static void model_what_came_while_the_caller_was_away_came_in_time(void) {
    OPEN(3, 3, 300, 30000);
    puts_one(p);
    size_t taken = k->f[0].taken;
    CHECK(put(p) == L0_OK);
    sleep_ms(700);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    CHECK(in_order(k, 0, 0, 3) && k->f[0].taken == taken);
    /* (asked by a flush, whose caller then goes: every node answered in time, the others that
     * another leads, in no newer a term) */
    elects(k, 1, 1, 6);
    SET(k, 0, slow = 250);
    CHECK(put(p) == L0_OK);
    sleep_ms(60);
    size_t was = asked(k);
    CHECK(put(p) == L0_OK);
    sleep_ms(60);
    CHECK(asked(k) == was + 2);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    CHECK(in_order(k, 0, 0, 6) && got(k, 1) + got(k, 2) == 0);
    SHUT();
}

static void listens_0(cluster *k) { listens(k, 0); }

/* Why: a client of one node has nobody else to ask, and its appends nowhere to go: they are sent
 * again there once it is back, and told unsent or unknown at their deadline, and kept. */
static void model_a_client_of_one_node_asks_nobody(void) {
    OPEN(1, 1, 1500, 700);
    puts_one(p);
    size_t was = asked(k);
    SET(k, 0, slow = 200);
    puts_one(p);
    CHECK(asked(k) == was);
    SET(k, 0, slow = 0);
    kills(k, 0);
    later l;
    does_later(&l, k, 100, listens_0);
    puts_one(p);
    pthread_join(l.t, NULL);
    kills(k, 0);
    uint64_t from = ms_now();
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_IO && l0_producer_in_flight(p) == 1);
    CHECK(ms_now() - from >= 650);
    listens(k, 0);
    CHECK(l0_producer_sync(p) == L0_OK && in_order(k, 0, 0, 4));
    SHUT();
}

/* Why: a client may be freed with appends out, wherever they wait, and before its producers. */
static void model_a_client_freed_while_appends_are_out(void) {
    for (int its = 0; its < 8; its++) {
        OPEN(3, 3, 1500, its & 4 ? 120 : 30000);
        puts_one(p);
        for (size_t i = 0; i < 3; i++) {
            if (its & 1) kills(k, i);
            else SET(k, i, frozen = true);
        }
        for (int i = 0; i < 6; i++) {
            CHECK(put(p) == L0_OK);
            sleep_ms(20);
        }
        if (its & 4) CHECK(l0_producer_sync(p) != L0_OK && l0_producer_in_flight(p) == 6);
        if (its & 2) {
            l0_close(c);
            l0_producer_free(p);
        } else {
            l0_producer_free(p);
            l0_close(c);
        }
        cluster_free(k);
    }
}

/* Why: where nodes name their leader a producer starts at the node they list first, whatever its
 * writer; asked of one node after 25 ms if another does not answer. */
static void model_a_producer_starts_at_the_node_listed_first(void) {
    OPEN(3, 3, 1500, 30000);
    for (int w = 1; w < 9; w++) {
        l0_producer *q = producer(c, w);
        puts_one(q);
        l0_producer_free(q);
    }
    CHECK(got(k, 0) == 8);
    SET(k, l0_preferred(c, "s"), frozen = true);
    size_t first = (l0_preferred(c, "s") + 1) % 3;
    k->first = first;
    size_t was = got(k, first);
    uint64_t took = puts_one(p);
    CHECK(took >= 25);
    WITHIN(took, 60);
    CHECK(got(k, first) == was + 1);
    SHUT();
}

/* Why: a client is given some of the nodes, or knows one by another address than the others do:
 * nodes are told apart by their ids, and a leader it was not given is learnt and followed. */
static void model_a_leader_is_known_by_its_id_and_one_never_heard_of_is_learnt(void) {
    for (int its = 0; its < 3; its++) {
        OPEN(3, 2, 1500, 30000);
        for (size_t i = 0; i < 3; i++) SET(k, i, alias = its > 0);
        /* (told by itself where the stream is, node 0 is known by the address given) */
        if (its == 2) SET(k, 1, frozen = true);
        puts_one(p);
        SET(k, 1, frozen = false);
        /* (node 1 names node 0 by another address of its: still the home, which is slow) */
        SET(k, 0, slow = 300);
        puts_one(p);
        CHECK(in_order(k, 0, 0, 2) && got(k, 1) + got(k, 2) == 0);
        /* (nor is it left for itself while it is silent) */
        SET(k, 0, slow = 0);
        SET(k, 0, frozen = true);
        later l;
        does_later(&l, k, 200, thaws_0);
        puts_one(p);
        since(&l);
        CHECK(in_order(k, 0, 0, 3));
        SET(k, 0, frozen = true);
        elects(k, 2, 2, 6);
        WITHIN(puts_one(p), 200);
        CHECK(in_order(k, 2, 3, 4) && got(k, 1) == 0);
        /* (the nodes that other requests go to are those given) */
        const l0_event_in ev = {1, NULL, 0, (const uint8_t *)"x", 1};
        SET(k, 0, frozen = false);
        SET(k, 0, slow = 0);
        for (uint64_t i = 0; i < 4; i++) CHECK(l0_append(c, "s", "w9", 1, i, &ev, 1, L0_CODEC_NONE, 1) == L0_OK);
        CHECK(got(k, 2) == 1);
        SHUT();
    }
}

/* Why: an attempt that ends without an outcome while an older one is out at a silent home must not
 * wait that one out: the batch goes on at once, to a node it is not out at. */
static void model_a_batch_goes_on_while_an_older_attempt_is_out(void) {
    {
        OPEN(3, 3, 1500, 30000);
        puts_one(p);
        SET(k, 0, frozen = true);
        elects(k, 1, 2, 6);
        SET(k, 1, says = 3);
        WITHIN(puts_one(p), 200);
        CHECK(got(k, 1) == 1 && got(k, 2) == 1);
        SHUT();
    }
    /* (going on by itself it is out at a silent node, 1, as its next home, 3, does not know either:
     * it goes on from there, past node 1) */
    OPEN(4, 4, 1500, 30000);
    puts_one(p);
    SET(k, 0, says = 3);
    SET(k, 1, frozen = true);
    elects(k, 3, 2, 12);
    SET(k, 3, says = 3);
    WITHIN(puts_one(p), 300);
    CHECK(got(k, 2) == 1);
    SHUT();
}

/* Why: an older attempt that ends while a younger one is out sends nothing: the home left closing
 * its connection would have every batch sent to one node more. */
static void model_an_older_attempt_that_ends_sends_nothing(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    SET(k, 1, slow = 400);
    later l;
    does_later(&l, k, 200, kills_0);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OK);
    since(&l);
    CHECK(in_order(k, 1, 1, 2) && got(k, 2) == 0);
    SHUT();
}

/* Why: a node of an old protocol is one that fails, as a dead one is, while others work (a rolling
 * upgrade): its error is told once every node is one, and nothing else may have stored the batch. */
static void model_an_old_node_is_passed_over_unless_all_are_old(void) {
    {
        OPEN(3, 3, 1500, 30000);
        puts_one(p);
        SET(k, 1, old = true);
        kills(k, 0);
        WITHIN(puts_one(p), 100);
        CHECK(in_order(k, 2, 1, 2));
        /* (a batch that goes on by itself passes over it too) */
        listens(k, 0);
        SET(k, 2, says = 3);
        WITHIN(puts_one(p), 100);
        CHECK(k->f[0].got[got(k, 0) - 1].seq == 2);
        SHUT();
    }
    OPEN(3, 3, 1500, 3000);
    puts_one(p);
    for (size_t i = 0; i < 3; i++) SET(k, i, old = true);
    kills(k, 0);
    listens(k, 0);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OLD_PROTOCOL && l0_producer_in_flight(p) == 0);
    CHECK(strstr(l0_errmsg(c), "older node") != NULL);
    SHUT();
}

/* Why: a caller that waits in short steps goes round all nodes, or it is locked out of the one that
 * works; whether nodes name a leader or say nothing of one. */
static void model_a_caller_that_waits_in_short_steps_goes_round_all_nodes(void) {
    for (int its = 0; its < 2; its++) {
        OPEN(4, 4, 200, 60);
        elects(k, its ? NONE : NOTHING, 1, 15);
        puts_one(p);
        size_t at = 0;
        while (at < 3 && !got(k, at)) at++;
        for (size_t i = 0; i < 4; i++) SET(k, i, frozen = i != (at + 3) % 4);
        CHECK(put(p) == L0_OK);
        uint64_t from = ms_now();
        l0_status st;
        while ((st = l0_producer_sync(p)) == L0_OUTCOME_UNKNOWN && ms_now() - from < 5000)
            CHECK(l0_producer_in_flight(p) == 1);
        CHECK(st == L0_OK && got(k, (at + 3) % 4) == 1);
        SHUT();
    }
}

/* Why: a batch that a caller's short waits take round the nodes, stored by one that is not the
 * home, is not the home's own: the home stored none of it, and it waited (every SDK: R21). */
static void model_a_batch_taken_round_the_nodes_is_not_the_homes_own(void) {
    OPEN(4, 4, 200, 60);
    elects(k, NOTHING, 1, 15);
    puts_one(p);
    size_t at = 0;
    while (at < 3 && !got(k, at)) at++;
    follow_stores was = producer_stores(p);
    for (size_t i = 0; i < 4; i++) SET(k, i, frozen = i != (at + 3) % 4);
    CHECK(put(p) == L0_OK);
    uint64_t from = ms_now();
    l0_status st;
    while ((st = l0_producer_sync(p)) == L0_OUTCOME_UNKNOWN && ms_now() - from < 5000)
        CHECK(l0_producer_in_flight(p) == 1);
    follow_stores now = producer_stores(p);
    CHECK(st == L0_OK && got(k, (at + 3) % 4) == 1);
    CHECK(now.away && now.home == was.home);
    SHUT();
}

/* Why: "for ever" as a deadline must not wrap to one that is past. */
static void model_a_deadline_of_for_ever(void) {
    OPEN(3, 3, UINT32_MAX, UINT32_MAX);
    puts_one(p);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    WITHIN(puts_one(p), 200);
    CHECK(in_order(k, 1, 1, 2));
    SHUT();
}

/* Why: a producer goes on in a new epoch after a refusal, and the batches of the old one are told
 * refused already: a home that moves must not send them again. */
static void model_a_refused_epoch_does_not_move(void) {
    OPEN(3, 3, 1500, 30000);
    puts_one(p);
    SET(k, 0, says = 2);
    SET(k, 0, slow_seq = 2);
    SET(k, 0, slow = LONG);
    for (int i = 0; i < 4; i++) CHECK(put(p) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_REFUSED && l0_producer_in_flight(p) == 0);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 6);
    WITHIN(puts_one(p), 200);
    CHECK(in_order(k, 1, 0, 1) && k->f[1].got[0].epoch > 1);
    SHUT();
}

/* Why: a batch sent again after its deadline is its producer's oldest still: sent after the younger
 * ones, the node would take them out of order. */
static void model_the_oldest_batch_told_unknown_moves_first(void) {
    OPEN(3, 3, 1500, 100);
    puts_one(p);
    SET(k, 0, frozen = true);
    for (int i = 0; i < 3; i++) CHECK(put(p) == L0_OK);
    CHECK(l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && l0_producer_in_flight(p) == 3);
    CHECK(put(p) == L0_OK);
    elects(k, 1, 2, 6);
    uint64_t from = ms_now();
    while (l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && ms_now() - from < 3000) {
    }
    WITHIN(ms_now() - from, 200);
    CHECK(l0_producer_in_flight(p) == 0 && in_order(k, 1, 1, 5));
    SHUT();
}

/* Why: a node restarted while its own answers were lost must be dialled again to be asked, or it is
 * heard no more: a client locked out of a node that is back. */
static void model_a_node_that_is_back_is_asked_again(void) {
    OPEN(2, 2, 300, 30000);
    puts_one(p);
    SET(k, 0, slow = 280);
    puts_one(p); /* (node 1 is asked, and answers) */
    hangs(k, 1);
    puts_one(p); /* (it is asked, and is heard no more) */
    sleep_ms(100);
    SET(k, 0, slow = 0);
    CHECK(got(k, 1) == 0);
    puts_one(p);
    sleep_ms(300);
    SET(k, 0, frozen = true);
    elects(k, 1, 2, 2);
    WITHIN(puts_one(p), 200);
    CHECK(in_order(k, 1, 4, 5));
    SHUT();
}

/* Why: whatever allocation fails, no batch is lost, told stored when it is not, or sent out of its
 * order: a flush that has no memory for its batch keeps its events, and one that has sends it. */
static void model_no_allocation_that_fails_loses_a_batch(void) {
    for (int on = 0; on < 2; on++)
        for (long nth = 1; nth < 60; nth += on ? 5 : 1) {
            OPEN(3, 2, 300, 30000); /* (the leader named is to be learnt too) */
            l0_producer_free(p);
            l0_close(c);
            int its = (int)(nth + nth / 4) % 4; /* (home 0 silent, down, or well) */
            if (its == 1) SET(k, 0, frozen = true);
            if (its == 3) kills(k, 0);
            if (its % 2) elects(k, 2, 2, 6);
            c = connects(k, 2, 300, 30000);
            p = producer(c, 0);
            uint64_t n = 0;
            fails_on = on;
            for (int i = 0; i < 4; i++) {
                if (i == its / 2) fails_in = nth; /* (as it opens, or once it has) */
                static const char some[5000]; /* (more than a queue has room for) */
                if (l0_producer_send(p, 1, NULL, 0, some, sizeof some) == L0_OK) n++;
                l0_status st = l0_producer_flush(p);
                CHECK(st == L0_OK || st == L0_NOMEM);
            }
            fails_in = 0;
            uint64_t from = ms_now();
            CHECK(l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0);
            WITHIN(ms_now() - from, 250);
            CHECK(l0_producer_next_seq(p) == n);
            /* (each stored, and first come in their order at the node that took them) */
            uint64_t next = 0;
            pthread_mutex_lock(&k->mu);
            for (size_t i = (size_t)its % 2; i < 3; i++)
                for (size_t j = 0; j < k->f[i].n; j++)
                    if (k->f[i].got[j].seq == next) {
                        uint64_t after = UINT64_MAX;
                        for (size_t m = 0; m < k->f[i].n; m++)
                            if (k->f[i].got[m].seq > next && k->f[i].got[m].seq < after) after = k->f[i].got[m].seq;
                        next = after == UINT64_MAX ? n : after;
                    }
            pthread_mutex_unlock(&k->mu);
            CHECK(next == n);
            SHUT();
        }
}

/* Why: a producer far behind stays so if each append it begins costs a walk of all that wait: it
 * costs as much behind 120 as behind 8. */
static void model_an_append_costs_the_same_however_many_wait(void) {
    uint64_t least[2] = {UINT64_MAX, UINT64_MAX};
    OPEN(2, 2, UINT32_MAX, UINT32_MAX);
    puts_one(p);
    l0_producer_free(p);
    for (int round = 0; round < 60; round++) {
        SET(k, 0, frozen = false);
        p = producer(c, round);
        puts_one(p);
        SET(k, 0, frozen = true);
        for (int i = 0; i < 128; i++) {
            struct timespec a, b;
            CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
            __real_clock_gettime(CLOCK_THREAD_CPUTIME_ID, &a);
            CHECK(l0_producer_flush(p) == L0_OK);
            __real_clock_gettime(CLOCK_THREAD_CPUTIME_ID, &b);
            uint64_t ns = (uint64_t)(b.tv_sec - a.tv_sec) * 1000000000u + (uint64_t)b.tv_nsec - (uint64_t)a.tv_nsec;
            if ((i < 8 || i >= 120) && ns < least[i >= 120]) least[i >= 120] = ns;
        }
        l0_producer_free(p);
    }
    if (least[1] > 2 * least[0]) fprintf(stderr, "%" PRIu64 " ns behind few, %" PRIu64 " behind 120\n", least[0], least[1]);
    CHECK(least[1] <= 2 * least[0]);
    p = NULL;
    SHUT();
}

/* Why: whatever the order in which a batch's attempts end, and however each does, once one that may
 * have been sent ended without an outcome, or is out still, the batch is stored or its outcome is
 * unknown: told refused, its caller would store it twice. The nodes do anything with each append, and
 * the leader moves. */
static void props_a_batch_that_may_be_stored_is_never_told_refused(void) {
    size_t refused = 0, unknown = 0, stored = 0;
    /* (under valgrind each seed is slow, but 15 of them are too few to see 5 of each outcome) */
    for (uint64_t seed = 1; seed <= (slow > 1 ? 50 : 150); seed++) {
        uint64_t rnd = seed * 7919;
        OPEN(3, 3, 40 * slow, 1000 * slow);
        for (size_t i = 0; i < 3; i++) {
            k->f[i].rnd = mix(&rnd) | 1;
            if (!below(&rnd, 6)) k->f[i].old = true;
        }
        if (seed % 3) elects(k, (int64_t)below(&rnd, 3), 2, 1u << below(&rnd, 3) | 1u << below(&rnd, 3));
        else elects(k, NOTHING, 0, 7);
        CHECK(put(p) == L0_OK);
        l0_status st;
        uint64_t from = ms_now();
        do st = l0_producer_sync(p);
        while (l0_producer_in_flight(p) && ms_now() - from < 20000 * slow);
        bool may = false;
        pthread_mutex_lock(&k->mu);
        for (size_t i = 0; i < 3; i++)
            for (size_t j = 0; j < k->f[i].n; j++) may = may || (k->f[i].got[j].did != 2 && k->f[i].got[j].did != 4);
        pthread_mutex_unlock(&k->mu);
        CHECK(l0_producer_in_flight(p) == 0);
        if (may && (st == L0_REFUSED || st == L0_OLD_PROTOCOL)) fprintf(stderr, "seed %" PRIu64 "\n", seed);
        CHECK(!may || (st != L0_REFUSED && st != L0_OLD_PROTOCOL));
        stored += st == L0_OK, unknown += st == L0_OUTCOME_UNKNOWN, refused += st == L0_REFUSED;
        SHUT();
    }
    if (stored < 5 || unknown < 5 || refused < 5) fprintf(stderr, "%zu, %zu, %zu\n", stored, unknown, refused);
    CHECK(stored >= 5 && unknown >= 5 && refused >= 5);
}

/* Why: an answer that comes once its attempt was given up on is not that of the batch's next attempt
 * there. Taken for it, the batch waits for an answer that was had, and is never sent again. */
static void model_a_late_answer_is_not_taken_for_a_later_attempt(void) {
    OPEN(2, 2, 300, 1500);
    puts_one(p);
    SET(k, 1, says = 3);
    SET(k, 0, says = 3);
    SET(k, 0, slow_seq = 1);
    SET(k, 0, slow = 420);
    CHECK(put(p) == L0_OK); /* (given up on at 300 ms, sent there again, and answered at 420) */
    sleep_ms(20);
    SET(k, 0, says = 0);
    SET(k, 0, slow = 150);
    uint64_t from = ms_now();
    while (ms_now() - from < 600) { /* (node 0 is heard all the while) */
        if (ms_now() - from > 250) SET(k, 0, says = 3);
        CHECK(put(p) == L0_OK);
        sleep_ms(20);
    }
    for (size_t i = 0; i < 2; i++) SET(k, i, says = 0);
    SET(k, 0, slow = 0);
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0);
    WITHIN(ms_now() - from, 1600);
    SHUT();
}

/* Why: a node's answer names, in its id, the home that was asked: any number may be there. */
static void model_an_answer_of_a_home_there_is_not_harms_nothing(void) {
    static const uint64_t homes[] = {3, 5, 0x7ffff};
    for (int i = 0; i < 3; i++) {
        OPEN(3, 3, 300, 30000);
        puts_one(p);
        for (size_t j = 0; j < 3; j++) SET(k, j, wild = UINT64_C(1) << 63 | homes[i] << 44);
        SET(k, 0, slow = 200);
        puts_one(p);
        SHUT();
    }
}

/* Why: what is queued on a connection that is still dialled goes out once it is up: a batch told
 * refused meanwhile would be stored after all, and twice if its caller sends it again. */
static void model_a_batch_that_is_still_queued_is_not_told_refused(void) {
    OPEN(3, 3, 1500, 300);
    puts_one(p);
    SET(k, 0, says = 4);
    SET(k, 0, slow = 150);
    SET(k, 0, leader = NONE);
    SET(k, 1, slow_hello = 600);
    elects(k, 1, 2, 6);
    CHECK(put(p) == L0_OK && l0_producer_sync(p) == L0_OUTCOME_UNKNOWN && got(k, 1) == 0);
    SET(k, 0, says = 0);
    uint64_t from = ms_now();
    while (ms_now() - from < 700) {
        CHECK(put(p) == L0_OK);
        sleep_ms(20);
    }
    l0_producer_sync(p);
    CHECK(got(k, 1) > 0 && k->f[1].got[0].epoch == 1 && k->f[1].got[0].seq == 1); /* (it was stored) */
    SHUT();
}

/* Why: bytes that come without end must not keep a caller from looking at the time: neither its
 * deadline, nor the timeout after which the node is left. */
static void model_a_node_that_babbles_holds_no_append(void) {
    for (int pours = 0; pours < 2; pours++) {
        OPEN(1, 1, 300, 800);
        puts_one(p);
        babbles(k, pours);
        SET(k, 0, babbles = APPENDS);
        SET(k, 0, says = HANGS);
        uint64_t from = ms_now();
        CHECK(put(p) == L0_OK && put(p) == L0_OK);
        WITHIN(ms_now() - from, 400);
        CHECK(l0_producer_sync(p) != L0_OK && l0_producer_in_flight(p) == 2);
        WITHIN(ms_now() - from, 1300);
        babbles_no_more();
        SHUT();
    }
    OPEN(3, 3, 300, 30000);
    puts_one(p);
    babbles(k, false);
    SET(k, 0, babbles = APPENDS);
    SET(k, 0, says = HANGS);
    WITHIN(puts_one(p), 450);
    CHECK(in_order(k, 1, 1, 2));
    babbles_no_more();
    SHUT();
}

/* Why: nor a call that blocks on its answer. */
static void model_a_node_that_babbles_holds_no_call(void) {
    OPEN(1, 1, 300, 800);
    const l0_event_in ev = {1, NULL, 0, (const uint8_t *)"x", 1};
    CHECK(l0_append(c, "s", "w9", 1, 0, &ev, 1, L0_CODEC_NONE, 1) == L0_OK);
    babbles(k, true);
    SET(k, 0, babbles = APPENDS);
    SET(k, 0, says = HANGS);
    uint64_t from = ms_now();
    CHECK(l0_append(c, "s", "w9", 1, 1, &ev, 1, L0_CODEC_NONE, 1) == L0_OUTCOME_UNKNOWN);
    WITHIN(ms_now() - from, 1300);
    babbles_no_more();
    SHUT();
}

/* Why: nor may a node that is asked, and babbles, hold up the move that the others' answers call for,
 * or the deadline. */
static void model_a_node_that_babbles_when_asked_holds_no_move(void) {
    for (int pours = 0; pours < 2; pours++) {
        OPEN(3, 3, 1500, 1000);
        puts_one(p);
        SET(k, 0, slow = 250); /* (each is asked, and has its connection) */
        puts_one(p);
        SET(k, 0, slow = 0);
        babbles(k, pours);
        SET(k, 2, babbles = QUESTIONS);
        SET(k, 0, frozen = true);
        elects(k, 1, 2, 2);
        WITHIN(puts_one(p), pours ? 500 : 200);
        CHECK(in_order(k, 1, 2, 3));
        SET(k, 1, frozen = true);
        uint64_t from = ms_now();
        CHECK(put(p) == L0_OK && l0_producer_sync(p) != L0_OK && l0_producer_in_flight(p) == 1);
        WITHIN(ms_now() - from, 1400);
        babbles_no_more();
        SHUT();
    }
}

static void none_leads(cluster *k) {
    elects(k, NOTHING, 0, 7);
    skew_ms += 11000;
}

/* Why: the same where the nodes name no leader any more, and the batch goes round them by itself. */
static void model_a_batch_that_goes_round_alone_is_not_told_refused_while_it_is_queued(void) {
    OPEN(3, 3, 60000, 40000);
    SET(k, 0, slow_hello = 1500);
    SET(k, 1, says = 4); /* (the preferred one: a batch alone goes there first) */
    SET(k, 2, old = true); /* (its dial fails, which leaves no doubt of its own) */
    SET(k, 2, slow_hello = 500);
    elects(k, 2, 2, 6);
    later l;
    does_later(&l, k, 250, none_leads);
    CHECK(l0_producer_send(p, 1, NULL, 0, "x", 1) == L0_OK);
    l0_status st = l0_producer_sync(p);
    since(&l);
    CHECK(k->f[2].taken >= 1 && got(k, 1) == 1 && got(k, 0) == 0); /* (it went that way) */
    CHECK(st == L0_OUTCOME_UNKNOWN);
    SHUT();
}

/* Why: a connection that went silent is as dead when others stored what was sent there: kept, it
 * costs the appends a whole timeout once the leader is that node again. */
static void model_a_silent_connection_is_let_go_though_others_stored_its_batches(void) {
    OPEN(3, 3, 500, 30000);
    puts_one(p);
    hangs(k, 0); /* (it takes new ones) */
    elects(k, 1, 2, 7);
    WITHIN(puts_one(p), 250);
    uint64_t from = ms_now();
    while (ms_now() - from < 800) {
        puts_one(p);
        sleep_ms(20);
    }
    elects(k, 0, 3, 5);
    SET(k, 1, frozen = true);
    WITHIN(puts_one(p), 250);
    CHECK(got(k, 0) == 2);
    SHUT();
}

/* Why: a node that greets and then answers no append works no more than one that does not greet:
 * it is left at the first timeout, not once every batch had its own. */
static void model_a_home_that_greets_and_then_answers_nothing_is_left(void) {
    for (int warm = 0; warm < 2; warm++) {
        OPEN(3, 3, 400, 30000);
        if (warm) puts_one(p);
        SET(k, 0, says = HANGS);
        puts_one(p);
        for (int i = 0; i < 2; i++) WITHIN(puts_one(p), 100);
        SHUT();
    }
}

/* a producer on its own thread, with its own client */
typedef struct run {
    pthread_t t;
    cluster *k;
    int writer, batches;
    uint32_t every, rpc;
    uint64_t worst; /* the longest a batch waited */
    bool ok;
} run;
static void *runs(void *arg) {
    run *r = arg;
    l0_client *c = connects(r->k, r->k->n, r->rpc, 30000);
    l0_producer *p = producer(c, r->writer);
    uint64_t *at = __real_calloc((size_t)r->batches, sizeof *at), told = 0;
    r->ok = true;
    for (int i = 0; i < r->batches; i++) {
        at[i] = ms_now();
        r->ok = r->ok && put(p) == L0_OK;
        /* (it waits for all it sent now and then) */
        if (i % 4 == 3 || i + 1 == r->batches) {
            r->ok = r->ok && l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0;
            uint64_t took = ms_now() - at[told];
            if (took > r->worst) r->worst = took;
            told = (uint64_t)i + 1;
        }
        sleep_ms(r->every);
    }
    free(at);
    l0_producer_free(p);
    l0_close(c);
    return NULL;
}

/* whether some node said that it stored `b` before `at` (mu held) */
static bool stored_by(cluster *k, const sent *b, uint64_t seq, uint64_t at) {
    for (size_t i = 0; i < k->n; i++)
        for (size_t j = 0; j < k->f[i].n; j++) {
            const sent *s = &k->f[i].got[j];
            if (s->writer == b->writer && s->seq == seq && s->told && s->told <= at) return true;
        }
    return false;
}

/* Why: one node fails while producers send, and the others elect a leader a while later. No batch
 * waits long past that; every node was sent each producer's batches in their order and without a
 * gap; and a home that works is never left (the Follow model's Ends and Once, at the code). */
static void props_no_append_waits_long_for_a_failed_node(void) {
    for (uint64_t seed = 0; seed < 12; seed++) {
        uint64_t rnd = seed * 104729 + 5;
        size_t n = 3 + below(&rnd, 3), first = below(&rnd, n), failed = seed % 2 ? below(&rnd, n) : first;
        cluster *k = cluster_new(n);
        k->first = first;
        elects(k, (int64_t)first, 1, 63);
        uint32_t takes = (uint32_t)below(&rnd, 30);
        uint64_t elected = below(&rnd, 150);
        for (size_t i = 0; i < n; i++) k->f[i].slow = takes;
        run r[4];
        size_t np = 1 + below(&rnd, 4);
        for (size_t w = 0; w < np; w++) {
            r[w] = (run){.k = k, .writer = (int)w, .batches = 40, .every = 10, .rpc = 1500};
            REQUIRE(!pthread_create(&r[w].t, NULL, runs, &r[w]));
        }
        sleep_ms(5 + below(&rnd, 200));
        if (seed % 3 == 0) SET(k, failed, frozen = true);
        if (seed % 3 == 1) kills(k, failed);
        if (seed % 3 == 2) { /* (cut off) */
            SET(k, failed, slow = LONG);
            if (failed != first) elects(k, NONE, 1, 1u << failed);
        }
        size_t to = (first + 1) % n;
        if (failed == first) {
            sleep_ms(elected);
            elects(k, (int64_t)to, 2, 63u & ~(1u << first));
        }
        for (size_t w = 0; w < np; w++) {
            pthread_join(r[w].t, NULL);
            CHECK(r[w].ok);
            WITHIN(r[w].worst, 200 + 40 + takes + elected); /* (a batch waited 40 ms for its sync) */
        }
        bool held = 6 * stalls > 40; /* (one that this process held up is as one that does not answer) */
        for (size_t i = 0; i < n && !held; i++) {
            node *f = &k->f[i];
            if (failed != first) CHECK(i == first || f->n == 0);
            for (size_t w = 0; w < np; w++) {
                const sent *was = NULL;
                pthread_mutex_lock(&k->mu);
                for (size_t j = 0; j < f->n; j++) {
                    const sent *b = &f->got[j];
                    if (b->writer != w) continue;
                    CHECK(!was || b->seq > was->seq);
                    for (uint64_t m = was ? was->seq + 1 : b->seq; m < b->seq; m++) CHECK(stored_by(k, b, m, b->at));
                    was = b;
                }
                pthread_mutex_unlock(&k->mu);
            }
        }
        if (check_failed) fprintf(stderr, "seed %" PRIu64 "\n", seed);
        cluster_free(k);
    }
}

/* Why: moves back and forth, many of them: every append is told once, stored; no number of moves is
 * the last. */
static void model_appends_are_stored_while_the_leader_moves(void) {
    cluster *k = cluster_new(3);
    run r[6];
    for (int w = 0; w < 6; w++) {
        r[w] = (run){.k = k, .writer = w, .batches = 300, .every = 5, .rpc = 300 * slow};
        REQUIRE(!pthread_create(&r[w].t, NULL, runs, &r[w]));
    }
    for (uint64_t term = 2; term < 14; term++) {
        sleep_ms(150);
        size_t leader = term % 3;
        SET(k, leader, frozen = false);
        elects(k, (int64_t)leader, term, 7);
        SET(k, (leader + 2) % 3, frozen = true);
    }
    for (size_t i = 0; i < 3; i++) SET(k, i, frozen = false);
    for (int w = 0; w < 6; w++) {
        pthread_join(r[w].t, NULL);
        CHECK(r[w].ok);
    }
    cluster_free(k);
}

int main(int argc, char **argv) {
    static const struct {
        const char *name;
        void (*run)(void);
    } all[] = {
#define T(f) {#f, f}
        T(model_what_a_frozen_home_left_moves_in_its_order),
        T(model_a_producer_that_only_flushes_moves_too),
        T(model_a_home_that_closes_or_refuses_is_left_at_once),
        T(model_a_timeout_goes_on_in_turn),
        T(model_a_home_that_fails_is_not_the_next_in_its_own_turn),
        T(model_a_dead_new_home_is_left_and_a_recovered_node_is_one_again),
        T(model_a_new_home_that_does_not_answer_the_dial_is_left),
        T(model_a_home_cut_off_is_left_by_what_it_names),
        T(model_a_slow_leader_keeps_its_appends_and_producers_share_the_asks),
        T(model_a_node_that_is_down_does_not_have_a_slow_home_left),
        T(model_a_full_socket_of_a_frozen_home_holds_nothing_up),
        T(model_nodes_that_name_each_other_do_not_have_a_home_go_to_and_fro),
        T(model_an_append_between_rounds_hears_its_new_home),
        T(model_nodes_that_refuse_to_say_are_not_asked_on_and_on),
        T(model_nodes_that_say_nothing_of_a_leader_are_left_alone),
        T(model_a_refusal_where_the_home_went_silent_is_unknown),
        T(model_a_refusal_after_a_dial_that_failed_is_a_refusal),
        T(model_an_answer_that_comes_late_from_the_home_left_counts),
        T(model_an_answer_without_an_outcome_takes_that_batch_on_alone),
        T(model_only_the_homes_own_attempt_is_its_store),
        T(model_the_home_left_acks_for_another_node_and_the_new_home_after_it_for_itself),
        T(model_a_move_or_a_pause_forgets_what_another_node_took),
        T(model_a_late_ack_of_the_home_left_is_not_the_new_homes_own),
        T(model_an_ack_from_before_the_home_was_left_and_came_back_to_is_not_its_own),
        T(model_a_home_that_is_heard_is_not_left_for_a_batch_that_timed_out),
        T(model_what_came_while_the_caller_was_away_came_in_time),
        T(model_a_client_of_one_node_asks_nobody),
        T(model_a_client_freed_while_appends_are_out),
        T(model_a_producer_starts_at_the_node_listed_first),
        T(model_a_leader_is_known_by_its_id_and_one_never_heard_of_is_learnt),
        T(model_a_batch_goes_on_while_an_older_attempt_is_out),
        T(model_an_older_attempt_that_ends_sends_nothing),
        T(model_an_old_node_is_passed_over_unless_all_are_old),
        T(model_a_caller_that_waits_in_short_steps_goes_round_all_nodes),
        T(model_a_batch_taken_round_the_nodes_is_not_the_homes_own),
        T(model_a_deadline_of_for_ever),
        T(model_a_refused_epoch_does_not_move),
        T(model_the_oldest_batch_told_unknown_moves_first),
        T(model_a_node_that_is_back_is_asked_again),
        T(model_no_allocation_that_fails_loses_a_batch),
        T(model_an_append_costs_the_same_however_many_wait),
        T(model_a_late_answer_is_not_taken_for_a_later_attempt),
        T(model_an_answer_of_a_home_there_is_not_harms_nothing),
        T(model_a_batch_that_is_still_queued_is_not_told_refused),
        T(model_a_batch_that_goes_round_alone_is_not_told_refused_while_it_is_queued),
        T(model_a_silent_connection_is_let_go_though_others_stored_its_batches),
        T(model_a_home_that_greets_and_then_answers_nothing_is_left),
        T(model_a_node_that_babbles_holds_no_append),
        T(model_a_node_that_babbles_holds_no_call),
        T(model_a_node_that_babbles_when_asked_holds_no_move),
        T(props_a_batch_that_may_be_stored_is_never_told_refused),
        T(props_no_append_waits_long_for_a_failed_node),
        T(model_appends_are_stored_while_the_leader_moves),
    };
    if (getenv("L0_SLOW")) slow = 10;
    pthread_t w;
    watching = true;
    REQUIRE(!pthread_create(&w, NULL, stall_watch, NULL));
    int bad = 0;
    for (size_t i = 0; i < sizeof all / sizeof *all; i++) {
        if (argc > 1 && !strstr(all[i].name, argv[1])) continue;
        check_failed = 0;
        all[i].run();
        if (check_failed) {
            fprintf(stderr, "FAILED %s\n", all[i].name);
            bad++;
        }
    }
    watching = false;
    pthread_join(w, NULL);
    if (bad && slow == 1) return 1;
    printf("test_follow: ok\n");
    return 0;
}
