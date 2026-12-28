/* The C client end to end against real leader0-node processes on loopback, as the Go and Rust
 * SDKs' integration tests run them: what an application sees across a node killed mid-append, a
 * tail's node restarted, a token refused, TLS, large events and replicas' duplicates.
 *
 * Needs leader0-node: $LEADER0_NODE (CI sets it, and a run without it fails), else
 * ../../target/release/leader0-node from clients/c, else skipped (exit 77). On the Community
 * node, which runs alone, the scenarios of several nodes are skipped, saying so. */
#include "../src/internal.h"
#include "check.h"

#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_NODES 3

typedef struct cluster {
    char bin[1024], dir[512];
    char *addrs[MAX_NODES];
    char token[256];
    size_t n;
    pid_t pid[MAX_NODES];
    bool tls;
} cluster;

static void msleep(unsigned ms) {
    struct timespec ts = {ms / 1000, (long)(ms % 1000) * 1000000};
    nanosleep(&ts, NULL);
}

static int run(const char *cmd) {
    int rc = system(cmd);
    return WIFEXITED(rc) ? WEXITSTATUS(rc) : -1;
}

static bool port_free(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {0};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = htons((uint16_t)port);
    bool ok = bind(fd, (struct sockaddr *)&sa, sizeof sa) == 0;
    close(fd);
    return ok;
}

/* three free ports from a base below the kernel's ephemeral range, clear of the acceptance
 * shards' (12100 on) and of the Go tests' (7100..10100) */
static int free_base(void) {
    static int next;
    if (!next) next = 10200 + 3 * (getpid() % 600);
    for (int k = 0; k < 200; k++, next += 3) {
        if (next > 12000) next = 10200;
        if (port_free(next) && port_free(next + 1) && port_free(next + 2)) {
            next += 3;
            return next - 3;
        }
    }
    fprintf(stderr, "no three free ports\n");
    exit(1);
}

/* writes v as JSON, with `with` (k1, v1, k2, v2, ..., NULL: raw JSON values) in place of its keys
 * of those names at the top */
static void write_json(buf *b, const jval *v, const char *const *with, int depth) {
    switch (v->t) {
    case J_NULL: buf_str(b, "null"); break;
    case J_BOOL: buf_str(b, v->b ? "true" : "false"); break;
    case J_NUM: buf_put(b, v->s, v->len); break;
    case J_STR: buf_json_str(b, v->s, v->len); break;
    case J_ARR:
        buf_u8(b, '[');
        for (size_t i = 0; i < v->n; i++) {
            if (i) buf_u8(b, ',');
            write_json(b, &v->kids[i], NULL, depth + 1);
        }
        buf_u8(b, ']');
        break;
    case J_OBJ: {
        buf_u8(b, '{');
        bool first = true;
        for (size_t i = 0; i < v->n; i++) {
            bool replaced = false;
            for (const char *const *w = with; w && *w && depth == 0; w += 2) replaced = replaced || !strcmp(*w, v->keys[i]);
            if (replaced) continue;
            if (!first) buf_u8(b, ',');
            first = false;
            buf_json_str(b, v->keys[i], strlen(v->keys[i]));
            buf_u8(b, ':');
            write_json(b, &v->kids[i], NULL, depth + 1);
        }
        for (const char *const *w = with; w && *w && depth == 0; w += 2) {
            if (!first) buf_u8(b, ',');
            first = false;
            buf_json_str(b, w[0], strlen(w[0]));
            buf_u8(b, ':');
            buf_str(b, w[1]);
        }
        buf_u8(b, '}');
        break;
    }
    }
}

static bool init_cluster(cluster *c, size_t n) {
    char cmd[4096];
    snprintf(c->dir, sizeof c->dir, "/tmp/leader0-c-XXXXXX");
    REQUIRE(mkdtemp(c->dir));
    snprintf(cmd, sizeof cmd, "'%s' init --nodes %zu --dir '%s' --base-port %d --segment-mb 4 > '%s/init.log' 2>&1",
             c->bin, n, c->dir, free_base(), c->dir);
    if (run(cmd) != 0) {
        snprintf(cmd, sizeof cmd, "grep -q 'this binary runs one node' '%s/init.log'", c->dir);
        if (n > 1 && run(cmd) == 0) return false; /* (the Community node) */
        snprintf(cmd, sizeof cmd, "cat '%s/init.log' >&2", c->dir);
        run(cmd);
        REQUIRE(!"leader0-node init failed");
    }
    char path[600];
    snprintf(path, sizeof path, "%s/cluster.json", c->dir);
    char *text = slurp(path, NULL);
    REQUIRE(text);
    jdoc d;
    REQUIRE(json_parse(text, strlen(text), &d));
    const jval *nodes = json_get(&d.root, "nodes");
    REQUIRE(nodes && nodes->n == n && json_str(json_get(&d.root, "token")));
    snprintf(c->token, sizeof c->token, "%s", json_str(json_get(&d.root, "token")));
    c->n = n;
    for (size_t i = 0; i < n; i++) {
        c->addrs[i] = strdup(json_str(&nodes->kids[i]));
        c->pid[i] = 0;
    }
    json_free(&d);
    free(text);
    return true;
}

static bool listening(const char *addr) {
    const char *p = strrchr(addr, ':');
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {0};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = htons((uint16_t)atoi(p + 1));
    bool ok = connect(fd, (struct sockaddr *)&sa, sizeof sa) == 0;
    close(fd);
    return ok;
}

/* starts node i (its config with the overrides the scenarios need) and waits till it listens */
static void start(cluster *c, size_t i) {
    char path[600], log[600];
    snprintf(path, sizeof path, "%s/node-%zu.json", c->dir, i);
    snprintf(log, sizeof log, "%s/n%zu.log", c->dir, i);
    char *text = slurp(path, NULL);
    REQUIRE(text);
    jdoc d;
    REQUIRE(json_parse(text, strlen(text), &d));
    char tls[2048];
    snprintf(tls, sizeof tls, "{\"cert\":\"%s/node.pem\",\"key\":\"%s/node.key\",\"ca\":\"%s/ca.pem\"}", c->dir, c->dir,
             c->dir);
    /* (every SDK's test cluster: a claim waits `rpc_timeout_ms` for its peers' promises, and at
     * 300 ms a busy runner failed claims) */
    const char *with[] = {"dedup_window_ms", "300000", "rpc_timeout_ms", "1000",
                          c->tls ? "tls" : NULL, tls, NULL};
    buf b = {0};
    write_json(&b, &d.root, with, 0);
    buf_u8(&b, 0);
    json_free(&d);
    free(text);
    if (c->tls) { /* (its peers at their tls:// addresses) */
        for (char *at; (at = strstr((char *)b.p, "\"tcp://"));) memcpy(at + 1, "tls", 3);
    }
    FILE *f = fopen(path, "w");
    REQUIRE(f);
    fputs((char *)b.p, f);
    fclose(f);
    buf_free(&b);
    pid_t pid = fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        FILE *out = freopen(log, "a", stdout);
        (void)out;
        dup2(fileno(stdout), 2);
        setenv("RUST_LOG", "warn", 1);
        execl(c->bin, c->bin, "serve", "--config", path, "--threads", "2", (char *)NULL);
        _exit(127);
    }
    c->pid[i] = pid;
    for (;;) {
        if (listening(c->addrs[i])) return;
        int st;
        if (waitpid(pid, &st, WNOHANG) == pid) {
            char cmd[700];
            snprintf(cmd, sizeof cmd, "cat '%s' >&2", log);
            run(cmd);
            fprintf(stderr, "node %zu exited before it listened\n", i);
            exit(1);
        }
        msleep(20);
    }
}

static void kill_node(cluster *c, size_t i) {
    if (!c->pid[i]) return;
    kill(c->pid[i], SIGKILL);
    waitpid(c->pid[i], NULL, 0);
    c->pid[i] = 0;
}

static void stop(cluster *c) {
    for (size_t i = 0; i < c->n; i++) {
        kill_node(c, i);
        free(c->addrs[i]);
    }
    char cmd[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", c->dir);
    run(cmd);
}

static l0_client *connect_to(const cluster *c, const char *token) {
    const char *addrs[MAX_NODES];
    char tls[MAX_NODES][128];
    for (size_t i = 0; i < c->n; i++) {
        addrs[i] = c->addrs[i];
        if (c->tls) {
            snprintf(tls[i], sizeof tls[i], "tls://%s", c->addrs[i] + 6);
            addrs[i] = tls[i];
        }
    }
    char ca[600];
    snprintf(ca, sizeof ca, "%s/ca.pem", c->dir);
    l0_options o = {0, 0, c->tls ? ca : NULL, NULL};
    l0_client *cl;
    REQUIRE(l0_connect(addrs, c->n, token ? token : c->token, &o, &cl) == L0_OK);
    return cl;
}

/* every event of the stream from the start, till caught up: their payloads, joined by ',' */
static void drain(l0_client *cl, const char *stream, buf *out) {
    l0_consumer *r;
    l0_events ev = {0};
    REQUIRE(l0_consumer_open(cl, stream, NULL, L0_START_BEGINNING, 0, &r) == L0_OK);
    out->len = 0;
    for (int tries = 0;;) {
        l0_status st = l0_consumer_poll(r, 1 << 20, &ev);
        if (st) {
            if (++tries > 100) {
                fprintf(stderr, "drain: %s: %s\n", l0_status_name(st), l0_errmsg(cl));
                REQUIRE(!"a read failed");
            }
            msleep(50);
            continue;
        }
        if (ev.n == 0) break;
        for (size_t i = 0; i < ev.n; i++) {
            if (out->len) buf_u8(out, ',');
            buf_put(out, ev.ev[i].payload, ev.ev[i].payload_len);
        }
    }
    buf_u8(out, 0);
    out->len--;
    l0_events_free(&ev);
    l0_consumer_free(r);
}

/* a flush and the wait for its ack (a flush alone does not wait) */
static l0_status flush_sync(l0_producer *p) {
    l0_status st = l0_producer_flush(p);
    return st ? st : l0_producer_sync(p);
}

static void send_numbered(l0_producer *p, int from, int to) {
    for (int i = from; i < to; i++) {
        char e[16];
        int n = snprintf(e, sizeof e, "e%d", i);
        REQUIRE(l0_producer_send(p, (uint64_t)i, e, (size_t)n, e, (size_t)n) == L0_OK);
    }
}

static bool is_numbered(const buf *b, int to) {
    buf want = {0};
    for (int i = 0; i < to; i++) {
        char e[16];
        snprintf(e, sizeof e, "%se%d", i ? "," : "", i);
        buf_str(&want, e);
    }
    bool ok = want.len == b->len && !memcmp(want.p, b->p, b->len);
    if (!ok) fprintf(stderr, "  got  %.*s\n  want %.*s\n", (int)b->len, (char *)b->p, (int)want.len, (char *)want.p);
    buf_free(&want);
    return ok;
}

/* Written on any cluster, one node or three, and read back in order; a committed position
 * resumes a group; the streams listed and one deleted. (A cell has no
 * compacted streams yet: C04 is not run.) */
static void round_trip(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    l0_producer *p;
    REQUIRE(l0_producer_new(cl, "c.trades", "feed-a", &p) == L0_OK);
    send_numbered(p, 0, 50);
    REQUIRE(flush_sync(p) == L0_OK);
    send_numbered(p, 50, 100);
    CHECK(flush_sync(p) == L0_OK && l0_producer_next_seq(p) == 100);
    buf got = {0};
    drain(cl, "c.trades", &got);
    CHECK(is_numbered(&got, 100));

    /* a group reads half, commits, and resumes there through a client of its own */
    l0_consumer *r;
    l0_events ev = {0};
    REQUIRE(l0_consumer_open(cl, "c.trades", "g", L0_START_COMMITTED_OR_BEGINNING, 0, &r) == L0_OK);
    size_t read = 0;
    while (read < 30 && l0_consumer_poll(r, 200, &ev) == L0_OK && ev.n) read += ev.n;
    CHECK(read > 0 && read < 100);
    CHECK(l0_consumer_commit(r) == L0_OK);
    l0_consumer_free(r);
    l0_client *other = connect_to(c, NULL);
    REQUIRE(l0_consumer_open(other, "c.trades", "g", L0_START_COMMITTED_OR_BEGINNING, 0, &r) == L0_OK);
    size_t rest = 0;
    while (l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n) rest += ev.n;
    CHECK(read + rest == 100);
    l0_consumer_free(r);
    /* the end: nothing of what is there */
    REQUIRE(l0_consumer_open(other, "c.trades", "h", L0_START_END, 0, &r) == L0_OK);
    CHECK(l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n == 0);
    l0_consumer_free(r);

    /* streams listed, one deleted: gone from a read, and its floor the delete's */
    char **names;
    size_t n;
    CHECK(l0_streams(cl, "c.", &names, &n) == L0_OK && n == 1 && !strcmp(names[0], "c.trades"));
    l0_strings_free(names, n);
    uint64_t below = 0, floor = 0;
    CHECK(l0_delete(cl, "c.trades", &below) == L0_OK && below > 0);
    CHECK(l0_deleted_below(cl, "c.trades", &floor) == L0_OK && floor == below);
    drain(cl, "c.trades", &got);
    CHECK(got.len == 0);

    buf_free(&got);
    l0_events_free(&ev);
    l0_producer_free(p);
    l0_close(other);
    l0_close(cl);
}

/* An event of 900 KiB, and a batch of a thousand small ones, read back byte for byte. */
static void large_events(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    size_t big = 900 << 10;
    uint8_t *payload = malloc(big);
    for (size_t i = 0; i < big; i++) payload[i] = (uint8_t)(i * 7 + i / 251);
    l0_event_in ev = {1, NULL, 0, payload, big};
    CHECK(l0_append(cl, "c.big", "w", 1, 0, &ev, 1, L0_CODEC_NONE, 0) == L0_OK);
    l0_consumer *r;
    l0_events out = {0};
    REQUIRE(l0_consumer_open(cl, "c.big", NULL, L0_START_BEGINNING, 0, &r) == L0_OK);
    CHECK(l0_consumer_poll(r, 1 << 20, &out) == L0_OK && out.n == 1 && out.ev[0].payload_len == big &&
          !memcmp(out.ev[0].payload, payload, big));
    /* (past 8 MiB a batch is refused here, before it is sent) */
    uint8_t *huge = calloc(1, 9u << 20);
    l0_event_in over = {1, NULL, 0, huge, 9u << 20};
    CHECK(l0_append(cl, "c.big", "w", 1, 1, &over, 1, L0_CODEC_NONE, 0) == L0_INVALID);
    free(huge);
    l0_producer *p;
    REQUIRE(l0_producer_new(cl, "c.many", "w", &p) == L0_OK);
    send_numbered(p, 0, 1000);
    CHECK(flush_sync(p) == L0_OK);
    buf got = {0};
    drain(cl, "c.many", &got);
    CHECK(is_numbered(&got, 1000));
    buf_free(&got);
    l0_events_free(&out);
    l0_consumer_free(r);
    l0_producer_free(p);
    free(payload);
    l0_close(cl);
}

/* A token the nodes do not take is refused at once, saying so; nothing is stored. */
static void auth_refused(cluster *c) {
    l0_client *cl = connect_to(c, "not-the-token");
    l0_event_in ev = {1, NULL, 0, (const uint8_t *)"x", 1};
    l0_status st = l0_append(cl, "c.auth", "w", 1, 0, &ev, 1, L0_CODEC_NONE, 0);
    CHECK(st == L0_IO || st == L0_REMOTE);
    CHECK(strstr(l0_errmsg(cl), "token") != NULL || strstr(l0_errmsg(cl), "refused") != NULL);
    l0_close(cl);
    cl = connect_to(c, NULL);
    buf got = {0};
    drain(cl, "c.auth", &got);
    CHECK(got.len == 0);
    buf_free(&got);
    l0_close(cl);
}

/* Two replicas of a feed handler send the same events with the same dedup ids, each its own
 * writer: a reader sees each event once (dedup at ingest), whichever replica's copy. A retry of a
 * batch, its very bytes, is a duplicate too. */
static void replicas_dedup(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    l0_producer *a, *b;
    REQUIRE(l0_producer_new(cl, "c.dedup", "replica-a", &a) == L0_OK);
    REQUIRE(l0_producer_new(cl, "c.dedup", "replica-b", &b) == L0_OK);
    send_numbered(a, 0, 20);
    send_numbered(b, 0, 20);
    CHECK(flush_sync(a) == L0_OK);
    CHECK(flush_sync(b) == L0_OK);
    l0_event_in ev = {1, (const uint8_t *)"x-1", 3, (const uint8_t *)"x", 1};
    CHECK(l0_append(cl, "c.dedup", "retry", 7, 0, &ev, 1, L0_CODEC_NONE, 0) == L0_OK);
    CHECK(l0_append(cl, "c.dedup", "retry", 7, 0, &ev, 1, L0_CODEC_NONE, 0) == L0_OK);
    /* the same identity, other bytes: refused */
    l0_event_in other = {1, (const uint8_t *)"x-2", 3, (const uint8_t *)"y", 1};
    CHECK(l0_append(cl, "c.dedup", "retry", 7, 0, &other, 1, L0_CODEC_NONE, 0) == L0_REFUSED);
    buf got = {0};
    drain(cl, "c.dedup", &got);
    /* (each eN once, from either replica, and x once) */
    for (int i = 0; i < 20; i++) {
        char e[16];
        snprintf(e, sizeof e, "e%d", i);
        size_t count = 0;
        for (char *at = (char *)got.p; (at = strstr(at, e));) {
            char after = at[strlen(e)];
            if ((at == (char *)got.p || at[-1] == ',') && (after == ',' || after == 0)) count++;
            at += strlen(e);
        }
        if (count != 1) fprintf(stderr, "%s read %zu times: %s\n", e, count, (char *)got.p);
        CHECK(count == 1);
    }
    CHECK(strstr((char *)got.p, ",x") != NULL || got.p[0] == 'x');
    buf_free(&got);
    l0_producer_free(a);
    l0_producer_free(b);
    l0_close(cl);
}

/* A producer behind a clock ahead (conformance C21, rules R9 and R18): a writer's batch at an
 * epoch an hour ahead of the clock (as a producer whose clock ran ahead takes) fences every epoch
 * of the writer below it. A producer at the clock's epoch is refused (Rejected) and goes on in an
 * epoch past the newest the nodes name (Ends): its next batch is acknowledged at once, not an hour
 * later, and read after the first one's event (the CursorBound model, NewestPlusOne). */
static void clock_ahead(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    uint64_t ahead = epoch_now() + 3600ull * 1000000000ull;
    l0_producer *a, *b;
    REQUIRE(l0_producer_at(cl, "c.ahead", "w", ahead, 0, &a) == L0_OK);
    REQUIRE(l0_producer_send(a, 1, NULL, 0, "a", 1) == L0_OK);
    CHECK(flush_sync(a) == L0_OK);
    REQUIRE(l0_producer_new(cl, "c.ahead", "w", &b) == L0_OK);
    CHECK(l0_producer_epoch(b) < ahead);
    REQUIRE(l0_producer_send(b, 2, NULL, 0, "b", 1) == L0_OK);
    CHECK(flush_sync(b) == L0_REFUSED);
    CHECK(l0_producer_epoch(b) > ahead);
    REQUIRE(l0_producer_send(b, 3, NULL, 0, "c", 1) == L0_OK);
    CHECK(flush_sync(b) == L0_OK);
    buf got = {0};
    drain(cl, "c.ahead", &got);
    CHECK(got.len == 3 && !memcmp(got.p, "a,c", 3));
    if (got.len != 3) fprintf(stderr, "  got %.*s\n", (int)got.len, (char *)got.p);
    buf_free(&got);
    l0_producer_free(a);
    l0_producer_free(b);
    l0_close(cl);
}

/* The stream's preferred node killed between appends: the next is acknowledged by the others,
 * and every event is read, from the nodes left. */
static void node_killed_mid_append(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    l0_producer *p;
    REQUIRE(l0_producer_new(cl, "c.kill", "w", &p) == L0_OK);
    send_numbered(p, 0, 10);
    REQUIRE(flush_sync(p) == L0_OK);
    size_t pref = l0_preferred(cl, "c.kill");
    kill_node(c, pref);
    send_numbered(p, 10, 20);
    CHECK(flush_sync(p) == L0_OK);
    buf got = {0};
    drain(cl, "c.kill", &got);
    CHECK(is_numbered(&got, 20));
    start(c, pref);
    /* and with it back, still each once */
    drain(cl, "c.kill", &got);
    CHECK(is_numbered(&got, 20));
    buf_free(&got);
    l0_producer_free(p);
    l0_close(cl);
}

/* A tail gets each event as it is appended; its node killed, the tail ends, and one opened again
 * from its cursor, on another node, goes on with neither a loss nor a repeat; the node restarted,
 * a tail from the start reads it all. */
static void follow_across_restart(cluster *c) {
    l0_client *cl = connect_to(c, NULL), *pc = connect_to(c, NULL);
    l0_producer *p;
    REQUIRE(l0_producer_new(pc, "c.tail", "w", &p) == L0_OK);
    l0_tail *t;
    REQUIRE(l0_tail_open(cl, "c.tail", NULL, &t) == L0_OK);
    l0_events ev = {0};
    CHECK(l0_tail_next(t, 100, &ev) == L0_TIMEOUT);
    send_numbered(p, 0, 5);
    REQUIRE(flush_sync(p) == L0_OK);
    size_t seen = 0;
    while (seen < 5 && l0_tail_next(t, 5000, &ev) == L0_OK) seen += ev.n;
    CHECK(seen == 5);
    size_t pref = l0_preferred(cl, "c.tail");
    kill_node(c, pref);
    l0_status st;
    while ((st = l0_tail_next(t, 5000, &ev)) == L0_OK) {
    }
    CHECK(st != L0_TIMEOUT);
    l0_cursor *at = l0_cursor_clone(l0_tail_cursor(t));
    l0_tail_close(t);
    send_numbered(p, 5, 10);
    REQUIRE(flush_sync(p) == L0_OK);
    REQUIRE(l0_tail_open(cl, "c.tail", at, &t) == L0_OK);
    buf got = {0};
    while (seen < 10 && l0_tail_next(t, 5000, &ev) == L0_OK)
        for (size_t i = 0; i < ev.n; i++, seen++) {
            if (got.len) buf_u8(&got, ',');
            buf_put(&got, ev.ev[i].payload, ev.ev[i].payload_len);
        }
    buf_u8(&got, 0);
    CHECK(seen == 10 && !strcmp((char *)got.p, "e5,e6,e7,e8,e9"));
    l0_tail_close(t);
    start(c, pref);
    REQUIRE(l0_tail_open(cl, "c.tail", NULL, &t) == L0_OK);
    seen = 0;
    while (seen < 10 && l0_tail_next(t, 5000, &ev) == L0_OK) seen += ev.n;
    CHECK(seen == 10);
    l0_tail_close(t);
    l0_cursor_free(at);
    buf_free(&got);
    l0_events_free(&ev);
    l0_producer_free(p);
    l0_close(pc);
    l0_close(cl);
}

/* An owned stream: its owner numbers its events densely; another taking it over fences the first,
 * whose next append is refused (fenced, naming the newer epoch) and stores nothing; the new owner
 * goes on after every acknowledged event, handed the latest checkpoint and the last handoff. */
static void owned_takeover(cluster *c) {
    l0_client *cl = connect_to(c, NULL), *other = connect_to(c, NULL);
    l0_owner *a, *b;
    REQUIRE(l0_own(cl, "c.owned", &a) == L0_OK);
    CHECK(l0_owner_len(a) == 0);
    l0_event_in ev[3] = {{1, NULL, 0, (const uint8_t *)"a0", 2}, {2, NULL, 0, (const uint8_t *)"a1", 2},
                         {3, NULL, 0, (const uint8_t *)"a2", 2}};
    uint64_t seq;
    CHECK(l0_owner_append(a, ev, 3, &seq) == L0_OK && seq == 0 && l0_owner_len(a) == 3);
    CHECK(l0_owner_checkpoint(a, 4, "{\"pos\":3}", &seq) == L0_OK && seq == 3);
    CHECK(l0_owner_handoff(a, 5, "owner-b", "rolling", &seq) == L0_OK && seq == 4);
    CHECK(l0_owner_told(a) == L0_OK);
    REQUIRE(l0_own(other, "c.owned", &b) == L0_OK);
    CHECK(l0_owner_epoch(b) > l0_owner_epoch(a) && l0_owner_len(b) == 5);
    CHECK(l0_owner_checkpoint_seq(b, &seq) && seq == 3);
    char *state, *to, *note;
    uint64_t from;
    CHECK(l0_owner_read_checkpoint(b, &seq, &state) == L0_OK && seq == 3 && strstr(state, "\"pos\":3"));
    free(state);
    CHECK(l0_owner_last_handoff(b, &seq, &from, &to, &note) == L0_OK && seq == 4 && from == l0_owner_epoch(a) &&
          !strcmp(to, "owner-b") && !strcmp(note, "rolling"));
    free(to);
    free(note);
    uint64_t at;
    CHECK(l0_owner_append(a, ev, 1, &seq) == L0_REFUSED);
    CHECK(!strcmp(l0_owner_refusal(cl, &at), "fenced") && at == l0_owner_epoch(b));
    CHECK(l0_owner_append(b, ev + 2, 1, &seq) == L0_OK && seq == 5);
    l0_events out = {0};
    CHECK(l0_owner_read(b, 0, 1 << 20, &out) == L0_OK && out.n >= 1 && out.ev[0].seq == 0 &&
          out.ev[0].payload_len == 2 && !memcmp(out.ev[0].payload, "a0", 2));
    l0_events_free(&out);
    l0_owner_free(a);
    l0_owner_free(b);
    l0_close(other);
    l0_close(cl);
}

/* An owner behind a clock ahead (the OwnedClockAhead model, rule past_fence): a stream taken over
 * at an epoch an hour ahead of the clock fences every node below it. The next l0_own, claiming at
 * the clock, is refused fenced above its epoch and claims again past the fence: it owns the
 * stream at once, not an hour later. */
static void owner_clock_ahead(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    uint64_t ahead = epoch_now() + 3600ull * 1000000000ull;
    l0_owner *a, *b;
    REQUIRE(l0_takeover(cl, "c.ownahead", ahead, &a) == L0_OK);
    REQUIRE(l0_own(cl, "c.ownahead", &b) == L0_OK);
    CHECK(l0_owner_epoch(b) > ahead);
    l0_owner_free(a);
    l0_owner_free(b);
    l0_close(cl);
}

/* A producer keeps a window of batches out (a flush does not wait for its ack): its home node
 * killed while 200 are out, the sync settles every one on the nodes left, each read once, in
 * order. */
static void window_across_a_kill(cluster *c) {
    l0_client *cl = connect_to(c, NULL);
    l0_producer *p;
    REQUIRE(l0_producer_new(cl, "c.window", "w", &p) == L0_OK);
    l0_producer_set_codec(p, L0_CODEC_NONE);
    for (int i = 0; i < 200; i++) {
        send_numbered(p, i, i + 1);
        CHECK(l0_producer_flush(p) == L0_OK);
        if (i == 100) kill_node(c, l0_preferred(cl, "c.window"));
    }
    CHECK(l0_producer_sync(p) == L0_OK && l0_producer_in_flight(p) == 0);
    buf got = {0};
    drain(cl, "c.window", &got);
    CHECK(is_numbered(&got, 200));
    start(c, l0_preferred(cl, "c.window"));
    buf_free(&got);
    l0_producer_free(p);
    l0_close(cl);
}

/* A feed of a set of streams: each stream's events as they are appended; a part's node killed,
 * the feed ends, and one opened again from its members goes on. */
static void follow_a_set(cluster *c) {
    l0_client *cl = connect_to(c, NULL), *pc = connect_to(c, NULL);
    char a[32] = "", b[32] = "";
    for (int i = 0; !a[0] || !b[0]; i++) {
        char s[32];
        snprintf(s, sizeof s, "c.set.%d", i);
        if (!a[0]) strcpy(a, s);
        else if (l0_preferred(cl, s) != l0_preferred(cl, a)) strcpy(b, s);
    }
    const char *both[] = {a, b};
    l0_follow *f;
    REQUIRE(l0_follow_open(cl, both, 2, &f) == L0_OK);
    l0_events ev = {0};
    l0_changed ch = {0};
    int got, added = 0;
    while (added < 2 && l0_follow_next(f, 5000, &ev, &ch, &got) == L0_OK)
        if (got) added += (int)ch.n_added;
    CHECK(added == 2);
    for (int k = 0; k < 2; k++) {
        l0_event_in e = {1, NULL, 0, (const uint8_t *)"x", 1};
        CHECK(l0_append(pc, both[k], "w", 1, 0, &e, 1, L0_CODEC_NONE, 0) == L0_OK);
    }
    size_t seen = 0;
    while (seen < 2 && l0_follow_next(f, 5000, &ev, &ch, &got) == L0_OK) seen += got ? 0 : ev.n;
    CHECK(seen == 2);
    char **m;
    size_t n;
    CHECK(l0_follow_members(f, &m, &n) == L0_OK && n == 2);
    size_t node = l0_preferred(cl, a);
    kill_node(c, node);
    l0_status st;
    while ((st = l0_follow_next(f, 5000, &ev, &ch, &got)) == L0_OK) {
    }
    CHECK(st != L0_TIMEOUT);
    l0_follow_close(f);
    /* a cell that lost its leader refuses for an election, and one whose other node only just
     * restarted for 10 s more: a feed is opened once an append is taken again */
    l0_event_in probe = {1, NULL, 0, (const uint8_t *)"p", 1};
    l0_status back = L0_TIMEOUT;
    for (int tries = 0; back != L0_OK && tries < 300; tries++) {
        msleep(100);
        back = l0_append(pc, "c.set.back", "w", 1, 0, &probe, 1, L0_CODEC_NONE, 0);
    }
    REQUIRE(back == L0_OK);
    REQUIRE(l0_follow_open(cl, (const char *const *)m, n, &f) == L0_OK);
    added = 0;
    while (added < 2 && l0_follow_next(f, 5000, &ev, &ch, &got) == L0_OK)
        if (got) added += (int)ch.n_added;
    CHECK(added == 2);
    l0_event_in e = {2, NULL, 0, (const uint8_t *)"y", 1};
    CHECK(l0_append(pc, a, "w", 1, 1, &e, 1, L0_CODEC_NONE, 0) == L0_OK);
    /* (a feed has no position: one opened again may give again what the last gave) */
    bool y = false;
    while (!y && l0_follow_next(f, 5000, &ev, &ch, &got) == L0_OK)
        for (size_t k = 0; !got && k < ev.n; k++) y |= ev.ev[k].payload[0] == 'y';
    CHECK(y);
    l0_follow_close(f);
    start(c, node);
    l0_strings_free(m, n);
    l0_changed_free(&ch);
    l0_events_free(&ev);
    l0_close(pc);
    l0_close(cl);
}

/* A cluster whose nodes serve TLS, written and read at its tls:// addresses, the nodes'
 * certificate checked against the CA given; a client without that CA is refused. */
static void over_tls(cluster *c) {
    char cmd[4096];
    snprintf(cmd, sizeof cmd,
             "cd '%s' && openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout ca.key -out ca.pem "
             "-days 1 -subj /CN=test-ca >/dev/null 2>&1 && openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes "
             "-keyout node.key -out node.csr -subj /CN=node >/dev/null 2>&1 && printf "
             "'subjectAltName=IP:127.0.0.1\\nextendedKeyUsage=serverAuth,clientAuth\\n' > ext && openssl x509 -req -in "
             "node.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node.pem -days 1 -extfile ext >/dev/null 2>&1",
             c->dir);
    if (run(cmd) != 0) {
        fprintf(stderr, "over_tls: no openssl to make certificates: skipped\n");
        return;
    }
    c->tls = true;
    for (size_t i = 0; i < c->n; i++) start(c, i);
    l0_client *cl = connect_to(c, NULL);
    l0_producer *p;
    REQUIRE(l0_producer_new(cl, "c.tls", "w", &p) == L0_OK);
    send_numbered(p, 0, 10);
    CHECK(flush_sync(p) == L0_OK);
    buf got = {0};
    drain(cl, "c.tls", &got);
    CHECK(is_numbered(&got, 10));
    l0_close(cl);
    /* the system's CAs do not sign the node's: refused, saying why */
    const char *a = "tls://127.0.0.1:1";
    char addr[128];
    snprintf(addr, sizeof addr, "tls://%s", c->addrs[0] + 6);
    a = addr;
    REQUIRE(l0_connect(&a, 1, c->token, NULL, &cl) == L0_OK);
    uint64_t below;
    CHECK(l0_deleted_below(cl, "c.tls", &below) != L0_OK);
    CHECK(strstr(l0_errmsg(cl), "TLS") != NULL);
    l0_close(cl);
    buf_free(&got);
    l0_producer_free(p);
}

int main(void) {
    cluster c = {0};
    const char *bin = getenv("LEADER0_NODE");
    if (bin && access(bin, X_OK) != 0) {
        fprintf(stderr, "LEADER0_NODE=%s: not there\n", bin);
        return 1;
    }
    snprintf(c.bin, sizeof c.bin, "%s", bin ? bin : "../../target/release/leader0-node");
    if (access(c.bin, X_OK) != 0) {
        fprintf(stderr, "no leader0-node at %s (cargo build --release --bin leader0-node, or set "
                        "LEADER0_NODE): skipped\n", c.bin);
        return 77;
    }
    if (c.bin[0] != '/') {
        char abs[1024];
        REQUIRE(realpath(c.bin, abs));
        snprintf(c.bin, sizeof c.bin, "%s", abs);
    }
    signal(SIGPIPE, SIG_IGN);
    bool three = init_cluster(&c, 3);
    if (!three) {
        fprintf(stderr, "the Community node runs alone: the scenarios of several nodes are skipped\n");
        init_cluster(&c, 1);
    }
    for (size_t i = 0; i < c.n; i++) start(&c, i);
    round_trip(&c);
    fprintf(stderr, "round_trip done\n");
    large_events(&c);
    fprintf(stderr, "large_events done\n");
    auth_refused(&c);
    fprintf(stderr, "auth_refused done\n");
    replicas_dedup(&c);
    fprintf(stderr, "replicas_dedup done\n");
    owned_takeover(&c);
    fprintf(stderr, "owned_takeover done\n");
    clock_ahead(&c);
    fprintf(stderr, "clock_ahead done\n");
    owner_clock_ahead(&c);
    fprintf(stderr, "owner_clock_ahead done\n");
    if (three) {
        node_killed_mid_append(&c);
        fprintf(stderr, "node_killed_mid_append done\n");
        follow_across_restart(&c);
        fprintf(stderr, "follow_across_restart done\n");
        window_across_a_kill(&c);
        fprintf(stderr, "window_across_a_kill done\n");
        follow_a_set(&c);
        fprintf(stderr, "follow_a_set done\n");
    }
    stop(&c);
    if (l0_features() & L0_FEATURE_TLS) {
        cluster t = {0};
        snprintf(t.bin, sizeof t.bin, "%s", c.bin);
        init_cluster(&t, three ? 3 : 1);
        over_tls(&t);
        fprintf(stderr, "over_tls done\n");
        stop(&t);
    }
    if (check_failed) return 1;
    printf("test_acceptance: ok (%zu nodes)\n", c.n);
    return 0;
}
