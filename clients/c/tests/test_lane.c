/* What a node's frames do to the client that asked it whom it follows, or sent it appends, with no
 * node: the client's own functions, over what the frames may hold (fuzz/fuzz_lane.c). */
#include "../fuzz/fuzz_lane.c"
#include "check.h"

#include <inttypes.h>

static long fails_in; /* which allocation fails (0: none; the linker's --wrap, CMakeLists.txt) */
void *__real_realloc(void *p, size_t n);
char *__real_strdup(const char *s);
void *__wrap_realloc(void *p, size_t n);
char *__wrap_strdup(const char *s);
void *__wrap_realloc(void *p, size_t n) { return fails_in && !--fails_in ? NULL : __real_realloc(p, n); }
static int talks_on = -1; /* where a node has sent two more frames, `said`, whenever the client looks (-1: none does) */
static uint64_t talks_till;
static buf said;
int __real_poll(struct pollfd *p, nfds_t n, int ms);
int __wrap_poll(struct pollfd *p, nfds_t n, int ms);
int __wrap_poll(struct pollfd *p, nfds_t n, int ms) {
    for (int i = 0; i < 2 && talks_on >= 0 && now_ms() < talks_till; i++)
        send(talks_on, said.p, said.len, MSG_NOSIGNAL | MSG_DONTWAIT);
    return __real_poll(p, n, ms);
}
char *__wrap_strdup(const char *s) { return fails_in && !--fails_in ? NULL : __real_strdup(s); }

static uint64_t rng = 0x9E3779B97F4A7C15ull;
static uint64_t draw(void) { /* splitmix64 */
    uint64_t z = (rng += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

#define NAMES(id) \
    "{\"op\":\"nodes\",\"nodes\":[{\"id\":1,\"addr\":\"\"},{\"id\":9,\"addr\":\"tcp://127.0.0.1:9\"}]," \
    "\"follows\":{\"leader\":" #id ",\"term\":2}}"

/* Why: an id in a node's frame says which home was asked and which attempt was answered: whatever it
 * says, no memory but theirs is touched, and no batch is left that waits for nothing. */
static void props_a_frame_of_any_id_and_body(int rounds) {
    static const char *const bodies[] = {NAMES(9), NAMES(1), NAMES(null), "{\"op\":\"nodes\",\"nodes\":[]}", "", "{"};
    for (int r = 0; r < rounds; r++) {
        uint8_t in[600];
        size_t n = 9 + (size_t)(draw() % 300);
        for (size_t i = 0; i < n; i++) in[i] = (uint8_t)draw();
        if (r % 2) {
            const char *b = bodies[draw() % 6];
            memcpy(in + 9, b, strlen(b));
            n = 9 + strlen(b);
        }
        LLVMFuzzerTestOneInput(in, n);
    }
}

/* Why: a node may list any number of nodes, and each is one more to ask, to dial and to poll. */
static void model_a_node_that_lists_nodes_without_end(void) {
    l0_client *c = lane_client();
    REQUIRE(c);
    buf b = {0};
    buf_str(&b, "{\"op\":\"nodes\",\"nodes\":[");
    for (int i = 0; i < 3000; i++) {
        char one[80];
        snprintf(one, sizeof one, "%s{\"id\":%d,\"addr\":\"tcp://127.0.0.1:%d\"}", i ? "," : "", i, 1000 + i);
        buf_str(&b, one);
    }
    buf_str(&b, "],\"follows\":{\"leader\":7,\"term\":2}}");
    jdoc d;
    follow_said s;
    int64_t first;
    REQUIRE(!b.oom && json_parse((const char *)b.p, b.len, &d));
    CHECK(whom(c, 0, &d, &s, &first) && s.leader == 10 && c->all == c->n + LEARNT_MAX);
    json_free(&d);
    buf_free(&b);
    l0_close(c);
}

/* whom node 0 follows by an answer that lists node `id` alone, at 10.0.x.y, as the leader */
static follow_said named_at(l0_client *c, int id, int moves) {
    char t[200];
    jdoc d;
    follow_said s;
    int64_t first;
    snprintf(t, sizeof t,
             "{\"op\":\"nodes\",\"nodes\":[{\"id\":%d,\"addr\":\"tcp://10.0.%d.%d:7000\"}],"
             "\"follows\":{\"leader\":%d,\"term\":%d}}",
             id, moves / 200, moves % 200 + 1, id, moves + 1);
    REQUIRE(json_parse(t, strlen(t), &d));
    CHECK(whom(c, 0, &d, &s, &first));
    json_free(&d);
    snprintf(t, sizeof t, "tcp://10.0.%d.%d:7000", moves / 200, moves % 200 + 1);
    CHECK(s.leader < 0 || !strcmp(c->addrs[s.leader], t));
    return s;
}

/* Why: nodes that come back at new addresses, as those of a cluster that is redeployed do, must not
 * use up what a client may learn in its life: it would follow no leader ever after. */
static void model_nodes_that_move_are_followed_for_good(void) {
    l0_client *c = lane_client();
    REQUIRE(c);
    c->nodes[1].has_id = true; /* (node 8 is one that the client was given, until it moves) */
    c->nodes[1].id = 8;
    for (int i = 0; i < 1000; i++) CHECK(named_at(c, 8 + i % 2, i).leader >= (int64_t)c->n);
    CHECK(c->all == c->n + LEARNT_MAX);
    for (size_t i = 0; i < c->n; i++) CHECK(!strcmp(c->addrs[i], lane_nodes[i]));
    l0_close(c);
}

/* a connection to node i that its hello was just answered on */
static conn *greeted(l0_client *c, size_t i) {
    conn *k = lane_conn();
    k->state = GREETS;
    greets(c, i, k);
    return k;
}

/* Why: a node is where it was while a connection to it is open. One that the client itself let go of
 * says nothing of where the node is now: its new address must be learnt, at the limit too. */
static void model_a_node_that_was_let_go_of_and_moved_is_found(void) {
    for (int full = 0; full < 2; full++) {
        l0_client *c = lane_client();
        REQUIRE(c);
        const size_t at = (size_t)named_at(c, 100, 0).leader;
        for (int i = 1; full && i < (int)LEARNT_MAX; i++) named_at(c, 100 + i, i);
        l0_producer *p = lane_producer(c, 0, now_ms());
        way *w = p->ways;
        conn_free(w->k);
        w->node = at;
        w->k = greeted(c, at); /* (a producer's) */
        c->nodes[at].lane = greeted(c, at);
        CHECK(connected(c, at));
        conn_free(c->nodes[at].lane);
        c->nodes[at].lane = NULL;
        CHECK(connected(c, at)); /* (the producer's is open still) */
        l0_producer_free(p);
        CHECK(!connected(c, at));
        CHECK((size_t)named_at(c, 100, 400).leader == (full ? at : at + 1));

        c->nodes[1].has_id = true; /* (a node given: its link) */
        c->nodes[1].id = 8;
        c->links[1] = greeted(c, 1);
        CHECK(connected(c, 1));
        drop(c, 1);
        CHECK(!connected(c, 1));
        if (!full) CHECK((size_t)named_at(c, 8, 401).leader == at + 2);
        l0_close(c);
    }
    l0_client *c = lane_client();
    l0_producer *p = lane_producer(c, 0, now_ms());
    c->links[0] = greeted(c, 0); /* (of one that failed, the others say no more: no end was heard yet) */
    way_lost(p, way_to(p, 0), L0_IO, now_ms());
    CHECK(!connected(c, 0));
    l0_producer_free(p);
    l0_close(c);
    c = lane_client(); /* (a client may be closed before its producers are freed) */
    p = lane_producer(c, 0, now_ms());
    conn_free(p->ways->k);
    p->ways->k = greeted(c, p->ways->node);
    l0_close(c);
    l0_producer_free(p);
}

/* Why: all that had come when a turn began is read in it, and the connection's end: an answer that is
 * here must not count as missing. What comes meanwhile is the next turn's: there may be no end of it. */
static void model_a_turn_reads_what_had_come(void) {
    l0_client *c = lane_client();
    REQUIRE(c);
    int fd[2], frames = 0;
    REQUIRE(!socketpair(AF_UNIX, SOCK_STREAM, 0, fd) && !fcntl(fd[0], F_SETFL, O_NONBLOCK));
    conn *k = lane_conn();
    k->fd = fd[0];
    buf b = {0};
    frame_encode(&b, K_ACK, 7, (const uint8_t *)"0123456789", 10);
    uint8_t kind;
    uint64_t id;
    bool got = true;
    for (int i = 0; i < 100; i++) CHECK(write(fd[1], b.p, b.len) == (ssize_t)b.len);
    CHECK(conn_step(c, 0, k) == L0_OK);
    while (conn_frame(k, &kind, &id, &got) == L0_OK && got && frames < 1000) {
        frames++;
        CHECK(write(fd[1], b.p, b.len) == (ssize_t)b.len);
    }
    CHECK(frames >= 100 && frames < 110);
    close(fd[1]);
    CHECK(conn_step(c, 0, k) == L0_OK);
    l0_status st;
    while ((st = conn_frame(k, &kind, &id, &got)) == L0_OK && got) frames--;
    CHECK(st == L0_IO && frames == 0);
    buf_free(&b);
    conn_free(k);
    l0_close(c);
}

/* a tail of "s" past "w"'s first event, or a feed of it, on a connection whose node writes to *fd */
typedef struct reads_ {
    l0_client *c;
    conn *k;
    l0_tail *t;
    l0_follow *f;
    l0_events out;
    l0_changed ch;
    int fd, got;
} reads_;
static reads_ reads_new(bool feed) {
    int fd[2];
    reads_ r = {.c = lane_client(), .k = lane_conn()};
    REQUIRE(r.c && !socketpair(AF_UNIX, SOCK_STREAM, 0, fd) && !fcntl(fd[0], F_SETFL, O_NONBLOCK));
    r.k->fd = fd[0];
    r.fd = fd[1];
    if (feed) {
        r.f = calloc(1, sizeof *r.f);
        REQUIRE(r.f && (r.f->parts = calloc(1, sizeof *r.f->parts)));
        r.f->c = r.c;
        r.f->parts[0] = (fpart){.k = r.k, .id = 7};
        r.f->n_parts = 1;
    } else {
        r.t = calloc(1, sizeof *r.t);
        REQUIRE(r.t && (r.t->stream = strdup("s")) && l0_cursor_set(&r.t->cursor, "w", 1, 1) == L0_OK);
        r.t->c = r.c;
        r.t->k = r.k;
        r.t->id = 7;
    }
    return r;
}
static l0_status reads_next(reads_ *r, int wait) {
    return r->f ? l0_follow_next(r->f, wait, &r->out, &r->ch, &r->got) : l0_tail_next(r->t, wait, &r->out);
}
static void reads_free(reads_ *r) {
    l0_events_free(&r->out);
    l0_changed_free(&r->ch);
    close(r->fd);
    l0_tail_close(r->t);
    l0_follow_close(r->f);
    l0_close(r->c);
}

/* a push to the reader of `n` events of "w" from `seq` */
static buf pushed(uint64_t seq, size_t n) {
    buf b = {0}, f = {0};
    l0_event_in ev = {.payload = (const uint8_t *)"x", .payload_len = 1};
    REQUIRE(l0_batch_encode("s", "w", 1, seq, &ev, n, L0_CODEC_NONE, &b.p, &b.len) == L0_OK);
    frame_encode(&f, K_PUSH, 7, b.p, b.len);
    free(b.p);
    REQUIRE(!f.oom);
    return f;
}

/* Why: a caller that waits for events for so long has other work after: frames that hold none for it
 * (of another request; of events it has) must not keep it, however many come. But one that looks at
 * what is there gets an event that is, whatever came before it: a frame a look would fall behind. */
static void model_a_read_of_a_feed_ends_in_its_time(void) {
    buf other = {0}, had = pushed(0, 1), push = pushed(1, 1);
    frame_encode(&other, K_PUSH, 8, NULL, 0);
    REQUIRE(!other.oom);
    for (int i = 0; i < 6; i++) {
        bool feed = i >= 4; /* (a feed of many streams has no cursor: it gives every event) */
        int wait = i % 2 ? 50 : 0;
        said = i / 2 == 1 ? had : other;
        reads_ r = reads_new(feed);
        talks_till = now_ms() + 2000; /* (so that a read that goes on with it ends too) */
        talks_on = r.fd;
        uint64_t from = now_ms();
        l0_status st = reads_next(&r, wait);
        uint64_t took = now_ms() - from;
        talks_on = -1;
        CHECK(st == L0_TIMEOUT && r.out.n == 0);
        CHECK(took >= (uint64_t)wait && took < 1000);
        CHECK(reads_next(&r, 0) == L0_TIMEOUT && !readable(r.k)); /* (all that is there is read) */
        for (int k = 0; k < 100; k++) CHECK(send(r.fd, said.p, said.len, MSG_NOSIGNAL | MSG_DONTWAIT) == (ssize_t)said.len);
        CHECK(send(r.fd, push.p, push.len, MSG_NOSIGNAL | MSG_DONTWAIT) == (ssize_t)push.len);
        CHECK(reads_next(&r, 0) == L0_OK && r.out.n == 1 && r.out.ev[0].seq == 1);
        CHECK(reads_next(&r, 0) == L0_TIMEOUT);
        reads_free(&r);
    }
    buf_free(&other);
    buf_free(&had);
    buf_free(&push);
}

/* Why: a feed's events come from several nodes: one that sends without end must not keep back what the
 * others have sent, however long the caller waits, and whichever of them it is. */
static void model_a_node_that_sends_without_end_keeps_no_other_s_events_back(void) {
    buf push = pushed(1, 1);
    said = (buf){0};
    frame_encode(&said, K_PUSH, 8, NULL, 0);
    REQUIRE(!said.oom);
    const int waits[] = {0, 50, 5000, -1};
    for (int i = 0; i < 8; i++) {
        reads_ r = reads_new(true);
        int fd[2];
        fpart *two = realloc(r.f->parts, 2 * sizeof *two);
        REQUIRE(two && !socketpair(AF_UNIX, SOCK_STREAM, 0, fd) && !fcntl(fd[0], F_SETFL, O_NONBLOCK));
        r.f->parts = two;
        two[1] = (fpart){.node = 1, .k = lane_conn(), .id = 7};
        two[1].k->fd = fd[0];
        r.f->n_parts = 2;
        int talker = i < 4 ? r.fd : fd[1], quiet = i < 4 ? fd[1] : r.fd;
        for (int k = 0; k < 2; k++) {
            for (int j = 0; j < 100 * k; j++) /* (behind ones that hold nothing, too) */
                CHECK(send(quiet, said.p, said.len, MSG_NOSIGNAL | MSG_DONTWAIT) == (ssize_t)said.len);
            CHECK(send(quiet, push.p, push.len, MSG_NOSIGNAL | MSG_DONTWAIT) == (ssize_t)push.len);
            talks_till = now_ms() + 2000;
            talks_on = talker;
            uint64_t from = now_ms();
            CHECK(reads_next(&r, waits[i % 4]) == L0_OK && r.out.n == 1);
            CHECK(now_ms() - from < 1000);
            talks_on = -1;
        }
        close(fd[1]);
        reads_free(&r);
    }
    buf_free(&said);
    buf_free(&push);
}

/* Why: a leader that there is no room to learn is one all the same: a home that names it follows
 * somebody, and is not left as one that names nobody is. */
static void model_a_leader_there_is_no_room_for_is_not_nobody(void) {
    l0_client *c = lane_client();
    REQUIRE(c);
    for (int i = 0; i < (int)LEARNT_MAX; i++) CHECK(named_at(c, 100 + i, i).leader == (int64_t)c->n + i);
    CHECK(named_at(c, 9, 500).leader == SAYS_NOTHING && c->all == c->n + LEARNT_MAX);
    CHECK(named_at(c, 100, 501).leader == (int64_t)c->n);
    l0_close(c);
}

/* Why: with no memory to learn the leader that a home names, its answer is none: read as one that
 * names nobody, a home that works would be left. */
static void model_no_memory_to_learn_a_leader_is_not_nobody(void) {
    for (int nth = 1; nth < 6; nth++) {
        l0_client *c = lane_client();
        REQUIRE(c);
        c->nodes[0].lane = lane_conn();
        buf_str(&c->nodes[0].lane->in, NAMES(9));
        jdoc d;
        follow_said s;
        int64_t first;
        REQUIRE(json_parse(NAMES(9), strlen(NAMES(9)), &d));
        fails_in = nth;
        bool told = whom(c, 0, &d, &s, &first);
        fails_in = 0;
        json_free(&d);
        CHECK(told == (nth > 4)); /* (four allocations a node learnt) */
        CHECK(c->all == (told ? 4u : 3u) && (!told || s.leader == 3));
        /* (and the lane takes no answer from it) */
        for (long in = 1; in < 40; in++) {
            asking_init(&c->nodes[0].ask, 0);
            fails_in = in;
            lane_takes(c, 0, K_CONTROL_RESP, ASK_ID | 5, now_ms());
            fails_in = 0;
            CHECK(c->nodes[0].ask.its.leader != NOBODY);
        }
        l0_close(c);
    }
}

/* node `node` answers attempt `no` of batch s */
static void answers(l0_producer *p, size_t node, uint64_t s, uint64_t no, uint8_t status, uint64_t now) {
    way *w = way_to(p, node);
    const uint8_t ack[8] = {(uint8_t)(ACK_BY_ID | status), 2};
    w->k->in.len = 0;
    buf_put(&w->k->in, ack, sizeof ack);
    w->k->heard++;
    takes(p, w, K_ACK, s << TRY_BITS | no, now);
}

/* Why: a node may refuse late what it was sent first, and store what it was sent since: the first's
 * answer is not the second's. And the batch that has the slot next begins to count again. */
static void model_a_late_answer_is_of_the_attempt_it_names(void) {
    l0_client *c = lane_client();
    uint64_t now = now_ms();
    l0_producer *p = lane_producer(c, 1, now);
    way *w = way_to(p, 0);
    const struct flight *f = nth(p, 0);
    w->k->heard++;
    now += c->rpc_ms;
    CHECK(way_late(p, w, now, true) && f->state == OUT && f->node == 1);
    home_to(p, 0, now);
    send_due(p, now);
    CHECK(f->newest == 3 && f->out == 2);
    answers(p, 0, 0, 1, 4, now);
    CHECK(f->state == OUT && f->out == 2);
    answers(p, 0, 0, 3, 0, now);
    CHECK(f->state == DONE && f->outcome == L0_OK);
    pop(p);
    p->head = p->first = p->due = MAX_IN_FLIGHT;
    p->tail = MAX_IN_FLIGHT + 1;
    memset(nth(p, p->head), 0, sizeof *f);
    buf_u8(&nth(p, p->head)->body, 2);
    p->fl_bytes = 1;
    send_due(p, now);
    CHECK(f->state == OUT && f->node == 0 && f->newest == 1);
    answers(p, 0, MAX_IN_FLIGHT, 1, 3, now);
    CHECK(f->state == OUT && f->node == 1 && f->newest == 2);
    l0_producer_free(p);
    l0_close(c);
}

/* Why: a connection is let go once it was silent for as long as an answer may take, though what was
 * sent there is settled; not one that was heard since, nor one that was only slow to be written. */
static void model_a_connection_that_owes_an_answer(void) {
    for (int its = 0; its < 3; its++) {
        l0_client *c = lane_client();
        uint64_t now = now_ms();
        l0_producer *p = lane_producer(c, 1, now);
        way *w = way_to(p, 0);
        finish(p, nth(p, 0), L0_OK, now);
        pop(p);
        if (its == 1) w->k->heard++;
        if (its == 2) restamp(p, w, now + 10);
        now += c->rpc_ms;
        CHECK(way_late(p, w, now, true) == (its == 0) && (way_to(p, 0) == NULL) == (its == 0));
        l0_producer_free(p);
        l0_close(c);
    }
}

/* Why: where no node leads, a producer that only flushes goes on sending to the node it is at; one
 * that waits must not wait out each batch in turn at a silent one. */
static void model_a_silent_node_where_none_leads_is_left_once_waited_for(void) {
    l0_client *c = lane_client();
    uint64_t now = now_ms();
    l0_producer *p = lane_producer(c, 1, now);
    p->led = false;
    buf_u8(&nth(p, p->tail++)->body, 2);
    p->fl_bytes++;
    now += c->rpc_ms;
    send_due(p, now - 1);
    way_late(p, way_to(p, 0), now, false);
    CHECK(way_to(p, 0) && nth(p, 0)->state == IDLE && nth(p, 1)->state == OUT);
    CHECK(way_late(p, way_to(p, 0), now, true) && !way_to(p, 0) && nth(p, 1)->state == LOST);
    l0_producer_free(p);
    l0_close(c);
}

int main(void) {
    const char *seed = getenv("L0_SEED");
    if (seed) rng = strtoull(seed, NULL, 0);
    printf("test_lane: seed 0x%" PRIx64 "\n", rng);
    model_no_memory_to_learn_a_leader_is_not_nobody();
    model_a_node_that_lists_nodes_without_end();
    model_nodes_that_move_are_followed_for_good();
    model_a_node_that_was_let_go_of_and_moved_is_found();
    model_a_turn_reads_what_had_come();
    model_a_read_of_a_feed_ends_in_its_time();
    model_a_node_that_sends_without_end_keeps_no_other_s_events_back();
    model_a_leader_there_is_no_room_for_is_not_nobody();
    model_a_late_answer_is_of_the_attempt_it_names();
    model_a_connection_that_owes_an_answer();
    model_a_silent_node_where_none_leads_is_left_once_waited_for();
    props_a_frame_of_any_id_and_body(20000);
    if (check_failed) return 1;
    printf("test_lane: ok\n");
    return 0;
}
