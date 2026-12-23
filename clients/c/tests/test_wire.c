/* The C client against the shared golden corpus (clients/fixtures): every batch format reads as
 * the nodes read it, today's encoder writes the bytes Rust and Go write, frames and control
 * requests are byte for byte Rust's, answers read, and xxh3 routes as every SDK routes. */
#include "../src/internal.h"
#include "check.h"

#include <inttypes.h>

static char *fixture(const char *name) {
    char path[1024];
    snprintf(path, sizeof path, "%s/%s", L0_FIXTURES, name);
    char *s = slurp(path, NULL);
    if (!s) {
        fprintf(stderr, "no fixture %s\n", path);
        exit(1);
    }
    return s;
}

static const char *str_of(const jval *o, const char *k) {
    const char *s = json_str(json_get(o, k));
    REQUIRE(s);
    return s;
}

static uint64_t u64_of(const jval *o, const char *k) {
    uint64_t v;
    REQUIRE(json_u64(json_get(o, k), &v));
    return v;
}

static bool bytes_is(const uint8_t *b, size_t n, const char *hex) {
    char *h = malloc(2 * n + 1);
    tohex(b, n, h);
    bool eq = strcmp(h, hex) == 0;
    if (!eq) fprintf(stderr, "  got  %s\n  want %s\n", h, hex);
    free(h);
    return eq;
}

/* batch.json: every format and version a node has written reads as its entry says. */
static void batch_corpus(void) {
    char *text = fixture("batch.json");
    jdoc d;
    REQUIRE(json_parse(text, strlen(text), &d));
    REQUIRE(d.root.t == J_OBJ && d.root.n > 10);
    for (size_t i = 0; i < d.root.n; i++) {
        const char *name = d.root.keys[i];
        const jval *e = &d.root.kids[i], *r = json_get(e, "reads");
        size_t len;
        uint8_t *b = unhex(str_of(e, "hex"), &len);
        l0_batch got = {0};
        l0_status st = l0_batch_decode(b, len, &got);
        bool zstd = strncmp(name, "PCZ3", 4) == 0 || strncmp(name, "PCZ5", 4) == 0;
        if (zstd && !(l0_features() & L0_FEATURE_ZSTD)) {
            CHECK(st == L0_UNSUPPORTED);
            free(b);
            continue;
        }
        if (st != L0_OK) {
            fprintf(stderr, "%s: %s\n", name, l0_status_name(st));
            CHECK(st == L0_OK);
            free(b);
            continue;
        }
        CHECK(strcmp(got.stream, str_of(r, "stream")) == 0);
        CHECK(strcmp(got.writer, str_of(r, "writer")) == 0);
        CHECK(got.epoch == u64_of(r, "epoch"));
        CHECK(got.first_seq == u64_of(r, "first_seq"));
        CHECK(got.count == u64_of(r, "count"));
        const jval *evs = json_get(r, "events");
        REQUIRE(evs && evs->t == J_ARR);
        CHECK(got.events.n == evs->n);
        for (size_t k = 0; k < evs->n && k < got.events.n; k++) {
            const jval *w = &evs->kids[k];
            const l0_event *g = &got.events.ev[k];
            uint64_t seq, t;
            REQUIRE(json_u64(&w->kids[0], &seq) && json_u64(&w->kids[1], &t));
            CHECK(g->seq == seq);
            CHECK(g->time_us == t);
            CHECK(bytes_is(g->key, g->key_len, json_str(&w->kids[2])));
            CHECK(bytes_is(g->payload, g->payload_len, json_str(&w->kids[3])));
            CHECK(strcmp(g->stream, got.stream) == 0 && strcmp(g->writer, got.writer) == 0);
        }
        /* today's encoder writes PCB3 exactly: an entry's bytes from its reading */
        if (strcmp(name, "PCB3") == 0) {
            l0_event_in in[3];
            REQUIRE(got.events.n == 3);
            for (size_t k = 0; k < 3; k++)
                in[k] = (l0_event_in){got.events.ev[k].time_us, got.events.ev[k].key,
                                      got.events.ev[k].key_len, got.events.ev[k].payload,
                                      got.events.ev[k].payload_len};
            uint8_t *enc;
            size_t elen;
            REQUIRE(l0_batch_encode(got.stream, got.writer, got.epoch, got.first_seq, in, 3,
                                    L0_CODEC_NONE, &enc, &elen) == L0_OK);
            CHECK(elen == len && memcmp(enc, b, len) == 0);
            free(enc);
        }
        l0_batch_free(&got);
        free(b);
    }
    json_free(&d);
    free(text);
}

/* the inputs crates/cluster/tests/go_fixtures.rs encodes */
#define STREAM "raw.trades.x"
#define WRITER "producer-a"
#define EPOCH 1700000000123456789ull

static void small_events(l0_event_in ev[3]) {
    ev[0] = (l0_event_in){1700000000000001ull, (const uint8_t *)"trade-1", 7, (const uint8_t *)"t1", 2};
    ev[1] = (l0_event_in){2, NULL, 0, NULL, 0};
    ev[2] = (l0_event_in){3, (const uint8_t *)"k", 1, (const uint8_t *)"hello", 5};
}

static void wire_corpus(void) {
    char *text = fixture("wire.json");
    jdoc d;
    REQUIRE(json_parse(text, strlen(text), &d));
    const jval *g = &d.root;

    /* a batch's bytes are its identity: a retry is byte-identical, and the node parses Rust's layout */
    l0_event_in ev[3];
    small_events(ev);
    uint8_t *batch;
    size_t blen;
    REQUIRE(l0_batch_encode(STREAM, WRITER, EPOCH, 42, ev, 3, L0_CODEC_NONE, &batch, &blen) == L0_OK);
    CHECK(bytes_is(batch, blen, str_of(g, "pcb2")));

    /* frames: an Append (u8 copies | batch), an AppendMany (u32 len | append, each) */
    buf f = {0}, body = {0};
    buf_u8(&body, 2);
    buf_put(&body, batch, blen);
    frame_encode(&f, K_APPEND, 7, body.p, body.len);
    CHECK(bytes_is(f.p, f.len, str_of(g, "append_frame")));
    size_t zlen;
    uint8_t *pcz = unhex(str_of(g, "pcz2"), &zlen);
    buf many = {0};
    buf_u32(&many, (uint32_t)(1 + blen));
    buf_u8(&many, 2);
    buf_put(&many, batch, blen);
    buf_u32(&many, (uint32_t)(1 + zlen));
    buf_u8(&many, 1);
    buf_put(&many, pcz, zlen);
    f.len = 0;
    frame_encode(&f, K_APPEND_MANY, 8, many.p, many.len);
    CHECK(bytes_is(f.p, f.len, str_of(g, "append_many_frame")));
    uint8_t kind;
    uint64_t id;
    uint32_t bl;
    CHECK(frame_header(f.p, &kind, &id, &bl) == L0_OK && kind == K_APPEND_MANY && id == 8 &&
          bl == f.len - 13);
    uint8_t short_frame[13] = {8, 0, 0, 0};
    CHECK(frame_header(short_frame, &kind, &id, &bl) == L0_PROTOCOL);
    uint8_t huge_frame[13] = {0, 0, 0, 0x10};
    huge_frame[0] = 10;
    CHECK(frame_header(huge_frame, &kind, &id, &bl) == L0_PROTOCOL);

    /* acks: one for each append, else refused, by node id and in the layout before peer protocol 12 */
    const char *layouts[2] = {"append_many_acks_11", "append_many_acks"};
    for (size_t by_id = 0; by_id < 2; by_id++) {
        size_t alen;
        uint8_t *acks = unhex(str_of(g, layouts[by_id]), &alen), flag = by_id ? 0x80 : 0;
        size_t one = ack_len(acks, alen);
        CHECK(one == (by_id ? 20 : 10) && alen == 2 * one && ack_len(acks + one, one) == one);
        CHECK(acks[0] == flag && acks[1] == 2 && acks[one] == (flag | 3) && acks[one + 1] == 1);
        CHECK(acks_split(acks, alen, 2) && !acks_split(acks, alen, 3) && !acks_split(acks, alen, 1));
        for (size_t cut = 0; cut < one; cut++) CHECK(ack_len(acks, cut) == 0);
        acks[0] = flag | 5; /* (no status) */
        CHECK(ack_len(acks, alen) == 0);
        acks[0] = flag;
        if (by_id) {
            acks[12] = 40; /* (its ids 0, 2, 40: one twice, then out of order, then as they were) */
            CHECK(ack_len(acks, alen) == 0);
            acks[12] = 41;
            CHECK(ack_len(acks, alen) == 0);
            acks[12] = 39;
            CHECK(ack_len(acks, alen) == one);
        }
        free(acks);
    }

    /* control requests, byte for byte */
    l0_cursor *c = l0_cursor_new(), *empty = l0_cursor_new();
    l0_cursor_set(c, "producer-a", 7, 3);
    l0_cursor_set(c, "b", 1, 0);
    const jval *ctl = json_get(g, "controls");
    buf j = {0};
#define CTL(name, call)                                                                            \
    do {                                                                                           \
        j.len = 0;                                                                                 \
        call;                                                                                      \
        buf_u8(&j, 0);                                                                             \
        if (strcmp((char *)j.p, str_of(ctl, name)) != 0) {                                         \
            fprintf(stderr, "%s:\n  got  %s\n  want %s\n", name, j.p, str_of(ctl, name));          \
            check_failed = 1;                                                                      \
        }                                                                                          \
    } while (0)
    CTL("commit", ctl_commit(&j, "g", "s", c, 0));
    CTL("cursor_at", ctl_cursor_at(&j, "s", UINT64_MAX));
    CTL("latest", ctl_stream(&j, "latest", "s"));
    CTL("position", ctl_position(&j, "g", "s"));
    CTL("read_cursor", ctl_read_cursor(&j, "s", c, 1024, false));
    CTL("read_cursor_empty", ctl_read_cursor(&j, "s", empty, 1, false));
    CTL("read_cursor_timed", ctl_read_cursor(&j, "s", empty, 1, true));
    j.len = 0;
    ctl_hello(&j, "tok");
    buf_u8(&j, 0);
    CHECK(strcmp((char *)j.p, str_of(g, "hello")) == 0);

    /* answers */
    const jval *resp = json_get(g, "responses");
    jdoc a;
    const char *s = str_of(resp, "cursor");
    REQUIRE(json_parse(s, strlen(s), &a));
    l0_cursor got = {0};
    CHECK(cursor_from_json(json_get(&a.root, "cursor"), &got));
    uint64_t seq;
    CHECK(got.n == 2 && l0_cursor_get(&got, "producer-a", 7, &seq) && seq == 3 &&
          l0_cursor_get(&got, "b", 1, &seq) && seq == 0);
    cursor_clear(&got);
    json_free(&a);
    s = str_of(resp, "no_cursor");
    REQUIRE(json_parse(s, strlen(s), &a));
    CHECK(json_get(&a.root, "cursor")->t == J_NULL);
    json_free(&a);
    s = str_of(resp, "latest");
    REQUIRE(json_parse(s, strlen(s), &a));
    const jval *ent = json_get(&a.root, "entries");
    uint8_t *k, *v;
    size_t kl, vl;
    REQUIRE(ent && ent->n == 1);
    CHECK(json_bytes(&ent->kids[0].kids[0], &k, &kl) && kl == 2 && k[0] == 107 && k[1] == 49);
    CHECK(json_bytes(&ent->kids[0].kids[1], &v, &vl) && vl == 2 && v[0] == 118 && v[1] == 255);
    free(k);
    free(v);
    uint64_t t;
    const jval *ord = &json_get(&a.root, "order")->kids[0];
    CHECK(json_u64(&ord->kids[0], &t) && t == UINT64_MAX);
    CHECK(strcmp(json_str(&ord->kids[1]), "w\xe2\x80\xa8") == 0); /* (U+2028, raw) */
    CHECK(u64_of(&a.root, "floor") == 9);
    json_free(&a);

    /* a read's answer with its batches' node times: refused cut short */
    size_t tlen;
    uint8_t *timed = unhex(str_of(g, "timed_batches"), &tlen);
    l0_cursor *skip = l0_cursor_new();
    l0_events out = {0};
    size_t nb;
    CHECK(batches_take(timed, tlen, true, skip, &out, &nb) == L0_OK && nb == 2);
    for (size_t cut = 0; cut < tlen; cut++) {
        l0_cursor *sk = l0_cursor_new();
        CHECK(batches_take(timed, cut, true, sk, &out, &nb) != L0_OK);
        l0_cursor_free(sk);
    }
    l0_events_free(&out);
    l0_cursor_free(skip);

    /* xxh3, as Rust and Go route and key by */
    const jval *x = json_get(g, "xxh3");
    REQUIRE(x && x->n > 5);
    for (size_t i = 0; i < x->n; i++) {
        size_t n;
        uint8_t *in = unhex(str_of(&x->kids[i], "in"), &n);
        uint64_t want = strtoull(str_of(&x->kids[i], "hash"), NULL, 10);
        if (l0_xxh3_64(in, n) != want) {
            fprintf(stderr, "xxh3 of %zu bytes\n", n);
            check_failed = 1;
        }
        free(in);
    }
    uint8_t key[1024], *long_id = malloc(2000);
    memset(long_id, 7, 2000);
    size_t kn = l0_dedup_key(long_id, 2000, key);
    CHECK(kn == 16 && bytes_is(key, 16, str_of(g, "dedup_long")));
    CHECK(l0_dedup_key((const uint8_t *)"trade-1", 7, key) == 7 && memcmp(key, "trade-1", 7) == 0);
    CHECK(l0_dedup_key(NULL, 0, key) == 0);
    free(long_id);

    /* the broker's dropped events are skipped, their neighbours keep their sequences */
    const char *dropped[] = {"pcb2_dropped", "pcz2_dropped", "pcz3_dropped"};
    uint64_t firsts[] = {42, 0, 0};
    for (int i = 0; i < 3; i++) {
        size_t n;
        uint8_t *b = unhex(str_of(g, dropped[i]), &n);
        l0_batch bt = {0};
        l0_status st = l0_batch_decode(b, n, &bt);
        if (i == 2 && !(l0_features() & L0_FEATURE_ZSTD)) {
            CHECK(st == L0_UNSUPPORTED);
        } else {
            CHECK(st == L0_OK && bt.events.n == 2 && bt.events.ev[0].seq == firsts[i] &&
                  bt.events.ev[1].seq == firsts[i] + 2 && bt.first_seq + bt.count == firsts[i] + 3);
        }
        l0_batch_free(&bt);
        free(b);
    }
    /* lz4 and zstd blocks of matches */
    const char *matches[] = {"pcz2_matches", "pcz3_matches"};
    for (int i = 0; i < 2; i++) {
        size_t n;
        uint8_t *b = unhex(str_of(g, matches[i]), &n);
        l0_batch bt = {0};
        l0_status st = l0_batch_decode(b, n, &bt);
        if (i == 1 && !(l0_features() & L0_FEATURE_ZSTD)) {
            CHECK(st == L0_UNSUPPORTED);
        } else {
            CHECK(st == L0_OK && bt.events.n == 3);
            for (size_t e = 0; e < bt.events.n; e++) {
                CHECK(bt.events.ev[e].time_us == 10 + e && bt.events.ev[e].payload_len == 120);
                for (size_t p = 0; p < bt.events.ev[e].payload_len; p++)
                    CHECK(bt.events.ev[e].payload[p] == "abc"[p % 3]);
            }
        }
        l0_batch_free(&bt);
        free(b);
    }
    /* zstd blocks libzstd takes and every reader refuses: one standard frame of its length only */
    const jval *odd = json_get(g, "pcz3_odd");
    REQUIRE(odd && odd->n == 6);
    for (size_t i = 0; i < odd->n; i++) {
        size_t n;
        uint8_t *b = unhex(json_str(&odd->kids[i]), &n);
        l0_batch bt = {0};
        l0_status st = l0_batch_decode(b, n, &bt);
        if (st == L0_OK) fprintf(stderr, "odd zstd block read: %s\n", odd->keys[i]);
        CHECK(st != L0_OK);
        l0_batch_free(&bt);
        free(b);
    }
    /* every flipped bit of a batch is refused */
    for (size_t i = 0; i < blen; i++) {
        uint8_t *v = malloc(blen);
        memcpy(v, batch, blen);
        v[i] ^= 0x40;
        l0_batch bt = {0};
        CHECK(l0_batch_decode(v, blen, &bt) != L0_OK);
        l0_batch_free(&bt);
        free(v);
    }

    free(timed);
    free(pcz);
    free(batch);
    buf_free(&f);
    buf_free(&body);
    buf_free(&many);
    buf_free(&j);
    l0_cursor_free(c);
    l0_cursor_free(empty);
    json_free(&d);
    free(text);
}

/* go_zstd.json: the Go producer's PCZ5 batches (klauspost's zstd) read here as they do in Rust */
static void go_zstd(void) {
    if (!(l0_features() & L0_FEATURE_ZSTD)) return;
    char *text = fixture("go_zstd.json");
    jdoc d;
    REQUIRE(json_parse(text, strlen(text), &d));
    for (size_t i = 0; i < d.root.n; i++) {
        size_t n;
        uint8_t *b = unhex(json_str(&d.root.kids[i]), &n);
        l0_batch bt = {0};
        CHECK(l0_batch_decode(b, n, &bt) == L0_OK);
        l0_batch_free(&bt);
        free(b);
    }
    json_free(&d);
    free(text);
}

int main(void) {
    batch_corpus();
    wire_corpus();
    go_zstd();
    if (check_failed) return 1;
    printf("test_wire: ok (features %u)\n", l0_features());
    return 0;
}
