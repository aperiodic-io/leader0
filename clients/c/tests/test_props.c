/* Property and model tests of the codecs (the `props` and `model` of AGENTS.md, in C): random
 * inputs from a seeded generator (L0_SEED to replay one), each checked against what must hold. */
#include "../src/internal.h"
#include "check.h"

#include <inttypes.h>

static uint64_t rng = 0x9E3779B97F4A7C15ull;
static uint64_t next(void) { /* splitmix64 */
    uint64_t z = (rng += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}
static size_t below(size_t n) { return n ? (size_t)(next() % n) : 0; }
static void fill(uint8_t *b, size_t n) {
    for (size_t i = 0; i < n; i++) b[i] = (uint8_t)next();
}

/* xxh3 of (i*31+7) bytes, from the reference implementation (python xxhash 3.x): a length of
 * each of its branches, 64 and 128 */
static const struct {
    size_t n;
    uint64_t h64, lo, hi;
} XXH3[] = {
    {0, 0x2d06800538d394c2ull, 0x6001c324468d497full, 0x99aa06d3014798d8ull},
    {1, 0x4c5cca45d0f4811full, 0x4c5cca45d0f4811full, 0x495b62073ef70ca4ull},
    {2, 0xa7e250c97710ff27ull, 0xa7e250c97710ff27ull, 0x12b2847aa0de5aaaull},
    {3, 0x15f7093b173d005cull, 0x15f7093b173d005cull, 0x46f66cb935381565ull},
    {4, 0xdca012f95811b6b9ull, 0xb987ca5d9241572aull, 0x7fefeeffb4d0eab3ull},
    {5, 0xb290cafc7b254345ull, 0x752a86982353f4f3ull, 0x2fbb16712b4bf1d5ull},
    {8, 0xdec6a9a43575982eull, 0x56bb836ceb6d4baaull, 0x803c675a846cc6c2ull},
    {9, 0xcbe393399f17ffbdull, 0x4376673580310154ull, 0xd46556872d230f22ull},
    {15, 0x545e19990471dc37ull, 0x571df173bded2e23ull, 0x2c612e00ed4f13d9ull},
    {16, 0x7e484c18d74895d0ull, 0xf853dd94614dfa07ull, 0x650fe308c566747dull},
    {17, 0x208bde5ee2bed407ull, 0x78c349fe81b2f26cull, 0x18217300b5132d5aull},
    {31, 0xa937652b0119ca11ull, 0x45e862e1ac921624ull, 0xa7591e70669b73f8ull},
    {32, 0x03df0ac5255d1446ull, 0x5726e079716c6a62ull, 0x3220ff5fe507b3c0ull},
    {33, 0x199a362122d71f46ull, 0x3b25275300c8b44eull, 0x91a4c56ad1b91d88ull},
    {63, 0x76d4eec1f092847full, 0x87e6bb29553b8e31ull, 0x44e1980eb144e6c8ull},
    {64, 0xdd30702ab46b3745ull, 0x36c5f7e547426bc4ull, 0xf9bfa77da0891a96ull},
    {65, 0xfab36b851b94ce20ull, 0xd0d1d7884590a330ull, 0x5642c5d38e6e787dull},
    {95, 0x9857e7a5a42c6fe9ull, 0x92a91a06b271768eull, 0x3643bd7f7d98cc52ull},
    {96, 0xd245cd2541582982ull, 0x63451be079edd707ull, 0x59861d1adb3e51a2ull},
    {97, 0x60e3e1d0d43785b3ull, 0xfa4138b7dc44e45bull, 0x0912f66857975b13ull},
    {127, 0xa915ed6396db8cc0ull, 0x8a02b1f75c556ac3ull, 0x3117b681087b4ef4ull},
    {128, 0xf92b70eaa21a6288ull, 0x1e04fad9f0cacb4dull, 0xb4f87b99d2db8a51ull},
    {129, 0xf8f76713f2bb60faull, 0xc51bc887976aef63ull, 0x6881633650cd8924ull},
    {159, 0xa327b7cae27c8e10ull, 0x4710980f58432f1dull, 0x23d73d2cfa83c4b0ull},
    {160, 0xc90911ffcef461e2ull, 0xf661814e66697391ull, 0xc000b788df6dbbc4ull},
    {200, 0x12fdb864685f344dull, 0x60ea018811f9a437ull, 0x8d8629a1aef9ef90ull},
    {239, 0xcaa9b7a588464745ull, 0x6df5c761356a5057ull, 0x75acb2ecd970b399ull},
    {240, 0xccc7375172c41f03ull, 0x93e173833f75ab66ull, 0xde57aab31e77a2ffull},
    {241, 0x0b3b630948ce4a00ull, 0x0b3b630948ce4a00ull, 0x92b991a7192f3f08ull},
    {255, 0x89932170686cdd9aull, 0x89932170686cdd9aull, 0x3e68b7e415ce7e5cull},
    {256, 0xec85b75bafe6ca74ull, 0xec85b75bafe6ca74ull, 0x24ee30633ca52c6aull},
    {1023, 0xf0d330ce2b3300fbull, 0xf0d330ce2b3300fbull, 0x8e8ed756aa1f01faull},
    {1024, 0x23bc880ebf0d29c6ull, 0x23bc880ebf0d29c6ull, 0x4c17271c906df792ull},
    {1025, 0xc09fdfbc398c7d82ull, 0xc09fdfbc398c7d82ull, 0x70a4eb1b9691d77full},
    {2048, 0x19f6f9c987331373ull, 0x19f6f9c987331373ull, 0xb318976b177a38c7ull},
    {2049, 0x5045460f5d85c275ull, 0x5045460f5d85c275ull, 0x11999f258baadb53ull},
    {4096, 0xa3c19f8174cde0bbull, 0xa3c19f8174cde0bbull, 0x49d3842b33d51e8aull},
    {5000, 0x559fff92c2b7f8eeull, 0x559fff92c2b7f8eeull, 0x3bf60aa89c7feeaaull},
};

static void xxh3_reference(void) {
    uint8_t b[5000];
    for (size_t i = 0; i < sizeof b; i++) b[i] = (uint8_t)(i * 31 + 7);
    for (size_t i = 0; i < sizeof XXH3 / sizeof *XXH3; i++) {
        uint64_t lo, hi;
        l0_xxh3_128(b, XXH3[i].n, &lo, &hi);
        if (l0_xxh3_64(b, XXH3[i].n) != XXH3[i].h64 || lo != XXH3[i].lo || hi != XXH3[i].hi) {
            fprintf(stderr, "xxh3 of %zu bytes differs from the reference\n", XXH3[i].n);
            check_failed = 1;
        }
    }
}

/* random events: keys up to 40 bytes, payloads up to 300 (some empty), some with neither */
static size_t random_events(l0_event_in *ev, size_t max, uint8_t *mem) {
    size_t n = 1 + below(max), at = 0;
    for (size_t i = 0; i < n; i++) {
        size_t kl = below(3) ? below(41) : 0, pl = below(4) ? below(301) : 0;
        fill(mem + at, kl + pl);
        ev[i] = (l0_event_in){next(), mem + at, kl, mem + at + kl, pl};
        at += kl + pl;
    }
    return n;
}

/* A batch reads back as it was written, of either codec; any bit flipped, or a byte cut, and it
 * is refused (its checksum covers it all). */
static void batch_round_trip(int rounds) {
    static uint8_t mem[64 * 341];
    l0_event_in ev[64];
    for (int r = 0; r < rounds; r++) {
        size_t n = random_events(ev, 64, mem);
        l0_codec codec = (l0_features() & L0_FEATURE_ZSTD) && below(2) ? L0_CODEC_ZSTD : L0_CODEC_NONE;
        char stream[40], writer[40];
        snprintf(stream, sizeof stream, "s.%zu", below(1000));
        snprintf(writer, sizeof writer, "w-%zu", below(1000));
        uint64_t epoch = next(), first = next() >> 2;
        uint8_t *b;
        size_t len;
        REQUIRE(l0_batch_encode(stream, writer, epoch, first, ev, n, codec, &b, &len) == L0_OK);
        l0_batch got = {0};
        REQUIRE(l0_batch_decode(b, len, &got) == L0_OK);
        CHECK(strcmp(got.stream, stream) == 0 && strcmp(got.writer, writer) == 0);
        CHECK(got.epoch == epoch && got.first_seq == first && got.count == n && got.events.n == n);
        for (size_t i = 0; i < n && i < got.events.n; i++) {
            const l0_event *e = &got.events.ev[i];
            CHECK(e->seq == first + i && e->time_us == ev[i].time_us && e->epoch == epoch);
            CHECK(e->key_len == ev[i].key_len && !memcmp(e->key, ev[i].key, e->key_len));
            CHECK(e->payload_len == ev[i].payload_len && !memcmp(e->payload, ev[i].payload, e->payload_len));
        }
        l0_batch_free(&got);
        size_t at = below(len);
        b[at] ^= (uint8_t)(1u << below(8));
        CHECK(l0_batch_decode(b, len, &got) != L0_OK);
        l0_batch_free(&got);
        b[at] = b[at]; /* (flip back not needed: cut next) */
        CHECK(l0_batch_decode(b, below(len), &got) != L0_OK);
        l0_batch_free(&got);
        free(b);
    }
    /* what no batch may be */
    uint8_t *b;
    size_t len;
    l0_event_in one = {1, NULL, 0, (const uint8_t *)"x", 1};
    CHECK(l0_batch_encode("", "w", 1, 0, &one, 1, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    CHECK(l0_batch_encode("s", "", 1, 0, &one, 1, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    CHECK(l0_batch_encode("s", "w", 1, 0, &one, 0, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    CHECK(l0_batch_encode("s", "w", 1, UINT64_MAX, &one, 1, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    char name[300];
    memset(name, 'a', 256);
    name[256] = 0;
    CHECK(l0_batch_encode(name, "w", 1, 0, &one, 1, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    uint8_t key[1025] = {0};
    l0_event_in big = {1, key, 1025, NULL, 0};
    CHECK(l0_batch_encode("s", "w", 1, 0, &big, 1, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    uint8_t *huge = calloc(1, 9u << 20);
    l0_event_in over = {1, NULL, 0, huge, 9u << 20};
    CHECK(l0_batch_encode("s", "w", 1, 0, &over, 1, L0_CODEC_NONE, &b, &len) == L0_INVALID);
    free(huge);
}

/* A read's batches: every event at or past the cursor's position of its log, in order, and the
 * cursor moved to each log's end; a reference model takes the same steps. */
static void batches_model(int rounds) {
    static uint8_t mem[8 * 341];
    l0_event_in ev[8];
    for (int r = 0; r < rounds; r++) {
        buf body = {0};
        l0_cursor *cur = l0_cursor_new();
        /* the model: per (writer, epoch) its position, and the events expected */
        struct {
            uint64_t seq, t;
        } want[256];
        size_t nwant = 0;
        const char *writers[] = {"a", "b", "c"};
        uint64_t pos[3][2] = {{0}};
        for (int w = 0; w < 3; w++)
            for (int e = 0; e < 2; e++)
                if (below(2)) {
                    pos[w][e] = below(20);
                    l0_cursor_set(cur, writers[w], (uint64_t)e, pos[w][e]);
                }
        size_t nb = below(6), ends[8], ne = 0;
        for (size_t k = 0; k < nb; k++) {
            int w = (int)below(3), e = (int)below(2);
            uint64_t first = below(25);
            size_t n = random_events(ev, 8, mem);
            uint8_t *b;
            size_t len;
            REQUIRE(l0_batch_encode("s", writers[w], (uint64_t)e, first, ev, n, L0_CODEC_NONE, &b, &len) == L0_OK);
            buf_u32(&body, (uint32_t)len);
            buf_put(&body, b, len);
            ends[ne++] = body.len;
            free(b);
            for (size_t i = 0; i < n; i++)
                if (first + i >= pos[w][e]) want[nwant].seq = first + i, want[nwant++].t = ev[i].time_us;
            if (first + n > pos[w][e]) pos[w][e] = first + n;
        }
        l0_events out = {0};
        size_t batches;
        CHECK(batches_take(body.p, body.len, false, cur, &out, &batches) == L0_OK && batches == nb);
        CHECK(out.n == nwant);
        for (size_t i = 0; i < out.n && i < nwant; i++)
            CHECK(out.ev[i].seq == want[i].seq && out.ev[i].time_us == want[i].t);
        for (int w = 0; w < 3; w++)
            for (int e = 0; e < 2; e++) {
                uint64_t s;
                int named = l0_cursor_get(cur, writers[w], (uint64_t)e, &s);
                CHECK(named ? s == pos[w][e] : pos[w][e] == 0);
            }
        /* cut short within a batch: refused, the cursor not moved */
        if (body.len) {
            l0_cursor *c2 = l0_cursor_clone(cur);
            size_t cut = below(body.len - 1) + 1, before = c2->n;
            bool boundary = false;
            for (size_t k = 0; k < ne; k++) boundary = boundary || ends[k] == cut;
            if (!boundary) {
                CHECK(batches_take(body.p, cut, false, c2, &out, &batches) != L0_OK);
                CHECK(c2->n == before);
            }
            l0_cursor_free(c2);
        }
        l0_events_free(&out);
        l0_cursor_free(cur);
        buf_free(&body);
    }
}

/* JSON: a string written as serde writes it reads back as its bytes; a cursor round-trips */
static void json_round_trip(int rounds) {
    for (int r = 0; r < rounds; r++) {
        char s[64];
        size_t n = below(sizeof s);
        for (size_t i = 0; i < n; i++) s[i] = (char)(1 + below(255));
        buf b = {0};
        buf_u8(&b, '[');
        buf_json_str(&b, s, n);
        buf_u8(&b, ']');
        jdoc d;
        REQUIRE(json_parse((const char *)b.p, b.len, &d));
        CHECK(d.root.n == 1 && d.root.kids[0].len == n && memcmp(d.root.kids[0].s, s, n) == 0);
        json_free(&d);
        buf_free(&b);
        l0_cursor *c = l0_cursor_new(), got = {0};
        size_t m = below(10);
        for (size_t i = 0; i < m; i++) {
            char w[32];
            snprintf(w, sizeof w, "w\"%zu\\\n", below(5));
            l0_cursor_set(c, w, next(), next());
        }
        cursor_json(&b, c);
        REQUIRE(json_parse((const char *)b.p, b.len, &d));
        CHECK(cursor_from_json(&d.root, &got) && got.n == c->n);
        for (size_t i = 0; i < c->n && i < got.n; i++)
            CHECK(!strcmp(got.e[i].writer, c->e[i].writer) && got.e[i].epoch == c->e[i].epoch &&
                  got.e[i].seq == c->e[i].seq);
        cursor_clear(&got);
        json_free(&d);
        buf_free(&b);
        l0_cursor_free(c);
    }
    /* what is not one JSON value */
    const char *bad[] = {"", "[", "{\"a\"}", "[1,]", "01", "1.", "\"\\x\"", "\"\\ud800\"", "nul", "[] []", "\"a"};
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
        jdoc d;
        CHECK(!json_parse(bad[i], strlen(bad[i]), &d));
    }
    char deep[200];
    memset(deep, '[', sizeof deep);
    jdoc d;
    CHECK(!json_parse(deep, sizeof deep, &d));
    const char *ok = "{\"a\":[true,false,null,-1.5e3,\"\\u00e9\\ud83c\\udf0d\\/\"]}";
    REQUIRE(json_parse(ok, strlen(ok), &d));
    CHECK(!strcmp(json_str(&json_get(&d.root, "a")->kids[4]), "\xc3\xa9\xf0\x9f\x8c\x8d/"));
    uint64_t v;
    CHECK(!json_u64(&json_get(&d.root, "a")->kids[3], &v));
    json_free(&d);
    const char *max = "[18446744073709551615,18446744073709551616]";
    REQUIRE(json_parse(max, strlen(max), &d));
    CHECK(json_u64(&d.root.kids[0], &v) && v == UINT64_MAX && !json_u64(&d.root.kids[1], &v));
    json_free(&d);
}

/* LZ4 blocks: literals alone, an overlapping match, and every way one lies */
static void lz4_blocks(void) {
    uint8_t out[64];
    const uint8_t lit[] = {0x30, 'a', 'b', 'c'};
    CHECK(lz4_decode(lit, sizeof lit, out, 3) && !memcmp(out, "abc", 3));
    CHECK(!lz4_decode(lit, sizeof lit, out, 4));
    /* "a" then a match of offset 1, length 4 + 15 + 1 = 20, then literal "b" */
    const uint8_t run[] = {0x1f, 'a', 1, 0, 1, 0x10, 'b'};
    CHECK(lz4_decode(run, sizeof run, out, 22));
    for (int i = 0; i < 21; i++) CHECK(out[i] == 'a');
    CHECK(out[21] == 'b');
    const uint8_t far[] = {0x10, 'a', 2, 0, 0x10, 'b'}; /* an offset before the start */
    CHECK(!lz4_decode(far, sizeof far, out, 7));
    const uint8_t zero[] = {0x10, 'a', 0, 0, 0x10, 'b'};
    CHECK(!lz4_decode(zero, sizeof zero, out, 7));
    CHECK(!lz4_decode(run, 3, out, 22));
    CHECK(lz4_decode(NULL, 0, out, 0) && !lz4_decode(NULL, 0, out, 1));
    for (int r = 0; r < 20000; r++) { /* junk: refused or read within its bounds, never more */
        uint8_t in[32];
        size_t n = below(sizeof in);
        fill(in, n);
        (void)lz4_decode(in, n, out, below(sizeof out));
    }
}

/* latest merged from nodes' answers, against a reference: per key the entry of the highest
 * (order, then smallest value), none below the highest floor, sorted by key */
typedef struct ref {
    uint8_t k, v;
    uint64_t t, epoch, seq;
    char w;
} ref;

static int ord_less(const ref *a, const ref *b) {
    if (a->t != b->t) return a->t < b->t;
    if (a->w != b->w) return a->w < b->w;
    if (a->epoch != b->epoch) return a->epoch < b->epoch;
    return a->seq < b->seq;
}

static void latest_model(int rounds) {
    for (int r = 0; r < rounds; r++) {
        size_t nodes = 1 + below(3);
        jdoc docs[3];
        ref all[3][6];
        size_t cnt[3];
        uint64_t floor = 0;
        for (size_t a = 0; a < nodes; a++) {
            buf b = {0};
            uint64_t f = below(3);
            if (f > floor) floor = f;
            cnt[a] = below(6);
            buf_str(&b, "{\"op\":\"latest\",\"entries\":[");
            for (size_t i = 0; i < cnt[a]; i++) {
                ref *x = &all[a][i];
                *x = (ref){(uint8_t)below(4), (uint8_t)below(3), below(3), below(4), below(3), (char)('a' + below(2))};
                char e[64];
                snprintf(e, sizeof e, "%s[[%u],[%u]]", i ? "," : "", x->k, x->v);
                buf_str(&b, e);
            }
            buf_str(&b, "],\"order\":[");
            for (size_t i = 0; i < cnt[a]; i++) {
                ref *x = &all[a][i];
                char e[96];
                snprintf(e, sizeof e, "%s[%" PRIu64 ",\"%c\",%" PRIu64 ",%" PRIu64 "]", i ? "," : "", x->t, x->w,
                         x->epoch, x->seq);
                buf_str(&b, e);
            }
            char e[48];
            snprintf(e, sizeof e, "],\"floor\":%" PRIu64 "}", f);
            buf_str(&b, e);
            REQUIRE(json_parse((const char *)b.p, b.len, &docs[a]));
            buf_free(&b);
        }
        l0_entries got = {0};
        REQUIRE(latest_merge(docs, nodes, &got) == L0_OK);
        /* the reference */
        ref best[4];
        bool has[4] = {0};
        for (size_t a = 0; a < nodes; a++)
            for (size_t i = 0; i < cnt[a]; i++) {
                ref *x = &all[a][i];
                if (x->epoch < floor) continue;
                ref *b = &best[x->k];
                if (!has[x->k] || ord_less(b, x) || (!ord_less(x, b) && x->v < b->v)) *b = *x, has[x->k] = true;
            }
        size_t k = 0;
        for (uint8_t key = 0; key < 4; key++) {
            if (!has[key]) continue;
            CHECK(k < got.n && got.e[k].key_len == 1 && got.e[k].key[0] == key && got.e[k].value_len == 1 &&
                  got.e[k].value[0] == best[key].v);
            k++;
        }
        CHECK(k == got.n);
        l0_entries_free(&got);
        for (size_t a = 0; a < nodes; a++) json_free(&docs[a]);
    }
}

/* What a node that logged the N events of a log so answers a time with (`Store::cursor_at`, and the
 * gap named with it): its position; the first sequence it lacks if it lacks the one
 * before; and where it is up to there, if retention took the one before that. */
enum { LACKS, BEFORE, AFTER, GONE, N = 5 };
static void start_answer(const int *node, start_said *said) {
    uint64_t pos = 0;
    for (uint64_t i = 0; i < N; i++)
        if (node[i] != LACKS) pos = i + 1;
    if (!pos) return;
    for (uint64_t i = N; i-- > 0;)
        if (node[i] == AFTER) pos = i;
    REQUIRE(l0_cursor_set(&said->at, "w", 1, pos) == L0_OK);
    uint64_t to = pos;
    for (uint64_t i = 0; i < pos && node[pos - 1] == LACKS; i++)
        if (node[i] == LACKS) {
            REQUIRE(l0_cursor_set(&said->gaps, "w", 1, to = i) == L0_OK);
            break;
        }
    if (to && node[to - 1] == GONE) REQUIRE(l0_cursor_set(&said->taken, "w", 1, to) == L0_OK);
}

/* Why (SkipsNone and StartsAtTime of crates/models/src/start_time.rs, at the code): whatever two of
 * three nodes hold of a log, and whenever they logged it, a start skips no event on two nodes
 * (acknowledged) that may have been sent since (no node logged it, or a later one of its writer's,
 * before that time) and that retention did not take on one of the two, and reads none older that two
 * logged before it, if both nodes asked took theirs in order and hold the last. And (rule held) a gap
 * that every node names, which retention made and nothing fills, is not where a reader starts. */
static void start_model(int rounds) {
    for (int r = 0; r < rounds; r++) {
        int nodes[3][N];
        start_said said[2] = {{{0}}};
        l0_cursor got = {0};
        bool in_order = true;
        for (int n = 0; n < 3; n++) {
            bool had = true;
            int last = BEFORE, trim = (int)below(N + 1); /* (retention took what it held of its first few) */
            for (int i = 0; i < N; i++) {
                int *x = &nodes[n][i];
                *x = (int)below(3);
                if (i < trim && *x != LACKS) *x = GONE;
                bool older = *x == BEFORE || *x == GONE;
                if (n < 2 && !had && older) in_order = false;
                had = had && older;
                if (had) last = *x;
            }
            if (n < 2 && last != BEFORE) in_order = false; /* (it does not hold the last) */
            if (n < 2) start_answer(nodes[n], &said[n]);
        }
        REQUIRE(start_at(said, 2, &got) == L0_OK);
        uint64_t start = 0;
        l0_cursor_get(&got, "w", 1, &start);
        uint64_t sent_before = 0; /* (how many at least) */
        for (int n = 0; n < 3; n++)
            for (uint64_t i = 0; i < N; i++)
                if (nodes[n][i] == BEFORE && i >= sent_before) sent_before = i + 1;
        for (uint64_t i = 0; i < N; i++) {
            int before = 0, held = 0;
            for (int n = 0; n < 3; n++) before += nodes[n][i] == BEFORE, held += nodes[n][i] != LACKS;
            int a = nodes[0][i], b = nodes[1][i];
            bool taken = (a == GONE || b == GONE) && (a == GONE || a == LACKS) && (b == GONE || b == LACKS);
            if (i < start) CHECK(held < 2 || taken || i < sent_before);
            else CHECK(!in_order || before < 2);
        }
        for (int n = 0; n < 2; n++) start_clear(&said[n]);
        cursor_clear(&got);
    }
    start_said said[2] = {{{0}}};
    l0_cursor got = {0};
    for (int n = 0; n < 2; n++) {
        REQUIRE(l0_cursor_set(&said[n].at, "w", 1, n ? 60 : 50) == L0_OK);
        REQUIRE(l0_cursor_set(&said[n].gaps, "w", 1, 0) == L0_OK);
    }
    uint64_t start;
    CHECK(start_at(said, 2, &got) == L0_OK && l0_cursor_get(&got, "w", 1, &start) && start == 50);
    for (int n = 0; n < 2; n++) start_clear(&said[n]);
    cursor_clear(&got);
}

/* Why: a node refuses a batch of an epoch below its writer's newest there (ack Rejected). A
 * producer's epoch after a refusal is above its own and above the newest a node named, or the
 * node refuses it again; and at least the clock, so a later producer of the writer still fences
 * it; and no further than one of the three takes it (the CursorBound model in
 * crates/models/src/cursor.rs, NewestPlusOne, Fence). An owner's claim past a fence is held to the
 * same (OwnedClockAhead, past_fence). Saturates at UINT64_MAX, never wraps to an
 * epoch every node refuses. */
static void epoch_after_refusal(int rounds) {
    static const uint64_t edge[] = {0, 1, 2, UINT64_MAX / 2, UINT64_MAX - 2, UINT64_MAX - 1, UINT64_MAX};
    const size_t ne = sizeof edge / sizeof *edge;
    for (int r = 0; r < rounds; r++) {
        uint64_t now = below(3) ? next() : edge[below(ne)], old = below(3) ? next() : edge[below(ne)],
                 newest = below(3) ? next() : edge[below(ne)];
        if (below(4) == 0) newest = 0; /* (no node answered) */
        uint64_t e = next_epoch(now, old, newest);
        uint64_t o1 = old == UINT64_MAX ? old : old + 1, n1 = newest == UINT64_MAX ? newest : newest + 1;
        CHECK(e >= now);
        CHECK(e > old || old == UINT64_MAX);
        CHECK(e > newest || newest == UINT64_MAX);
        CHECK(e == now || e == o1 || e == n1);
    }
    /* (what each term alone takes it to) */
    CHECK(next_epoch(100, 5, 0) == 100);
    CHECK(next_epoch(100, 200, 0) == 201);
    CHECK(next_epoch(100, 5, 300) == 301);
    CHECK(next_epoch(0, UINT64_MAX, 0) == UINT64_MAX);
    CHECK(next_epoch(0, 0, UINT64_MAX) == UINT64_MAX);
}

static int64_t whole(const jval *v) {
    REQUIRE(v && v->t == J_NUM);
    return strtoll(v->s, NULL, 10); /* (a time may be before the clock's 0) */
}

/* Why: which moves are safe is the Follow model's to say (crates/models/src/follow.rs), and every
 * SDK takes the same steps: whom it asks and when, and when it moves, on the shared runs. */
static void asking_runs(void) {
    size_t n;
    char *text = slurp(L0_FIXTURES "/../conformance/follow.json", &n);
    jdoc d;
    REQUIRE(text && json_parse(text, n, &d) && d.root.n > 0);
    for (size_t r = 0; r < d.root.n; r++) {
        const jval *run = &d.root.kids[r], *steps = json_get(run, "steps");
        asking a;
        asking_init(&a, (size_t)whole(json_get(run, "nodes")), (size_t)whole(json_get(run, "home")));
        for (size_t k = 0; k < steps->n; k++) {
            const jval *s = &steps->kids[k], *late = json_get(s, "late"), *said = json_get(s, "said"),
                       *to = json_get(s, "to"), *wake = json_get(s, "wake");
            int64_t at = whole(json_get(s, "at"));
            bool ok = true;
            if (late) {
                const jval *ask = json_get(s, "ask");
                size_t who[2], m = asking_next(&a, at, whole(late), who);
                ok = m == ask->n;
                for (size_t i = 0; ok && i < m; i++) ok = (int64_t)who[i] == whole(&ask->kids[i]);
            }
            if (said) {
                follow_said x = {SAYS_NOTHING, 0};
                if (said->n == 3) {
                    x.leader = said->kids[1].t == J_NULL ? NOBODY : whole(&said->kids[1]);
                    x.term = (uint64_t)whole(&said->kids[2]);
                }
                asking_said(&a, (size_t)whole(&said->kids[0]), said->n > 1, x);
            }
            ok = ok && asking_to(&a, at) == (to ? whole(to) : -1);
            ok = ok && (!wake || asking_wake(&a, at) == whole(wake));
            ok = ok && asking_leaderless(&a) == (json_get(s, "leaderless") != NULL);
            if (!ok) fprintf(stderr, "%s, step %zu\n", json_str(json_get(run, "name")), k);
            CHECK(ok);
        }
    }
    json_free(&d);
    free(text);
}

/* Why: for any answers in any order, a home that answered in time that it follows a leader as new is
 * never left (Once), a move is to a leader another named in this round, and the rounds come no
 * faster than AGAIN and no slower than SELDOM. */
static void asking_model(int rounds) {
    for (int r = 0; r < rounds; r++) {
        size_t n = 2 + below(4), home = below(n);
        asking a;
        asking_init(&a, n, home);
        int64_t now = 0;
        for (int k = 0; k < 20; k++) {
            size_t who[2], m = asking_next(&a, now, 0, who);
            CHECK(m <= 2 && who[m - 1] != home && who[m - 1] < n);
            CHECK(a.round - now >= FOLLOW_AGAIN_MS && a.round - now <= FOLLOW_SELDOM_MS);
            int64_t named[8] = {-1, -1, -1, -1, -1, -1, -1, -1};
            while (now < a.round) {
                size_t i = who[below(m)];
                bool ok = below(4) > 0;
                follow_said s = {(int64_t)below(n + 2) - 2, below(3)};
                if (below(2) && (i != home || a.out)) {
                    asking_said(&a, i, ok, s);
                    if (i != home && ok && s.leader >= 0 && (int64_t)s.term > named[s.leader])
                        named[s.leader] = (int64_t)s.term;
                }
                int64_t to = asking_to(&a, now), wake = asking_wake(&a, now);
                if (to >= 0) {
                    CHECK((size_t)to != home && named[to] >= 0);
                    CHECK(a.asked >= 0 || a.at.leader < 0 || (int64_t)a.at.term < named[to]);
                    CHECK(a.asked < 0 || now >= a.asked + FOLLOW_ANSWERS_MS);
                }
                CHECK(wake > now && wake <= a.round);
                now += 1 + (int64_t)below(20);
                if (now > wake) now = wake;
            }
        }
    }
}

/* Why: a batch on its way to several nodes is stored if one says so, and refused only if no attempt
 * may have stored it (client/MC_hedge); against the answers it took till it was done. */
static void outcome_model(int rounds) {
    for (int r = 0; r < rounds; r++) {
        size_t lanes = 1 + below(4), order[4] = {0, 1, 2, 3};
        outcome o = {0};
        o.out = (uint8_t)((1u << lanes) - 1);
        bool stored = false, refused = false, unknown = false, was_home = false;
        for (size_t i = lanes; i-- > 1;) {
            size_t j = below(i + 1), t = order[i];
            order[i] = order[j], order[j] = t;
        }
        for (size_t i = 0; i < lanes; i++) {
            static const uint8_t says[] = {0x80, 0x81, 0x82, 0x84, 0x83, 0};
            size_t k = below(6);
            uint8_t ack[2] = {says[k], 2};
            bool was = o.done, home = order[i] == lanes - 1;
            outcome_take(&o, order[i], home, k == 5 ? NULL : ack, true);
            if (was) continue;
            stored = stored || k < 2;
            refused = refused || k == 2 || k == 3;
            unknown = unknown || k > 3;
            was_home = was_home || (home && k > 3);
            CHECK(o.done == (stored || i + 1 == lanes || (was_home && !refused)) || (refused && was_home));
            if (!o.done) continue;
            uint8_t status = o.ack[0] & 0x7f;
            CHECK(stored == (status <= 1));
            CHECK(stored || refused == (status == 2 || status == 4));
            CHECK(stored || o.doubt == (unknown || i + 1 < lanes));
        }
        CHECK(o.done && !o.out);
    }
}

/* Why: whatever a node answers, it is read as a node the client has, nobody, or nothing. */
static void whom_a_node_follows(void) {
    char *addrs[] = {"tcp://a:1", "tcp://b:1"};
    static const struct {
        const char *follows;
        int64_t leader;
        uint64_t term;
    } its[] = {{",\"follows\":{\"leader\":8,\"term\":3}", 1, 3},
               {",\"follows\":{\"leader\":7,\"term\":4}", 0, 4},
               {",\"follows\":{\"leader\":9,\"term\":3}", NOBODY, 3},
               {",\"follows\":{\"leader\":6,\"term\":3}", NOBODY, 3},
               {",\"follows\":{\"leader\":5,\"term\":3}", NOBODY, 3},
               {",\"follows\":{\"leader\":null,\"term\":18446744073709551615}", NOBODY, UINT64_MAX},
               {",\"follows\":{\"leader\":8,\"term\":-1}", SAYS_NOTHING, 0},
               {",\"follows\":{\"leader\":8}", SAYS_NOTHING, 0},
               {",\"follows\":null", SAYS_NOTHING, 0},
               {"", SAYS_NOTHING, 0}};
    for (size_t i = 0; i < sizeof its / sizeof *its; i++) {
        char text[300];
        jdoc d;
        snprintf(text, sizeof text,
                 "{\"op\":\"nodes\",\"nodes\":[{\"id\":7,\"addr\":\"\"},{\"id\":8,\"addr\":\"tcp://b:1\"},"
                 "{\"id\":9,\"addr\":\"tcp://c:1\"},3,{\"id\":6}]%s}", its[i].follows);
        REQUIRE(json_parse(text, strlen(text), &d));
        follow_said s = follows_of(&d, 0, addrs, 2);
        CHECK(s.leader == its[i].leader && (s.leader == SAYS_NOTHING || s.term == its[i].term));
        json_free(&d);
    }
    jdoc d;
    REQUIRE(json_parse("[]", 2, &d));
    CHECK(follows_of(&d, 0, addrs, 2).leader == SAYS_NOTHING);
    json_free(&d);
    /* (the stream asked of: an Append's, an AppendMany's first, none where it is cut) */
    uint8_t *b;
    size_t n;
    l0_event_in ev = {1, (const uint8_t *)"", 0, (const uint8_t *)"x", 1};
    REQUIRE(l0_batch_encode("a/b", "w", 1, 0, &ev, 1, L0_CODEC_NONE, &b, &n) == L0_OK);
    buf one = {0}, many = {0};
    buf_u8(&one, 2);
    buf_put(&one, b, n);
    buf_u32(&many, (uint32_t)one.len);
    buf_put(&many, one.p, one.len);
    char s[MAX_NAME + 1];
    stream_of(K_APPEND, one.p, one.len, s);
    CHECK(!strcmp(s, "a/b"));
    stream_of(K_APPEND_MANY, many.p, many.len, s);
    CHECK(!strcmp(s, "a/b"));
    for (size_t cut = 0; cut < 10; cut++) {
        stream_of(K_APPEND, one.p, cut, s);
        CHECK(!*s);
    }
    buf_free(&one);
    buf_free(&many);
    free(b);
}

int main(void) {
    const char *seed = getenv("L0_SEED");
    if (seed) rng = strtoull(seed, NULL, 0);
    printf("test_props: seed 0x%" PRIx64 "\n", rng);
    xxh3_reference();
    batch_round_trip(2000);
    batches_model(2000);
    json_round_trip(2000);
    lz4_blocks();
    latest_model(5000);
    start_model(20000);
    epoch_after_refusal(20000);
    asking_runs();
    asking_model(2000);
    outcome_model(20000);
    whom_a_node_follows();
    if (check_failed) return 1;
    printf("test_props: ok\n");
    return 0;
}
