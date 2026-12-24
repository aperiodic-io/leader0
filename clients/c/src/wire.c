/* Leader0's wire formats (leader0's crates/wire/src/proto.rs; the Go SDK's wire.go):
 *
 *   frame := u32 len | u8 kind | u64 req_id | body           (len covers kind..body)
 *   batch := "PCB3" | u16 len | stream | u16 len | writer | u64 epoch | u64 first_seq
 *          | u32 count | u64 ident | count * (u64 time | u16 key_len | u32 payload_len | key | payload)
 *          | u32 crc32c(everything before)
 *   PCZ4:  header as PCB3 | u32 raw_len | count * (u64 time | u16 key_len | u32 payload_len | key)
 *          | u32 block_len | lz4 block of every payload | u32 crc32c
 *   PCZ5:  PCZ4 with the block one zstd frame
 *   PCB2, PCZ2, PCZ3: the same with a u32 ident; PCB1: no keys and no ident.
 *
 * All integers are little-endian. Every length read is the sender's claim: it is checked
 * against the bytes there before anything is sized from it. */
#include "internal.h"

#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef LEADER0_ZSTD
#include <zstd.h>
#endif

#define TOMBSTONE 0xffffffffu /* PCB2: a dropped event */
#define DROPPED 0x80000000u   /* PCZ2..5: a dropped event's payload length flag */

/* ---- buffers ---- */

void buf_free(buf *b) {
    free(b->p);
    *b = (buf){0};
}

bool buf_reserve(buf *b, size_t more) {
    if (b->oom) return false;
    if (more <= b->cap - b->len) return true;
    if (more > SIZE_MAX / 2 - b->len) {
        b->oom = true;
        return false;
    }
    size_t cap = b->cap ? b->cap : 64;
    while (cap - b->len < more) cap *= 2;
    uint8_t *p = realloc(b->p, cap);
    if (!p) {
        b->oom = true;
        return false;
    }
    b->p = p;
    b->cap = cap;
    return true;
}

void buf_put(buf *b, const void *p, size_t n) {
    if (n == 0 || !buf_reserve(b, n)) return;
    memcpy(b->p + b->len, p, n);
    b->len += n;
}
void buf_u8(buf *b, uint8_t v) { buf_put(b, &v, 1); }
void buf_u16(buf *b, uint16_t v) {
    uint8_t x[2] = {(uint8_t)v, (uint8_t)(v >> 8)};
    buf_put(b, x, 2);
}
void buf_u32(buf *b, uint32_t v) {
    uint8_t x[4] = {(uint8_t)v, (uint8_t)(v >> 8), (uint8_t)(v >> 16), (uint8_t)(v >> 24)};
    buf_put(b, x, 4);
}
void buf_u64(buf *b, uint64_t v) {
    buf_u32(b, (uint32_t)v);
    buf_u32(b, (uint32_t)(v >> 32));
}
void buf_str(buf *b, const char *s) { buf_put(b, s, strlen(s)); }

void buf_json_str(buf *b, const char *s, size_t n) {
    static const char hex[] = "0123456789abcdef";
    buf_u8(b, '"');
    for (size_t i = 0; i < n; i++) {
        unsigned char ch = (unsigned char)s[i];
        switch (ch) {
        case '"': buf_str(b, "\\\""); break;
        case '\\': buf_str(b, "\\\\"); break;
        case '\b': buf_str(b, "\\b"); break;
        case '\f': buf_str(b, "\\f"); break;
        case '\n': buf_str(b, "\\n"); break;
        case '\r': buf_str(b, "\\r"); break;
        case '\t': buf_str(b, "\\t"); break;
        default:
            if (ch < 0x20) {
                char u[6] = {'\\', 'u', '0', '0', hex[ch >> 4], hex[ch & 15]};
                buf_put(b, u, 6);
            } else {
                buf_u8(b, ch);
            }
        }
    }
    buf_u8(b, '"');
}

void buf_json_u64(buf *b, uint64_t v) {
    char s[24];
    int n = snprintf(s, sizeof s, "%llu", (unsigned long long)v);
    buf_put(b, s, (size_t)n);
}

/* ---- CRC-32C (Castagnoli, reflected 0x82F63B78) ---- */

static const uint32_t crc_table[256] = {
0x00000000u, 0xf26b8303u, 0xe13b70f7u, 0x1350f3f4u, 0xc79a971fu, 0x35f1141cu,
0x26a1e7e8u, 0xd4ca64ebu, 0x8ad958cfu, 0x78b2dbccu, 0x6be22838u, 0x9989ab3bu,
0x4d43cfd0u, 0xbf284cd3u, 0xac78bf27u, 0x5e133c24u, 0x105ec76fu, 0xe235446cu,
0xf165b798u, 0x030e349bu, 0xd7c45070u, 0x25afd373u, 0x36ff2087u, 0xc494a384u,
0x9a879fa0u, 0x68ec1ca3u, 0x7bbcef57u, 0x89d76c54u, 0x5d1d08bfu, 0xaf768bbcu,
0xbc267848u, 0x4e4dfb4bu, 0x20bd8edeu, 0xd2d60dddu, 0xc186fe29u, 0x33ed7d2au,
0xe72719c1u, 0x154c9ac2u, 0x061c6936u, 0xf477ea35u, 0xaa64d611u, 0x580f5512u,
0x4b5fa6e6u, 0xb93425e5u, 0x6dfe410eu, 0x9f95c20du, 0x8cc531f9u, 0x7eaeb2fau,
0x30e349b1u, 0xc288cab2u, 0xd1d83946u, 0x23b3ba45u, 0xf779deaeu, 0x05125dadu,
0x1642ae59u, 0xe4292d5au, 0xba3a117eu, 0x4851927du, 0x5b016189u, 0xa96ae28au,
0x7da08661u, 0x8fcb0562u, 0x9c9bf696u, 0x6ef07595u, 0x417b1dbcu, 0xb3109ebfu,
0xa0406d4bu, 0x522bee48u, 0x86e18aa3u, 0x748a09a0u, 0x67dafa54u, 0x95b17957u,
0xcba24573u, 0x39c9c670u, 0x2a993584u, 0xd8f2b687u, 0x0c38d26cu, 0xfe53516fu,
0xed03a29bu, 0x1f682198u, 0x5125dad3u, 0xa34e59d0u, 0xb01eaa24u, 0x42752927u,
0x96bf4dccu, 0x64d4cecfu, 0x77843d3bu, 0x85efbe38u, 0xdbfc821cu, 0x2997011fu,
0x3ac7f2ebu, 0xc8ac71e8u, 0x1c661503u, 0xee0d9600u, 0xfd5d65f4u, 0x0f36e6f7u,
0x61c69362u, 0x93ad1061u, 0x80fde395u, 0x72966096u, 0xa65c047du, 0x5437877eu,
0x4767748au, 0xb50cf789u, 0xeb1fcbadu, 0x197448aeu, 0x0a24bb5au, 0xf84f3859u,
0x2c855cb2u, 0xdeeedfb1u, 0xcdbe2c45u, 0x3fd5af46u, 0x7198540du, 0x83f3d70eu,
0x90a324fau, 0x62c8a7f9u, 0xb602c312u, 0x44694011u, 0x5739b3e5u, 0xa55230e6u,
0xfb410cc2u, 0x092a8fc1u, 0x1a7a7c35u, 0xe811ff36u, 0x3cdb9bddu, 0xceb018deu,
0xdde0eb2au, 0x2f8b6829u, 0x82f63b78u, 0x709db87bu, 0x63cd4b8fu, 0x91a6c88cu,
0x456cac67u, 0xb7072f64u, 0xa457dc90u, 0x563c5f93u, 0x082f63b7u, 0xfa44e0b4u,
0xe9141340u, 0x1b7f9043u, 0xcfb5f4a8u, 0x3dde77abu, 0x2e8e845fu, 0xdce5075cu,
0x92a8fc17u, 0x60c37f14u, 0x73938ce0u, 0x81f80fe3u, 0x55326b08u, 0xa759e80bu,
0xb4091bffu, 0x466298fcu, 0x1871a4d8u, 0xea1a27dbu, 0xf94ad42fu, 0x0b21572cu,
0xdfeb33c7u, 0x2d80b0c4u, 0x3ed04330u, 0xccbbc033u, 0xa24bb5a6u, 0x502036a5u,
0x4370c551u, 0xb11b4652u, 0x65d122b9u, 0x97baa1bau, 0x84ea524eu, 0x7681d14du,
0x2892ed69u, 0xdaf96e6au, 0xc9a99d9eu, 0x3bc21e9du, 0xef087a76u, 0x1d63f975u,
0x0e330a81u, 0xfc588982u, 0xb21572c9u, 0x407ef1cau, 0x532e023eu, 0xa145813du,
0x758fe5d6u, 0x87e466d5u, 0x94b49521u, 0x66df1622u, 0x38cc2a06u, 0xcaa7a905u,
0xd9f75af1u, 0x2b9cd9f2u, 0xff56bd19u, 0x0d3d3e1au, 0x1e6dcdeeu, 0xec064eedu,
0xc38d26c4u, 0x31e6a5c7u, 0x22b65633u, 0xd0ddd530u, 0x0417b1dbu, 0xf67c32d8u,
0xe52cc12cu, 0x1747422fu, 0x49547e0bu, 0xbb3ffd08u, 0xa86f0efcu, 0x5a048dffu,
0x8ecee914u, 0x7ca56a17u, 0x6ff599e3u, 0x9d9e1ae0u, 0xd3d3e1abu, 0x21b862a8u,
0x32e8915cu, 0xc083125fu, 0x144976b4u, 0xe622f5b7u, 0xf5720643u, 0x07198540u,
0x590ab964u, 0xab613a67u, 0xb831c993u, 0x4a5a4a90u, 0x9e902e7bu, 0x6cfbad78u,
0x7fab5e8cu, 0x8dc0dd8fu, 0xe330a81au, 0x115b2b19u, 0x020bd8edu, 0xf0605beeu,
0x24aa3f05u, 0xd6c1bc06u, 0xc5914ff2u, 0x37faccf1u, 0x69e9f0d5u, 0x9b8273d6u,
0x88d28022u, 0x7ab90321u, 0xae7367cau, 0x5c18e4c9u, 0x4f48173du, 0xbd23943eu,
0xf36e6f75u, 0x0105ec76u, 0x12551f82u, 0xe03e9c81u, 0x34f4f86au, 0xc69f7b69u,
0xd5cf889du, 0x27a40b9eu, 0x79b737bau, 0x8bdcb4b9u, 0x988c474du, 0x6ae7c44eu,
0xbe2da0a5u, 0x4c4623a6u, 0x5f16d052u, 0xad7d5351u
};

uint32_t crc32c(const uint8_t *p, size_t n) {
    uint32_t c = 0xffffffffu;
    for (size_t i = 0; i < n; i++) c = crc_table[(c ^ p[i]) & 0xff] ^ (c >> 8);
    return c ^ 0xffffffffu;
}

/* ---- frames ---- */

void frame_encode(buf *b, uint8_t kind, uint64_t id, const uint8_t *body, size_t n) {
    buf_u32(b, (uint32_t)(9 + n));
    buf_u8(b, kind);
    buf_u64(b, id);
    buf_put(b, body, n);
}

l0_status frame_header(const uint8_t h[13], uint8_t *kind, uint64_t *id, uint32_t *body_len) {
    uint32_t n = rd32(h);
    if (n < 9 || n > MAX_FRAME_BYTES) return L0_PROTOCOL;
    *kind = h[4];
    *id = rd64(h + 5);
    *body_len = n - 9;
    return L0_OK;
}

size_t ack_len(const uint8_t *b, size_t n) {
    if (n < 8 || (b[0] & ~ACK_BY_ID) > 4) return 0;
    if (!(b[0] & ACK_BY_ID)) return n >= 10 ? 10 : 0;
    size_t end = 8 + 4 * ((size_t)b[6] | (size_t)b[7] << 8);
    if (end > n) return 0;
    for (size_t at = 12; at < end; at += 4)
        if (rd32(b + at - 4) >= rd32(b + at)) return 0;
    return end;
}

bool acks_split(const uint8_t *body, size_t len, size_t n) {
    size_t at = 0, l;
    for (; n && (l = ack_len(body + at, len - at)); n--) at += l;
    return n == 0 && at == len;
}

/* ---- LZ4 block ---- */

bool lz4_decode(const uint8_t *src, size_t n, uint8_t *out, size_t out_len) {
    size_t ip = 0, op = 0;
    if (n == 0) return out_len == 0;
    for (;;) {
        if (ip >= n) return false;
        uint8_t token = src[ip++];
        size_t lit = token >> 4;
        if (lit == 15) {
            uint8_t x;
            do {
                if (ip >= n) return false;
                x = src[ip++];
                lit += x;
                if (lit > out_len) return false;
            } while (x == 255);
        }
        if (lit > n - ip || lit > out_len - op) return false;
        memcpy(out + op, src + ip, lit);
        ip += lit;
        op += lit;
        if (ip == n) break; /* the last sequence: literals alone */
        if (n - ip < 2) return false;
        size_t off = rd16(src + ip);
        ip += 2;
        if (off == 0 || off > op) return false;
        size_t ml = token & 15;
        if (ml == 15) {
            uint8_t x;
            do {
                if (ip >= n) return false;
                x = src[ip++];
                ml += x;
                if (ml > out_len) return false;
            } while (x == 255);
        }
        ml += 4;
        if (ml > out_len - op) return false;
        for (size_t i = 0; i < ml; i++, op++) out[op] = out[op - off]; /* (may overlap) */
    }
    return op == out_len;
}

/* ---- events: built with offsets into one block of bytes, pointers fixed once it is whole ---- */

typedef struct evb {
    l0_event *ev;
    size_t n, cap;
    buf mem;
} evb;

static size_t evb_bytes(evb *e, const void *p, size_t n, bool nul) {
    size_t at = e->mem.len;
    buf_put(&e->mem, p, n);
    if (nul) buf_u8(&e->mem, 0);
    return at;
}

static bool evb_push(evb *e, size_t stream, size_t writer, uint64_t epoch, uint64_t seq, uint64_t t,
                     const uint8_t *key, size_t kl, const uint8_t *pl, size_t pn) {
    if (e->n == e->cap) {
        size_t cap = e->cap ? 2 * e->cap : 16;
        l0_event *v = realloc(e->ev, cap * sizeof *v);
        if (!v) return false;
        e->ev = v;
        e->cap = cap;
    }
    size_t k = evb_bytes(e, key, kl, false), p = evb_bytes(e, pl, pn, false);
    e->ev[e->n++] = (l0_event){(const char *)(uintptr_t)stream, (const char *)(uintptr_t)writer, epoch,
                               seq, t, (const uint8_t *)(uintptr_t)k, kl, (const uint8_t *)(uintptr_t)p, pn};
    return !e->mem.oom;
}

static void evb_free(evb *e) {
    free(e->ev);
    buf_free(&e->mem);
}

/* the events, their offsets made pointers, into out (what it held freed) */
static l0_status evb_finish(evb *e, l0_events *out) {
    if (e->mem.oom) {
        evb_free(e);
        return L0_NOMEM;
    }
    l0_events_free(out);
    const uint8_t *base = e->mem.p;
    for (size_t i = 0; i < e->n; i++) {
        l0_event *v = &e->ev[i];
        v->stream = (const char *)base + (uintptr_t)v->stream;
        v->writer = (const char *)base + (uintptr_t)v->writer;
        v->key = base + (uintptr_t)v->key;
        v->payload = base + (uintptr_t)v->payload;
    }
    out->ev = e->ev;
    out->n = e->n;
    out->mem_ = e->mem.p;
    return L0_OK;
}

void l0_events_free(l0_events *e) {
    if (!e) return;
    free(e->ev);
    free(e->mem_);
    *e = (l0_events){0};
}

/* ---- batches ---- */

typedef struct rd {
    const uint8_t *p;
    size_t n;
    bool err;
} rd;

static const uint8_t *take(rd *r, size_t n) {
    static const uint8_t zeros[8];
    if (r->err || r->n < n) {
        r->err = true;
        return n <= sizeof zeros ? zeros : NULL;
    }
    const uint8_t *v = r->p;
    r->p += n;
    r->n -= n;
    return v;
}
static uint16_t take16(rd *r) { return rd16(take(r, 2)); }
static uint32_t take32(rd *r) { return rd32(take(r, 4)); }
static uint64_t take64(rd *r) { return rd64(take(r, 8)); }

typedef struct hdr {
    const uint8_t *stream, *writer;
    size_t slen, wlen;
    uint64_t epoch, first;
    uint32_t count;
} hdr;

#ifdef LEADER0_ZSTD
/* one standard zstd frame that says it holds raw_len bytes, and nothing else, as the nodes and
 * the other SDKs take: no skippable or legacy frame, no second frame, none without its length */
static bool unzstd(const uint8_t *src, size_t n, uint8_t *out, size_t raw_len) {
    if (n < 4 || rd32(src) != 0xFD2FB528u) return false;
    unsigned long long fcs = ZSTD_getFrameContentSize(src, n);
    if (fcs == ZSTD_CONTENTSIZE_UNKNOWN || fcs == ZSTD_CONTENTSIZE_ERROR || fcs != raw_len) return false;
    size_t whole = ZSTD_findFrameCompressedSize(src, n);
    if (ZSTD_isError(whole) || whole != n) return false;
    size_t got = ZSTD_decompress(out, raw_len, src, n);
    return !ZSTD_isError(got) && got == raw_len;
}
#endif

/* Reads batch b: its header into h, and its events not dropped and at or past `pos`'s position
 * of its log (NULL: all) appended to e. */
static l0_status batch_read(const uint8_t *b, size_t len, hdr *h, evb *e, const l0_cursor *pos) {
    size_t sidx = 0, widx = 0;
    if (len < 32 || len > MAX_BATCH_BYTES) return L0_PROTOCOL;
    size_t bl = len - 4;
    if (crc32c(b, bl) != rd32(b + bl)) return L0_PROTOCOL;
    const char *m = (const char *)b;
    bool v1 = memcmp(m, "PCB1", 4) == 0;
    bool zst = memcmp(m, "PCZ3", 4) == 0 || memcmp(m, "PCZ5", 4) == 0;
    bool z = zst || memcmp(m, "PCZ2", 4) == 0 || memcmp(m, "PCZ4", 4) == 0;
    bool wide = memcmp(m, "PCB3", 4) == 0 || memcmp(m, "PCZ4", 4) == 0 || memcmp(m, "PCZ5", 4) == 0;
    if (!v1 && !z && !wide && memcmp(m, "PCB2", 4) != 0) return L0_PROTOCOL;
    rd r = {b + 4, bl - 4, false};
    h->slen = take16(&r);
    h->stream = take(&r, h->slen);
    h->wlen = take16(&r);
    h->writer = take(&r, h->wlen);
    h->epoch = take64(&r);
    h->first = take64(&r);
    h->count = take32(&r);
    if (wide)
        (void)take64(&r); /* ident */
    else if (!v1)
        (void)take32(&r);
    /* (refused before anything is sized from count) */
    if (r.err || h->slen == 0 || h->wlen == 0 || h->slen > MAX_NAME || h->wlen > MAX_NAME ||
        h->count == 0 || h->count > MAX_EVENTS || h->first + h->count < h->first)
        return L0_PROTOCOL;
    uint64_t from = 0;
    if (pos) {
        char w[MAX_NAME + 1];
        memcpy(w, h->writer, h->wlen);
        w[h->wlen] = 0;
        centry *c = cursor_find(pos, w, h->wlen, h->epoch);
        from = c ? c->seq : 0;
    }
    if (e) {
        sidx = evb_bytes(e, h->stream, h->slen, true);
        widx = evb_bytes(e, h->writer, h->wlen, true);
    }
    if (!z) {
        for (uint32_t i = 0; i < h->count; i++) {
            uint64_t t = take64(&r);
            size_t k = v1 ? 0 : take16(&r);
            uint32_t n = take32(&r);
            if (r.err) return L0_PROTOCOL;
            if (n == TOMBSTONE && !v1) continue;
            const uint8_t *key = take(&r, k), *pl = take(&r, n);
            if (r.err) return L0_PROTOCOL;
            if (e && h->first + i >= from &&
                !evb_push(e, sidx, widx, h->epoch, h->first + i, t, key, k, pl, n))
                return L0_NOMEM;
        }
        return r.n == 0 ? L0_OK : L0_PROTOCOL;
    }
    uint32_t raw_len = take32(&r);
    typedef struct col {
        uint64_t t;
        const uint8_t *key;
        uint16_t k;
        uint32_t n;
        bool dropped;
    } col;
    col *cols = malloc(h->count * sizeof *cols);
    if (!cols) return L0_NOMEM;
    uint64_t sum = 0;
    for (uint32_t i = 0; i < h->count; i++) {
        col *c = &cols[i];
        c->t = take64(&r);
        c->k = take16(&r);
        uint32_t n = take32(&r);
        c->key = take(&r, c->k);
        c->n = n & ~DROPPED;
        c->dropped = (n & DROPPED) != 0;
        sum += c->n;
    }
    uint32_t block_len = take32(&r);
    l0_status st = L0_PROTOCOL;
    uint8_t *raw = NULL;
    if (r.err || sum != raw_len || raw_len > 4u * MAX_BATCH_BYTES || block_len != r.n) goto out;
    raw = malloc(raw_len ? raw_len : 1);
    if (!raw) {
        st = L0_NOMEM;
        goto out;
    }
    if (zst) {
#ifdef LEADER0_ZSTD
        if (!unzstd(r.p, r.n, raw, raw_len)) goto out;
#else
        st = L0_UNSUPPORTED;
        goto out;
#endif
    } else if (!lz4_decode(r.p, r.n, raw, raw_len)) {
        goto out;
    }
    st = L0_OK;
    size_t at = 0;
    for (uint32_t i = 0; i < h->count && e; i++) {
        col *c = &cols[i];
        if (!c->dropped && h->first + i >= from &&
            !evb_push(e, sidx, widx, h->epoch, h->first + i, c->t, c->key, c->k, raw + at, c->n)) {
            st = L0_NOMEM;
            break;
        }
        at += c->n;
    }
out:
    free(raw);
    free(cols);
    return st;
}

l0_status l0_batch_decode(const uint8_t *b, size_t len, l0_batch *out) {
    hdr h;
    evb e = {0};
    memset(out, 0, sizeof *out);
    if (!b) return L0_INVALID;
    l0_status st = batch_read(b, len, &h, &e, NULL);
    if (st != L0_OK) {
        evb_free(&e);
        return st;
    }
    memcpy(out->stream, h.stream, h.slen);
    memcpy(out->writer, h.writer, h.wlen);
    out->epoch = h.epoch;
    out->first_seq = h.first;
    out->count = h.count;
    return evb_finish(&e, &out->events);
}

void l0_batch_free(l0_batch *b) {
    if (b) l0_events_free(&b->events);
}

static bool name_ok(const char *s) { return s && s[0] && strlen(s) <= MAX_NAME; }

l0_status l0_batch_encode(const char *stream, const char *writer, uint64_t epoch, uint64_t first_seq,
                          const l0_event_in *ev, size_t n, l0_codec codec, uint8_t **out, size_t *len) {
    *out = NULL;
    *len = 0;
    if (n == 0 || n > MAX_EVENTS || !ev || !name_ok(stream) || !name_ok(writer) ||
        first_seq + n < first_seq)
        return L0_INVALID;
    if (codec != L0_CODEC_NONE && codec != L0_CODEC_ZSTD) return L0_INVALID;
#ifndef LEADER0_ZSTD
    if (codec == L0_CODEC_ZSTD) return L0_UNSUPPORTED;
#endif
    bool z = codec == L0_CODEC_ZSTD;
    size_t payloads = 0;
    for (size_t i = 0; i < n; i++) {
        if (ev[i].key_len > MAX_KEY || ev[i].payload_len >= DROPPED || (ev[i].key_len && !ev[i].key) ||
            (ev[i].payload_len && !ev[i].payload))
            return L0_INVALID;
        payloads += ev[i].payload_len;
        if (payloads > MAX_BATCH_BYTES * 4u) return L0_INVALID;
    }
    buf b = {0}, raw = {0};
    uint8_t *block = NULL;
    size_t block_len = 0;
#ifdef LEADER0_ZSTD
    if (z) {
        for (size_t i = 0; i < n; i++) buf_put(&raw, ev[i].payload, ev[i].payload_len);
        if (raw.oom) goto nomem;
        size_t cap = ZSTD_compressBound(payloads);
        block = malloc(cap);
        if (!block) goto nomem;
        block_len = ZSTD_compress(block, cap, raw.p ? raw.p : (const uint8_t *)"", payloads, 3);
        if (ZSTD_isError(block_len)) goto nomem;
    }
#endif
    buf_str(&b, z ? "PCZ5" : "PCB3");
    buf_u16(&b, (uint16_t)strlen(stream));
    buf_str(&b, stream);
    buf_u16(&b, (uint16_t)strlen(writer));
    buf_str(&b, writer);
    buf_u64(&b, epoch);
    buf_u64(&b, first_seq);
    buf_u32(&b, (uint32_t)n);
    buf_u64(&b, 0); /* ident 0: the batch is its own identity */
    if (z) buf_u32(&b, (uint32_t)payloads);
    for (size_t i = 0; i < n; i++) {
        buf_u64(&b, ev[i].time_us);
        buf_u16(&b, (uint16_t)ev[i].key_len);
        buf_u32(&b, (uint32_t)ev[i].payload_len);
        buf_put(&b, ev[i].key, ev[i].key_len);
        if (!z) buf_put(&b, ev[i].payload, ev[i].payload_len);
    }
    if (z) {
        buf_u32(&b, (uint32_t)block_len);
        buf_put(&b, block, block_len);
    }
    if (b.oom) goto nomem;
    if (b.len + 4 > MAX_BATCH_BYTES) {
        buf_free(&b);
        buf_free(&raw);
        free(block);
        return L0_INVALID;
    }
    buf_u32(&b, crc32c(b.p, b.len));
    if (b.oom) goto nomem;
    buf_free(&raw);
    free(block);
    *out = b.p;
    *len = b.len;
    return L0_OK;
nomem:
    buf_free(&b);
    buf_free(&raw);
    free(block);
    return L0_NOMEM;
}

l0_status batches_take(const uint8_t *body, size_t n, bool timed, l0_cursor *skip, l0_events *out,
                       size_t *batches) {
    *batches = 0;
    if (timed) {
        /* u32 count | count * u64 time | the batches, one for each time and nothing after */
        if (n < 4) return L0_PROTOCOL;
        uint64_t times = rd32(body);
        if (times > (n - 4) / 8) return L0_PROTOCOL;
        size_t at = 4 + 8 * (size_t)times;
        for (uint64_t i = 0; i < times; i++) {
            if (n - at < 4 || rd32(body + at) > n - at - 4) return L0_PROTOCOL;
            at += 4 + (size_t)rd32(body + at);
        }
        if (at != n) return L0_PROTOCOL;
        body += 4 + 8 * (size_t)times;
        n -= 4 + 8 * (size_t)times;
    }
    evb e = {0};
    l0_status st = L0_OK;
    /* (positions are moved once every batch read: a damaged answer moves nothing) */
    l0_cursor next = {0};
    for (size_t i = 0; i < skip->n; i++)
        if ((st = l0_cursor_set(&next, skip->e[i].writer, skip->e[i].epoch, skip->e[i].seq))) goto out;
    while (n >= 4) {
        uint32_t len = rd32(body);
        if (n - 4 < len) {
            st = L0_PROTOCOL;
            goto out;
        }
        hdr h;
        if ((st = batch_read(body + 4, len, &h, &e, &next))) goto out;
        char w[MAX_NAME + 1];
        memcpy(w, h.writer, h.wlen);
        w[h.wlen] = 0;
        centry *c = cursor_find(&next, w, h.wlen, h.epoch);
        uint64_t end = h.first + h.count;
        if (!c || end > c->seq)
            if ((st = l0_cursor_set(&next, w, h.epoch, end))) goto out;
        ++*batches;
        body += 4 + len;
        n -= 4 + len;
    }
    if (n != 0) st = L0_PROTOCOL;
out:
    if (st == L0_OK) st = evb_finish(&e, out);
    else evb_free(&e);
    if (st == L0_OK) {
        cursor_clear(skip);
        *skip = next;
    } else {
        cursor_clear(&next);
        *batches = 0;
    }
    return st;
}

/* ---- cursors ---- */

l0_cursor *l0_cursor_new(void) { return calloc(1, sizeof(l0_cursor)); }

void cursor_clear(l0_cursor *c) {
    for (size_t i = 0; i < c->n; i++) free(c->e[i].writer);
    free(c->e);
    *c = (l0_cursor){0};
}

void l0_cursor_free(l0_cursor *c) {
    if (!c) return;
    cursor_clear(c);
    free(c);
}

l0_cursor *l0_cursor_clone(const l0_cursor *c) {
    l0_cursor *d = l0_cursor_new();
    for (size_t i = 0; d && c && i < c->n; i++)
        if (l0_cursor_set(d, c->e[i].writer, c->e[i].epoch, c->e[i].seq)) {
            l0_cursor_free(d);
            return NULL;
        }
    return d;
}

size_t l0_cursor_len(const l0_cursor *c) { return c ? c->n : 0; }

void l0_cursor_entry(const l0_cursor *c, size_t i, const char **writer, uint64_t *epoch, uint64_t *seq) {
    *writer = c->e[i].writer;
    *epoch = c->e[i].epoch;
    *seq = c->e[i].seq;
}

/* Limitation: a linear scan, a map past a few hundred writer logs a cursor if one shows in a profile */
centry *cursor_find(const l0_cursor *c, const char *writer, size_t wlen, uint64_t epoch) {
    for (size_t i = 0; i < c->n; i++)
        if (c->e[i].epoch == epoch && strlen(c->e[i].writer) == wlen && memcmp(c->e[i].writer, writer, wlen) == 0)
            return &c->e[i];
    return NULL;
}

int l0_cursor_get(const l0_cursor *c, const char *writer, uint64_t epoch, uint64_t *seq) {
    centry *e = c && writer ? cursor_find(c, writer, strlen(writer), epoch) : NULL;
    *seq = e ? e->seq : 0;
    return e != NULL;
}

l0_status l0_cursor_set(l0_cursor *c, const char *writer, uint64_t epoch, uint64_t seq) {
    if (!c || !name_ok(writer)) return L0_INVALID;
    centry *e = cursor_find(c, writer, strlen(writer), epoch);
    if (e) {
        e->seq = seq;
        return L0_OK;
    }
    if (c->n == c->cap) {
        size_t cap = c->cap ? 2 * c->cap : 4;
        centry *v = realloc(c->e, cap * sizeof *v);
        if (!v) return L0_NOMEM;
        c->e = v;
        c->cap = cap;
    }
    char *w = strdup(writer);
    if (!w) return L0_NOMEM;
    c->e[c->n++] = (centry){w, epoch, seq};
    return L0_OK;
}

void cursor_json(buf *b, const l0_cursor *c) {
    buf_u8(b, '[');
    for (size_t i = 0; c && i < c->n; i++) {
        if (i) buf_u8(b, ',');
        buf_u8(b, '[');
        buf_json_str(b, c->e[i].writer, strlen(c->e[i].writer));
        buf_u8(b, ',');
        buf_json_u64(b, c->e[i].epoch);
        buf_u8(b, ',');
        buf_json_u64(b, c->e[i].seq);
        buf_u8(b, ']');
    }
    buf_u8(b, ']');
}

bool cursor_from_json(const jval *v, l0_cursor *out) {
    if (!v || v->t != J_ARR) return false;
    for (size_t i = 0; i < v->n; i++) {
        const jval *e = &v->kids[i];
        uint64_t epoch, seq;
        const char *w;
        if (e->t != J_ARR || e->n != 3 || !(w = json_str(&e->kids[0])) || !json_u64(&e->kids[1], &epoch) ||
            !json_u64(&e->kids[2], &seq) || l0_cursor_set(out, w, epoch, seq) != L0_OK)
            return false;
    }
    return true;
}

/* moves log (w, epoch) of `c` on to `seq`, if it is not past it */
static l0_status cursor_raise(l0_cursor *c, const centry *log, uint64_t seq) {
    centry *e = cursor_find(c, log->writer, strlen(log->writer), log->epoch);
    if (e && e->seq >= seq) return L0_OK;
    return l0_cursor_set(c, log->writer, log->epoch, seq);
}

void start_clear(start_said *s) {
    cursor_clear(&s->at);
    cursor_clear(&s->gaps);
    cursor_clear(&s->taken);
}

/* The start from n nodes' answers to a time (Rust's `start_at`, the StartTime model in
 * crates/models/src/start_time.rs). Per writer log the furthest a node vouches for: all up to its
 * position was sent before that time, or up to the first of the gap that ends there (rules
 * `furthest`, `gaps`); nothing, if retention took the batch before it, logged whenever (rule
 * `taken`). But no less than the least position answered, which an acknowledged batch logged since is
 * at or past, on the node asked that holds it (rule `held`: a gap retention made everywhere never
 * fills). Into `out`, empty. */
l0_status start_at(const start_said *said, size_t n, l0_cursor *out) {
    l0_status st = L0_OK;
    for (size_t a = 0; a < n; a++)
        for (size_t i = 0; !st && i < said[a].at.n; i++) {
            const centry *log = &said[a].at.e[i];
            size_t wlen = strlen(log->writer);
            uint64_t least = log->seq;
            for (size_t b = 0; b < n; b++) {
                const centry *o = cursor_find(&said[b].at, log->writer, wlen, log->epoch);
                if (o && o->seq < least) least = o->seq;
            }
            const centry *gap = cursor_find(&said[a].gaps, log->writer, wlen, log->epoch);
            uint64_t vouched = gap && gap->seq < log->seq ? gap->seq : log->seq;
            if (cursor_find(&said[a].taken, log->writer, wlen, log->epoch)) vouched = 0;
            st = cursor_raise(out, log, vouched > least ? vouched : least);
        }
    return st;
}

/* ---- control requests ---- */

void ctl_op(buf *b, const char *name) {
    buf_str(b, "{\"op\":");
    buf_json_str(b, name, strlen(name));
}
void ctl_str(buf *b, const char *k, const char *v) {
    buf_str(b, ",\"");
    buf_str(b, k);
    buf_str(b, "\":");
    buf_json_str(b, v, strlen(v));
}
void ctl_u64(buf *b, const char *k, uint64_t v) {
    buf_str(b, ",\"");
    buf_str(b, k);
    buf_str(b, "\":");
    buf_json_u64(b, v);
}

void ctl_hello(buf *b, const char *token) {
    buf_str(b, "{\"token\":");
    buf_json_str(b, token, strlen(token));
    buf_str(b, ",\"node_id\":null,\"protocol\":");
    buf_json_u64(b, PEER_PROTOCOL);
    buf_u8(b, '}');
}

void ctl_stream(buf *b, const char *name, const char *stream) {
    ctl_op(b, name);
    ctl_str(b, "stream", stream);
    buf_u8(b, '}');
}

void ctl_cursor_at(buf *b, const char *stream, uint64_t time_ms) {
    ctl_op(b, "cursor_at");
    ctl_str(b, "stream", stream);
    ctl_u64(b, "time_ms", time_ms);
    buf_u8(b, '}');
}

void ctl_position(buf *b, const char *group, const char *stream) {
    ctl_op(b, "position");
    ctl_str(b, "group", group);
    ctl_str(b, "stream", stream);
    buf_u8(b, '}');
}

void ctl_commit(buf *b, const char *group, const char *stream, const l0_cursor *c, uint64_t generation) {
    ctl_op(b, "commit");
    ctl_str(b, "group", group);
    ctl_str(b, "stream", stream);
    buf_str(b, ",\"cursor\":");
    cursor_json(b, c);
    if (generation) ctl_u64(b, "generation", generation);
    buf_u8(b, '}');
}

void ctl_read_cursor(buf *b, const char *stream, const l0_cursor *c, uint32_t max_bytes, bool times) {
    ctl_op(b, "read_cursor");
    ctl_str(b, "stream", stream);
    buf_str(b, ",\"cursor\":");
    cursor_json(b, c);
    ctl_u64(b, "max_bytes", max_bytes);
    if (times) buf_str(b, ",\"times\":true");
    buf_u8(b, '}');
}

void ctl_streams(buf *b, const char *prefix, const char *after, uint32_t limit) {
    ctl_op(b, "streams");
    ctl_str(b, "prefix", prefix);
    ctl_str(b, "after", after);
    ctl_u64(b, "limit", limit);
    buf_u8(b, '}');
}

void ctl_subscribe(buf *b, const char *stream, const l0_cursor *c) {
    buf_str(b, "{\"stream\":");
    buf_json_str(b, stream, strlen(stream));
    buf_str(b, ",\"cursor\":");
    cursor_json(b, c);
    buf_u8(b, '}');
}

void owner_req(buf *b, const char *head, size_t n, const uint8_t *tail, size_t tn) {
    buf_u32(b, (uint32_t)n);
    buf_put(b, head, n);
    buf_put(b, tail, tn);
}

/* ---- the clock ---- */

uint64_t epoch_now(void) {
    static _Atomic uint64_t last;
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    uint64_t now = (uint64_t)ts.tv_sec * 1000000000u + (uint64_t)ts.tv_nsec;
    uint64_t prev = atomic_load(&last), e;
    do {
        e = now > prev ? now : prev + 1;
    } while (!atomic_compare_exchange_weak(&last, &prev, e));
    return e;
}

uint64_t next_epoch(uint64_t now, uint64_t old, uint64_t newest) {
    uint64_t e = now;
    if (old != UINT64_MAX && old + 1 > e) e = old + 1;
    if (newest != UINT64_MAX && newest + 1 > e) e = newest + 1;
    if (old == UINT64_MAX || newest == UINT64_MAX) e = UINT64_MAX;
    return e;
}

const char *l0_status_name(l0_status s) {
    static const char *names[] = {"L0_OK",       "L0_INVALID",         "L0_NOMEM",       "L0_IO",
                                  "L0_TIMEOUT",  "L0_PROTOCOL",        "L0_REMOTE",      "L0_OLD_PROTOCOL",
                                  "L0_REFUSED",  "L0_OUTCOME_UNKNOWN", "L0_UNSUPPORTED", "L0_CLOSED",
                                  "L0_NOT_FOUND"};
    return (unsigned)s < sizeof names / sizeof *names ? names[s] : "L0_UNKNOWN_STATUS";
}

unsigned l0_features(void) {
    unsigned f = 0;
#ifdef LEADER0_TLS
    f |= L0_FEATURE_TLS;
#endif
#ifdef LEADER0_ZSTD
    f |= L0_FEATURE_ZSTD;
#endif
    return f;
}
