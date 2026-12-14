/* XXH3 64 and 128 (seed 0, the default secret), the scalar path of the reference implementation
 * (xxhash 0.8, BSD-2-Clause, Yann Collet): every SDK picks a stream's node by xxh3_64 of its name
 * and keys a dedup id over 1024 bytes by its xxh3_128 (wire.json's vectors pin both). */
#include "internal.h"

#include <string.h>

#define P32_1 0x9E3779B1u
#define P32_2 0x85EBCA77u
#define P32_3 0xC2B2AE3Du
#define P64_1 0x9E3779B185EBCA87ull
#define P64_2 0xC2B2AE3D27D4EB4Full
#define P64_3 0x165667B19E3779F9ull
#define P64_4 0x85EBCA77C2B2AE63ull
#define P64_5 0x27D4EB2F165667C5ull
#define PMX1 0x165667919E3779F9ull
#define PMX2 0x9FB21C651E98DF25ull

static const uint8_t K[192] = {
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
};

typedef struct u128 {
    uint64_t lo, hi;
} u128;

static uint64_t rotl64(uint64_t x, int r) { return x << r | x >> (64 - r); }
static uint32_t rotl32(uint32_t x, int r) { return x << r | x >> (32 - r); }
static uint32_t swap32(uint32_t x) { return __builtin_bswap32(x); }
static uint64_t swap64(uint64_t x) { return __builtin_bswap64(x); }

static u128 mul128(uint64_t a, uint64_t b) {
    unsigned __int128 p = (unsigned __int128)a * b;
    return (u128){(uint64_t)p, (uint64_t)(p >> 64)};
}
static uint64_t fold64(uint64_t a, uint64_t b) {
    u128 p = mul128(a, b);
    return p.lo ^ p.hi;
}

static uint64_t xxh64_avalanche(uint64_t h) {
    h ^= h >> 33;
    h *= P64_2;
    h ^= h >> 29;
    h *= P64_3;
    return h ^ (h >> 32);
}
static uint64_t avalanche(uint64_t h) {
    h ^= h >> 37;
    h *= PMX1;
    return h ^ (h >> 32);
}
static uint64_t rrmxmx(uint64_t h, uint64_t len) {
    h ^= rotl64(h, 49) ^ rotl64(h, 24);
    h *= PMX2;
    h ^= (h >> 35) + len;
    h *= PMX2;
    return h ^ (h >> 28);
}

static uint64_t mix16(const uint8_t *in, const uint8_t *sec, uint64_t seed) {
    return fold64(rd64(in) ^ (rd64(sec) + seed), rd64(in + 8) ^ (rd64(sec + 8) - seed));
}

/* ---- inputs over 240 bytes: stripes of 64 into 8 accumulators ---- */

static void acc512(uint64_t acc[8], const uint8_t *in, const uint8_t *sec) {
    for (int i = 0; i < 8; i++) {
        uint64_t v = rd64(in + 8 * i), k = v ^ rd64(sec + 8 * i);
        acc[i ^ 1] += v;
        acc[i] += (k & 0xffffffffu) * (k >> 32);
    }
}

static void scramble(uint64_t acc[8], const uint8_t *sec) {
    for (int i = 0; i < 8; i++) {
        uint64_t a = acc[i];
        a ^= a >> 47;
        a ^= rd64(sec + 8 * i);
        acc[i] = a * P32_1;
    }
}

static void long_acc(uint64_t acc[8], const uint8_t *in, size_t len) {
    const size_t stripes = (sizeof K - 64) / 8, block = 64 * stripes;
    size_t blocks = (len - 1) / block;
    for (size_t n = 0; n < blocks; n++) {
        for (size_t s = 0; s < stripes; s++) acc512(acc, in + n * block + 64 * s, K + 8 * s);
        scramble(acc, K + sizeof K - 64);
    }
    size_t last = ((len - 1) - block * blocks) / 64;
    for (size_t s = 0; s < last; s++) acc512(acc, in + blocks * block + 64 * s, K + 8 * s);
    acc512(acc, in + len - 64, K + sizeof K - 64 - 7);
}

static uint64_t merge(const uint64_t acc[8], const uint8_t *sec, uint64_t start) {
    uint64_t r = start;
    for (int i = 0; i < 4; i++) r += fold64(acc[2 * i] ^ rd64(sec + 16 * i), acc[2 * i + 1] ^ rd64(sec + 16 * i + 8));
    return avalanche(r);
}

static void acc_init(uint64_t acc[8]) {
    uint64_t a[8] = {P32_3, P64_1, P64_2, P64_3, P64_4, P32_2, P64_5, P32_1};
    memcpy(acc, a, sizeof a);
}

uint64_t l0_xxh3_64(const void *p, size_t len) {
    const uint8_t *in = p;
    if (len == 0) return xxh64_avalanche(rd64(K + 56) ^ rd64(K + 64));
    if (len <= 3) {
        uint32_t c = (uint32_t)in[0] << 16 | (uint32_t)in[len >> 1] << 24 | in[len - 1] | (uint32_t)len << 8;
        return xxh64_avalanche(c ^ (uint64_t)(rd32(K) ^ rd32(K + 4)));
    }
    if (len <= 8) {
        uint64_t in64 = rd32(in + len - 4) + ((uint64_t)rd32(in) << 32);
        return rrmxmx(in64 ^ (rd64(K + 8) ^ rd64(K + 16)), len);
    }
    if (len <= 16) {
        uint64_t lo = rd64(in) ^ (rd64(K + 24) ^ rd64(K + 32)), hi = rd64(in + len - 8) ^ (rd64(K + 40) ^ rd64(K + 48));
        return avalanche(len + swap64(lo) + hi + fold64(lo, hi));
    }
    if (len <= 128) {
        uint64_t acc = len * P64_1;
        if (len > 32) {
            if (len > 64) {
                if (len > 96) acc += mix16(in + 48, K + 96, 0) + mix16(in + len - 64, K + 112, 0);
                acc += mix16(in + 32, K + 64, 0) + mix16(in + len - 48, K + 80, 0);
            }
            acc += mix16(in + 16, K + 32, 0) + mix16(in + len - 32, K + 48, 0);
        }
        acc += mix16(in, K, 0) + mix16(in + len - 16, K + 16, 0);
        return avalanche(acc);
    }
    if (len <= 240) {
        uint64_t acc = len * P64_1;
        size_t rounds = len / 16;
        for (size_t i = 0; i < 8; i++) acc += mix16(in + 16 * i, K + 16 * i, 0);
        acc = avalanche(acc);
        for (size_t i = 8; i < rounds; i++) acc += mix16(in + 16 * i, K + 16 * (i - 8) + 3, 0);
        acc += mix16(in + len - 16, K + 136 - 17, 0);
        return avalanche(acc);
    }
    uint64_t acc[8];
    acc_init(acc);
    long_acc(acc, in, len);
    return merge(acc, K + 11, len * P64_1);
}

static u128 mix32(u128 acc, const uint8_t *a, const uint8_t *b, const uint8_t *sec, uint64_t seed) {
    acc.lo += mix16(a, sec, seed);
    acc.lo ^= rd64(b) + rd64(b + 8);
    acc.hi += mix16(b, sec + 16, seed);
    acc.hi ^= rd64(a) + rd64(a + 8);
    return acc;
}

static void finish128(u128 acc, size_t len, uint64_t *lo, uint64_t *hi) {
    uint64_t l = acc.lo + acc.hi, h = acc.lo * P64_1 + acc.hi * P64_4 + len * P64_2;
    *lo = avalanche(l);
    *hi = 0 - avalanche(h);
}

void l0_xxh3_128(const void *p, size_t len, uint64_t *lo, uint64_t *hi) {
    const uint8_t *in = p;
    if (len == 0) {
        *lo = xxh64_avalanche(rd64(K + 64) ^ rd64(K + 72));
        *hi = xxh64_avalanche(rd64(K + 80) ^ rd64(K + 88));
        return;
    }
    if (len <= 3) {
        uint32_t cl = (uint32_t)in[0] << 16 | (uint32_t)in[len >> 1] << 24 | in[len - 1] | (uint32_t)len << 8;
        uint32_t ch = rotl32(swap32(cl), 13);
        *lo = xxh64_avalanche(cl ^ (uint64_t)(rd32(K) ^ rd32(K + 4)));
        *hi = xxh64_avalanche(ch ^ (uint64_t)(rd32(K + 8) ^ rd32(K + 12)));
        return;
    }
    if (len <= 8) {
        uint64_t in64 = rd32(in) + ((uint64_t)rd32(in + len - 4) << 32);
        uint64_t keyed = in64 ^ (rd64(K + 16) ^ rd64(K + 24));
        u128 m = mul128(keyed, P64_1 + ((uint64_t)len << 2));
        m.hi += m.lo << 1;
        m.lo ^= m.hi >> 3;
        m.lo ^= m.lo >> 35;
        m.lo *= PMX2;
        m.lo ^= m.lo >> 28;
        *lo = m.lo;
        *hi = avalanche(m.hi);
        return;
    }
    if (len <= 16) {
        uint64_t bl = rd64(K + 32) ^ rd64(K + 40), bh = rd64(K + 48) ^ rd64(K + 56);
        uint64_t ilo = rd64(in), ihi = rd64(in + len - 8);
        u128 m = mul128(ilo ^ ihi ^ bl, P64_1);
        m.lo += (uint64_t)(len - 1) << 54;
        ihi ^= bh;
        m.hi += ihi + (uint64_t)(uint32_t)ihi * (P32_2 - 1);
        m.lo ^= swap64(m.hi);
        u128 h = mul128(m.lo, P64_2);
        h.hi += m.hi * P64_2;
        *lo = avalanche(h.lo);
        *hi = avalanche(h.hi);
        return;
    }
    if (len <= 128) {
        u128 acc = {len * P64_1, 0};
        if (len > 32) {
            if (len > 64) {
                if (len > 96) acc = mix32(acc, in + 48, in + len - 64, K + 96, 0);
                acc = mix32(acc, in + 32, in + len - 48, K + 64, 0);
            }
            acc = mix32(acc, in + 16, in + len - 32, K + 32, 0);
        }
        acc = mix32(acc, in, in + len - 16, K, 0);
        finish128(acc, len, lo, hi);
        return;
    }
    if (len <= 240) {
        u128 acc = {len * P64_1, 0};
        size_t rounds = len / 32;
        for (size_t i = 0; i < 4; i++) acc = mix32(acc, in + 32 * i, in + 32 * i + 16, K + 32 * i, 0);
        acc.lo = avalanche(acc.lo);
        acc.hi = avalanche(acc.hi);
        for (size_t i = 4; i < rounds; i++)
            acc = mix32(acc, in + 32 * i, in + 32 * i + 16, K + 3 + 32 * (i - 4), 0);
        acc = mix32(acc, in + len - 16, in + len - 32, K + 136 - 17 - 16, 0);
        finish128(acc, len, lo, hi);
        return;
    }
    uint64_t acc[8];
    acc_init(acc);
    long_acc(acc, in, len);
    *lo = merge(acc, K + 11, len * P64_1);
    *hi = merge(acc, K + sizeof K - 64 - 11, ~(len * P64_2));
}

size_t l0_dedup_key(const uint8_t *id, size_t len, uint8_t out[1024]) {
    if (len == 0 || !id) return 0;
    if (len <= MAX_KEY) {
        memcpy(out, id, len);
        return len;
    }
    uint64_t lo, hi;
    l0_xxh3_128(id, len, &lo, &hi);
    for (int i = 0; i < 8; i++) {
        out[i] = (uint8_t)(lo >> 8 * i);
        out[8 + i] = (uint8_t)(hi >> 8 * i);
    }
    return 16;
}
