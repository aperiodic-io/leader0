"""XXH3 64 and 128 (seed 0, the default secret): the scalar path of the reference implementation
(xxhash 0.8, BSD-2-Clause, Yann Collet), as clients/c/src/xxh3.c has it. Every SDK picks a
stream's node by xxh3_64 of its name and keys a dedup id over 1024 bytes by its xxh3_128."""

from __future__ import annotations

M64 = (1 << 64) - 1
M32 = (1 << 32) - 1
P32_1, P32_2, P32_3 = 0x9E3779B1, 0x85EBCA77, 0xC2B2AE3D
P64_1, P64_2, P64_3 = 0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9
P64_4, P64_5 = 0x85EBCA77C2B2AE63, 0x27D4EB2F165667C5
PMX1, PMX2 = 0x165667919E3779F9, 0x9FB21C651E98DF25

K = bytes.fromhex(
    "b8fe6c3923a44bbe7c01812cf721ad1cded46de9839097db7240a4a4b7b3671f"
    "cb79e64eccc0e578825ad07dccff7221b8084674f743248ee03590e6813a264c"
    "3c2852bb91c300cb88d0658b1b532ea371644897a20df94e3819ef46a9deacd8"
    "a8fa763fe39c343ff9dcbbc7c70b4f1d8a51e04bcdb45931c89f7ec9d9787364"
    "eac5ac8334d3ebc3c581a0fffa1363eb170ddd51b7f0da49d316552629d4689e"
    "2b16be587d47a1fc8ff8b8d17ad031ce45cb3a8f95160428afd7fbcabb4b407e"
)


def _r64(b: bytes, i: int) -> int:
    return int.from_bytes(b[i : i + 8], "little")


def _r32(b: bytes, i: int) -> int:
    return int.from_bytes(b[i : i + 4], "little")


def _rotl64(x: int, r: int) -> int:
    return ((x << r) | (x >> (64 - r))) & M64


def _swap64(x: int) -> int:
    return int.from_bytes(x.to_bytes(8, "little"), "big")


def _swap32(x: int) -> int:
    return int.from_bytes(x.to_bytes(4, "little"), "big")


def _fold64(a: int, b: int) -> int:
    p = a * b
    return (p & M64) ^ (p >> 64)


def _xxh64_avalanche(h: int) -> int:
    h ^= h >> 33
    h = (h * P64_2) & M64
    h ^= h >> 29
    h = (h * P64_3) & M64
    return h ^ (h >> 32)


def _avalanche(h: int) -> int:
    h ^= h >> 37
    h = (h * PMX1) & M64
    return h ^ (h >> 32)


def _rrmxmx(h: int, n: int) -> int:
    h ^= _rotl64(h, 49) ^ _rotl64(h, 24)
    h = (h * PMX2) & M64
    h ^= ((h >> 35) + n) & M64
    h = (h * PMX2) & M64
    return h ^ (h >> 28)


def _mix16(b: bytes, i: int, s: int) -> int:
    return _fold64(_r64(b, i) ^ _r64(K, s), _r64(b, i + 8) ^ _r64(K, s + 8))


def _long_acc(b: bytes) -> list[int]:
    acc = [P32_3, P64_1, P64_2, P64_3, P64_4, P32_2, P64_5, P32_1]
    n = len(b)
    stripes = (len(K) - 64) // 8
    block = 64 * stripes

    def acc512(at: int, s: int) -> None:
        for i in range(8):
            v = _r64(b, at + 8 * i)
            k = v ^ _r64(K, s + 8 * i)
            acc[i ^ 1] = (acc[i ^ 1] + v) & M64
            acc[i] = (acc[i] + (k & M32) * (k >> 32)) & M64

    blocks = (n - 1) // block
    for blk in range(blocks):
        for s in range(stripes):
            acc512(blk * block + 64 * s, 8 * s)
        for i in range(8):
            a = acc[i]
            a ^= a >> 47
            a ^= _r64(K, len(K) - 64 + 8 * i)
            acc[i] = (a * P32_1) & M64
    last = ((n - 1) - block * blocks) // 64
    for s in range(last):
        acc512(blocks * block + 64 * s, 8 * s)
    acc512(n - 64, len(K) - 64 - 7)
    return acc


def _merge(acc: list[int], s: int, start: int) -> int:
    r = start
    for i in range(4):
        r = (r + _fold64(acc[2 * i] ^ _r64(K, s + 16 * i), acc[2 * i + 1] ^ _r64(K, s + 16 * i + 8))) & M64
    return _avalanche(r)


def xxh3_64(b: bytes) -> int:
    """XXH3-64 of b, seed 0."""
    n = len(b)
    if n == 0:
        return _xxh64_avalanche(_r64(K, 56) ^ _r64(K, 64))
    if n <= 3:
        c = (b[0] << 16) | (b[n >> 1] << 24) | b[n - 1] | (n << 8)
        return _xxh64_avalanche(c ^ (_r32(K, 0) ^ _r32(K, 4)))
    if n <= 8:
        in64 = (_r32(b, n - 4) + (_r32(b, 0) << 32)) & M64
        return _rrmxmx(in64 ^ (_r64(K, 8) ^ _r64(K, 16)), n)
    if n <= 16:
        lo = _r64(b, 0) ^ (_r64(K, 24) ^ _r64(K, 32))
        hi = _r64(b, n - 8) ^ (_r64(K, 40) ^ _r64(K, 48))
        return _avalanche((n + _swap64(lo) + hi + _fold64(lo, hi)) & M64)
    if n <= 128:
        acc = (n * P64_1) & M64
        if n > 32:
            if n > 64:
                if n > 96:
                    acc += _mix16(b, 48, 96) + _mix16(b, n - 64, 112)
                acc += _mix16(b, 32, 64) + _mix16(b, n - 48, 80)
            acc += _mix16(b, 16, 32) + _mix16(b, n - 32, 48)
        acc += _mix16(b, 0, 0) + _mix16(b, n - 16, 16)
        return _avalanche(acc & M64)
    if n <= 240:
        acc = (n * P64_1) & M64
        for i in range(8):
            acc += _mix16(b, 16 * i, 16 * i)
        acc = _avalanche(acc & M64)
        for i in range(8, n // 16):
            acc += _mix16(b, 16 * i, 16 * (i - 8) + 3)
        acc += _mix16(b, n - 16, 136 - 17)
        return _avalanche(acc & M64)
    return _merge(_long_acc(b), 11, (n * P64_1) & M64)


def _mix32(lo: int, hi: int, b: bytes, a_at: int, b_at: int, s: int) -> tuple[int, int]:
    lo = (lo + _mix16(b, a_at, s)) & M64
    lo ^= (_r64(b, b_at) + _r64(b, b_at + 8)) & M64
    hi = (hi + _mix16(b, b_at, s + 16)) & M64
    hi ^= (_r64(b, a_at) + _r64(b, a_at + 8)) & M64
    return lo, hi


def _finish128(lo: int, hi: int, n: int) -> int:
    lo2 = _avalanche((lo + hi) & M64)
    h = (lo * P64_1 + hi * P64_4 + n * P64_2) & M64
    hi2 = (-_avalanche(h)) & M64
    return lo2 | (hi2 << 64)


def xxh3_128(b: bytes) -> int:
    """XXH3-128 of b, seed 0, as an int: its low 64 bits are the hash's low half."""
    n = len(b)
    if n == 0:
        lo = _xxh64_avalanche(_r64(K, 64) ^ _r64(K, 72))
        return lo | (_xxh64_avalanche(_r64(K, 80) ^ _r64(K, 88)) << 64)
    if n <= 3:
        cl = (b[0] << 16) | (b[n >> 1] << 24) | b[n - 1] | (n << 8)
        sw = _swap32(cl)
        ch = ((sw << 13) | (sw >> 19)) & M32
        lo = _xxh64_avalanche(cl ^ (_r32(K, 0) ^ _r32(K, 4)))
        return lo | (_xxh64_avalanche(ch ^ (_r32(K, 8) ^ _r32(K, 12))) << 64)
    if n <= 8:
        in64 = (_r32(b, 0) + (_r32(b, n - 4) << 32)) & M64
        keyed = in64 ^ (_r64(K, 16) ^ _r64(K, 24))
        p = keyed * ((P64_1 + (n << 2)) & M64)
        mlo, mhi = p & M64, p >> 64
        mhi = (mhi + (mlo << 1)) & M64
        mlo ^= mhi >> 3
        mlo ^= mlo >> 35
        mlo = (mlo * PMX2) & M64
        mlo ^= mlo >> 28
        return mlo | (_avalanche(mhi) << 64)
    if n <= 16:
        bl = _r64(K, 32) ^ _r64(K, 40)
        bh = _r64(K, 48) ^ _r64(K, 56)
        ilo, ihi = _r64(b, 0), _r64(b, n - 8)
        p = (ilo ^ ihi ^ bl) * P64_1
        mlo, mhi = p & M64, p >> 64
        mlo = (mlo + ((n - 1) << 54)) & M64
        ihi ^= bh
        mhi = (mhi + ihi + (ihi & M32) * (P32_2 - 1)) & M64
        mlo ^= _swap64(mhi)
        h = mlo * P64_2
        hlo, hhi = h & M64, h >> 64
        hhi = (hhi + mhi * P64_2) & M64
        return _avalanche(hlo) | (_avalanche(hhi) << 64)
    if n <= 128:
        lo, hi = (n * P64_1) & M64, 0
        if n > 32:
            if n > 64:
                if n > 96:
                    lo, hi = _mix32(lo, hi, b, 48, n - 64, 96)
                lo, hi = _mix32(lo, hi, b, 32, n - 48, 64)
            lo, hi = _mix32(lo, hi, b, 16, n - 32, 32)
        lo, hi = _mix32(lo, hi, b, 0, n - 16, 0)
        return _finish128(lo, hi, n)
    if n <= 240:
        lo, hi = (n * P64_1) & M64, 0
        for i in range(4):
            lo, hi = _mix32(lo, hi, b, 32 * i, 32 * i + 16, 32 * i)
        lo, hi = _avalanche(lo), _avalanche(hi)
        for i in range(4, n // 32):
            lo, hi = _mix32(lo, hi, b, 32 * i, 32 * i + 16, 3 + 32 * (i - 4))
        lo, hi = _mix32(lo, hi, b, n - 16, n - 32, 136 - 17 - 16)
        return _finish128(lo, hi, n)
    acc = _long_acc(b)
    lo = _merge(acc, 11, (n * P64_1) & M64)
    hi = _merge(acc, len(K) - 64 - 11, (~(n * P64_2)) & M64)
    return lo | (hi << 64)
