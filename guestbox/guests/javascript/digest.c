// SHA-1 and SHA-2, for `crypto.subtle.digest`. SHA-256 is SHA-512 over halves: its constants are the first
// halves of the other's, and only its rotations are its own.
#include "guest.h"
#include <string.h>

static const uint64_t K[80] = {
    0x428a2f98d728ae22, 0x7137449123ef65cd, 0xb5c0fbcfec4d3b2f, 0xe9b5dba58189dbbc,
    0x3956c25bf348b538, 0x59f111f1b605d019, 0x923f82a4af194f9b, 0xab1c5ed5da6d8118,
    0xd807aa98a3030242, 0x12835b0145706fbe, 0x243185be4ee4b28c, 0x550c7dc3d5ffb4e2,
    0x72be5d74f27b896f, 0x80deb1fe3b1696b1, 0x9bdc06a725c71235, 0xc19bf174cf692694,
    0xe49b69c19ef14ad2, 0xefbe4786384f25e3, 0x0fc19dc68b8cd5b5, 0x240ca1cc77ac9c65,
    0x2de92c6f592b0275, 0x4a7484aa6ea6e483, 0x5cb0a9dcbd41fbd4, 0x76f988da831153b5,
    0x983e5152ee66dfab, 0xa831c66d2db43210, 0xb00327c898fb213f, 0xbf597fc7beef0ee4,
    0xc6e00bf33da88fc2, 0xd5a79147930aa725, 0x06ca6351e003826f, 0x142929670a0e6e70,
    0x27b70a8546d22ffc, 0x2e1b21385c26c926, 0x4d2c6dfc5ac42aed, 0x53380d139d95b3df,
    0x650a73548baf63de, 0x766a0abb3c77b2a8, 0x81c2c92e47edaee6, 0x92722c851482353b,
    0xa2bfe8a14cf10364, 0xa81a664bbc423001, 0xc24b8b70d0f89791, 0xc76c51a30654be30,
    0xd192e819d6ef5218, 0xd69906245565a910, 0xf40e35855771202a, 0x106aa07032bbd1b8,
    0x19a4c116b8d2d0c8, 0x1e376c085141ab53, 0x2748774cdf8eeb99, 0x34b0bcb5e19b48a8,
    0x391c0cb3c5c95a63, 0x4ed8aa4ae3418acb, 0x5b9cca4f7763e373, 0x682e6ff3d6b2b8a3,
    0x748f82ee5defb2fc, 0x78a5636f43172f60, 0x84c87814a1f0ab72, 0x8cc702081a6439ec,
    0x90befffa23631e28, 0xa4506cebde82bde9, 0xbef9a3f7b2c67915, 0xc67178f2e372532b,
    0xca273eceea26619c, 0xd186b8c721c0c207, 0xeada7dd6cde0eb1e, 0xf57d4f7fee6ed178,
    0x06f067aa72176fba, 0x0a637dc5a2c898a6, 0x113f9804bef90dae, 0x1b710b35131c471b,
    0x28db77f523047d84, 0x32caab7b40c72493, 0x3c9ebe0a15c9bebc, 0x431d67c49c100d4c,
    0x4cc5d4becb3e42b6, 0x597f299cfc657e2a, 0x5fcb6fab3ad6faec, 0x6c44198c4a475817,
};
// The start of SHA-512, whose first halves are that of SHA-256, then the start of SHA-384.
static const uint64_t START[2][8] = {
    {
        0x6a09e667f3bcc908, 0xbb67ae8584caa73b, 0x3c6ef372fe94f82b, 0xa54ff53a5f1d36f1,
        0x510e527fade682d1, 0x9b05688c2b3e6c1f, 0x1f83d9abfb41bd6b, 0x5be0cd19137e2179,
    },
    {
        0xcbbb9d5dc1059ed8, 0x629a292a367cd507, 0x9159015a3070dd17, 0x152fecd8f70e5939,
        0x67332667ffc00b31, 0x8eb44a8768581511, 0xdb0c2e0d64f98fa7, 0x47b5481dbefa4fa4,
    },
};

static uint64_t read_big(const uint8_t *at, int n) {
    uint64_t value = 0;
    for (int i = 0; i < n; i++) value = value << 8 | at[i];
    return value;
}

static uint32_t left32(uint32_t x, int n) { return x << n | x >> (32 - n); }
static uint64_t right32(uint64_t x, int n) { return (uint32_t)(x >> n | x << (32 - n)); }
static uint64_t right64(uint64_t x, int n) { return x >> n | x << (64 - n); }

static void block1(uint64_t *h, const uint8_t *at) {
    uint32_t w[80], a = h[0], b = h[1], c = h[2], d = h[3], e = h[4];
    for (int i = 0; i < 80; i++) {
        w[i] = i < 16 ? (uint32_t)read_big(at + i * 4, 4) : left32(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        uint32_t f = i < 20 ? (b & c) | (~b & d) : i >= 40 && i < 60 ? (b & c) | (b & d) | (c & d) : b ^ c ^ d;
        static const uint32_t ADDED[4] = {0x5a827999, 0x6ed9eba1, 0x8f1bbcdc, 0xca62c1d6};
        uint32_t next = left32(a, 5) + f + e + ADDED[i / 20] + w[i];
        e = d, d = c, c = left32(b, 30), b = a, a = next;
    }
    uint32_t end[5] = {a, b, c, d, e};
    for (int i = 0; i < 5; i++) h[i] = (uint32_t)(h[i] + end[i]);
}

#define BLOCK2(name, word, rounds, right, s0, s1, S0, S1, k)                                              \
    static void name(uint64_t *h, const uint8_t *at) {                                                    \
        word w[rounds], v[8];                                                                             \
        for (int i = 0; i < 8; i++) v[i] = (word)h[i];                                                    \
        for (int i = 0; i < rounds; i++) {                                                                \
            w[i] = i < 16 ? (word)read_big(at + i * sizeof(word), sizeof(word))                           \
                          : (word)(w[i - 16] + s0(w[i - 15]) + w[i - 7] + s1(w[i - 2]));                  \
            word one = (word)(v[7] + S1(v[4]) + ((v[4] & v[5]) ^ (~v[4] & v[6])) + (word)(k) + w[i]);     \
            word two = (word)(S0(v[0]) + ((v[0] & v[1]) ^ (v[0] & v[2]) ^ (v[1] & v[2])));                \
            memmove(v + 1, v, 7 * sizeof(word));                                                          \
            v[4] = (word)(v[4] + one), v[0] = (word)(one + two);                                          \
        }                                                                                                 \
        for (int i = 0; i < 8; i++) h[i] = (word)(h[i] + v[i]);                                           \
    }
#define A0(x) (right32(x, 7) ^ right32(x, 18) ^ (x) >> 3)
#define A1(x) (right32(x, 17) ^ right32(x, 19) ^ (x) >> 10)
#define A2(x) (right32(x, 2) ^ right32(x, 13) ^ right32(x, 22))
#define A3(x) (right32(x, 6) ^ right32(x, 11) ^ right32(x, 25))
#define B0(x) (right64(x, 1) ^ right64(x, 8) ^ (x) >> 7)
#define B1(x) (right64(x, 19) ^ right64(x, 61) ^ (x) >> 6)
#define B2(x) (right64(x, 28) ^ right64(x, 34) ^ right64(x, 39))
#define B3(x) (right64(x, 14) ^ right64(x, 18) ^ right64(x, 41))
BLOCK2(block256, uint32_t, 64, right32, A0, A1, A2, A3, K[i] >> 32)
BLOCK2(block512, uint64_t, 80, right64, B0, B1, B2, B3, K[i])

size_t digest(int bits, const uint8_t *at, size_t len, uint8_t out[64]) {
    uint64_t h[8] = {0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0};
    if (bits != 1)
        for (int i = 0; i < 8; i++) h[i] = START[bits == 384][i] >> (bits == 256 ? 32 : 0);
    size_t whole = bits > 256 ? 128 : 64, word = bits > 256 ? 8 : 4;
    void (*block)(uint64_t *, const uint8_t *) = bits == 1 ? block1 : bits == 256 ? block256 : block512;
    size_t left = len;
    for (; left >= whole; left -= whole, at += whole) block(h, at);
    // What is left, a one, zeros, and the length in bits.
    uint8_t last[256] = {0};
    memcpy(last, at, left);
    last[left] = 0x80;
    size_t end = left + 1 + word * 2 > whole ? whole * 2 : whole;
    for (int i = 0; i < 8; i++) last[end - 1 - i] = (uint8_t)((uint64_t)len * 8 >> i * 8);
    for (size_t i = 0; i < end; i += whole) block(h, last + i);
    size_t size = bits == 1 ? 20 : bits / 8;
    for (size_t i = 0; i < size; i++) out[i] = (uint8_t)(h[i / word] >> (word - 1 - i % word) * 8);
    return size;
}
