#pragma once
#include "SimdScan.hpp"
#include <array>
#include <cstring>
#include <string_view>

namespace bh_http::detail {
#if defined(BH_SIMD_X86) || defined(BH_SIMD_NEON)
// One bit per byte. Continuation expectations and the restricted first
// continuation of E0/ED/F0/F4 carry across vector boundaries.
struct Utf8Masks {
    unsigned cont, two, three, four, valid, e0, ed, f0, f4;
    unsigned badE0, badEd, badF0, badF4;
};
#if defined(BH_SIMD_X86)
#if defined(__GNUC__) || defined(__clang__)
__attribute__((target("sse2")))
#endif
inline Utf8Masks utf8Masks(const char* p) noexcept {
    const auto v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    const auto bias = _mm_set1_epi8(static_cast<char>(0x80));
    const auto signedV = _mm_xor_si128(v, bias);
    auto range = [&](unsigned lo, unsigned hi) {
        const auto lower = _mm_set1_epi8(static_cast<char>((lo ^ 0x80) - 1));
        const auto upper = _mm_set1_epi8(static_cast<char>((hi ^ 0x80) + 1));
        return _mm_and_si128(_mm_cmpgt_epi8(signedV, lower), _mm_cmpgt_epi8(upper, signedV));
    };
    auto eq = [&](unsigned c) { return _mm_cmpeq_epi8(v, _mm_set1_epi8(static_cast<char>(c))); };
    auto bits = [](__m128i x) { return static_cast<unsigned>(_mm_movemask_epi8(x)); };
    // ASCII is the complement of the high-bit mask. All ranges below
    // have endpoints strictly inside the signed biased byte range.
    const auto c = range(0x80, 0xbf), a = range(0xc2, 0xdf);
    const auto b = range(0xe0, 0xef), d = range(0xf0, 0xf4);
    return {bits(c), bits(a), bits(b), bits(d),
            (~bits(v) | bits(c) | bits(a) | bits(b) | bits(d)) & 0xffffu,
            bits(eq(0xe0)), bits(eq(0xed)), bits(eq(0xf0)), bits(eq(0xf4)),
            bits(range(0x80, 0x9f)), bits(range(0xa0, 0xbf)),
            bits(range(0x80, 0x8f)), bits(range(0x90, 0xbf))};
}
#elif defined(BH_SIMD_NEON)
inline Utf8Masks utf8Masks(const char* p) noexcept {
    const auto v = vld1q_u8(reinterpret_cast<const uint8_t*>(p));
    auto range = [&](unsigned lo, unsigned hi) {
        return vandq_u8(vcgeq_u8(v, vdupq_n_u8(lo)), vcleq_u8(v, vdupq_n_u8(hi)));
    };
    auto eq = [&](unsigned c) { return vceqq_u8(v, vdupq_n_u8(c)); };
    auto bits = [](uint8x16_t x) {
        const uint8_t weights[8] = {1, 2, 4, 8, 16, 32, 64, 128};
        const auto w = vld1_u8(weights);
        auto sum = [](uint8x8_t a) {
            const auto b = vpaddl_u8(a);
            const auto c = vpaddl_u16(b);
            const auto d = vpaddl_u32(c);
            return static_cast<unsigned>(vget_lane_u64(d, 0));
        };
        return sum(vand_u8(vget_low_u8(x), w)) | (sum(vand_u8(vget_high_u8(x), w)) << 8);
    };
    const auto c = range(0x80, 0xbf), a = range(0xc2, 0xdf);
    const auto b = range(0xe0, 0xef), d = range(0xf0, 0xf4);
    return {bits(c), bits(a), bits(b), bits(d),
            ((~bits(range(0x80, 0xff))) | bits(c) | bits(a) | bits(b) | bits(d)) & 0xffffu,
            bits(eq(0xe0)), bits(eq(0xed)), bits(eq(0xf0)), bits(eq(0xf4)),
            bits(range(0x80, 0x9f)), bits(range(0xa0, 0xbf)),
            bits(range(0x80, 0x8f)), bits(range(0x90, 0xbf))};
}
#endif
inline bool validateUtf8Vectors(std::string_view bytes) noexcept {
    unsigned expected = 0, e0 = 0, ed = 0, f0 = 0, f4 = 0;
    auto check = [&](const char* p) {
        const auto m = utf8Masks(p);
        if (m.valid != 0xffffu) return false;
        const unsigned needs = expected | ((m.two | m.three | m.four) << 1) |
                               ((m.three | m.four) << 2) | (m.four << 3);
        if ((needs & 0xffffu) != m.cont ||
            (((m.e0 << 1) | e0) & m.badE0) || (((m.ed << 1) | ed) & m.badEd) ||
            (((m.f0 << 1) | f0) & m.badF0) || (((m.f4 << 1) | f4) & m.badF4))
            return false;
        expected = needs >> 16;
        e0 = m.e0 >> 15; ed = m.ed >> 15; f0 = m.f0 >> 15; f4 = m.f4 >> 15;
        return true;
    };
    while (bytes.size() >= 16) {
        std::uint64_t a, b;
        std::memcpy(&a, bytes.data(), 8);
        std::memcpy(&b, bytes.data() + 8, 8);
        if (expected || ((a | b) & 0x8080808080808080ULL)) {
            if (!check(bytes.data())) return false;
        }
        bytes.remove_prefix(16);
    }
    if (!bytes.empty()) {
        std::array<char, 16> tail{};
        std::memcpy(tail.data(), bytes.data(), bytes.size());
        if (!check(tail.data())) return false;
    }
    return expected == 0;
}
#endif
inline bool utf8VectorsAvailable() noexcept {
#if defined(BH_SIMD_X86) || defined(BH_SIMD_NEON)
    return simd::activeLevel() != simd::SimdLevel::Scalar;
#else
    return false;
#endif
}
inline bool validateUtf8VectorsIfAvailable(std::string_view bytes) noexcept {
#if defined(BH_SIMD_X86) || defined(BH_SIMD_NEON)
    return validateUtf8Vectors(bytes);
#else
    (void)bytes;
    return false;
#endif
}
} // namespace bh_http::detail
