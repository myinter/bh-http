#pragma once

#include "../../../src/SimdScan.hpp"

namespace bh_http::json_simd {
using simd::SimdLevel;
using Byte = unsigned char;
using Kernel = std::size_t (*)(Byte*, const Byte*, std::size_t, int) noexcept;

// A null destination validates in place for the reader. Only accept complete
// code points. E0 (overlong risk), ED (surrogates), other UTF-8 lengths and
// escapes remain with yyjson for exact flag handling and error offsets.
enum : int { EscapeSlash = 1, AllowCjk = 2 };
inline std::size_t complete(const Byte* end, std::size_t width) noexcept {
    if (end[-1] >= 0xe0) return width - 1;
    if (end[-2] >= 0xe0) return width - 2;
    if (end[-3] == 0xf0) return width - 3;
    return width;
}

// Returning zero leaves the complete string to yyjson's scalar writer.
inline std::size_t scalar(Byte*, const Byte*, std::size_t, int) noexcept {
    return 0;
}

#if defined(BH_SIMD_X86)
#if defined(__GNUC__) || defined(__clang__)
#define BH_JSON_TARGET(isa) __attribute__((target(isa)))
#else
#define BH_JSON_TARGET(isa) __declspec(noinline)
#endif

// Signed comparisons separate ASCII from UTF-8.
// Never consume the exceptional block: yyjson handles escaping and UTF-8.
BH_JSON_TARGET("sse2")
inline std::size_t sse2(Byte* dst, const Byte* src, std::size_t len, int flags) noexcept {
    const auto extra = _mm_set1_epi8((flags & EscapeSlash) ? '/' : '"');
    std::size_t i = 0;
    while (len - i >= 16) {
        auto v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(src+i));
        const auto high = static_cast<std::uint32_t>(_mm_movemask_epi8(v));
        const auto safe = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpgt_epi8(v, _mm_set1_epi8(31))));
        if ((safe | high) != 0xffffu ||
            static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, _mm_set1_epi8(34)))) ||
            static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, _mm_set1_epi8(92)))) ||
            static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, extra)))) break;
        if (high) {
            if (!(flags & AllowCjk)) break;
            // Signed bytes -31..-20 are E1..EC, -128..-65 continuations.
            const auto lead = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpgt_epi8(v, _mm_set1_epi8(-32)))) &
                              ~static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpgt_epi8(v, _mm_set1_epi8(-20))));
            const auto cont = high &
                              ~static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpgt_epi8(v, _mm_set1_epi8(-65))));
            const std::uint32_t expected = ((lead << 1) | (lead << 2)) & 0xffffu;
            if (cont != expected || (lead | cont) != high) {
                // F0 90..BF 80..BF 80..BF covers the emoji planes.
                const auto four = static_cast<std::uint32_t>(_mm_movemask_epi8(
                    _mm_cmpeq_epi8(v, _mm_set1_epi8(-16))));
                const auto low = static_cast<std::uint32_t>(_mm_movemask_epi8(
                    _mm_cmpgt_epi8(v, _mm_set1_epi8(-113))));
                const auto tail = (four << 1) | (four << 2) | (four << 3);
                if ((lead | cont | four) != high || ((four << 1) & cont & ~low) ||
                    cont != ((expected | tail) & 0xffffu)) break;
            }
            const auto n = complete(src+i+16, 16);
            if (dst) { _mm_storeu_si128(reinterpret_cast<__m128i*>(dst+i), v); }
            i += n;
            continue;
        }
        if (dst) { _mm_storeu_si128(reinterpret_cast<__m128i*>(dst+i), v); }
        i += 16;
    }
    return i;
}

BH_JSON_TARGET("avx2")
inline std::size_t avx2(Byte* dst, const Byte* src, std::size_t len, int flags) noexcept {
    const auto extra = _mm256_set1_epi8((flags & EscapeSlash) ? '/' : '"');
    std::size_t i = 0;
    while (len - i >= 32) {
        auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src+i));
        const auto high = static_cast<std::uint32_t>(_mm256_movemask_epi8(v));
        const auto safe = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpgt_epi8(v, _mm256_set1_epi8(31))));
        if ((safe | high) != 0xffffffffu ||
            static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8(34)))) ||
            static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8(92)))) ||
            static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, extra)))) break;
        if (high) {
            if (!(flags & AllowCjk)) break;
            // Signed bytes -31..-20 are E1..EC, -128..-65 continuations.
            const auto lead = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpgt_epi8(v, _mm256_set1_epi8(-32)))) &
                              ~static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpgt_epi8(v, _mm256_set1_epi8(-20))));
            const auto cont = high &
                              ~static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpgt_epi8(v, _mm256_set1_epi8(-65))));
            const std::uint32_t expected = ((lead << 1) | (lead << 2));
            if (cont != expected || (lead | cont) != high) {
                // F0 90..BF 80..BF 80..BF covers the emoji planes.
                const auto four = static_cast<std::uint32_t>(_mm256_movemask_epi8(
                    _mm256_cmpeq_epi8(v, _mm256_set1_epi8(-16))));
                const auto low = static_cast<std::uint32_t>(_mm256_movemask_epi8(
                    _mm256_cmpgt_epi8(v, _mm256_set1_epi8(-113))));
                const auto tail = (four << 1) | (four << 2) | (four << 3);
                if ((lead | cont | four) != high || ((four << 1) & cont & ~low) ||
                    cont != ((expected | tail))) break;
            }
            const auto n = complete(src+i+32, 32);
            if (dst) { _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst+i), v); }
            i += n;
            continue;
        }
        if (dst) { _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst+i), v); }
        i += 32;
    }
    return i;
}

BH_JSON_TARGET("avx512f,avx512bw,avx512vl")
inline std::size_t avx512(Byte* dst, const Byte* src, std::size_t len, int flags) noexcept {
    const auto extra = _mm512_set1_epi8((flags & EscapeSlash) ? '/' : '"');
    std::size_t i = 0;
    while (len - i >= 64) {
        auto v = _mm512_loadu_si512(src+i);
        const auto high = _mm512_movepi8_mask(v);
        const auto safe = _mm512_cmpgt_epi8_mask(v, _mm512_set1_epi8(31));
        if ((safe | high) != 0xffffffffffffffffu ||
            _mm512_cmpeq_epi8_mask(v, _mm512_set1_epi8(34)) ||
            _mm512_cmpeq_epi8_mask(v, _mm512_set1_epi8(92)) ||
            _mm512_cmpeq_epi8_mask(v, extra)) break;
        if (high) {
            if (!(flags & AllowCjk)) break;
            // Signed bytes -31..-20 are E1..EC, -128..-65 continuations.
            const auto lead = _mm512_cmpgt_epi8_mask(v, _mm512_set1_epi8(-32)) & ~_mm512_cmpgt_epi8_mask(v, _mm512_set1_epi8(-20));
            const auto cont = high & ~_mm512_cmpgt_epi8_mask(v, _mm512_set1_epi8(-65));
            const std::uint64_t expected = ((lead << 1) | (lead << 2));
            if (cont != expected || (lead | cont) != high) {
                // F0 90..BF 80..BF 80..BF covers the emoji planes.
                const auto four = _mm512_cmpeq_epi8_mask(v, _mm512_set1_epi8(-16));
                const auto low = _mm512_cmpgt_epi8_mask(v, _mm512_set1_epi8(-113));
                const auto tail = (four << 1) | (four << 2) | (four << 3);
                if ((lead | cont | four) != high || ((four << 1) & cont & ~low) ||
                    cont != ((expected | tail))) break;
            }
            const auto n = complete(src+i+64, 64);
            if (dst) { _mm512_storeu_si512(dst+i, v); }
            i += n;
            continue;
        }
        if (dst) { _mm512_storeu_si512(dst+i, v); }
        i += 64;
    }
    return i;
}
#undef BH_JSON_TARGET

inline std::size_t wide(Byte* dst, const Byte* src, std::size_t len, int flags) noexcept {
    // Keep small strings out of the ZMM kernel (same threshold as HTTP).
    return len >= simd::kAvx512MinBytes ? avx512(dst, src, len, flags)
                                        : avx2(dst, src, len, flags);
}

#elif defined(BH_SIMD_NEON)
inline std::size_t neon(Byte* dst, const Byte* src, std::size_t len, int flags) noexcept {
    const auto extra = vdupq_n_u8((flags & EscapeSlash) ? '/' : '"');
    std::size_t i = 0;
#if defined(__aarch64__) || defined(_M_ARM64)
    // Fast path for 16 adjacent supplementary characters. F1..F4
    // and non-canonical encodings stay with the original validator.
    if ((flags & AllowCjk) && len >= 64 && src[0] == 0xf0) {
        while (len - i >= 64) {
            auto t = vld4q_u8(src+i);
            auto bad = vmvnq_u8(vceqq_u8(t.val[0], vdupq_n_u8(0xf0)));
            auto second = vsubq_u8(t.val[1], vdupq_n_u8(0x90));
            bad = vorrq_u8(bad, vcgtq_u8(second, vdupq_n_u8(47)));
            auto tail = vorrq_u8(veorq_u8(t.val[2], vdupq_n_u8(128)),
                                  veorq_u8(t.val[3], vdupq_n_u8(128)));
            if (vmaxvq_u8(vorrq_u8(bad, tail)) >= 64) break;
            if (dst) vst4q_u8(dst+i, t);
            i += 64;
        }
    }
    // Deinterleave sixteen consecutive three-byte characters. A single
    // unsigned range test on each lane excludes overlongs and surrogates.
    if ((flags & AllowCjk) && len >= 48 && src[0] >= 0xe1 && src[0] < 0xf0) {
        const auto errors = [](uint8x16x3_t t) {
            auto lead = vsubq_u8(t.val[0], vdupq_n_u8(0xe1));
            auto bad = vcgtq_u8(lead, vdupq_n_u8(11));
            auto tail = vorrq_u8(veorq_u8(t.val[1], vdupq_n_u8(128)),
                                  veorq_u8(t.val[2], vdupq_n_u8(128)));
            return vorrq_u8(bad, tail);
        };
        // Share the reduction across two independent groups.
        while (len - i >= 96) {
            auto a = vld3q_u8(src+i);
            auto b = vld3q_u8(src+i+48);
            if (vmaxvq_u8(vorrq_u8(errors(a), errors(b))) >= 64) break;
            if (dst) {
                vst3q_u8(dst+i, a);
                vst3q_u8(dst+i+48, b);
            }
            i += 96;
        }
        if (len - i >= 48) {
            auto t = vld3q_u8(src+i);
            if (vmaxvq_u8(errors(t)) < 64) {
                if (dst) vst3q_u8(dst+i, t);
                i += 48;
            }
        }
    }
    // Share one reduction across four vectors on the default JSON path.
    // Signed minimum catches both control bytes and high-bit bytes.
    if (!(flags & EscapeSlash) && len - i >= 64 && src[i] < 128) {
        const auto special = [](uint8x16_t v) {
            return vorrq_u8(vceqq_u8(v, vdupq_n_u8('"')), vceqq_u8(v, vdupq_n_u8(92)));
        };
        while (len - i >= 64) {
            auto a = vld1q_u8(src+i);
            auto b = vld1q_u8(src+i+16);
            auto c = vld1q_u8(src+i+32);
            auto d = vld1q_u8(src+i+48);
            auto ab = vminq_s8(vreinterpretq_s8_u8(a), vreinterpretq_s8_u8(b));
            auto cd = vminq_s8(vreinterpretq_s8_u8(c), vreinterpretq_s8_u8(d));
            auto bad = vcltq_s8(vminq_s8(ab, cd), vdupq_n_s8(32));
            bad = vorrq_u8(bad, vorrq_u8(special(a), special(b)));
            bad = vorrq_u8(bad, vorrq_u8(special(c), special(d)));
            if (vmaxvq_u8(bad)) break;
            if (dst) {
                vst1q_u8(dst+i, a);
                vst1q_u8(dst+i+16, b);
                vst1q_u8(dst+i+32, c);
                vst1q_u8(dst+i+48, d);
            }
            i += 64;
        }
    }
    while (len - i >= 16) {
        auto ascii = vld1q_u8(src+i);
        auto stop = vcltq_s8(vreinterpretq_s8_u8(ascii), vdupq_n_s8(32));
        stop = vorrq_u8(stop, vceqq_u8(ascii, vdupq_n_u8('"')));
        stop = vorrq_u8(stop, vceqq_u8(ascii, vdupq_n_u8(92)));
        stop = vorrq_u8(stop, vceqq_u8(ascii, extra));
        if (vmaxvq_u8(stop)) break;
        if (dst) vst1q_u8(dst+i, ascii);
        i += 16;
    }
#endif
    // Carry the previous vector's lead masks across blocks. Only the
    // final block needs a scalar boundary check, even for mixed UTF-8.
    const auto begin = i;
    auto prevStarts = vdupq_n_u8(0);
    auto prevFour = vdupq_n_u8(0);
    while (len - i >= 16) {
        auto v = vld1q_u8(src+i);
        auto bad = vcltq_u8(v, vdupq_n_u8(32));
        bad = vorrq_u8(bad, vceqq_u8(v, vdupq_n_u8('"')));
        bad = vorrq_u8(bad, vceqq_u8(v, vdupq_n_u8(92)));
        bad = vorrq_u8(bad, vceqq_u8(v, extra));
        auto high = vcgeq_u8(v, vdupq_n_u8(128));
        if (flags & AllowCjk) {
            auto lead = vcltq_u8(vsubq_u8(v, vdupq_n_u8(0xe1)), vdupq_n_u8(12));
            auto cont = vandq_u8(high, vcltq_u8(v, vdupq_n_u8(192)));
            auto four = vceqq_u8(v, vdupq_n_u8(0xf0));
            auto starts = vorrq_u8(lead, four);
            auto expected = vorrq_u8(vextq_u8(prevStarts, starts, 15), vextq_u8(prevStarts, starts, 14));
            expected = vorrq_u8(expected, vextq_u8(prevFour, four, 13));
            bad = vorrq_u8(bad, vandq_u8(vextq_u8(prevFour, four, 15),
                                         vcltq_u8(v, vdupq_n_u8(0x90))));
            prevFour = four;
            prevStarts = starts;
            bad = vorrq_u8(bad, veorq_u8(expected, cont));
            bad = vorrq_u8(bad, veorq_u8(high, vorrq_u8(starts, cont)));
        } else bad = vorrq_u8(bad, high);
#if defined(__aarch64__) || defined(_M_ARM64)
        if (vmaxvq_u8(bad)) break;
#else
        auto halves = vreinterpretq_u64_u8(bad);
        if (vgetq_lane_u64(halves, 0) | vgetq_lane_u64(halves, 1)) break;
#endif
        if (dst) vst1q_u8(dst+i, v);
        i += 16;
    }
    return i == begin ? i : complete(src+i, i);
}
#endif

inline Kernel select(SimdLevel level) noexcept {
    switch (level) {
#if defined(BH_SIMD_X86)
        case SimdLevel::AVX512: return wide;
        case SimdLevel::AVX2: return avx2;
        case SimdLevel::SSE2: return sse2;
#elif defined(BH_SIMD_NEON)
        case SimdLevel::NEON: return neon;
#endif
        default: return scalar;
    }
}
} // namespace bh_http::json_simd
