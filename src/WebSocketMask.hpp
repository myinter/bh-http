#pragma once
#include "SimdScan.hpp"

namespace bh_http::simd {
// Separate from xorMask4 so binary frames pay no ASCII detection cost.
inline bool xorMask4AndCheckAscii(char* dst, const unsigned char* src, std::size_t len,
                                 const unsigned char mask[4]) noexcept {
    std::size_t i = 0;
    unsigned high = 0;
#if defined(BH_SIMD_X86)
    if (len >= 16 && activeLevel() != SimdLevel::Scalar) {
        std::uint32_t key;
        std::memcpy(&key, mask, 4);
        const auto m = _mm_set1_epi32(static_cast<int>(key));
        auto flags = _mm_setzero_si128();
        for (; i + 16 <= len; i += 16) {
            const auto v = _mm_xor_si128(_mm_loadu_si128(reinterpret_cast<const __m128i*>(src + i)), m);
            _mm_storeu_si128(reinterpret_cast<__m128i*>(dst + i), v);
            flags = _mm_or_si128(flags, v);
        }
        high |= static_cast<unsigned>(_mm_movemask_epi8(flags));
    }
#elif defined(BH_SIMD_NEON)
    if (len >= 16) {
        std::uint32_t key;
        std::memcpy(&key, mask, 4);
        const auto m = vreinterpretq_u8_u32(vdupq_n_u32(key));
        auto flags = vdupq_n_u8(0);
        for (; i + 16 <= len; i += 16) {
            const auto v = veorq_u8(vld1q_u8(src + i), m);
            vst1q_u8(reinterpret_cast<uint8_t*>(dst + i), v);
            flags = vorrq_u8(flags, v);
        }
        const auto f = vreinterpretq_u64_u8(flags);
        high |= static_cast<unsigned>(((vgetq_lane_u64(f, 0) | vgetq_lane_u64(f, 1)) & 0x8080808080808080ULL) != 0);
    }
#endif
    std::uint64_t flags = 0, key64;
    std::uint32_t key32;
    std::memcpy(&key32, mask, 4);
    key64 = static_cast<std::uint64_t>(key32) | (static_cast<std::uint64_t>(key32) << 32);
    for (; i + 8 <= len; i += 8) {
        std::uint64_t v;
        std::memcpy(&v, src + i, 8);
        v ^= key64;
        std::memcpy(dst + i, &v, 8);
        flags |= v;
    }
    for (; i < len; ++i) {
        const auto v = static_cast<unsigned char>(src[i] ^ mask[i & 3]);
        dst[i] = static_cast<char>(v);
        high |= v & 0x80;
    }
    return !high && !(flags & 0x8080808080808080ULL);
}
}
