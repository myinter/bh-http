#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

#ifndef BH_HTTP_ENABLE_SIMD
#define BH_HTTP_ENABLE_SIMD 1
#endif

#if BH_HTTP_ENABLE_SIMD
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#define BH_SIMD_X86 1
#include <immintrin.h>
#if defined(_MSC_VER)
#include <intrin.h>
#endif
#elif defined(__ARM_NEON) && !defined(__ARM_BIG_ENDIAN) && !defined(__AARCH64EB__)
#define BH_SIMD_NEON 1
#include <arm_neon.h>
#endif
#endif

namespace bh_http::simd {

enum class SimdLevel : std::uint8_t {
    Scalar = 0,
    NEON,
    SSE2,
    AVX2,
    AVX512
};

// Minimum payload length to engage 64-byte AVX-512 kernels (avoids ZMM transition
// overhead on short HTTP header lines while maximizing throughput on larger buffers).
// 启用 64 字节 AVX-512 内核的最小长度门槛（避免短 HTTP Header 触发 ZMM 降频开销，同时兼顾大缓冲区吞吐）。
inline constexpr std::size_t kAvx512MinBytes = 128;

namespace detail {

inline SimdLevel detectCpuSimdLevel() noexcept {
#if !BH_HTTP_ENABLE_SIMD
    return SimdLevel::Scalar;
#elif defined(BH_SIMD_NEON)
    return SimdLevel::NEON;
#elif defined(BH_SIMD_X86)
#if defined(__GNUC__) || defined(__clang__)
    __builtin_cpu_init();
#if defined(__AVX512BW__) || (defined(__GNUC__) && !defined(__APPLE__)) || defined(__clang__)
    if (__builtin_cpu_supports("avx2") && __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512bw") && __builtin_cpu_supports("avx512vl")) {
        return SimdLevel::AVX512;
    }
#endif
    if (__builtin_cpu_supports("avx2")) {
        return SimdLevel::AVX2;
    }
    if (__builtin_cpu_supports("sse2")) {
        return SimdLevel::SSE2;
    }
    return SimdLevel::Scalar;
#elif defined(_MSC_VER)
    int regs[4] = {};
    __cpuid(regs, 0);
    const int maxLeaf = regs[0];
    if (maxLeaf < 1) return SimdLevel::Scalar;
    __cpuid(regs, 1);
    const bool hasSse2 = (regs[3] & (1 << 26)) != 0;
    const bool hasOsXsave = (regs[2] & (1 << 27)) != 0;
    if (!hasOsXsave || maxLeaf < 7) {
        return hasSse2 ? SimdLevel::SSE2 : SimdLevel::Scalar;
    }
    const unsigned long long xcr0 = _xgetbv(0);
    const bool ymmEnabled = (xcr0 & 0x6) == 0x6;
    const bool zmmEnabled = (xcr0 & 0xE6) == 0xE6;
    __cpuidex(regs, 7, 0);
    const bool hasAvx2 = ymmEnabled && ((regs[1] & (1 << 5)) != 0);
    const bool hasAvx512 = hasAvx2 && zmmEnabled &&
                           ((regs[1] & (1 << 16)) != 0) &&  // AVX512F
                           ((regs[1] & (1 << 30)) != 0) &&  // AVX512BW
                           ((regs[1] & (1 << 31)) != 0);    // AVX512VL
    if (hasAvx512) return SimdLevel::AVX512;
    if (hasAvx2) return SimdLevel::AVX2;
    return hasSse2 ? SimdLevel::SSE2 : SimdLevel::Scalar;
#else
    return SimdLevel::SSE2;
#endif
#else
    return SimdLevel::Scalar;
#endif
}

inline SimdLevel& cachedLevel() noexcept {
    // Initialized once (thread-safe in C++11+); Server::start() also calls simd::init() eagerly.
    static SimdLevel level = detectCpuSimdLevel();
    return level;
}

}  // namespace detail

// Call once at framework startup so CPU feature flags are cached before serving traffic.
inline SimdLevel init() noexcept {
    return detail::cachedLevel();
}

inline SimdLevel activeLevel() noexcept {
    return detail::cachedLevel();
}

inline const char* backendName() noexcept {
    switch (activeLevel()) {
        case SimdLevel::AVX512: return "AVX-512";
        case SimdLevel::AVX2:   return "AVX2";
        case SimdLevel::SSE2:   return "SSE2";
        case SimdLevel::NEON:   return "NEON";
        case SimdLevel::Scalar: return "Scalar";
    }
    return "Scalar";
}

// Portable scalar reference implementations (also used for differential testing & benchmarks).
namespace scalar {

inline const char* findByte(const char* data, std::size_t len, char target) noexcept {
    if (len == 0) return nullptr;
    return static_cast<const char*>(std::memchr(data, static_cast<unsigned char>(target), len));
}

inline const char* findCRLF(const char* data, std::size_t len) noexcept {
    if (len < 2) return nullptr;
    std::size_t pos = 0;
    while (pos + 1 < len) {
        const char* cr = static_cast<const char*>(
            std::memchr(data + pos, '\r', len - 1 - pos));
        if (!cr) return nullptr;
        if (cr[1] == '\n') return cr;
        pos = static_cast<std::size_t>(cr - data) + 1;
    }
    return nullptr;
}

inline void toLowerAscii(char* dst, const char* src, std::size_t len) noexcept {
    for (std::size_t i = 0; i < len; ++i) {
        const unsigned char c = static_cast<unsigned char>(src[i]);
        dst[i] = (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A'))
                                        : static_cast<char>(c);
    }
}

inline void xorMask4(char* dst, const unsigned char* src, std::size_t len,
                     const unsigned char mask[4]) noexcept {
    for (std::size_t i = 0; i < len; ++i) {
        dst[i] = static_cast<char>(src[i] ^ mask[i & 3]);
    }
}

}  // namespace scalar

#if defined(BH_SIMD_X86)
namespace x86 {

#if defined(__GNUC__) || defined(__clang__)
#define BH_TARGET_AVX512 __attribute__((target("avx512bw,avx512vl")))
#define BH_TARGET_AVX2 __attribute__((target("avx2")))
#define BH_TARGET_SSE2 __attribute__((target("sse2")))
#else
#define BH_TARGET_AVX512
#define BH_TARGET_AVX2
#define BH_TARGET_SSE2
#endif

// Cascading x86 SIMD kernels: AVX-512 (64B) -> AVX2 (32B) -> SSE2 (16B) -> Scalar.
// Each tier hands its remaining tail to the next narrower SIMD tier instead of dropping
// straight to scalar, so short tails (16~63B) still benefit from SIMD acceleration.
// 级联 x86 SIMD 内核：AVX-512 (64B) -> AVX2 (32B) -> SSE2 (16B) -> 标量。
// 每一级将剩余尾部元素降级交给下一级 SIMD 处理，而非直接退回标量，确保 16~63B 尾部仍享受加速。

BH_TARGET_SSE2 inline const char* findByteSse2(const char* data, std::size_t len, char target) noexcept {
    const __m128i needle = _mm_set1_epi8(target);
    std::size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        const __m128i chunk = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
        const unsigned mask = static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(chunk, needle)));
        if (mask != 0) {
            return data + i + static_cast<std::size_t>(std::countr_zero(mask));
        }
    }
    return scalar::findByte(data + i, len - i, target);
}

BH_TARGET_AVX2 inline const char* findByteAvx2(const char* data, std::size_t len, char target) noexcept {
    const __m256i needle = _mm256_set1_epi8(target);
    std::size_t i = 0;
    for (; i + 32 <= len; i += 32) {
        const __m256i chunk = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
        const unsigned mask = static_cast<unsigned>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(chunk, needle)));
        if (mask != 0) {
            return data + i + static_cast<std::size_t>(std::countr_zero(mask));
        }
    }
    return (len - i >= 16) ? findByteSse2(data + i, len - i, target)
                           : scalar::findByte(data + i, len - i, target);
}

BH_TARGET_AVX512 inline const char* findByteAvx512(const char* data, std::size_t len, char target) noexcept {
    const __m512i needle = _mm512_set1_epi8(target);
    std::size_t i = 0;
    for (; i + 64 <= len; i += 64) {
        const __m512i chunk = _mm512_loadu_si512(reinterpret_cast<const void*>(data + i));
        const __mmask64 mask = _mm512_cmpeq_epi8_mask(chunk, needle);
        if (mask != 0) {
            return data + i + static_cast<std::size_t>(std::countr_zero(mask));
        }
    }
    const std::size_t rem = len - i;
    if (rem >= 32) return findByteAvx2(data + i, rem, target);
    if (rem >= 16) return findByteSse2(data + i, rem, target);
    return scalar::findByte(data + i, rem, target);
}

BH_TARGET_SSE2 inline const char* findCRLFSse2(const char* data, std::size_t len) noexcept {
    const std::size_t limit = len - 1;
    const __m128i cr = _mm_set1_epi8('\r');
    std::size_t i = 0;
    for (; i + 16 <= limit; i += 16) {
        const __m128i chunk = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
        unsigned mask = static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(chunk, cr)));
        while (mask != 0) {
            const std::size_t bit = static_cast<std::size_t>(std::countr_zero(mask));
            if (data[i + bit + 1] == '\n') return data + i + bit;
            mask &= (mask - 1);
        }
    }
    return scalar::findCRLF(data + i, len - i);
}

BH_TARGET_AVX2 inline const char* findCRLFAvx2(const char* data, std::size_t len) noexcept {
    const std::size_t limit = len - 1;
    const __m256i cr = _mm256_set1_epi8('\r');
    std::size_t i = 0;
    for (; i + 32 <= limit; i += 32) {
        const __m256i chunk = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
        unsigned mask = static_cast<unsigned>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(chunk, cr)));
        while (mask != 0) {
            const std::size_t bit = static_cast<std::size_t>(std::countr_zero(mask));
            if (data[i + bit + 1] == '\n') return data + i + bit;
            mask &= (mask - 1);
        }
    }
    const std::size_t rem = len - i;
    return (rem >= 17) ? findCRLFSse2(data + i, rem) : scalar::findCRLF(data + i, rem);
}

BH_TARGET_AVX512 inline const char* findCRLFAvx512(const char* data, std::size_t len) noexcept {
    const std::size_t limit = len - 1;
    const __m512i cr = _mm512_set1_epi8('\r');
    std::size_t i = 0;
    for (; i + 64 <= limit; i += 64) {
        const __m512i chunk = _mm512_loadu_si512(reinterpret_cast<const void*>(data + i));
        __mmask64 mask = _mm512_cmpeq_epi8_mask(chunk, cr);
        while (mask != 0) {
            const std::size_t bit = static_cast<std::size_t>(std::countr_zero(mask));
            if (data[i + bit + 1] == '\n') return data + i + bit;
            mask &= (mask - 1);
        }
    }
    const std::size_t rem = len - i;
    if (rem >= 33) return findCRLFAvx2(data + i, rem);
    if (rem >= 17) return findCRLFSse2(data + i, rem);
    return scalar::findCRLF(data + i, rem);
}

BH_TARGET_SSE2 inline void toLowerAsciiSse2(char* dst, const char* src, std::size_t len) noexcept {
    const __m128i lo = _mm_set1_epi8('A' - 1);
    const __m128i hi = _mm_set1_epi8('Z' + 1);
    const __m128i bit = _mm_set1_epi8(0x20);
    std::size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(src + i));
        const __m128i upper = _mm_and_si128(_mm_cmpgt_epi8(v, lo), _mm_cmpgt_epi8(hi, v));
        const __m128i out = _mm_or_si128(v, _mm_and_si128(upper, bit));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(dst + i), out);
    }
    scalar::toLowerAscii(dst + i, src + i, len - i);
}

BH_TARGET_AVX2 inline void toLowerAsciiAvx2(char* dst, const char* src, std::size_t len) noexcept {
    const __m256i lo = _mm256_set1_epi8('A' - 1);
    const __m256i hi = _mm256_set1_epi8('Z' + 1);
    const __m256i bit = _mm256_set1_epi8(0x20);
    std::size_t i = 0;
    for (; i + 32 <= len; i += 32) {
        const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i));
        const __m256i upper = _mm256_and_si256(_mm256_cmpgt_epi8(v, lo), _mm256_cmpgt_epi8(hi, v));
        const __m256i out = _mm256_or_si256(v, _mm256_and_si256(upper, bit));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i), out);
    }
    const std::size_t rem = len - i;
    if (rem >= 16) {
        toLowerAsciiSse2(dst + i, src + i, rem);
    } else {
        scalar::toLowerAscii(dst + i, src + i, rem);
    }
}

BH_TARGET_AVX512 inline void toLowerAsciiAvx512(char* dst, const char* src, std::size_t len) noexcept {
    const __m512i lo = _mm512_set1_epi8('A' - 1);
    const __m512i hi = _mm512_set1_epi8('Z' + 1);
    const __m512i bit = _mm512_set1_epi8(0x20);
    std::size_t i = 0;
    for (; i + 64 <= len; i += 64) {
        const __m512i v = _mm512_loadu_si512(reinterpret_cast<const void*>(src + i));
        const __mmask64 upper = _mm512_cmpgt_epi8_mask(v, lo) & _mm512_cmpgt_epi8_mask(hi, v);
        const __m512i lowered = _mm512_mask_add_epi8(v, upper, v, bit);
        _mm512_storeu_si512(reinterpret_cast<void*>(dst + i), lowered);
    }
    const std::size_t rem = len - i;
    if (rem >= 32) {
        toLowerAsciiAvx2(dst + i, src + i, rem);
    } else if (rem >= 16) {
        toLowerAsciiSse2(dst + i, src + i, rem);
    } else {
        scalar::toLowerAscii(dst + i, src + i, rem);
    }
}

BH_TARGET_SSE2 inline void xorMask4Sse2(char* dst, const unsigned char* src, std::size_t len,
                                        std::uint32_t mask32, const unsigned char mask[4]) noexcept {
    const __m128i vmask = _mm_set1_epi32(static_cast<int>(mask32));
    std::size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(src + i));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(dst + i), _mm_xor_si128(v, vmask));
    }
    for (; i < len; ++i) dst[i] = static_cast<char>(src[i] ^ mask[i & 3]);
}

BH_TARGET_AVX2 inline void xorMask4Avx2(char* dst, const unsigned char* src, std::size_t len,
                                        std::uint32_t mask32, const unsigned char mask[4]) noexcept {
    const __m256i vmask = _mm256_set1_epi32(static_cast<int>(mask32));
    std::size_t i = 0;
    for (; i + 32 <= len; i += 32) {
        const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i), _mm256_xor_si256(v, vmask));
    }
    const std::size_t rem = len - i;
    if (rem >= 16) {
        xorMask4Sse2(dst + i, src + i, rem, mask32, mask);
    } else {
        for (; i < len; ++i) dst[i] = static_cast<char>(src[i] ^ mask[i & 3]);
    }
}

BH_TARGET_AVX512 inline void xorMask4Avx512(char* dst, const unsigned char* src, std::size_t len,
                                            std::uint32_t mask32, const unsigned char mask[4]) noexcept {
    const __m512i vmask = _mm512_set1_epi32(static_cast<int>(mask32));
    std::size_t i = 0;
    for (; i + 64 <= len; i += 64) {
        const __m512i v = _mm512_loadu_si512(reinterpret_cast<const void*>(src + i));
        _mm512_storeu_si512(reinterpret_cast<void*>(dst + i), _mm512_xor_si512(v, vmask));
    }
    const std::size_t rem = len - i;
    if (rem >= 32) {
        xorMask4Avx2(dst + i, src + i, rem, mask32, mask);
    } else if (rem >= 16) {
        xorMask4Sse2(dst + i, src + i, rem, mask32, mask);
    } else {
        for (; i < len; ++i) dst[i] = static_cast<char>(src[i] ^ mask[i & 3]);
    }
}

#undef BH_TARGET_AVX512
#undef BH_TARGET_AVX2
#undef BH_TARGET_SSE2

}  // namespace x86
#endif

inline const char* findByte(const char* data, std::size_t len, char target) noexcept {
#if defined(BH_SIMD_X86)
    const SimdLevel level = activeLevel();
    if (level == SimdLevel::AVX512 && len >= kAvx512MinBytes) {
        return x86::findByteAvx512(data, len, target);
    }
    if ((level == SimdLevel::AVX512 || level == SimdLevel::AVX2) && len >= 32) {
        return x86::findByteAvx2(data, len, target);
    }
    if (level != SimdLevel::Scalar && len >= 16) {
        return x86::findByteSse2(data, len, target);
    }
    return scalar::findByte(data, len, target);
#elif defined(BH_SIMD_NEON)
    const uint8x16_t needle = vdupq_n_u8(static_cast<std::uint8_t>(target));
    std::size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        const uint8x16_t chunk = vld1q_u8(reinterpret_cast<const std::uint8_t*>(data + i));
        const uint8x16_t eq = vceqq_u8(chunk, needle);
        const uint8x8_t narrowed = vshrn_n_u16(vreinterpretq_u16_u8(eq), 4);
        const std::uint64_t mask = vget_lane_u64(vreinterpret_u64_u8(narrowed), 0);
        if (mask != 0) {
            return data + i + static_cast<std::size_t>(std::countr_zero(mask) >> 2);
        }
    }
    return scalar::findByte(data + i, len - i, target);
#else
    return scalar::findByte(data, len, target);
#endif
}

inline const char* findCRLF(const char* data, std::size_t len) noexcept {
    if (len < 2) return nullptr;
#if defined(BH_SIMD_X86)
    const SimdLevel level = activeLevel();
    if (level == SimdLevel::AVX512 && len >= kAvx512MinBytes) {
        return x86::findCRLFAvx512(data, len);
    }
    if ((level == SimdLevel::AVX512 || level == SimdLevel::AVX2) && len >= 33) {
        return x86::findCRLFAvx2(data, len);
    }
    if (level != SimdLevel::Scalar && len >= 17) {
        return x86::findCRLFSse2(data, len);
    }
    return scalar::findCRLF(data, len);
#elif defined(BH_SIMD_NEON)
    const std::size_t limit = len - 1;
    const uint8x16_t cr = vdupq_n_u8(static_cast<std::uint8_t>('\r'));
    std::size_t i = 0;
    for (; i + 16 <= limit; i += 16) {
        const uint8x16_t chunk = vld1q_u8(reinterpret_cast<const std::uint8_t*>(data + i));
        const uint8x16_t eq = vceqq_u8(chunk, cr);
        const uint8x8_t narrowed = vshrn_n_u16(vreinterpretq_u16_u8(eq), 4);
        std::uint64_t mask = vget_lane_u64(vreinterpret_u64_u8(narrowed), 0);
        while (mask != 0) {
            const std::size_t idx = static_cast<std::size_t>(std::countr_zero(mask) >> 2);
            if (data[i + idx + 1] == '\n') return data + i + idx;
            mask &= ~(0xFULL << (idx * 4));
        }
    }
    return scalar::findCRLF(data + i, len - i);
#else
    return scalar::findCRLF(data, len);
#endif
}

inline void toLowerAscii(char* dst, const char* src, std::size_t len) noexcept {
#if defined(BH_SIMD_X86)
    const SimdLevel level = activeLevel();
    if (level == SimdLevel::AVX512 && len >= kAvx512MinBytes) {
        x86::toLowerAsciiAvx512(dst, src, len);
        return;
    }
    if ((level == SimdLevel::AVX512 || level == SimdLevel::AVX2) && len >= 32) {
        x86::toLowerAsciiAvx2(dst, src, len);
        return;
    }
    if (level != SimdLevel::Scalar && len >= 16) {
        x86::toLowerAsciiSse2(dst, src, len);
        return;
    }
    scalar::toLowerAscii(dst, src, len);
#elif defined(BH_SIMD_NEON)
    const uint8x16_t lo = vdupq_n_u8('A');
    const uint8x16_t hi = vdupq_n_u8('Z');
    const uint8x16_t bit = vdupq_n_u8(0x20);
    std::size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        const uint8x16_t v = vld1q_u8(reinterpret_cast<const std::uint8_t*>(src + i));
        const uint8x16_t upper = vandq_u8(vcgeq_u8(v, lo), vcleq_u8(v, hi));
        const uint8x16_t out = vorrq_u8(v, vandq_u8(upper, bit));
        vst1q_u8(reinterpret_cast<std::uint8_t*>(dst + i), out);
    }
    scalar::toLowerAscii(dst + i, src + i, len - i);
#else
    scalar::toLowerAscii(dst, src, len);
#endif
}

inline void xorMask4(char* dst, const unsigned char* src, std::size_t len,
                     const unsigned char mask[4]) noexcept {
#if defined(BH_SIMD_X86)
    std::uint32_t mask32 = 0;
    std::memcpy(&mask32, mask, 4);
    const SimdLevel level = activeLevel();
    if (level == SimdLevel::AVX512 && len >= kAvx512MinBytes) {
        x86::xorMask4Avx512(dst, src, len, mask32, mask);
        return;
    }
    if ((level == SimdLevel::AVX512 || level == SimdLevel::AVX2) && len >= 32) {
        x86::xorMask4Avx2(dst, src, len, mask32, mask);
        return;
    }
    if (level != SimdLevel::Scalar && len >= 16) {
        x86::xorMask4Sse2(dst, src, len, mask32, mask);
        return;
    }
    scalar::xorMask4(dst, src, len, mask);
#elif defined(BH_SIMD_NEON)
    std::uint32_t mask32 = 0;
    std::memcpy(&mask32, mask, 4);
    const uint8x16_t vmask = vreinterpretq_u8_u32(vdupq_n_u32(mask32));
    std::size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        const uint8x16_t v = vld1q_u8(src + i);
        vst1q_u8(reinterpret_cast<std::uint8_t*>(dst + i), veorq_u8(v, vmask));
    }
    for (; i < len; ++i) dst[i] = static_cast<char>(src[i] ^ mask[i & 3]);
#else
    scalar::xorMask4(dst, src, len, mask);
#endif
}

}  // namespace bh_http::simd
