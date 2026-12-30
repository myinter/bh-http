#include "../third_party/yyjson/src/JsonSimd.hpp"
#include <yyjson.h>
#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>

namespace {
using namespace bh_http::json_simd;
void check(bool ok) {
    if (!ok) std::abort();
}

void verifyKernel(SimdLevel level, size_t width) {
    auto copy = select(level);
    std::array<Byte, 264> src{}, dst{};
    // Exercise unaligned loads/stores, block boundaries, and both slash modes.
    for (unsigned len : {0u, 15u, 16u, 31u, 32u, 63u, 64u, 65u, 127u, 128u, 129u, 255u, 256u}) {
        src.fill('a');
        dst.fill(0xcc);
        const size_t step = level == SimdLevel::AVX512 && len < 128 ? 32 : width;
        const auto n = copy(dst.data()+3, src.data()+1, len, 0);
        check(n == (step ? len / step * step : 0));
        check(std::memcmp(src.data()+1, dst.data()+3, n) == 0);
        check(dst[2] == 0xcc && dst[n+3] == 0xcc);
    }
    if (!width) return;
    // An incomplete three-byte sequence must be left entirely to yyjson.
    for (unsigned prefix = 0; prefix < 64; ++prefix) {
        std::string text(prefix, 'x');
        for (int i = 0; i < 64; ++i) text += "中文a";
        auto data = reinterpret_cast<const Byte*>(text.data());
        std::string out(text.size(), ' ');
        auto n = copy(reinterpret_cast<Byte*>(out.data()), data, text.size(), AllowCjk);
        check(n == copy(nullptr, data, text.size(), AllowCjk));
        check(n <= text.size() && text.size() - n < width);
        check(n == text.size() || (data[n] & 0xc0) != 0x80);
        check(out.compare(0, n, text, 0, n) == 0);
        for (unsigned j = 0; j < 3; ++j) {
            auto old = text[prefix + j];
            text[prefix + j] = j ? 'x' : static_cast<char>(0xed);
            check(copy(nullptr, data, text.size(), AllowCjk) <= prefix);
            text[prefix + j] = old;
        }
    }
    for (int slash : {0, 1}) {
        for (unsigned pos = 0; pos < 192; ++pos) {
            for (unsigned b = 0; b <= 255; ++b) {
                src[pos+1] = static_cast<Byte>(b);
                dst.fill(0xcc);
                const auto n = copy(dst.data()+3, src.data()+1, 192, slash);
                const bool stop = b < 32 || b >= 128 || b == '"' || b == '\\' || (slash && b == '/');
                check(n == (stop ? pos / width * width : 192));
                check(std::memcmp(dst.data()+3, src.data()+1, n) == 0);
                check(dst[2] == 0xcc && dst[n+3] == 0xcc);
            }
            src[pos+1] = 'a';
        }
    }
}

// Exercise the real C entry point before Server::start(), including concurrent first use.
void roundTrip() {
    std::string input(4096, 'x');
    input.replace(127, 3, "\xe4\xb8\xad");
    input.append("/\\\"\n");
    auto *doc = yyjson_mut_doc_new(nullptr);
    check(doc != nullptr);
    auto *value = yyjson_mut_strn(doc, input.data(), input.size());
    size_t size = 0;
    char *encoded = yyjson_mut_val_write(value, YYJSON_WRITE_ESCAPE_SLASHES, &size);
    check(encoded && std::string_view(encoded, size).find("\\/") != std::string_view::npos);
    auto *read = yyjson_read(encoded, size, 0);
    check(read && std::string_view(yyjson_get_str(yyjson_doc_get_root(read))) == input);
    yyjson_doc_free(read);
    std::free(encoded);
    yyjson_mut_doc_free(doc);
}
}

void validateUtf8() {
    std::string text;
    for (int i=0; i<96; ++i) text += "中文";
    for (auto invalid : {"\xe0\x80\x80", "\xed\xa0\x80", "\xe4\xb8", "\x80", "\xf4\x90\x80\x80"}) {
        std::string input = "\"" + text + invalid + "\"";
        yyjson_read_err error{};
        check(!yyjson_read_opts(input.data(), input.size(), 0, nullptr, &error));
        check(error.pos == text.size() + 1);
    }
    auto input = "\"" + text + "\\n🌏\"";
    auto doc = yyjson_read(input.data(), input.size(), 0);
    check(doc != nullptr);
    auto out = yyjson_write(doc, YYJSON_WRITE_ESCAPE_UNICODE, nullptr);
    check(out && std::string_view(out).starts_with("\"\\u4E2D"));
    std::free(out);
    yyjson_doc_free(doc);
}

void verifyStrings() {
    // Cross every possible alignment of SSE, AVX, and NEON blocks.
    for (unsigned offset = 0; offset < 64; ++offset) {
        std::string prefix(offset, 'x');
        std::string text = prefix;
        for (int i = 0; i < 32; ++i) text += "🙂🌏🚀🍎";
        for (int i = 0; i < 32; ++i) text += "中文🙂a🌏";
        for (int i = 0; i < 64; ++i) text += "x\n\"/\\\r\b\f\t";
        text += "🌏";
        for (auto flags : {0u, YYJSON_WRITE_ESCAPE_UNICODE, YYJSON_WRITE_ESCAPE_SLASHES}) {
            auto mut = yyjson_mut_doc_new(nullptr);
            check(mut != nullptr);
            auto str = yyjson_mut_strn(mut, text.data(), text.size());
            size_t size;
            auto encoded = yyjson_mut_val_write(str, flags, &size);
            check(encoded != nullptr);
            auto doc = yyjson_read(encoded, size, 0);
            check(doc && std::string_view(yyjson_get_str(yyjson_doc_get_root(doc))) == text);
            yyjson_doc_free(doc);
            yyjson_mut_doc_free(mut);
            std::free(encoded);
        }
        for (auto invalid : {"\xf0\x8f\xbf\xbf", "\xf0\x90\x80x",
                             "\xf0\x9f\x90", "\xf5\x80\x80\x80"}) {
            std::string input = "\"" + prefix + invalid + text + "\"";
            yyjson_read_err err{};
            check(!yyjson_read_opts(input.data(), input.size(), 0, nullptr, &err));
            check(err.pos == offset+1);
            auto mut = yyjson_mut_doc_new(nullptr);
            check(mut != nullptr);
            auto str = yyjson_mut_strn(mut, input.data()+1, input.size()-2);
            check(!yyjson_mut_val_write(str, 0, nullptr));
            yyjson_mut_doc_free(mut);
        }
    }
    std::string json = "{";
    for (int i = 0; i < 192; ++i) {
        if (i) json += ',';
        json += "\"field" + std::to_string(i) + "\":";
        json += i%2 ? "\"active\"" : "\"中文\"";
    }
    json += '}';
    auto doc = yyjson_read(json.data(), json.size(), 0);
    check(doc != nullptr);
    auto out = yyjson_write(doc, 0, nullptr);
    check(out && json == out);
    std::free(out);
    yyjson_doc_free(doc);
}

int main() {
    std::array<std::thread, 8> threads;
    for (auto &t : threads) t = std::thread(roundTrip);
    for (auto &t : threads) t.join();
    check(std::string_view(bh_yyjson_simd_backend()) == bh_http::simd::backendName());
    std::printf("yyjson writer: %s\n", bh_yyjson_simd_backend());
    validateUtf8();
    verifyStrings();
    verifyKernel(SimdLevel::Scalar, 0);
    const auto active = bh_http::simd::activeLevel();
    if (active == SimdLevel::NEON) verifyKernel(SimdLevel::NEON, 16);
    if (active >= SimdLevel::SSE2) verifyKernel(SimdLevel::SSE2, 16);
    if (active >= SimdLevel::AVX2) verifyKernel(SimdLevel::AVX2, 32);
    if (active >= SimdLevel::AVX512) verifyKernel(SimdLevel::AVX512, 64);
}
