#pragma once
#include <cstdint>
#include <cstring>
#include <string_view>

namespace bh_http::detail {
// Complete-message vector validation. Incremental messages use the state machine.
bool validateWebSocketUtf8(std::string_view bytes) noexcept;
bool webSocketUtf8VectorsAvailable() noexcept;
// RFC 3629. Carry only the next continuation range and count across frames.
// Restrict the first continuation to exclude overlongs, surrogates and > U+10FFFF.
class WebSocketUtf8 {
    unsigned char remaining_ = 0, low_ = 0x80, high_ = 0xbf;
public:
    bool consume(std::string_view bytes, bool final) noexcept {
        if (!remaining_ && final && bytes.size() >= 64 && webSocketUtf8VectorsAvailable())
            return validateWebSocketUtf8(bytes);
        while (!bytes.empty()) {
            if (!remaining_ && bytes.size() >= 8) {
                std::uint64_t word;
                std::memcpy(&word, bytes.data(), sizeof word);
                if (!(word & 0x8080808080808080ULL)) {
                    bytes.remove_prefix(8);
                    continue;
                }
            }
            const auto c = static_cast<unsigned char>(bytes.front());
            bytes.remove_prefix(1);
            if (remaining_) {
                if (c < low_ || c > high_) return false;
                --remaining_;
                low_ = 0x80;
                high_ = 0xbf;
            } else if (c >= 0x80) {
                if (c < 0xc2 || c > 0xf4) return false;
                remaining_ = c < 0xe0 ? 1 : c < 0xf0 ? 2 : 3;
                if (c == 0xe0) low_ = 0xa0;
                if (c == 0xed) high_ = 0x9f;
                if (c == 0xf0) low_ = 0x90;
                if (c == 0xf4) high_ = 0x8f;
            }
        }
        return !final || !remaining_;
    }
};
} // namespace bh_http::detail
