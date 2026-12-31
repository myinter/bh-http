#include "bh_http/WebSocketUtf8.hpp"
#include "WebSocketUtf8Simd.hpp"

namespace bh_http::detail {
bool webSocketUtf8VectorsAvailable() noexcept { return utf8VectorsAvailable(); }
bool validateWebSocketUtf8(std::string_view bytes) noexcept {
    if (utf8VectorsAvailable()) return validateUtf8VectorsIfAvailable(bytes);
    WebSocketUtf8 state;
    return state.consume(bytes, false) && state.consume({}, true);
}
}
