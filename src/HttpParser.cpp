#include "bh_http/HttpParser.hpp"
#include "SimdScan.hpp"
#include "BodyReuse.hpp"
#include "Scratch.hpp"

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <algorithm>
#include <charconv>
#include <cctype>

namespace bh_http {

#ifdef BH_LINUX_BIO_PROBE
extern "C" void bh_probe_return();
void detail::BodyReuse::countReturn() { bh_probe_return(); }
#endif

namespace {

Method parseMethod(std::string_view text) noexcept {
    if (text == "GET") return Method::Get;
    if (text == "POST") return Method::Post;
    if (text == "PUT") return Method::Put;
    if (text == "DELETE") return Method::Delete;
    if (text == "PATCH") return Method::Patch;
    if (text == "HEAD") return Method::Head;
    if (text == "OPTIONS") return Method::Options;
    return Method::Other;
}

std::string_view trimSpaces(std::string_view s) noexcept {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
    return s;
}

std::string_view toLowerAsciiInto(std::string_view s, PooledString& out) {
    out.resizeForOverwrite(s.size());
    simd::toLowerAscii(out.data(), s.data(), s.size());
    return out.view();
}

bool containsIgnoreCase(std::string_view haystack, std::string_view needle) noexcept {
    if (needle.empty() || needle.size() > haystack.size()) return false;
    for (std::size_t i = 0; i + needle.size() <= haystack.size(); ++i) {
        bool match = true;
        for (std::size_t j = 0; j < needle.size(); ++j) {
            char a = haystack[i + j];
            char b = needle[j];
            if (a >= 'A' && a <= 'Z') a += ('a' - 'A');
            if (b >= 'A' && b <= 'Z') b += ('a' - 'A');
            if (a != b) {
                match = false;
                break;
            }
        }
        if (match) return true;
    }
    return false;
}

int hexVal(char c) noexcept {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

std::string_view urlDecodeInto(std::string_view s, PooledString& out) {
    out.clear();
    out.reserve(s.size());
    for (std::size_t i = 0; i < s.size(); ++i) {
        if (s[i] == '+') {
            out.push_back(' ');
        } else if (s[i] == '%' && i + 2 < s.size()) {
            const int hi = hexVal(s[i + 1]);
            const int lo = hexVal(s[i + 2]);
            if (hi >= 0 && lo >= 0) {
                out.push_back(static_cast<char>((hi << 4) | lo));
                i += 2;
                continue;
            }
            out.push_back(s[i]);
        } else {
            out.push_back(s[i]);
        }
    }
    return out.view();
}

bool hasCtlInLine(std::string_view line) noexcept {
    if (line.size() >= 128) {
        return simd::findByte(line.data(), line.size(), '\0') ||
               simd::findByte(line.data(), line.size(), '\r') ||
               simd::findByte(line.data(), line.size(), '\n');
    }
    for (char c : line) {
        if (c == '\0' || c == '\r' || c == '\n') return true;
    }
    return false;
}

bool needsUrlDecode(std::string_view raw) noexcept {
    for (char c : raw) {
        if (c == '%' || c == '+') return true;
    }
    return false;
}

void parseQueryString(Request& req, std::string_view query) {
    // Short plain queries benefit from skipping all per-field decode checks.
    const bool scanFields = query.size() >= 256 || query.find_first_of("%+") != std::string_view::npos;
    std::optional<ThreadScratch<detail::HttpParserScratch>::Lease> lease;
    auto decodeIfNeeded = [&](std::string_view raw, bool key) -> std::string_view {
        if (!scanFields || !needsUrlDecode(raw)) return raw;
        if (!lease) lease.emplace(ThreadScratch<detail::HttpParserScratch>::acquire());
        return urlDecodeInto(raw, key ? lease->get().queryKey : lease->get().queryValue);
    };
    std::size_t pos = 0;
    while (pos < query.size()) {
        const std::size_t amp = query.find('&', pos);
        const auto pair = (amp == std::string_view::npos)
                              ? query.substr(pos)
                              : query.substr(pos, amp - pos);
        if (!pair.empty()) {
            const std::size_t eq = pair.find('=');
            if (eq == std::string_view::npos) {
                const auto key = decodeIfNeeded(pair, true);
                req.setQueryParam(key, "");
            } else {
                const auto rawKey = pair.substr(0, eq);
                const auto rawValue = pair.substr(eq + 1);
                const auto key = decodeIfNeeded(rawKey, true);
                const auto value = decodeIfNeeded(rawValue, false);
                req.setQueryParam(key, value);
            }
        }
        if (amp == std::string_view::npos) break;
        pos = amp + 1;
    }
}

}  // namespace

Request makeRequest(std::string_view method, std::string_view target) {
    Request request = RequestPool::acquire(parseMethod(method), target);
    if (auto q = target.find('?'); q != std::string_view::npos)
        parseQueryString(request, target.substr(q + 1));
    return request;
}

void initializeRequest(Request& request, std::string_view method, std::string_view target) {
    request.resetForReuse(parseMethod(method), target);
    if (auto q = target.find('?'); q != std::string_view::npos)
        parseQueryString(request, target.substr(q + 1));
}

void HttpParser::resetState() noexcept {
    state_ = State::ExpectRequestLine;
    headerBytes_ = 0;
    lineScan_ = 0;
    contentLength_ = 0;
    if (streamState_) {
        streamState_->chunkRemaining = 0;
        streamState_->bodyConsumed = 0;
    }
    hasContentLength_ = false;
    hasTransferEncoding_ = false;
    chunked_ = false;
    http11_ = true;
    connectionClose_ = false;
    connectionKeepAlive_ = false;
    upgradeWebSocket_ = false;
}

// Called for every header; keep the common complete-line path in parseOne.
#if defined(_MSC_VER)
__forceinline
#elif defined(__GNUC__) || defined(__clang__)
__attribute__((always_inline)) inline
#else
inline
#endif
const char* HttpParser::findLine(trantor::MsgBuffer& buffer) noexcept {
    const auto size = buffer.readableBytes();
    // Complete short lines never need scan state or a state write.
    if (!lineScan_) {
        const auto* result = simd::findCRLF(buffer.peek(), size);
        if (!result && size >= 128) lineScan_ = size - 1;
        return result;
    }
    const auto start = std::min(lineScan_, size);
    const auto* result = simd::findCRLF(buffer.peek() + start, size - start);
    // Recheck the final byte when CR and LF arrive in separate reads.
    lineScan_ = !result && size >= 128 ? size - 1 : 0;
    return result;
}

void HttpParser::reset() {
    resetState();
    current_.reset();
    reset_segmented_raw_local(streamState_);
}

ParseStatus HttpParser::finish(OwnedParsedRequest& out) {
    out.keepAlive = !connectionClose_ && (http11_ || connectionKeepAlive_);
    out.isWebSocketUpgrade = upgradeWebSocket_;
    out.request = std::move(current_);
    // ExpectRequestLine acquires a fresh request before reading any fields.
    resetState();
    return ParseStatus::Complete;
}

ParseStatus HttpParser::parseOne(trantor::MsgBuffer& buffer, ParsedRequest& out) {
    OwnedParsedRequest owned;
    const auto status = parseOneOwned(buffer, owned);
    if (status == ParseStatus::Complete) {
        out.keepAlive = owned.keepAlive;
        out.isWebSocketUpgrade = owned.isWebSocketUpgrade;
        out.request = std::move(*owned.request);
    }
    return status;
}

ParseStatus HttpParser::parseOneOwned(trantor::MsgBuffer& buffer, OwnedParsedRequest& out) {
    return parseOneImpl(buffer, out, nullptr);
}

ParseStatus HttpParser::parseOneReusable(trantor::MsgBuffer& buffer, Request& reusable,
                                        ParsedMeta& meta, RequestPool::Handle& ownedOut) {
    OwnedParsedRequest out;
    meta = {};
    ownedOut.reset();
    const auto status = parseOneImpl(buffer, out, &reusable);
    if (status == ParseStatus::Complete) {
        meta.keepAlive = out.keepAlive;
        meta.isWebSocketUpgrade = out.isWebSocketUpgrade;
        meta.ownsHandle = static_cast<bool>(out.request);
        ownedOut = std::move(out.request);
        if (!meta.ownsHandle) RequestPool::recordReusableHit();
    } else if ((status == ParseStatus::NeedMore || status == ParseStatus::BodyBlocked) &&
               state_ != State::ExpectRequestLine && !current_) {
        // No pointer to the thread slot may survive the receive callback.
        current_ = RequestPool::promote(reusable);
    }
    return status;
}

ParseStatus HttpParser::parseOneImpl(trantor::MsgBuffer& buffer, OwnedParsedRequest& out,
                                    Request* reusable) {
    Request* request = current_.get();
    for (;;) {
        if (state_ == State::ExpectRequestLine) {
            const char* crlf = findLine(buffer);
            if (!crlf) {
                return buffer.readableBytes() > maxHeaderBytes_ ? ParseStatus::BadRequest
                                                                : ParseStatus::NeedMore;
            }
            const std::size_t lineLen = static_cast<std::size_t>(crlf - buffer.peek());
            headerBytes_ += lineLen + 2;
            if (headerBytes_ > maxHeaderBytes_) return ParseStatus::BadRequest;

            const std::string_view line(buffer.peek(), lineLen);
            const std::size_t sp1 = line.find(' ');
            const std::size_t sp2 = sp1 == std::string_view::npos ? sp1 : line.find(' ', sp1 + 1);
            if (sp1 == std::string_view::npos || sp2 == std::string_view::npos || sp1 == 0 || sp2 == sp1 + 1) {
                return ParseStatus::BadRequest;
            }
            const auto methodStr = line.substr(0, sp1);
            const auto targetStr = line.substr(sp1 + 1, sp2 - sp1 - 1);
            const auto versionStr = line.substr(sp2 + 1);
            if (versionStr != "HTTP/1.1" && versionStr != "HTTP/1.0") {
                return ParseStatus::BadRequest;
            }
            if (hasCtlInLine(line)) {
                return ParseStatus::BadRequest;
            }

            http11_ = (versionStr == "HTTP/1.1");
            if (reusable) {
                // The caller's guard has already cleared the slot.
                reusable->method_ = parseMethod(methodStr);
                reusable->target_ = targetStr;
                request = reusable;
            } else {
                current_ = RequestPool::acquireHandle(parseMethod(methodStr), targetStr);
                request = current_.get();
            }
            if (const auto q = targetStr.find('?'); q != std::string_view::npos)
                parseQueryString(*request, targetStr.substr(q + 1));
            if (forceHeaderMap_) {
                request->forceHeaderMapMode();
            }
            buffer.retrieve(lineLen + 2);
            state_ = State::ExpectHeaders;
            continue;
        }

        if (state_ == State::ExpectHeaders) {
            const char* crlf = findLine(buffer);
            if (!crlf) {
                return buffer.readableBytes() + headerBytes_ > maxHeaderBytes_
                           ? ParseStatus::BadRequest
                           : ParseStatus::NeedMore;
            }
            const std::size_t lineLen = static_cast<std::size_t>(crlf - buffer.peek());
            headerBytes_ += lineLen + 2;
            if (headerBytes_ > maxHeaderBytes_) return ParseStatus::BadRequest;

            if (lineLen == 0) {
                buffer.retrieve(2);
                if (hasTransferEncoding_ && hasContentLength_) {
                    return ParseStatus::BadRequest;
                }
                if (chunked_) {
                    state_ = State::ExpectChunkSize;
                    continue;
                }
                if (contentLength_ > 0) {
                    if (contentLength_ > maxBodyBytes_) return ParseStatus::PayloadTooLarge;
                    state_ = State::ExpectBody;
                    continue;
                }
                return finish(out);
            }

            const std::string_view line(buffer.peek(), lineLen);
            const char* colonPtr = simd::findByte(line.data(), line.size(), ':');
            if (!colonPtr || colonPtr == line.data()) {
                return ParseStatus::BadRequest;
            }
            const std::size_t colon = static_cast<std::size_t>(colonPtr - line.data());
            const std::string_view rawName = line.substr(0, colon);
            char lowerStack[64];
            std::optional<ThreadScratch<detail::HttpParserScratch>::Lease> lowerLease;
            std::string_view name;
            if (rawName.size() <= sizeof(lowerStack)) {
                const char* src = rawName.data();
                for (std::size_t i = 0; i < rawName.size(); ++i) {
                    const char c = src[i];
                    // RFC 9112 §5.1: no whitespace allowed between field-name and colon.
                    if (c == ' ' || c == '\t' || c == '\0' || c == '\r' || c == '\n') {
                        return ParseStatus::BadRequest;
                    }
                    lowerStack[i] = (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
                }
                name = std::string_view(lowerStack, rawName.size());
            } else {
                // RFC 9112 §5.1: no whitespace allowed between field-name and colon.
                if (hasCtlInLine(rawName) || rawName.find_first_of(" \t") != std::string_view::npos) {
                    return ParseStatus::BadRequest;
                }
                lowerLease.emplace(ThreadScratch<detail::HttpParserScratch>::acquire());
                name = toLowerAsciiInto(rawName, lowerLease->get().lowerHeader);
            }
            const std::string_view value = trimSpaces(line.substr(colon + 1));
            if (hasCtlInLine(value)) return ParseStatus::BadRequest;
            const char first = name.empty() ? '\0' : name[0];
            if (first == 'c' && name == "cookie") {
                const auto existing = request->header("cookie");
                if (!existing.empty()) {
                    auto lease = ThreadScratch<detail::HttpParserScratch>::acquire();
                    auto& joined = lease->cookieJoin;
                    joined.clear();
                    joined.append(existing);
                    joined.append("; ");
                    joined.append(value);
                    request->setHeader(name, joined.view());
                } else {
                    request->setHeader(name, value);
                }
            } else {
                request->setHeader(name, value);
            }

            if (first == 'c') {
                if (name == "content-length") {
                    std::size_t parsedLen = 0;
                    const auto res =
                        std::from_chars(value.data(), value.data() + value.size(), parsedLen);
                    if (res.ec != std::errc{} || res.ptr != value.data() + value.size()) {
                        return ParseStatus::BadRequest;
                    }
                    if (hasContentLength_ && contentLength_ != parsedLen) {
                        return ParseStatus::BadRequest;
                    }
                    hasContentLength_ = true;
                    contentLength_ = parsedLen;
                } else if (name == "connection") {
                    if (containsIgnoreCase(value, "close")) connectionClose_ = true;
                    if (!http11_ && containsIgnoreCase(value, "keep-alive")) connectionKeepAlive_ = true;
                }
            } else if (first == 't' && name == "transfer-encoding") {
                hasTransferEncoding_ = true;
                if (value.size() == 7 && containsIgnoreCase(value, "chunked")) {
                    chunked_ = true;
                } else {
                    return ParseStatus::BadRequest;
                }
            } else if (first == 'u' && name == "upgrade") {
                if (containsIgnoreCase(value, "websocket")) upgradeWebSocket_ = true;
            }

            buffer.retrieve(lineLen + 2);
            continue;
        }

        if (state_ == State::ExpectBody) {
            if (auto *consumer = bodyConsumer()) {
                auto &stream = *streamState_;
                const auto n = std::min(buffer.readableBytes(), contentLength_ - stream.bodyConsumed);
                if (!n) return ParseStatus::NeedMore;
                if (!(*consumer)(*request, std::string_view(buffer.peek(), n))) return ParseStatus::BodyBlocked;
                buffer.retrieve(n);
                stream.bodyConsumed += n;
                if (stream.bodyConsumed == contentLength_) return finish(out);
                continue;
            }
            if (buffer.readableBytes() < contentLength_) {
                // A fragmented body has already started. Bound speculative
                // growth to one pool block and avoid reserving on headers alone.
                if (buffer.readableBytes() >= 256 &&
                    contentLength_ <= 16 * 1024 - trantor::MsgBuffer::kBufferOffset)
                    buffer.reserveWritableBytes(contentLength_ - buffer.readableBytes());
                return ParseStatus::NeedMore;
            }
            // Zero-copy body handoff: move the MsgBuffer storage into a shared
            // owner referenced by the Request instead of copying the body bytes.
            // Pipelined trailing bytes stay in the connection buffer; when they
            // are smaller than the body we only copy those trailing bytes.
            const std::size_t readable = buffer.readableBytes();
            const std::size_t trailing = readable - contentLength_;
            if (contentLength_ >= detail::BodyReuse::minBodyBytes && trailing <= contentLength_) {
                if (!trailing && contentLength_ <= 16384 - trantor::MsgBuffer::kBufferOffset &&
                    detail::BodyReuse::accepts(buffer)) {
                    auto owner = make_segmented_shared<detail::BodyReuse::Detached>(buffer);
                    detail::BodyReuse::track(owner);
                    const std::string_view view(owner->bytes.peek(), contentLength_);
                    request->borrowBody(view, std::move(owner));
                    return finish(out);
                }
                auto owner = make_segmented_shared<trantor::MsgBuffer>(std::move(buffer));
                // 先在移交 owner 之前取出视图：函数实参求值顺序未指定，
                // 若在同一个调用里同时 `owner->peek()` 与 `std::move(owner)`，
                // shared_ptr 转换移动后 owner 可能已为空导致空指针解引用。
                // Take the view before moving the owner: argument evaluation
                // order is unspecified, and moving `owner` into the parameter
                // first would leave `owner->peek()` dereferencing null.
                const std::string_view bodyView(owner->peek(), contentLength_);
                if (trailing > 0) {
                    // The moved-from MsgBuffer is empty; append allocates fresh
                    // storage and copies only the following pipelined bytes.
                    buffer.append(owner->peek() + contentLength_, trailing);
                }
                request->borrowBody(bodyView, std::move(owner));
            } else {
                request->appendBody(std::string_view(buffer.peek(), contentLength_));
                buffer.retrieve(contentLength_);
            }
            return finish(out);
        }

        if (state_ == State::ExpectChunkSize) {
            const char* crlf = simd::findCRLF(buffer.peek(), buffer.readableBytes());
            if (!crlf) {
                if (buffer.readableBytes() > maxHeaderBytes_) return ParseStatus::BadRequest;
                return ParseStatus::NeedMore;
            }
            const std::size_t lineLen = static_cast<std::size_t>(crlf - buffer.peek());
            headerBytes_ += lineLen + 2;
            if (headerBytes_ > maxHeaderBytes_) return ParseStatus::BadRequest;
            std::string_view line(buffer.peek(), lineLen);
            if (const auto semi = line.find(';'); semi != std::string_view::npos) {
                line = line.substr(0, semi);
            }
            line = trimSpaces(line);
            std::size_t chunkLen = 0;
            const auto res = std::from_chars(line.data(), line.data() + line.size(), chunkLen, 16);
            if (res.ec != std::errc{} || res.ptr != line.data() + line.size()) {
                return ParseStatus::BadRequest;
            }
            buffer.retrieve(lineLen + 2);
            if (chunkLen == 0) {
                state_ = State::ExpectTrailer;
            } else {
                auto &stream = ensureStreamState();
                if (chunkLen > maxBodyBytes_ - (stream.consumer ? stream.bodyConsumed : request->body().size())) {
                    return ParseStatus::PayloadTooLarge;
                }
                stream.chunkRemaining = chunkLen;
                state_ = State::ExpectChunkData;
            }
            continue;
        }

        if (state_ == State::ExpectChunkData) {
            auto &stream = ensureStreamState();
            const auto n = std::min(buffer.readableBytes(), stream.chunkRemaining);
            if (n == 0) return ParseStatus::NeedMore;
            if (stream.consumer) {
                if (!(*stream.consumer)(*request, std::string_view(buffer.peek(), n))) return ParseStatus::BodyBlocked;
                stream.bodyConsumed += n;
            } else {
                request->appendBody(std::string_view(buffer.peek(), n));
            }
            buffer.retrieve(n);
            stream.chunkRemaining -= n;
            if (stream.chunkRemaining == 0) state_ = State::ExpectChunkCrlf;
            continue;
        }

        if (state_ == State::ExpectChunkCrlf) {
            if (buffer.readableBytes() < 2) {
                return ParseStatus::NeedMore;
            }
            if (buffer.peek()[0] != '\r' || buffer.peek()[1] != '\n') {
                return ParseStatus::BadRequest;
            }
            buffer.retrieve(2);
            state_ = State::ExpectChunkSize;
            continue;
        }

        if (state_ == State::ExpectTrailer) {
            const char* crlf = simd::findCRLF(buffer.peek(), buffer.readableBytes());
            if (!crlf) {
                if (buffer.readableBytes() > maxHeaderBytes_) return ParseStatus::BadRequest;
                return ParseStatus::NeedMore;
            }
            const std::size_t lineLen = static_cast<std::size_t>(crlf - buffer.peek());
            headerBytes_ += lineLen + 2;
            if (headerBytes_ > maxHeaderBytes_) return ParseStatus::BadRequest;
            buffer.retrieve(lineLen + 2);
            if (lineLen == 0) {
                return finish(out);
            }
            continue;
        }
    }
}

ParseStatus HttpParser::parse(trantor::MsgBuffer& buffer, std::vector<ParsedRequest>& out, std::size_t maxRequests) {
    while (out.size() < maxRequests) {
        ParsedRequest item;
        const auto status = parseOne(buffer, item);
        if (status == ParseStatus::Complete) {
            out.push_back(std::move(item));
            continue;
        }
        if (status == ParseStatus::NeedMore || status == ParseStatus::BodyBlocked) {
            return out.empty() ? status : ParseStatus::Complete;
        }
        return status;
    }
    return ParseStatus::Complete;
}

}  // namespace bh_http
