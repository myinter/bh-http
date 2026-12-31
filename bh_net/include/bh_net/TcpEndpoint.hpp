#pragma once
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include "Channel.hpp"
#include <BHCppHPToolKit/HPContainer/PooledBuffer.hpp>
#include <BHCppHPToolKit/Memory/ThreadScratch.hpp>

#include <trantor/net/EventLoop.h>
#include <trantor/net/InetAddress.h>
#include <trantor/net/TcpServer.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include <typeinfo>

namespace bh_net {

// Pluggable TCP stream framing codec (returns false if protocol error / frame exceeds maxBytes).
struct ICodec {
    using FrameCallback = std::function<void(std::string_view frame)>;
    virtual ~ICodec() = default;
    virtual bool decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const = 0;
    virtual PooledString encode(std::string_view payload) const = 0;

};

// Classic IM / RPC framing: 4-byte big-endian unsigned length prefix + payload bytes.
class LengthFieldCodec : public ICodec {
public:
    explicit LengthFieldCodec(std::size_t maxFrameBytes = 1024 * 1024)
        : maxFrameBytes_(maxFrameBytes) {}

    bool decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const override;
    PooledString encode(std::string_view payload) const override;
    PooledBuffer encodeBuffer(std::string_view payload) const;
    // 将编码结果直接写入调用方复用的 ThreadScratch 缓冲区，避免分配/归还。
    void encodeInto(std::string_view payload, PooledBuffer& out) const;

private:
    std::size_t maxFrameBytes_;
};

// Delimiter-based framing (e.g., "\r\n" or "\n" text/line protocols).
class DelimiterCodec : public ICodec {
public:
    explicit DelimiterCodec(std::string delimiter = "\n", std::size_t maxFrameBytes = 64 * 1024)
        : delimiter_(std::move(delimiter)), maxFrameBytes_(maxFrameBytes) {}

    bool decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const override;
    PooledString encode(std::string_view payload) const override;
    PooledBuffer encodeBuffer(std::string_view payload) const;
    void encodeInto(std::string_view payload, PooledBuffer& out) const;

    std::size_t delimiterSize() const noexcept { return delimiter_.size(); }

private:
    std::string delimiter_;
    std::size_t maxFrameBytes_;
};

// Raw stream passthrough (delivers all currently readable bytes immediately).
class RawStreamCodec : public ICodec {
public:
    bool decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const override;
    PooledString encode(std::string_view payload) const override;
    PooledBuffer encodeBuffer(std::string_view payload) const;
    void encodeInto(std::string_view payload, PooledBuffer& out) const;
};

// TCP 编码工作区：同步 send 内复用，异常放大后归还底层内存块。
struct TcpEncodeScratch {
    PooledBuffer frame{BlockMemPool::threadLocal()};

    void clear() noexcept { frame.clear(); }
    void trim() noexcept {
        if (frame.capacity() > 64 * 1024)
            frame = PooledBuffer(BlockMemPool::threadLocal());
    }
};

// Preserve ICodec's vtable for existing custom codec implementations. Exact
// built-in types use the binary path; subclasses keep their encode() override.
inline void encodeInto(const ICodec& codec, std::string_view payload, PooledBuffer& out) {
    if (typeid(codec) == typeid(LengthFieldCodec)) {
        static_cast<const LengthFieldCodec&>(codec).encodeInto(payload, out);
        return;
    }
    if (typeid(codec) == typeid(DelimiterCodec)) {
        static_cast<const DelimiterCodec&>(codec).encodeInto(payload, out);
        return;
    }
    if (typeid(codec) == typeid(RawStreamCodec)) {
        static_cast<const RawStreamCodec&>(codec).encodeInto(payload, out);
        return;
    }
    auto text = codec.encode(payload);
    out.clear();
    out.append(text.view());
}

inline PooledBuffer encodeBuffer(const ICodec& codec, std::string_view payload) {
    PooledBuffer result(BlockMemPool::global());
    encodeInto(codec, payload, result);
    return result;
}

// send(data, size) consumes or copies the bytes before returning.
template<class Connection>
void sendEncoded(Connection& conn, const ICodec& codec, std::string_view payload) {
    if (typeid(codec) == typeid(RawStreamCodec)) {
        if (!payload.empty()) conn.send(payload.data(), payload.size());
    } else if (typeid(codec) == typeid(LengthFieldCodec) || typeid(codec) == typeid(DelimiterCodec)) {
        auto lease = ThreadScratch<TcpEncodeScratch>::acquire();
        encodeInto(codec, payload, lease->frame);
        conn.send(lease->frame.data(), lease->frame.size());
    } else {
        auto encoded = codec.encode(payload);
        conn.send(encoded.data(), encoded.size());
    }
}

struct TcpHandlers {
    std::function<void(const ChannelPtr&)> onConnect;
    std::function<void(const ChannelPtr&, std::string_view)> onPacket;
    std::function<void(const ChannelPtr&)> onClose;
#ifdef BH_HTTP_ENABLE_JSON
    JsonHandler onJson;
#endif
};

class TcpEndpoint {
public:
    TcpEndpoint(trantor::EventLoop* loop,
                const trantor::InetAddress& listenAddr,
                std::string name,
                std::shared_ptr<ICodec> codec,
                TcpHandlers handlers,
                std::size_t ioThreads = 1,
                std::size_t initialReadBufferBytes = 0,
                trantor::WriteBackpressureLimits backpressure = {});
    ~TcpEndpoint();

    std::vector<trantor::EventLoop*> ioLoops() const;
    void start();
    void stop();
    std::uint16_t boundPort() const noexcept;

private:
    struct Impl;
    SegmentedUniquePtr<Impl> impl_;
};

}  // namespace bh_net
