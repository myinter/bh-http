#pragma once

#include "Channel.hpp"

#include <trantor/net/EventLoop.h>
#include <trantor/net/InetAddress.h>
#include <trantor/net/TcpServer.h>
#include <trantor/utils/MsgBuffer.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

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

private:
    std::string delimiter_;
    std::size_t maxFrameBytes_;
};

// Raw stream passthrough (delivers all currently readable bytes immediately).
class RawStreamCodec : public ICodec {
public:
    bool decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const override;
    PooledString encode(std::string_view payload) const override;
};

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
                std::size_t initialReadBufferBytes = 0);
    ~TcpEndpoint();

    std::vector<trantor::EventLoop*> ioLoops() const;
    void start();
    void stop();
    std::uint16_t boundPort() const noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace bh_net
