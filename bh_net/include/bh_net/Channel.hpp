#pragma once

#ifdef BH_HTTP_ENABLE_JSON
#include "bh_net/Json.hpp"
#endif

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace bh_net {

// Unified transport-agnostic message channel shared by Raw TCP, WebSocket, and future QUIC streams.
class IMessageChannel {
public:
    using HighWaterCallback = std::function<void(std::size_t pendingBytes)>;

    virtual ~IMessageChannel() = default;

    virtual std::uint64_t id() const noexcept = 0;
    virtual bool isOpen() const noexcept = 0;
    virtual std::string peerAddress() const = 0;

    // Zero-copy shared send: broadcast messages serialize once and share ownership across all peers.
    virtual void send(std::shared_ptr<const PooledString> payload, bool binary = true) = 0;
    // Non-owning const-ref entry point for fan-out broadcasts (avoids per-peer refcount churn
    // when the channel only reads payload->view() or forwards it directly).
    virtual void sendShared(const std::shared_ptr<const PooledString>& payload, bool binary = true) {
        send(payload, binary);
    }
    virtual void send(std::string_view payload, bool binary = true) = 0;
#ifdef BH_HTTP_ENABLE_JSON
    template<class Value>
    bool sendJson(const Value* value) {
        json::Encoded bytes(value);
        if (!bytes || !isOpen()) return false;
        send(bytes.view(), false);
        return true;
    }
#endif
    virtual void close() = 0;

    virtual void setHighWaterMark(std::size_t bytes, HighWaterCallback callback) = 0;
};

using ChannelPtr = std::shared_ptr<IMessageChannel>;
#ifdef BH_HTTP_ENABLE_JSON
using JsonHandler = std::function<void(const ChannelPtr&, json::Document)>;
#endif
using ChannelWeakPtr = std::weak_ptr<IMessageChannel>;

}  // namespace bh_net
