#pragma once
#include "bh_http/HttpStream.hpp"
#include <trantor/net/EventLoop.h>

namespace bh_http {
struct ServerConfig;
namespace detail { struct QuicResources; }

// Owned and driven by one event loop, including TLS, QUIC timers and QPACK.
struct Http3Server {
    using Dispatch = std::function<void(Request&&, HttpStreamPtr)>;
    static std::unique_ptr<Http3Server> start(trantor::EventLoop*, const ServerConfig&, Dispatch,
                                              std::shared_ptr<detail::QuicResources>);
    virtual ~Http3Server() = default;
    virtual void drain() = 0;
    virtual bool busy() const = 0;
};
}
