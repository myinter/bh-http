#pragma once
#include "bh_http/HttpStream.hpp"
#include <trantor/net/EventLoop.h>

namespace bh_net { class BlockingPool; }

namespace bh_http {
struct ServerConfig;
namespace detail { struct QuicResources; class ReusableStream; }

// Owned and driven by one event loop, including TLS, QUIC timers and QPACK.
struct Http3Server {
    using Dispatch = std::function<void(Request&, Response&, detail::ReusableStream&)>;
    static std::shared_ptr<Http3Server> start(trantor::EventLoop*, const ServerConfig&, Dispatch,
                                              std::shared_ptr<detail::QuicResources>, bh_net::BlockingPool&);
    virtual ~Http3Server() = default;
    virtual void drain() = 0;
    virtual bool busy() const = 0;
};
}
