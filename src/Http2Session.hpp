#pragma once
#include "bh_http/HttpStream.hpp"
#include <trantor/net/TcpConnection.h>

namespace bh_net { class BlockingPool; }

namespace bh_http {
struct ServerConfig;
namespace detail { class ReusableStream; }

// Only the connection loop enters the codec. Worker replies are posted back.
struct Http2Session {
    using DispatchRequest = std::function<void(Request&, Response&, detail::ReusableStream&)>;
    static std::shared_ptr<Http2Session> create(const trantor::TcpConnectionPtr&,
                                                const ServerConfig&, DispatchRequest, bh_net::BlockingPool&);
    virtual ~Http2Session() = default;
    virtual void receive(trantor::MsgBuffer&) = 0;
    virtual void flush() = 0;
    virtual void drain() = 0;
    virtual bool busy() const = 0;
    virtual void disconnect() = 0;
};
} // namespace bh_http
