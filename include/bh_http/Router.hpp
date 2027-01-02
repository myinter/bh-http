#pragma once

#include "HttpStream.hpp"
#include "HttpTypes.hpp"
#include "bh_net/Runtime.hpp"
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace bh_http {

using Handler = std::function<Response(const Request&)>;
using InlineHandler = std::function<void(const Request&, Response&)>;
using AsyncHandler = std::function<bh_net::Task(Request, HttpStreamPtr)>;
using Next = std::function<Response(Request&)>;
using Middleware = std::function<Response(Request&, Next)>;

struct RouteMatch {
    bool found = false;
    bool methodNotAllowed = false;
    Dispatch dispatch = Dispatch::Worker;
    Handler handler;
    AsyncHandler asyncHandler;
    std::vector<Middleware> middlewares;
};

// Zero-copy borrowed view into an immutable Router entry (valid while Router is unchanged).
struct RouteRef {
    bool found = false;
    bool methodNotAllowed = false;
    Dispatch dispatch = Dispatch::Worker;
    const Handler* handler = nullptr;
    const AsyncHandler* asyncHandler = nullptr;
    const std::vector<Middleware>* globalMiddlewares = nullptr;
    const std::vector<Middleware>* routeMiddlewares = nullptr;
    const InlineHandler* inlineHandler = nullptr;
};

class RouteGroup;

// Zero-regex segment-based router supporting:
//   - Static segments: /api/posts
//   - Named params:    /api/posts/:slug, /api/admin/posts/:id/comments/:commentId
//   - Dot params:      /media/:hash.:ext
//   - Wildcard tail:   /posts/*, /admin/*
class Router {
public:
    Router();
    ~Router();

    void use(Middleware middleware);

    void addRoute(Method method, std::string_view pattern, Handler handler,
                  Dispatch dispatch = Dispatch::Worker,
                  std::vector<Middleware> groupMiddlewares = {});

    void addRoute(Method method, std::string_view pattern, InlineHandler handler,
                  Dispatch dispatch = Dispatch::Inline,
                  std::vector<Middleware> groupMiddlewares = {});

    void addAsyncRoute(Method method, std::string_view pattern, AsyncHandler handler,
                       std::vector<Middleware> groupMiddlewares = {},
                       Dispatch dispatch = Dispatch::Worker);

    void get(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        addRoute(Method::Get, pattern, std::move(handler), dispatch);
    }
    void post(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        addRoute(Method::Post, pattern, std::move(handler), dispatch);
    }
    void put(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        addRoute(Method::Put, pattern, std::move(handler), dispatch);
    }
    void delete_(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        addRoute(Method::Delete, pattern, std::move(handler), dispatch);
    }
    void options(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Inline) {
        addRoute(Method::Options, pattern, std::move(handler), dispatch);
    }

    void get(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { addRoute(Method::Get, p, std::move(h), d); }
    void post(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { addRoute(Method::Post, p, std::move(h), d); }
    void put(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { addRoute(Method::Put, p, std::move(h), d); }
    void delete_(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { addRoute(Method::Delete, p, std::move(h), d); }
    void options(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { addRoute(Method::Options, p, std::move(h), d); }

    void getAsync(std::string_view pattern, AsyncHandler handler,
                  Dispatch dispatch = Dispatch::Worker) {
        addAsyncRoute(Method::Get, pattern, std::move(handler), {}, dispatch);
    }
    void postAsync(std::string_view pattern, AsyncHandler handler,
                   Dispatch dispatch = Dispatch::Worker) {
        addAsyncRoute(Method::Post, pattern, std::move(handler), {}, dispatch);
    }
    void putAsync(std::string_view pattern, AsyncHandler handler,
                  Dispatch dispatch = Dispatch::Worker) {
        addAsyncRoute(Method::Put, pattern, std::move(handler), {}, dispatch);
    }
    void deleteAsync(std::string_view pattern, AsyncHandler handler,
                     Dispatch dispatch = Dispatch::Worker) {
        addAsyncRoute(Method::Delete, pattern, std::move(handler), {}, dispatch);
    }

    RouteGroup group(std::string prefix, std::vector<Middleware> middlewares = {});

    RouteMatch match(Method method, std::string_view path, PathParams& params) const;
    RouteRef matchRef(Method method, std::string_view path, PathParams& params) const;

    // Local in-process dispatch (runs full routing + middleware chain without sockets; ideal for tests).
    Response dispatchLocal(Request& request) const;
    bool needsAsyncMiddlewareBridge() const;
    // Conservative: remains true if an inline route is later replaced.
    bool hasInlineRoutes() const noexcept { return hasInlineRoutes_; }

private:
    void addRouteImpl(Method, std::string_view, Handler, Dispatch, std::vector<Middleware>,
                      std::shared_ptr<InlineHandler>);
    struct Node;
    SegmentedUniquePtr<Node> root_;
    std::vector<Middleware> globalMiddlewares_;
    bool hasInlineRoutes_ = false;
};

class RouteGroup {
public:
    RouteGroup(Router& router, std::string prefix, std::vector<Middleware> middlewares)
        : router_(router), prefix_(prefix, BlockMemPool::global()), middlewares_(std::move(middlewares)) {}

    void get(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        router_.addRoute(Method::Get, join(pattern), std::move(handler), dispatch, middlewares_);
    }
    void post(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        router_.addRoute(Method::Post, join(pattern), std::move(handler), dispatch, middlewares_);
    }
    void put(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        router_.addRoute(Method::Put, join(pattern), std::move(handler), dispatch, middlewares_);
    }
    void delete_(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker) {
        router_.addRoute(Method::Delete, join(pattern), std::move(handler), dispatch, middlewares_);
    }

    void get(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.addRoute(Method::Get, join(p), std::move(h), d, middlewares_); }
    void post(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.addRoute(Method::Post, join(p), std::move(h), d, middlewares_); }
    void put(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.addRoute(Method::Put, join(p), std::move(h), d, middlewares_); }
    void delete_(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.addRoute(Method::Delete, join(p), std::move(h), d, middlewares_); }

private:
    PooledString join(std::string_view suffix) const {
        PooledString path(prefix_.view(), BlockMemPool::threadLocal());
        if (suffix.empty() || suffix == "/") return path;
        if (prefix_.view().ends_with('/') && suffix.starts_with('/')) suffix.remove_prefix(1);
        else if (!prefix_.view().ends_with('/') && !suffix.starts_with('/')) path.push_back('/');
        path.append(suffix);
        return path;
    }

    Router& router_;
    PooledString prefix_;
    std::vector<Middleware> middlewares_;
};

}  // namespace bh_http
