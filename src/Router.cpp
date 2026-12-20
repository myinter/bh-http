#include "bh_http/Router.hpp"

#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

#include <array>
#include <unordered_map>

namespace bh_http {

namespace {

struct TransparentStringHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view sv) const noexcept {
        return std::hash<std::string_view>{}(sv);
    }
    std::size_t operator()(const std::string& s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
};

struct RouteEntry {
    Method method = Method::Other;
    Dispatch dispatch = Dispatch::Worker;
    Handler handler;
    AsyncHandler asyncHandler;
    std::vector<Middleware> middlewares;
};

struct PathSegments {
    static constexpr std::size_t kInlineMax = 16;
    std::array<std::string_view, kInlineMax> inlineBuf{};
    std::size_t inlineCount = 0;
    PooledVector<std::string_view> overflow{BlockMemPool::threadLocal()};

    void push(std::string_view seg) {
        if (overflow.empty() && inlineCount < kInlineMax) {
            inlineBuf[inlineCount++] = seg;
        } else {
            if (overflow.empty()) {
                overflow.reserve(kInlineMax * 2);
                for (std::size_t i = 0; i < inlineCount; ++i) overflow.push_back(inlineBuf[i]);
            }
            overflow.push_back(seg);
        }
    }

    std::size_t size() const noexcept { return overflow.empty() ? inlineCount : overflow.size(); }
    std::string_view operator[](std::size_t idx) const noexcept {
        return overflow.empty() ? inlineBuf[idx] : overflow[idx];
    }
};

PathSegments splitPath(std::string_view path) {
    PathSegments segments;
    std::size_t pos = 0;
    while (pos < path.size()) {
        while (pos < path.size() && path[pos] == '/') ++pos;
        if (pos >= path.size()) break;
        const std::size_t slash = path.find('/', pos);
        if (slash == std::string_view::npos) {
            segments.push(path.substr(pos));
            break;
        }
        segments.push(path.substr(pos, slash - pos));
        pos = slash + 1;
    }
    return segments;
}

}  // namespace

struct Router::Node {
    std::unordered_map<std::string, std::unique_ptr<Node>, TransparentStringHash, std::equal_to<>>
        staticChildren;

    // Single param segment ":name"
    std::string paramName;
    std::unique_ptr<Node> paramChild;

    // Dot-separated dual param segment ":left.:right" (e.g. /media/:hash.:ext)
    std::string dotLeftName;
    std::string dotRightName;
    std::unique_ptr<Node> dotChild;

    // Wildcard catch-all "*"
    std::unique_ptr<Node> wildcardChild;

    std::vector<RouteEntry> handlers;

    const Node* matchSegments(const PathSegments& segments,
                              std::size_t index,
                              PathParams& params) const {
        if (index == segments.size()) {
            if (!handlers.empty()) return this;
            if (wildcardChild && !wildcardChild->handlers.empty()) return wildcardChild.get();
            return nullptr;
        }

        const std::string_view seg = segments[index];

        // 1. Exact static segment match (zero-allocation transparent lookup).
        if (auto it = staticChildren.find(seg); it != staticChildren.end()) {
            if (const Node* hit = it->second->matchSegments(segments, index + 1, params)) {
                return hit;
            }
        }

        // 2. Dot-separated dual param ":left.:right".
        if (dotChild) {
            const std::size_t dot = seg.rfind('.');
            if (dot != std::string_view::npos && dot > 0 && dot + 1 < seg.size()) {
                PathParams saved = params;
                params.add(dotLeftName, seg.substr(0, dot));
                params.add(dotRightName, seg.substr(dot + 1));
                if (const Node* hit = dotChild->matchSegments(segments, index + 1, params)) {
                    return hit;
                }
                params = saved;
            }
        }

        // 3. Single named param ":name".
        if (paramChild) {
            PathParams saved = params;
            params.add(paramName, seg);
            if (const Node* hit = paramChild->matchSegments(segments, index + 1, params)) {
                return hit;
            }
            params = saved;
        }

        // 4. Wildcard tail "*".
        if (wildcardChild && !wildcardChild->handlers.empty()) {
            return wildcardChild.get();
        }
        return nullptr;
    }
};

Router::Router() : root_(std::make_unique<Node>()) {}
Router::~Router() = default;

void Router::use(Middleware middleware) {
    globalMiddlewares_.push_back(std::move(middleware));
}

RouteGroup Router::group(std::string prefix, std::vector<Middleware> middlewares) {
    return RouteGroup(*this, std::move(prefix), std::move(middlewares));
}

void Router::addRoute(Method method, std::string_view pattern, Handler handler,
                      Dispatch dispatch, std::vector<Middleware> groupMiddlewares) {
    const auto segments = splitPath(pattern);
    Node* node = root_.get();
    for (std::size_t i = 0; i < segments.size(); ++i) {
        const auto seg = segments[i];
        if (seg == "*") {
            if (!node->wildcardChild) node->wildcardChild = std::make_unique<Node>();
            node = node->wildcardChild.get();
            break;
        }
        const std::size_t dotParam = seg.find(".:");
        if (seg.starts_with(':') && dotParam != std::string_view::npos && dotParam > 1 &&
            dotParam + 2 < seg.size()) {
            if (!node->dotChild) {
                node->dotChild = std::make_unique<Node>();
                node->dotLeftName = std::string(seg.substr(1, dotParam - 1));
                node->dotRightName = std::string(seg.substr(dotParam + 2));
            }
            node = node->dotChild.get();
            continue;
        }
        if (seg.starts_with(':') && seg.size() > 1) {
            if (!node->paramChild) {
                node->paramChild = std::make_unique<Node>();
                node->paramName = std::string(seg.substr(1));
            }
            node = node->paramChild.get();
            continue;
        }
        auto& child = node->staticChildren[std::string(seg)];
        if (!child) child = std::make_unique<Node>();
        node = child.get();
    }

    for (auto& existing : node->handlers) {
        if (existing.method == method) {
            existing.dispatch = dispatch;
            existing.handler = std::move(handler);
            existing.asyncHandler = nullptr;
            existing.middlewares = std::move(groupMiddlewares);
            return;
        }
    }
    node->handlers.push_back(RouteEntry{
        method, dispatch, std::move(handler), nullptr, std::move(groupMiddlewares)});
}

void Router::addAsyncRoute(Method method, std::string_view pattern, AsyncHandler handler,
                           std::vector<Middleware> groupMiddlewares) {
    const auto segments = splitPath(pattern);
    Node* node = root_.get();
    for (std::size_t i = 0; i < segments.size(); ++i) {
        const auto seg = segments[i];
        if (seg == "*") {
            if (!node->wildcardChild) node->wildcardChild = std::make_unique<Node>();
            node = node->wildcardChild.get();
            break;
        }
        const std::size_t dotParam = seg.find(".:");
        if (seg.starts_with(':') && dotParam != std::string_view::npos && dotParam > 1 &&
            dotParam + 2 < seg.size()) {
            if (!node->dotChild) {
                node->dotChild = std::make_unique<Node>();
                node->dotLeftName = std::string(seg.substr(1, dotParam - 1));
                node->dotRightName = std::string(seg.substr(dotParam + 2));
            }
            node = node->dotChild.get();
            continue;
        }
        if (seg.starts_with(':') && seg.size() > 1) {
            if (!node->paramChild) {
                node->paramChild = std::make_unique<Node>();
                node->paramName = std::string(seg.substr(1));
            }
            node = node->paramChild.get();
            continue;
        }
        auto& child = node->staticChildren[std::string(seg)];
        if (!child) child = std::make_unique<Node>();
        node = child.get();
    }

    for (auto& existing : node->handlers) {
        if (existing.method == method) {
            existing.dispatch = Dispatch::Worker;
            existing.handler = nullptr;
            existing.asyncHandler = std::move(handler);
            existing.middlewares = std::move(groupMiddlewares);
            return;
        }
    }
    node->handlers.push_back(RouteEntry{
        method, Dispatch::Worker, nullptr, std::move(handler), std::move(groupMiddlewares)});
}

RouteMatch Router::match(Method method, std::string_view path, PathParams& params) const {
    params.clear();
    const auto segments = splitPath(path);
    const Node* node = root_->matchSegments(segments, 0, params);
    RouteMatch result;
    if (!node) return result;

    for (const auto& entry : node->handlers) {
        if (entry.method == method) {
            result.found = true;
            result.dispatch = entry.dispatch;
            result.handler = entry.handler;
            result.asyncHandler = entry.asyncHandler;
            result.middlewares.reserve(globalMiddlewares_.size() + entry.middlewares.size());
            for (const auto& mw : globalMiddlewares_) result.middlewares.push_back(mw);
            for (const auto& mw : entry.middlewares) result.middlewares.push_back(mw);
            return result;
        }
    }
    result.methodNotAllowed = !node->handlers.empty();
    return result;
}

Response Router::dispatchLocal(Request& request) const {
    const auto matched = match(request.method(), request.path(), request.params());
    if (!matched.found) {
        return matched.methodNotAllowed
                   ? Response::text(Status::MethodNotAllowed, "Method Not Allowed")
                   : Response::text(Status::NotFound, "Not Found");
    }

    struct Chain {
        const RouteMatch& matched;
        std::size_t idx = 0;
        Response operator()(Request& req) {
            if (idx >= matched.middlewares.size()) {
                return matched.handler(req);
            }
            const auto& mw = matched.middlewares[idx++];
            return mw(req, [this](Request& nextReq) { return (*this)(nextReq); });
        }
    } chain{matched, 0};
    return chain(request);
}

}  // namespace bh_http
