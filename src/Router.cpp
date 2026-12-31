#include "bh_http/Router.hpp"

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

#include <array>
#include <deque>
#include <optional>

namespace bh_http {

namespace {

struct RouteEntry {
    Method method = Method::Other;
    Dispatch dispatch = Dispatch::Worker;
    Handler handler;
    AsyncHandler asyncHandler;
    std::vector<Middleware> middlewares;
};

struct PathSegments {
    static constexpr std::size_t kInlineMax = 16;
    std::array<std::string_view, kInlineMax> inlineBuf;
    std::size_t inlineCount = 0;
    std::optional<PooledVector<std::string_view>> overflow;

    void push(std::string_view seg) {
        if (!overflow && inlineCount < kInlineMax) {
            inlineBuf[inlineCount++] = seg;
        } else {
            if (!overflow) {
                overflow.emplace(BlockMemPool::threadLocal());
                overflow->reserve(kInlineMax * 2);
                for (std::size_t i = 0; i < inlineCount; ++i) overflow->push_back(inlineBuf[i]);
            }
            overflow->push_back(seg);
        }
    }

    std::size_t size() const noexcept { return overflow ? overflow->size() : inlineCount; }
    std::string_view operator[](std::size_t idx) const noexcept {
        return overflow ? (*overflow)[idx] : inlineBuf[idx];
    }
};

void splitPath(std::string_view path, PathSegments& segments) {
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
}

}  // namespace

struct Router::Node {
    static constexpr std::size_t kFlatStaticMax = 16;
    // string_view keys + stable key storage keep the hash entry compact (16B) and
    // avoid PooledString::data() indirection on every route lookup.
    using StaticMap =
        PooledHashMap<std::string_view, std::unique_ptr<Node>, PooledStringHash, PooledStringEqual>;

    // Flat cache-local list for typical nodes (<= 16 static children); promotes to hash map above that.
    std::vector<std::pair<std::string, std::unique_ptr<Node>>> staticList;
    std::unique_ptr<StaticMap> staticMap;
    // std::deque keeps element addresses stable across push_back, so string_view keys stay valid.
    std::deque<PooledString> staticKeyStorage;

    Node* ensureStaticChild(std::string_view seg) {
        if (!staticMap) {
            for (auto& [k, child] : staticList) {
                if (k == seg) return child.get();
            }
            if (staticList.size() < kFlatStaticMax) {
                staticList.emplace_back(std::string(seg), std::make_unique<Node>());
                return staticList.back().second.get();
            }
            staticMap = std::make_unique<StaticMap>(BlockMemPool::global());
            staticMap->reserve(staticList.size() + 1);
            for (auto& [k, child] : staticList) {
                staticKeyStorage.emplace_back(k, BlockMemPool::global());
                staticMap->try_emplace(staticKeyStorage.back().view(), std::move(child));
            }
            staticList.clear();
        }
        if (auto it = staticMap->find(seg); it != staticMap->end()) {
            return it->second.get();
        }
        staticKeyStorage.emplace_back(seg, BlockMemPool::global());
        auto [it, inserted] = staticMap->try_emplace(staticKeyStorage.back().view(), std::make_unique<Node>());
        (void)inserted;
        return it->second.get();
    }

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

        // 1. Exact static segment match (cache-local linear scan, zero hash for small nodes).
        if (!staticMap) {
            for (const auto& [k, child] : staticList) {
                if (k == seg) {
                    if (const Node* hit = child->matchSegments(segments, index + 1, params)) {
                        return hit;
                    }
                    break;
                }
            }
        } else if (auto it = staticMap->find(seg); it != staticMap->end()) {
            if (const Node* hit = it->second->matchSegments(segments, index + 1, params)) {
                return hit;
            }
        }

        // 2. Dot-separated dual param ":left.:right".
        if (dotChild) {
            const std::size_t dot = seg.rfind('.');
            if (dot != std::string_view::npos && dot > 0 && dot + 1 < seg.size()) {
                const std::size_t saved = params.size();
                params.add(dotLeftName, seg.substr(0, dot));
                params.add(dotRightName, seg.substr(dot + 1));
                if (const Node* hit = dotChild->matchSegments(segments, index + 1, params)) {
                    return hit;
                }
                params.truncate(saved);
            }
        }

        // 3. Single named param ":name".
        if (paramChild) {
            const std::size_t saved = params.size();
            params.add(paramName, seg);
            if (const Node* hit = paramChild->matchSegments(segments, index + 1, params)) {
                return hit;
            }
            params.truncate(saved);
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
    PathSegments segments;
    splitPath(pattern, segments);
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
        node = node->ensureStaticChild(seg);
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
                           std::vector<Middleware> groupMiddlewares, Dispatch dispatch) {
    PathSegments segments;
    splitPath(pattern, segments);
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
        node = node->ensureStaticChild(seg);
    }

    for (auto& existing : node->handlers) {
        if (existing.method == method) {
            existing.dispatch = dispatch;
            existing.handler = nullptr;
            existing.asyncHandler = std::move(handler);
            existing.middlewares = std::move(groupMiddlewares);
            return;
        }
    }
    node->handlers.push_back(RouteEntry{
        method, dispatch, nullptr, std::move(handler), std::move(groupMiddlewares)});
}

RouteRef Router::matchRef(Method method, std::string_view path, PathParams& params) const {
    params.clear();
    PathSegments segments;
    splitPath(path, segments);
    const Node* node = root_->matchSegments(segments, 0, params);
    RouteRef result;
    if (!node) return result;

    for (const auto& entry : node->handlers) {
        if (entry.method == method) {
            result.found = true;
            result.dispatch = entry.dispatch;
            result.handler = entry.handler ? &entry.handler : nullptr;
            result.asyncHandler = entry.asyncHandler ? &entry.asyncHandler : nullptr;
            result.globalMiddlewares = &globalMiddlewares_;
            result.routeMiddlewares = &entry.middlewares;
            return result;
        }
    }
    result.methodNotAllowed = !node->handlers.empty();
    return result;
}

RouteMatch Router::match(Method method, std::string_view path, PathParams& params) const {
    const auto ref = matchRef(method, path, params);
    RouteMatch result;
    result.found = ref.found;
    result.methodNotAllowed = ref.methodNotAllowed;
    if (!ref.found) return result;

    result.dispatch = ref.dispatch;
    if (ref.handler) result.handler = *ref.handler;
    if (ref.asyncHandler) result.asyncHandler = *ref.asyncHandler;
    const std::size_t gSize = ref.globalMiddlewares ? ref.globalMiddlewares->size() : 0;
    const std::size_t rSize = ref.routeMiddlewares ? ref.routeMiddlewares->size() : 0;
    if (gSize + rSize > 0) {
        result.middlewares.reserve(gSize + rSize);
        if (ref.globalMiddlewares) {
            for (const auto& mw : *ref.globalMiddlewares) result.middlewares.push_back(mw);
        }
        if (ref.routeMiddlewares) {
            for (const auto& mw : *ref.routeMiddlewares) result.middlewares.push_back(mw);
        }
    }
    return result;
}

Response Router::dispatchLocal(Request& request) const {
    const auto matched = matchRef(request.method(), request.path(), request.params());
    if (!matched.found) {
        return matched.methodNotAllowed
                   ? Response::text(Status::MethodNotAllowed, "Method Not Allowed")
                   : Response::text(Status::NotFound, "Not Found");
    }
    if (!matched.handler)
        return Response::text(Status::ServiceUnavailable, "Async route requires a stream");

    struct Chain {
        const RouteRef& matched;
        std::size_t idx = 0;
        Response operator()(Request& req) {
            const std::size_t gSize =
                matched.globalMiddlewares ? matched.globalMiddlewares->size() : 0;
            const std::size_t rSize =
                matched.routeMiddlewares ? matched.routeMiddlewares->size() : 0;
            if (idx < gSize) {
                const auto& mw = (*matched.globalMiddlewares)[idx++];
                return mw(req, [this](Request& nextReq) { return (*this)(nextReq); });
            }
            const std::size_t rIdx = idx - gSize;
            if (rIdx < rSize) {
                ++idx;
                const auto& mw = (*matched.routeMiddlewares)[rIdx];
                return mw(req, [this](Request& nextReq) { return (*this)(nextReq); });
            }
            return (*matched.handler)(req);
        }
    } chain{matched, 0};
    return chain(request);
}

bool Router::needsAsyncMiddlewareBridge() const {
    const auto visit = [&](const auto& self, const Node* node) -> bool {
        if (!node) return false;
        for (const auto& entry : node->handlers)
            if (entry.asyncHandler && (!globalMiddlewares_.empty() || !entry.middlewares.empty())) return true;
        for (const auto& [_, child] : node->staticList) if (self(self, child.get())) return true;
        if (node->staticMap)
            for (const auto& [_, child] : *node->staticMap) if (self(self, child.get())) return true;
        return self(self, node->paramChild.get()) || self(self, node->dotChild.get()) ||
               self(self, node->wildcardChild.get());
    };
    return visit(visit, root_.get());
}

}  // namespace bh_http
