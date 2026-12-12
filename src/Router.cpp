#include "bh_http/Router.hpp"

#include <unordered_map>

namespace bh_http {

namespace {

struct RouteEntry {
    Method method = Method::Other;
    Dispatch dispatch = Dispatch::Worker;
    Handler handler;
    std::vector<Middleware> middlewares;
};

std::vector<std::string_view> splitPath(std::string_view path) {
    std::vector<std::string_view> segments;
    std::size_t pos = 0;
    while (pos < path.size()) {
        while (pos < path.size() && path[pos] == '/') ++pos;
        if (pos >= path.size()) break;
        const std::size_t slash = path.find('/', pos);
        if (slash == std::string_view::npos) {
            segments.push_back(path.substr(pos));
            break;
        }
        segments.push_back(path.substr(pos, slash - pos));
        pos = slash + 1;
    }
    return segments;
}

}  // namespace

struct Router::Node {
    std::unordered_map<std::string, std::unique_ptr<Node>> staticChildren;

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

    const Node* matchSegments(const std::vector<std::string_view>& segments,
                              std::size_t index,
                              PathParams& params) const {
        if (index == segments.size()) {
            if (!handlers.empty()) return this;
            if (wildcardChild && !wildcardChild->handlers.empty()) return wildcardChild.get();
            return nullptr;
        }

        const std::string_view seg = segments[index];

        // 1. Exact static segment match (highest priority).
        if (auto it = staticChildren.find(std::string(seg)); it != staticChildren.end()) {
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
    for (const auto seg : segments) {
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
            existing.middlewares = std::move(groupMiddlewares);
            return;
        }
    }
    node->handlers.push_back(RouteEntry{
        method, dispatch, std::move(handler), std::move(groupMiddlewares)});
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

    std::function<Response(std::size_t, Request&)> invoke =
        [&](std::size_t idx, Request& req) -> Response {
        if (idx >= matched.middlewares.size()) {
            return matched.handler(req);
        }
        return matched.middlewares[idx](req, [&](Request& nextReq) {
            return invoke(idx + 1, nextReq);
        });
    };
    return invoke(0, request);
}

}  // namespace bh_http
