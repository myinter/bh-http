#include <bh_http/Server.hpp>
#include <string>

int main() {
    bh_http::ServerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 8080;
    cfg.ioThreads = 1;
    cfg.workers = 2;

    bh_http::Server server(cfg);
    server.get("/hello/:name", [](const bh_http::Request& req) {
        auto name = req.params().get("name");
        return bh_http::Response::text(bh_http::Status::Ok,
                                       "Hello, " + std::string(name) + "!");
    });
#ifdef BH_HTTP_ENABLE_JSON
    server.post("/echo", [](const bh_http::Request& req) {
        auto doc = req.parseJson();
        if (!doc) {
            return bh_http::Response::text(bh_http::Status::BadRequest, "Invalid JSON");
        }
        return bh_http::Response::json(bh_http::Status::Ok, yyjson_doc_get_root(doc.get()));
    });
#endif
    return server.run();
}
