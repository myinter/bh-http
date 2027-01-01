#include "bh_http/Server.hpp"
#include "bh_http/WebSocket.hpp"
#include <trantor/net/EventLoop.h>
#include <trantor/net/inner/TcpConnectionImpl.h>
#include <openssl/ssl.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <charconv>
#include <memory>
#include <future>
#include <vector>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}

void exerciseStartTls() {
    trantor::EventLoop loop;
    int fd[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, fd) == 0, "STARTTLS socketpair");
    require(fcntl(fd[0], F_SETFL, O_NONBLOCK) == 0, "STARTTLS nonblocking");
    timeval timeout{5, 0};
    setsockopt(fd[1], SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd[1], SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
        &loop, fd[0], trantor::InetAddress(), nullptr, nullptr, 512, false, false);
    auto policy = trantor::TLSPolicy::defaultServerPolicy(
        BH_TEST_CERT_DIR "/server.crt", BH_TEST_CERT_DIR "/server.key");
    bool requested = false, upgraded = false, echoed = false;
    conn->setCloseCallback([&](const auto &) { loop.quit(); });
    conn->setRecvMsgCallback([&](const auto &connection, auto *buffer) {
        std::string message(buffer->peek(), buffer->readableBytes());
        buffer->retrieveAll();
        if (!requested && message == "START\n") {
            requested = true;
            connection->send("READY\n");
            connection->startEncryption(policy, true, [&](const auto &) { upgraded = true; });
        } else if (upgraded && message == "ping") {
            echoed = true;
            connection->send("pong");
        } else {
            connection->forceClose();
        }
    });
    conn->connectEstablished();
    std::exception_ptr error;
    std::thread client([&] {
        try {
            require(write(fd[1], "START\n", 6) == 6, "STARTTLS request");
            char ready[6];
            size_t received = 0;
            while (received < sizeof(ready)) {
                auto n = read(fd[1], ready + received, sizeof(ready) - received);
                require(n > 0, "STARTTLS ready read");
                received += static_cast<size_t>(n);
            }
            require(std::string(ready, sizeof(ready)) == "READY\n", "STARTTLS ready");
            std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx(
                SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
            require(bool(ctx), "STARTTLS client context");
            std::unique_ptr<SSL, decltype(&SSL_free)> ssl(SSL_new(ctx.get()), SSL_free);
            require(bool(ssl) && SSL_set_fd(ssl.get(), fd[1]) == 1 &&
                    SSL_connect(ssl.get()) == 1, "STARTTLS handshake");
            require(SSL_write(ssl.get(), "ping", 4) == 4, "STARTTLS write");
            char reply[4];
            received = 0;
            while (received < sizeof(reply)) {
                int n = SSL_read(ssl.get(), reply + received, sizeof(reply) - received);
                require(n > 0, "STARTTLS read");
                received += static_cast<size_t>(n);
            }
            require(std::string(reply, sizeof(reply)) == "pong", "STARTTLS echo");
            SSL_shutdown(ssl.get());
        } catch (...) { error = std::current_exception(); }
        close(fd[1]);
    });
    loop.runAfter(7.0, [&] { loop.quit(); });
    loop.loop();
    client.join();
    conn->connectDestroyed();
    if (error) std::rethrow_exception(error);
    require(requested && upgraded && echoed, "STARTTLS callback path");
}

struct Client {
    int fd = -1;
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx{nullptr, SSL_CTX_free};
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
    ~Client() { ssl.reset(); if (fd >= 0) close(fd); }

    Client(unsigned short port, int version) {
        ctx.reset(SSL_CTX_new(TLS_client_method()));
        require(bool(ctx), "client context");
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_NONE, nullptr);
        require(SSL_CTX_set_min_proto_version(ctx.get(), version) == 1 &&
                SSL_CTX_set_max_proto_version(ctx.get(), version) == 1, "TLS version");
        fd = socket(AF_INET, SOCK_STREAM, 0);
        require(fd >= 0, "client socket");
        timeval timeout{5, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        require(connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0, "connect");
        ssl.reset(SSL_new(ctx.get()));
        require(bool(ssl) && SSL_set_fd(ssl.get(), fd) == 1 && SSL_connect(ssl.get()) == 1,
                "TLS handshake");
    }
};

void writeAll(Client &client, std::string_view bytes) {
    while (!bytes.empty()) {
        int n = SSL_write(client.ssl.get(), bytes.data(),
                          static_cast<int>(std::min<size_t>(16384, bytes.size())));
        require(n > 0, "TLS write");
        bytes.remove_prefix(static_cast<size_t>(n));
    }
}

void readMore(Client &client, std::string &out) {
    char chunk[16384];
    int n = SSL_read(client.ssl.get(), chunk, sizeof(chunk));
    require(n > 0, "TLS read");
    out.append(chunk, static_cast<size_t>(n));
}

struct TemporaryFile {
    char path[40] = "/tmp/bh-tls-fairness-XXXXXX";
    TemporaryFile(std::string_view bytes) {
        int fd = mkstemp(path);
        require(fd >= 0, "temporary file");
        size_t pos = 0;
        while (pos < bytes.size()) {
            auto n = write(fd, bytes.data() + pos, bytes.size() - pos);
            if (n <= 0) { close(fd); unlink(path); throw std::runtime_error("file write"); }
            pos += static_cast<size_t>(n);
        }
        close(fd);
    }
    ~TemporaryFile() { unlink(path); }
};

void exerciseWebSocket(unsigned short port, int version) {
    Client client(port, version);
    writeAll(client, "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                     "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                     "Sec-WebSocket-Version: 13\r\n\r\n");
    std::string reply;
    while (reply.find("\r\n\r\n") == std::string::npos) readMore(client, reply);
    require(reply.starts_with("HTTP/1.1 101 "), "TLS WebSocket upgrade");
    reply.clear();
    std::string frames;
    const std::string payload(1024, 'w');
    constexpr unsigned char mask[] = {0x12, 0x34, 0x56, 0x78};
    for (int i = 0; i < 80; ++i) {
        frames.append("\x81\xfe\x04\x00", 4);
        frames.append(reinterpret_cast<const char *>(mask), 4);
        for (size_t j = 0; j < payload.size(); ++j)
            frames.push_back(static_cast<char>(payload[j] ^ mask[j % 4]));
    }
    writeAll(client, frames);
    size_t offset = 0;
    for (int i = 0; i < 80; ++i) {
        while (reply.size() - offset < 4 + payload.size()) readMore(client, reply);
        require(static_cast<unsigned char>(reply[offset]) == 0x81 &&
                static_cast<unsigned char>(reply[offset + 1]) == 126 &&
                static_cast<unsigned char>(reply[offset + 2]) == 4 &&
                reply[offset + 3] == 0 &&
                std::string_view(reply).substr(offset + 4, payload.size()) == payload,
                "TLS WebSocket echo");
        offset += 4 + payload.size();
    }
}

void exercise(bh_net::TlsBackend backend, int version) {
    const std::string fileBody(512 * 1024, 'f');
    TemporaryFile file(fileBody);
    bh_http::ServerConfig config;
    config.host = "127.0.0.1";
    config.port = 0;
    config.ioThreads = config.workers = config.blockingIoThreads = 1;
    config.pinThreadsToCpu = false;
    config.tlsEnableKtls = false;
    config.tlsBackend = backend;
    config.tlsCertPath = BH_TEST_CERT_DIR "/server.crt";
    config.tlsKeyPath = BH_TEST_CERT_DIR "/server.key";
    bh_http::Server server(config);
    server.post("/body", [](const bh_http::Request &request) {
        auto body = request.body();
        if (body.size() != 512 * 1024 || body.front() != 'a' || body.back() != 'z')
            return bh_http::Response::text(bh_http::Status::BadRequest, "invalid body");
        return bh_http::Response::text(bh_http::Status::Ok, "body-ok");
    }, bh_http::Dispatch::Inline);
    server.get("/ping", [](const bh_http::Request &) {
        return bh_http::Response::text(bh_http::Status::Ok, "ping-ok");
    }, bh_http::Dispatch::Inline);
    server.get("/file", [&](const bh_http::Request &) {
        auto response = bh_http::Response::text(bh_http::Status::Ok, "");
        response.sendFile(file.path, fileBody.size());
        return response;
    }, bh_http::Dispatch::Inline);
    bh_http::WebSocketHandlers ws;
    ws.onMessage = [](const auto &channel, std::string_view data, bool binary) {
        channel->send(data, binary);
    };
    server.ws("/ws", std::move(ws));
    server.start();
    {
        Client client(server.boundPort(), version);
        std::string body(512 * 1024, 'a');
        body.back() = 'z';
        std::string wire = "POST /body HTTP/1.1\r\nHost: localhost\r\nContent-Length: " +
                           std::to_string(body.size()) + "\r\n\r\n" + body;
        for (int i = 0; i < 80; ++i) wire += "GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n";
        wire += "GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n";
        wire += "GET /file HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        writeAll(client, wire);
        std::string response;
        size_t offset = 0;
        for (int i = 0; i < 83; ++i) {
            size_t end;
            while ((end = response.find("\r\n\r\n", offset)) == std::string::npos) {
                char chunk[16384];
                int n = SSL_read(client.ssl.get(), chunk, sizeof(chunk));
                require(n > 0, "TLS response headers");
                response.append(chunk, static_cast<size_t>(n));
            }
            auto headers = std::string_view(response).substr(offset, end - offset);
            require(headers.starts_with("HTTP/1.1 200 "), "TLS response status");
            auto field = headers.find("Content-Length: ");
            require(field != std::string_view::npos, "TLS response length");
            field += sizeof("Content-Length: ") - 1;
            size_t length = 0;
            auto parsed = std::from_chars(headers.data() + field, headers.data() + headers.size(), length);
            require(parsed.ec == std::errc{}, "TLS response length format");
            offset = end + 4;
            while (response.size() - offset < length) {
                char chunk[16384];
                int n = SSL_read(client.ssl.get(), chunk, sizeof(chunk));
                require(n > 0, "TLS response body");
                response.append(chunk, static_cast<size_t>(n));
            }
            const std::string_view expected = i == 0 ? std::string_view("body-ok") :
                                              i == 82 ? std::string_view(fileBody) : std::string_view("ping-ok");
            require(std::string_view(response).substr(offset, length) == expected,
                    "TLS response ordering");
            offset += length;
        }
    }
    exerciseWebSocket(server.boundPort(), version);
    std::vector<std::future<void>> handshakes;
    for (int i = 0; i < 8; ++i) {
        handshakes.push_back(std::async(std::launch::async, [&] {
            Client client(server.boundPort(), version);
            writeAll(client, "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            std::string response;
            while (response.find("ping-ok") == std::string::npos) readMore(client, response);
            require(response.starts_with("HTTP/1.1 200 "), "TLS handshake burst");
        }));
    }
    for (auto &handshake : handshakes) handshake.get();
    server.stop();
}
}

int main() {
    exerciseStartTls();
    for (auto backend : {bh_net::TlsBackend::OpenSSL, bh_net::TlsBackend::PicoTLS}) {
        exercise(backend, TLS1_3_VERSION);
        exercise(backend, TLS1_2_VERSION);
    }
}
