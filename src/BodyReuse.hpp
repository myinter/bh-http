#pragma once

#include <cstddef>
#include <cstring>
#include <memory>
#include <string_view>
#include <utility>
#include <trantor/utils/MsgBuffer.h>

namespace bh_http::detail {

// A synchronous HTTP/1 request may give its detached plaintext block back
// to the same receive callback. No connection pointer travels with the body.
// A later release (or a release on a worker) just returns it to the pool.
class BodyReuse {
public:
    static constexpr std::size_t minBodyBytes = 4096;

    struct Detached {
        trantor::MsgBuffer bytes;
        explicit Detached(trantor::MsgBuffer& input) noexcept : bytes(std::move(input)) {}
        ~Detached() {
            auto* scope = active_;
            if (!scope || scope->expected_ != this) return;
            scope->expected_ = nullptr;
            auto& input = scope->input_;
            if (input.readableBytes() || input.writableBytes()) return;
            // Only warm HTTP/1 bodies need headroom. Keep full-record TLS,
            // WebSocket and small GET reads at their original capacity.
            const auto size = bytes.readableBytes();
            bytes.retrieveAll();
            if (bytes.writableBytes() >= size + 512)
                bytes.reserveEmptyPrefix(256);
            input = std::move(bytes);
#ifdef BH_LINUX_BIO_PROBE
            countReturn();
#endif
        }
    };

    explicit BodyReuse(trantor::MsgBuffer& input) noexcept
        : input_(input), previous_(active_) { active_ = this; }
    ~BodyReuse() { active_ = previous_; }
    BodyReuse(const BodyReuse&) = delete;
    BodyReuse& operator=(const BodyReuse&) = delete;

    static bool accepts(const trantor::MsgBuffer& input) noexcept {
        return active_ && &active_->input_ == &input;
    }
    static void track(const std::shared_ptr<Detached>& owner) noexcept {
        active_->expected_ = owner.get();
        active_->owner_ = owner;
    }

    // Only the exact detached view during its original synchronous callback
    // can use the private prefix. Generic owned bodies may be immutable or
    // alias another allocation, even when their shared_ptr.get() is equal.
    static std::string_view prepend(const std::shared_ptr<const void>& owner,
                                    std::string_view body, std::string_view header) noexcept {
        auto* scope = active_;
        if (!scope || !owner || scope->expected_ != owner.get() ||
            scope->owner_.owner_before(owner) || owner.owner_before(scope->owner_))
            return {};
        // The matching strong reference keeps the detached block alive.
        auto& bytes = scope->expected_->bytes;
        if (bytes.peek() != body.data() || bytes.readableBytes() != body.size()) return {};
        auto* start = bytes.prefixStorage(header.size());
        if (!start) return {};
        std::memcpy(start, header.data(), header.size());
        return {start, header.size() + body.size()};
    }

private:
#ifdef BH_LINUX_BIO_PROBE
    static void countReturn();
#endif
    inline static thread_local BodyReuse* active_ = nullptr;
    trantor::MsgBuffer& input_;
    BodyReuse* previous_;
    std::weak_ptr<Detached> owner_;
    Detached* expected_ = nullptr;
};

} // namespace bh_http::detail
