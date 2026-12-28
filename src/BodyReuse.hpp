#pragma once

#include <cstddef>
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
            bytes.retrieveAll();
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
    static void track(Detached& owner) noexcept { active_->expected_ = &owner; }

private:
#ifdef BH_LINUX_BIO_PROBE
    static void countReturn();
#endif
    inline static thread_local BodyReuse* active_ = nullptr;
    trantor::MsgBuffer& input_;
    BodyReuse* previous_;
    Detached* expected_ = nullptr;
};

} // namespace bh_http::detail
