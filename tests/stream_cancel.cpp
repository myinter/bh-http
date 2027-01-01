#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include "CancellableStream.hpp"
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <atomic>
#include <memory>
#include <stdexcept>
#include <thread>

namespace {
using namespace bh_http;

struct TestStream final : detail::CancellableStream {
    HttpProtocol protocol() const noexcept override { return HttpProtocol::Http2; }
    std::uint64_t streamId() const noexcept override { return 1; }
    StreamResult sendResponse(Response&&) override { return StreamResult::Unsupported; }
    std::size_t writableBytes() const noexcept override { return 0; }
    void reset() override { cancel(); }
};

void check(bool ok) {
    if (!ok) throw std::runtime_error("stream cancellation invariant failed");
}

void testSlot() {
    TestStream stream;
    int calls = 0;
    stream.onCancel([&] { ++calls; });
    stream.onCancel({});
    check(!stream.cancelled());

    // Replacing the slot must also release captured objects outside the lock.
    bool released = false;
    auto token = std::shared_ptr<int>(new int(1), [&](int* p) {
        delete p;
        released = !stream.cancelled();
    });
    stream.onCancel([token = std::move(token), &calls] { calls += *token; });
    stream.onCancel([&] {
        check(stream.cancelled());
        ++calls;
        stream.cancel();
        stream.onCancel([&] { ++calls; });
    });
    check(released && !calls);
    stream.cancel();
    stream.cancel();
    check(calls == 2);
    stream.onCancel([&] { ++calls; });
    check(calls == 3);

    TestStream cleared;
    cleared.onCancel([&] { ++calls; });
    cleared.onCancel({});
    cleared.cancel();
    check(calls == 3);
}

void testConcurrentRegistration() {
    constexpr int rounds = 20000;
    struct Trial {
        TestStream stream;
        std::atomic<int> calls{0};
    };
    auto trials = std::make_unique<Trial[]>(rounds);
    SmartBarrier sync(3);
    auto disconnect = [&] {
        for (int i = 0; i < rounds; ++i) {
            sync.arrive_and_wait();
            trials[i].stream.cancel();
        }
    };
    std::thread first(disconnect), second(disconnect);
    for (int i = 0; i < rounds; ++i) {
        auto& trial = trials[i];
        auto callback = [&trial, token = make_segmented_shared<int>(1)] {
            trial.calls.fetch_add(trial.stream.cancelled() ? *token : 10);
        };
        sync.arrive_and_wait();
        trial.stream.onCancel(std::move(callback));
    }
    first.join();
    second.join();
    for (int i = 0; i < rounds; ++i)
        check(trials[i].stream.cancelled() && trials[i].calls == 1);
}
}  // namespace

int main() {
    testSlot();
    testConcurrentRegistration();
}
