#pragma once

#include "bh_http/HttpStream.hpp"
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>

namespace bh_http::detail {

// One cancellation slot per stream. Registration and cancellation can race
// across the worker and connection loop. Never invoke user code under the lock.
class CancellableStream : public IHttpStream {
public:
    bool cancelled() const noexcept final {
        SmartLock::Guard guard(lock_);
        return aborted_;
    }

    void onCancel(std::function<void()> callback) final {
        {
            SmartLock::Guard guard(lock_);
            if (!aborted_) {
                // The parameter releases the previous callback after unlock.
                notify_.swap(callback);
                return;
            }
        }
        if (callback) { try { callback(); } catch (...) {} }
    }

    void cancel() {
        std::function<void()> callback;
        {
            SmartLock::Guard guard(lock_);
            if (aborted_) return;
            aborted_ = true;
            notify_.swap(callback);
        }
        if (callback) { try { callback(); } catch (...) {} }
    }

protected:
    void resetCancellation() {
        std::function<void()> old;
        {
            SmartLock::Guard guard(lock_);
            aborted_ = false;
            notify_.swap(old);
        }
    }

private:
    mutable SmartLock lock_;
    bool aborted_ = false;
    std::function<void()> notify_;
};

}  // namespace bh_http::detail
