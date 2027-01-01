// SPDX-License-Identifier: MIT
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>

namespace {
SmartLock& logLock() {
    static SmartLock lock;
    return lock;
}
}

extern "C" void bh_http_picotls_log_lock() noexcept { logLock().lock(); }
extern "C" void bh_http_picotls_log_unlock() noexcept { logLock().unlock(); }
