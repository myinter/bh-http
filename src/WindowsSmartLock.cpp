// SPDX-License-Identifier: MIT
// C interface for the Windows C transport's lock storage.
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>

extern "C" {
void* bh_http_recursive_lock_create() noexcept {
    try { return make_segmented_raw<RecursiveSmartLock>(); } catch (...) { return nullptr; }
}
void bh_http_recursive_lock_destroy(void* p) noexcept { destroy_segmented_raw(static_cast<RecursiveSmartLock*>(p)); }
void bh_http_recursive_lock_enter(void* p) noexcept { static_cast<RecursiveSmartLock*>(p)->lock(); }
void bh_http_recursive_lock_leave(void* p) noexcept { static_cast<RecursiveSmartLock*>(p)->unlock(); }

void* bh_http_rw_lock_create() noexcept {
    try { return make_segmented_raw<RWSmartLock>(); } catch (...) { return nullptr; }
}
void bh_http_rw_lock_write_enter(void* p) noexcept { static_cast<RWSmartLock*>(p)->writeLock(); }
void bh_http_rw_lock_write_leave(void* p) noexcept { static_cast<RWSmartLock*>(p)->writeUnlock(); }
void bh_http_rw_lock_read_enter(void* p) noexcept { static_cast<RWSmartLock*>(p)->readLock(); }
void bh_http_rw_lock_read_leave(void* p) noexcept { static_cast<RWSmartLock*>(p)->readUnlock(); }
}
