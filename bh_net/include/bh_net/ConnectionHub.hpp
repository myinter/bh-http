#pragma once

#include "Channel.hpp"

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace bh_net {

// 64-shard session & room registry for high-concurrency IM connections (TCP + WebSocket + future QUIC).
class ConnectionHub {
public:
    static constexpr std::size_t kShards = 64;

    void registerChannel(const ChannelPtr& channel) {
        if (!channel) return;
        auto& shard = channelShard(channel->id());
        WriteGuard guard(shard.lock);
        shard.channels[channel->id()] = channel;
    }

    void unregisterChannel(std::uint64_t connId) {
        auto& shard = channelShard(connId);
        WriteGuard guard(shard.lock);
        shard.channels.erase(connId);
    }

    ChannelPtr findChannel(std::uint64_t connId) const {
        auto& shard = channelShard(connId);
        ReadGuard guard(shard.lock);
        if (auto it = shard.channels.find(connId); it != shard.channels.end()) {
            return it->second.lock();
        }
        return {};
    }

    void bindUser(std::uint64_t userId, const ChannelPtr& channel) {
        if (!channel) return;
        auto& shard = userShard(userId);
        WriteGuard guard(shard.lock);
        auto& list = shard.users[userId];
        pruneExpired(list);
        for (const auto& existing : list) {
            if (auto ptr = existing.lock(); ptr && ptr->id() == channel->id()) {
                return;
            }
        }
        list.push_back(channel);
    }

    void unbindUser(std::uint64_t userId, std::uint64_t connId) {
        auto& shard = userShard(userId);
        WriteGuard guard(shard.lock);
        if (auto it = shard.users.find(userId); it != shard.users.end()) {
            auto& list = it->second;
            for (std::size_t i = 0; i < list.size();) {
                auto ptr = list[i].lock();
                if (!ptr || ptr->id() == connId) {
                    list[i] = list.back();
                    list.pop_back();
                } else {
                    ++i;
                }
            }
            if (list.empty()) shard.users.erase(it);
        }
    }

    void joinRoom(std::string_view roomId, const ChannelPtr& channel) {
        if (!channel || roomId.empty()) return;
        auto& shard = roomShard(roomId);
        WriteGuard guard(shard.lock);
        auto it = shard.rooms.find(roomId);
        if (it == shard.rooms.end()) {
            RoomEntry entry;
            entry.key = PooledString(roomId, BlockMemPool::global());
            // Keep key heap-backed so string_view stays valid after moving RoomEntry into the map/rehash.
            entry.key.reserve(PooledString::kInlineCapacity + 1);
            const std::string_view keyView = entry.key.view();
            auto [inserted, ok] = shard.rooms.try_emplace(keyView, std::move(entry));
            (void)ok;
            it = inserted;
        }
        auto& list = it->second.list;
        pruneExpired(list);
        for (const auto& existing : list) {
            if (auto ptr = existing.lock(); ptr && ptr->id() == channel->id()) {
                return;
            }
        }
        list.push_back(channel);
    }

    void leaveRoom(std::string_view roomId, std::uint64_t connId) {
        auto& shard = roomShard(roomId);
        WriteGuard guard(shard.lock);
        if (auto it = shard.rooms.find(roomId); it != shard.rooms.end()) {
            auto& list = it->second.list;
            for (std::size_t i = 0; i < list.size();) {
                auto ptr = list[i].lock();
                if (!ptr || ptr->id() == connId) {
                    list[i] = list.back();
                    list.pop_back();
                } else {
                    ++i;
                }
            }
            if (list.empty()) shard.rooms.erase(it);
        }
    }

    // Zero-copy shared-buffer send to all connections of a user.
    std::size_t sendToUser(std::uint64_t userId,
                           std::shared_ptr<const PooledString> payload,
                           bool binary = true) const {
        TargetScratchGuard scratch;
        auto& targets = scratch.targets;
        {
            auto& shard = userShard(userId);
            ReadGuard guard(shard.lock);
            if (auto it = shard.users.find(userId); it != shard.users.end()) {
                targets.reserve(it->second.size());
                for (const auto& weak : it->second) {
                    if (auto ptr = weak.lock(); ptr && ptr->isOpen()) {
                        targets.push_back(std::move(ptr));
                    }
                }
            }
        }
        for (auto& target : targets) {
            target->sendShared(payload, binary);
            target.reset();
        }
        return targets.size();
    }

    // Zero-copy shared-buffer broadcast to all members in a room.
    std::size_t broadcastRoom(std::string_view roomId,
                              std::shared_ptr<const PooledString> payload,
                              bool binary = true,
                              std::uint64_t excludeConnId = 0) const {
        TargetScratchGuard scratch;
        auto& targets = scratch.targets;
        {
            auto& shard = roomShard(roomId);
            ReadGuard guard(shard.lock);
            if (auto it = shard.rooms.find(roomId); it != shard.rooms.end()) {
                const auto& list = it->second.list;
                targets.reserve(list.size());
                for (const auto& weak : list) {
                    if (auto ptr = weak.lock(); ptr && ptr->isOpen() && ptr->id() != excludeConnId) {
                        targets.push_back(std::move(ptr));
                    }
                }
            }
        }
        for (auto& target : targets) {
            target->sendShared(payload, binary);
            target.reset();
        }
        return targets.size();
    }

    static std::shared_ptr<const PooledString> makeSharedPayload(std::string_view data) {
        return make_segmented_shared<PooledString>(data, BlockMemPool::global());
    }

private:
    struct ReadGuard {
        explicit ReadGuard(RWSmartLock& lock) : lock_(lock) { lock_.readLock(); }
        ~ReadGuard() { lock_.readUnlock(); }
        ReadGuard(const ReadGuard&) = delete;
        ReadGuard& operator=(const ReadGuard&) = delete;
        RWSmartLock& lock_;
    };

    struct WriteGuard {
        explicit WriteGuard(RWSmartLock& lock) : lock_(lock) { lock_.writeLock(); }
        ~WriteGuard() { lock_.writeUnlock(); }
        WriteGuard(const WriteGuard&) = delete;
        WriteGuard& operator=(const WriteGuard&) = delete;
        RWSmartLock& lock_;
    };

    using WeakList = PooledVector<ChannelWeakPtr>;

    // Re-entrancy-safe TLS scratch buffer to avoid allocating a target list on every broadcast.
    // 可重入安全的线程局部复用缓冲：避免每次群发重复分配/释放目标连接列表。
    struct TargetScratchGuard {
        PooledVector<ChannelPtr> targets;
        TargetScratchGuard() : targets(take()) {}
        ~TargetScratchGuard() {
            targets.clear();
            auto& slot = tlsSlot();
            constexpr std::size_t kMaxRetainedTargets = 4096;
            if (targets.capacity() <= kMaxRetainedTargets && targets.capacity() >= slot.capacity()) {
                slot = std::move(targets);
            } else if (slot.capacity() > kMaxRetainedTargets) {
                PooledVector<ChannelPtr> empty(BlockMemPool::threadLocal());
                slot = std::move(empty);
            }
        }
        TargetScratchGuard(const TargetScratchGuard&) = delete;
        TargetScratchGuard& operator=(const TargetScratchGuard&) = delete;

        static PooledVector<ChannelPtr>& tlsSlot() {
            thread_local PooledVector<ChannelPtr> slot(BlockMemPool::threadLocal());
            return slot;
        }
        static PooledVector<ChannelPtr> take() {
            auto& slot = tlsSlot();
            PooledVector<ChannelPtr> out(std::move(slot));
            return out;
        }
    };

    struct RoomEntry {
        PooledString key{BlockMemPool::global()};
        WeakList list{BlockMemPool::global()};

        RoomEntry() = default;
        RoomEntry(RoomEntry&&) noexcept = default;
        RoomEntry& operator=(RoomEntry&&) noexcept = default;
        // Deleting copy preserves pointer stability for std::string_view keys in RoomShard::rooms.
        RoomEntry(const RoomEntry&) = delete;
        RoomEntry& operator=(const RoomEntry&) = delete;
    };

    static void pruneExpired(WeakList& list) {
        for (std::size_t i = 0; i < list.size();) {
            if (list[i].expired()) {
                list[i] = list.back();
                list.pop_back();
            } else {
                ++i;
            }
        }
    }

    struct alignas(64) ChannelShard {
        mutable RWSmartLock lock;
        PooledHashMap<std::uint64_t, ChannelWeakPtr> channels{BlockMemPool::global()};
    };

    struct alignas(64) UserShard {
        mutable RWSmartLock lock{true, 20};
        PooledHashMap<std::uint64_t, WeakList> users{BlockMemPool::global()};
    };

    struct alignas(64) RoomShard {
        mutable RWSmartLock lock{true, 20};
        PooledHashMap<std::string_view, RoomEntry> rooms{BlockMemPool::global()};
    };

    ChannelShard& channelShard(std::uint64_t id) const noexcept {
        return channelShards_[id % kShards];
    }
    UserShard& userShard(std::uint64_t id) const noexcept {
        return userShards_[id % kShards];
    }
    RoomShard& roomShard(std::string_view room) const noexcept {
        return roomShards_[std::hash<std::string_view>{}(room) % kShards];
    }

    mutable std::array<ChannelShard, kShards> channelShards_;
    mutable std::array<UserShard, kShards> userShards_;
    mutable std::array<RoomShard, kShards> roomShards_;
};

}  // namespace bh_net
