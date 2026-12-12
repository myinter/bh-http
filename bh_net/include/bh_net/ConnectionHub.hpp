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
        shard.lock.writeLock();
        shard.channels[channel->id()] = channel;
        shard.lock.writeUnlock();
    }

    void unregisterChannel(std::uint64_t connId) {
        auto& shard = channelShard(connId);
        shard.lock.writeLock();
        shard.channels.erase(connId);
        shard.lock.writeUnlock();
    }

    ChannelPtr findChannel(std::uint64_t connId) const {
        auto& shard = channelShard(connId);
        shard.lock.readLock();
        ChannelPtr result;
        if (auto it = shard.channels.find(connId); it != shard.channels.end()) {
            result = it->second.lock();
        }
        shard.lock.readUnlock();
        return result;
    }

    void bindUser(std::uint64_t userId, const ChannelPtr& channel) {
        if (!channel) return;
        auto& shard = userShard(userId);
        shard.lock.writeLock();
        auto& list = shard.users[userId];
        pruneExpired(list);
        for (const auto& existing : list) {
            if (auto ptr = existing.lock(); ptr && ptr->id() == channel->id()) {
                shard.lock.writeUnlock();
                return;
            }
        }
        list.push_back(channel);
        shard.lock.writeUnlock();
    }

    void unbindUser(std::uint64_t userId, std::uint64_t connId) {
        auto& shard = userShard(userId);
        shard.lock.writeLock();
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
        shard.lock.writeUnlock();
    }

    void joinRoom(std::string_view roomId, const ChannelPtr& channel) {
        if (!channel || roomId.empty()) return;
        auto& shard = roomShard(roomId);
        shard.lock.writeLock();
        PooledString key(roomId, BlockMemPool::global());
        auto& list = shard.rooms[std::move(key)];
        pruneExpired(list);
        for (const auto& existing : list) {
            if (auto ptr = existing.lock(); ptr && ptr->id() == channel->id()) {
                shard.lock.writeUnlock();
                return;
            }
        }
        list.push_back(channel);
        shard.lock.writeUnlock();
    }

    void leaveRoom(std::string_view roomId, std::uint64_t connId) {
        auto& shard = roomShard(roomId);
        shard.lock.writeLock();
        PooledString key(roomId, BlockMemPool::threadLocal());
        if (auto it = shard.rooms.find(key); it != shard.rooms.end()) {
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
            if (list.empty()) shard.rooms.erase(it);
        }
        shard.lock.writeUnlock();
    }

    // Zero-copy shared-buffer send to all connections of a user.
    std::size_t sendToUser(std::uint64_t userId,
                           std::shared_ptr<const PooledString> payload,
                           bool binary = true) const {
        PooledVector<ChannelPtr> targets(BlockMemPool::threadLocal());
        {
            auto& shard = userShard(userId);
            shard.lock.readLock();
            if (auto it = shard.users.find(userId); it != shard.users.end()) {
                targets.reserve(it->second.size());
                for (const auto& weak : it->second) {
                    if (auto ptr = weak.lock(); ptr && ptr->isOpen()) {
                        targets.push_back(std::move(ptr));
                    }
                }
            }
            shard.lock.readUnlock();
        }
        for (const auto& target : targets) {
            target->send(payload, binary);
        }
        return targets.size();
    }

    // Zero-copy shared-buffer broadcast to all members in a room.
    std::size_t broadcastRoom(std::string_view roomId,
                              std::shared_ptr<const PooledString> payload,
                              bool binary = true,
                              std::uint64_t excludeConnId = 0) const {
        PooledVector<ChannelPtr> targets(BlockMemPool::threadLocal());
        {
            auto& shard = roomShard(roomId);
            shard.lock.readLock();
            PooledString key(roomId, BlockMemPool::threadLocal());
            if (auto it = shard.rooms.find(key); it != shard.rooms.end()) {
                targets.reserve(it->second.size());
                for (const auto& weak : it->second) {
                    if (auto ptr = weak.lock(); ptr && ptr->isOpen() && ptr->id() != excludeConnId) {
                        targets.push_back(std::move(ptr));
                    }
                }
            }
            shard.lock.readUnlock();
        }
        for (const auto& target : targets) {
            target->send(payload, binary);
        }
        return targets.size();
    }

    static std::shared_ptr<const PooledString> makeSharedPayload(std::string_view data) {
        return make_segmented_shared<PooledString>(data, BlockMemPool::global());
    }

private:
    using WeakList = PooledVector<ChannelWeakPtr>;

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

    struct ChannelShard {
        mutable RWSmartLock lock;
        PooledHashMap<std::uint64_t, ChannelWeakPtr> channels{BlockMemPool::global()};
    };

    struct UserShard {
        mutable RWSmartLock lock;
        PooledHashMap<std::uint64_t, WeakList> users{BlockMemPool::global()};
    };

    struct RoomShard {
        mutable RWSmartLock lock;
        PooledHashMap<PooledString, WeakList, std::hash<std::string_view>> rooms{BlockMemPool::global()};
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
