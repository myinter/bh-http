#pragma once

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace bh_cluster {

inline constexpr std::uint8_t kClusterProtocolVersion = 1;
inline constexpr std::size_t kClusterHeaderBytes = 24;

inline constexpr std::uint8_t kFlagRequest = 0x01;
inline constexpr std::uint8_t kFlagResponse = 0x02;
inline constexpr std::uint8_t kFlagOneWay = 0x04;
inline constexpr std::uint8_t kFlagError = 0x08;

// Built-in system msgTypes (0x0001..0x00FF). Business messages should start at 0x0100.
enum BuiltinMsgType : std::uint16_t {
    kMsgPing = 0x0001,
    kMsgPong = 0x0002,
    kMsgNodeHello = 0x0003,
    kMsgUserPush = 0x0010,
    kMsgRoomBroadcast = 0x0011,
    kMsgKickUser = 0x0012,
};

enum class NodeRole : std::uint8_t {
    Gateway = 1,
    Logic = 2,
    Both = 3,
};

struct RpcHeader {
    std::uint8_t version = kClusterProtocolVersion;
    std::uint8_t flags = 0;
    std::uint16_t msgType = 0;
    std::uint64_t seqId = 0;
    std::uint64_t traceId = 0;
};

struct RpcMessage {
    RpcHeader header;
    PooledString payload{BlockMemPool::global()};
};

struct DecodedFrame {
    RpcHeader header;
    std::string_view payload;
    bool valid = false;
};

// Big-endian 24-byte header + payload encoder using BlockMemPool::global().
PooledString encodeClusterFrame(const RpcHeader& header, std::string_view payload);

// Zero-copy decoder validating length and protocol version.
DecodedFrame decodeClusterFrame(std::string_view frame) noexcept;

// Built-in payload helpers (zero external deps, big-endian).
PooledString encodeNodeHello(std::string_view nodeId, NodeRole role);
bool decodeNodeHello(std::string_view payload, std::string& nodeId, NodeRole& role);

PooledString encodeUserPush(std::uint64_t userId, bool binary, std::string_view body);
bool decodeUserPush(std::string_view payload,
                    std::uint64_t& userId,
                    bool& binary,
                    std::string_view& body) noexcept;

PooledString encodeRoomBroadcast(std::string_view roomId,
                                 bool binary,
                                 std::uint64_t excludeConnId,
                                 std::string_view body);
bool decodeRoomBroadcast(std::string_view payload,
                         std::string_view& roomId,
                         bool& binary,
                         std::uint64_t& excludeConnId,
                         std::string_view& body) noexcept;

PooledString encodeKickUser(std::uint64_t userId, std::uint64_t connId, std::string_view reason);
bool decodeKickUser(std::string_view payload,
                    std::uint64_t& userId,
                    std::uint64_t& connId,
                    std::string_view& reason) noexcept;

}  // namespace bh_cluster
