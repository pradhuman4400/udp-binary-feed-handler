#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "feed/endian.hpp"
#include "feed/order_command.hpp"
#include "feed/protocol.hpp"

namespace feed::recovery {

// SoupBinTCP-inspired framed big-endian TCP recovery protocol.
// Wire framing: [uint16_t payload_len (BE)] [uint8_t msg_type] [payload...]
// `payload_len` includes the 1-byte `msg_type` (matching SoupBinTCP).
inline constexpr std::size_t kFrameLenPrefixSize = 2;
inline constexpr uint16_t kMaxFramePayload = 256;

enum class RecoveryMsgType : uint8_t {
    ReplayRequest = 'R',  // Client -> Server: session(10) + first_seq(8) + count(8)
    SequencedData = 'S',  // Server -> Client: seq_num(8) + msg_len(2) + itch_msg[msg_len]
    ReplayDone    = 'D',  // Server -> Client: first_seq(8) + delivered_count(8)
    ReplayError   = 'E',  // Server -> Client: first_seq(8) + count(8) + error_code(1)
};

enum class RecoveryErrorCode : uint8_t {
    None = 0,
    UnknownSession = 1,
    OutOfRange = 2,
    InvalidRequest = 3,
};

inline constexpr uint16_t kPayloadLenReplayRequest = 1 + kSessionIdLen + 8 + 8;  // 27
inline constexpr uint16_t kPayloadLenReplayDone    = 1 + 8 + 8;                  // 17
inline constexpr uint16_t kPayloadLenReplayError   = 1 + 8 + 8 + 1;              // 18
inline constexpr uint16_t kSequencedHeaderBytes    = 1 + 8 + 2;                  // 11

inline constexpr std::size_t kMaxReplayRequestFrame = kFrameLenPrefixSize + kPayloadLenReplayRequest;
inline constexpr std::size_t kMaxSequencedDataFrame =
    kFrameLenPrefixSize + kSequencedHeaderBytes + wire::kMaxMessageSize;
inline constexpr std::size_t kMaxReplayDoneFrame  = kFrameLenPrefixSize + kPayloadLenReplayDone;
inline constexpr std::size_t kMaxReplayErrorFrame = kFrameLenPrefixSize + kPayloadLenReplayError;

struct ReplayRequest {
    std::array<char, kSessionIdLen> session{};
    uint64_t first_seq{0};
    uint64_t count{0};
};

struct SequencedData {
    uint64_t seq_num{0};
    const std::byte* msg_bytes{nullptr};  // Points into caller's rx buffer (zero copy).
    uint16_t msg_len{0};
};

struct ReplayDone {
    uint64_t first_seq{0};
    uint64_t delivered_count{0};
};

struct ReplayError {
    uint64_t first_seq{0};
    uint64_t count{0};
    RecoveryErrorCode code{RecoveryErrorCode::None};
};

enum class FrameStatus : uint8_t {
    Ok = 0,
    NeedMoreData,
    InvalidFrame,
};

struct ParsedFrame {
    FrameStatus status{FrameStatus::NeedMoreData};
    RecoveryMsgType type{RecoveryMsgType::ReplayRequest};
    std::size_t bytes_consumed{0};
    ReplayRequest request{};
    SequencedData data{};
    ReplayDone done{};
    ReplayError error{};
};

[[nodiscard]] inline std::size_t encode_replay_request(std::byte* dst,
                                                       std::size_t cap,
                                                       const ReplayRequest& req) noexcept {
    if (cap < kMaxReplayRequestFrame) {
        return 0;
    }
    endian::store_be16(dst + 0, kPayloadLenReplayRequest);
    endian::store_u8(dst + 2, static_cast<uint8_t>(RecoveryMsgType::ReplayRequest));
    std::memcpy(dst + 3, req.session.data(), kSessionIdLen);
    endian::store_be64(dst + 13, req.first_seq);
    endian::store_be64(dst + 21, req.count);
    return kMaxReplayRequestFrame;
}

[[nodiscard]] inline std::size_t encode_sequenced_data(std::byte* dst,
                                                       std::size_t cap,
                                                       uint64_t seq_num,
                                                       const std::byte* msg_bytes,
                                                       std::size_t msg_len) noexcept {
    if (msg_len == 0 || msg_len > wire::kMaxMessageSize) {
        return 0;
    }
    const std::size_t payload_len = kSequencedHeaderBytes + msg_len;
    const std::size_t total_len = kFrameLenPrefixSize + payload_len;
    if (cap < total_len) {
        return 0;
    }
    endian::store_be16(dst + 0, static_cast<uint16_t>(payload_len));
    endian::store_u8(dst + 2, static_cast<uint8_t>(RecoveryMsgType::SequencedData));
    endian::store_be64(dst + 3, seq_num);
    endian::store_be16(dst + 11, static_cast<uint16_t>(msg_len));
    std::memcpy(dst + 13, msg_bytes, msg_len);
    return total_len;
}

[[nodiscard]] inline std::size_t encode_replay_done(std::byte* dst,
                                                    std::size_t cap,
                                                    const ReplayDone& done) noexcept {
    if (cap < kMaxReplayDoneFrame) {
        return 0;
    }
    endian::store_be16(dst + 0, kPayloadLenReplayDone);
    endian::store_u8(dst + 2, static_cast<uint8_t>(RecoveryMsgType::ReplayDone));
    endian::store_be64(dst + 3, done.first_seq);
    endian::store_be64(dst + 11, done.delivered_count);
    return kMaxReplayDoneFrame;
}

[[nodiscard]] inline std::size_t encode_replay_error(std::byte* dst,
                                                     std::size_t cap,
                                                     const ReplayError& err) noexcept {
    if (cap < kMaxReplayErrorFrame) {
        return 0;
    }
    endian::store_be16(dst + 0, kPayloadLenReplayError);
    endian::store_u8(dst + 2, static_cast<uint8_t>(RecoveryMsgType::ReplayError));
    endian::store_be64(dst + 3, err.first_seq);
    endian::store_be64(dst + 11, err.count);
    endian::store_u8(dst + 19, static_cast<uint8_t>(err.code));
    return kMaxReplayErrorFrame;
}

[[nodiscard]] inline ParsedFrame parse_recovery_frame(const std::byte* data,
                                                      std::size_t len) noexcept {
    ParsedFrame out{};
    if (len < kFrameLenPrefixSize) {
        out.status = FrameStatus::NeedMoreData;
        return out;
    }

    const uint16_t payload_len = endian::load_be16(data);
    if (payload_len == 0 || payload_len > kMaxFramePayload) {
        out.status = FrameStatus::InvalidFrame;
        return out;
    }

    const std::size_t total_len = kFrameLenPrefixSize + static_cast<std::size_t>(payload_len);
    if (len < total_len) {
        out.status = FrameStatus::NeedMoreData;
        return out;
    }

    const uint8_t raw_type = endian::load_u8(data + 2);
    out.type = static_cast<RecoveryMsgType>(raw_type);
    out.bytes_consumed = total_len;

    switch (out.type) {
        case RecoveryMsgType::ReplayRequest:
            if (payload_len != kPayloadLenReplayRequest) {
                out.status = FrameStatus::InvalidFrame;
                return out;
            }
            std::memcpy(out.request.session.data(), data + 3, kSessionIdLen);
            out.request.first_seq = endian::load_be64(data + 13);
            out.request.count = endian::load_be64(data + 21);
            out.status = FrameStatus::Ok;
            return out;

        case RecoveryMsgType::SequencedData: {
            if (payload_len < kSequencedHeaderBytes + wire::kMinMessageSize) {
                out.status = FrameStatus::InvalidFrame;
                return out;
            }
            const uint16_t msg_len = endian::load_be16(data + 11);
            if (msg_len == 0 || msg_len > wire::kMaxMessageSize ||
                static_cast<std::size_t>(kSequencedHeaderBytes) + msg_len != payload_len) {
                out.status = FrameStatus::InvalidFrame;
                return out;
            }
            out.data.seq_num = endian::load_be64(data + 3);
            out.data.msg_len = msg_len;
            out.data.msg_bytes = data + 13;
            out.status = FrameStatus::Ok;
            return out;
        }

        case RecoveryMsgType::ReplayDone:
            if (payload_len != kPayloadLenReplayDone) {
                out.status = FrameStatus::InvalidFrame;
                return out;
            }
            out.done.first_seq = endian::load_be64(data + 3);
            out.done.delivered_count = endian::load_be64(data + 11);
            out.status = FrameStatus::Ok;
            return out;

        case RecoveryMsgType::ReplayError:
            if (payload_len != kPayloadLenReplayError) {
                out.status = FrameStatus::InvalidFrame;
                return out;
            }
            out.error.first_seq = endian::load_be64(data + 3);
            out.error.count = endian::load_be64(data + 11);
            out.error.code = static_cast<RecoveryErrorCode>(endian::load_u8(data + 19));
            out.status = FrameStatus::Ok;
            return out;
    }

    out.status = FrameStatus::InvalidFrame;
    return out;
}

}  // namespace feed::recovery
