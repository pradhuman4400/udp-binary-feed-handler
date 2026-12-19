#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "feed/endian.hpp"
#include "feed/order_command.hpp"

namespace feed::wire {

// MoldUDP64-inspired packet framing + NASDAQ ITCH 5.0-inspired fixed-size
// big-endian binary messages (timestamps widened to uint64_t nanoseconds for
// clean monotonic/epoch range without 48-bit wraparound).
inline constexpr std::size_t kMaxMtuPayload = 1472;  // 1500 MTU - 20 IPv4 - 8 UDP
inline constexpr std::size_t kPacketHeaderSize = 20;
inline constexpr std::size_t kMsgLenPrefixSize = 2;

inline constexpr uint16_t kMsgCountHeartbeat = 0x0000u;
inline constexpr uint16_t kMsgCountEndOfSession = 0xFFFFu;

// Exact wire message sizes (excluding the 2-byte MoldUDP64 length prefix).
inline constexpr std::size_t kSizeSystemEvent = 14;
inline constexpr std::size_t kSizeAddOrder = 38;
inline constexpr std::size_t kSizeOrderCancel = 25;
inline constexpr std::size_t kSizeOrderModify = 37;
inline constexpr std::size_t kSizeOrderExecute = 33;
inline constexpr std::size_t kSizeTrade = 46;

inline constexpr std::size_t kMinMessageSize = kSizeSystemEvent;
inline constexpr std::size_t kMaxMessageSize = kSizeTrade;

// Packed wire structs document the exact big-endian on-the-wire layout.
// Hot-path decoding intentionally uses feed::endian::load_be* (std::memcpy +
// byteswap) instead of reinterpret_cast to eliminate strict-aliasing and
// unaligned-access undefined behavior.
#pragma pack(push, 1)

struct PacketHeaderWire {
    char session[kSessionIdLen];
    uint64_t sequence_number;  // Big-endian: 1-based seq of first message (or next expected on heartbeat)
    uint16_t message_count;    // Big-endian: 0 = heartbeat, 0xFFFF = end of session
};

struct SystemEventWire {
    char msg_type;             // 'S'
    uint16_t stock_locate;     // BE
    uint16_t tracking_number;  // BE
    uint64_t timestamp_ns;     // BE
    char event_code;           // 'O','S','Q','M','E','C'
};

struct AddOrderWire {
    char msg_type;             // 'A'
    uint16_t stock_locate;     // BE
    uint16_t tracking_number;  // BE
    uint64_t timestamp_ns;     // BE
    uint64_t order_ref;        // BE
    char side;                 // 'B' or 'S'
    uint32_t shares;           // BE
    char stock[kStockLen];     // ASCII, right-padded with spaces
    uint32_t price;            // BE, 4 implied decimals
};

struct OrderCancelWire {
    char msg_type;             // 'X'
    uint16_t stock_locate;     // BE
    uint16_t tracking_number;  // BE
    uint64_t timestamp_ns;     // BE
    uint64_t order_ref;        // BE
    uint32_t cancelled_shares; // BE
};

struct OrderModifyWire {
    char msg_type;             // 'U'
    uint16_t stock_locate;     // BE
    uint16_t tracking_number;  // BE
    uint64_t timestamp_ns;     // BE
    uint64_t orig_order_ref;   // BE
    uint64_t new_order_ref;    // BE
    uint32_t shares;           // BE
    uint32_t price;            // BE, 4 implied decimals
};

struct OrderExecuteWire {
    char msg_type;             // 'E'
    uint16_t stock_locate;     // BE
    uint16_t tracking_number;  // BE
    uint64_t timestamp_ns;     // BE
    uint64_t order_ref;        // BE
    uint32_t executed_shares;  // BE
    uint64_t match_number;     // BE
};

struct TradeWire {
    char msg_type;             // 'P'
    uint16_t stock_locate;     // BE
    uint16_t tracking_number;  // BE
    uint64_t timestamp_ns;     // BE
    uint64_t order_ref;        // BE
    char side;                 // 'B' or 'S'
    uint32_t shares;           // BE
    char stock[kStockLen];     // ASCII, right-padded with spaces
    uint32_t price;            // BE, 4 implied decimals
    uint64_t match_number;     // BE
};

#pragma pack(pop)

static_assert(sizeof(PacketHeaderWire) == kPacketHeaderSize);
static_assert(sizeof(SystemEventWire) == kSizeSystemEvent);
static_assert(sizeof(AddOrderWire) == kSizeAddOrder);
static_assert(sizeof(OrderCancelWire) == kSizeOrderCancel);
static_assert(sizeof(OrderModifyWire) == kSizeOrderModify);
static_assert(sizeof(OrderExecuteWire) == kSizeOrderExecute);
static_assert(sizeof(TradeWire) == kSizeTrade);

[[nodiscard]] inline std::array<char, kSessionIdLen> make_session(std::string_view id) noexcept {
    std::array<char, kSessionIdLen> out{' ', ' ', ' ', ' ', ' ', ' ', ' ', ' ', ' ', ' '};
    const std::size_t n = id.size() < kSessionIdLen ? id.size() : kSessionIdLen;
    if (n > 0) {
        std::memcpy(out.data(), id.data(), n);
    }
    return out;
}

[[nodiscard]] constexpr std::size_t expected_message_size(char msg_type) noexcept {
    switch (msg_type) {
        case static_cast<char>(MsgKind::SystemEvent): return kSizeSystemEvent;
        case static_cast<char>(MsgKind::Add): return kSizeAddOrder;
        case static_cast<char>(MsgKind::Cancel): return kSizeOrderCancel;
        case static_cast<char>(MsgKind::Modify): return kSizeOrderModify;
        case static_cast<char>(MsgKind::Execute): return kSizeOrderExecute;
        case static_cast<char>(MsgKind::Trade): return kSizeTrade;
        default: return 0;
    }
}

[[nodiscard]] constexpr std::size_t encoded_message_size(MsgKind kind) noexcept {
    return expected_message_size(static_cast<char>(kind));
}

inline void write_header(std::byte* dst,
                         const std::array<char, kSessionIdLen>& session,
                         uint64_t first_seq,
                         uint16_t message_count) noexcept {
    std::memcpy(dst, session.data(), kSessionIdLen);
    endian::store_be64(dst + 10, first_seq);
    endian::store_be16(dst + 18, message_count);
}

// Encodes an OrderCommand directly into wire bytes (excluding the 2-byte length prefix).
// Returns the number of bytes written, or 0 if capacity is insufficient or kind is invalid.
inline std::size_t encode_message(std::byte* dst, std::size_t cap, const OrderCommand& cmd) noexcept {
    const std::size_t sz = encoded_message_size(cmd.kind);
    if (sz == 0 || cap < sz) {
        return 0;
    }

    endian::store_u8(dst + 0, static_cast<uint8_t>(cmd.kind));
    endian::store_be16(dst + 1, cmd.stock_locate);
    endian::store_be16(dst + 3, cmd.tracking_number);
    endian::store_be64(dst + 5, cmd.timestamp_ns);

    switch (cmd.kind) {
        case MsgKind::SystemEvent:
            endian::store_u8(dst + 13, static_cast<uint8_t>(cmd.event_code));
            return kSizeSystemEvent;

        case MsgKind::Add:
            endian::store_be64(dst + 13, cmd.order_ref);
            endian::store_u8(dst + 21, static_cast<uint8_t>(cmd.side));
            endian::store_be32(dst + 22, cmd.shares);
            std::memcpy(dst + 26, cmd.stock.data(), kStockLen);
            endian::store_be32(dst + 34, cmd.price);
            return kSizeAddOrder;

        case MsgKind::Cancel:
            endian::store_be64(dst + 13, cmd.order_ref);
            endian::store_be32(dst + 21, cmd.shares);
            return kSizeOrderCancel;

        case MsgKind::Modify:
            endian::store_be64(dst + 13, cmd.order_ref);
            endian::store_be64(dst + 21, cmd.new_order_ref);
            endian::store_be32(dst + 29, cmd.shares);
            endian::store_be32(dst + 33, cmd.price);
            return kSizeOrderModify;

        case MsgKind::Execute:
            endian::store_be64(dst + 13, cmd.order_ref);
            endian::store_be32(dst + 21, cmd.shares);
            endian::store_be64(dst + 25, cmd.match_number);
            return kSizeOrderExecute;

        case MsgKind::Trade:
            endian::store_be64(dst + 13, cmd.order_ref);
            endian::store_u8(dst + 21, static_cast<uint8_t>(cmd.side));
            endian::store_be32(dst + 22, cmd.shares);
            std::memcpy(dst + 26, cmd.stock.data(), kStockLen);
            endian::store_be32(dst + 34, cmd.price);
            endian::store_be64(dst + 38, cmd.match_number);
            return kSizeTrade;
    }
    return 0;
}

// Zero-allocation MoldUDP64 packet builder backed by a fixed MTU buffer.
class PacketBuilder {
public:
    explicit PacketBuilder(std::array<char, kSessionIdLen> session = make_session("ITCHDEMO01")) noexcept
        : session_(session) {
        reset(1);
    }

    void reset(uint64_t first_seq) noexcept {
        first_seq_ = first_seq;
        count_ = 0;
        offset_ = kPacketHeaderSize;
    }

    void set_session(const std::array<char, kSessionIdLen>& session) noexcept {
        session_ = session;
    }

    [[nodiscard]] bool can_append(MsgKind kind) const noexcept {
        const std::size_t sz = encoded_message_size(kind);
        if (sz == 0 || count_ >= kMsgCountEndOfSession - 1) {
            return false;
        }
        return offset_ + kMsgLenPrefixSize + sz <= buf_.size();
    }

    [[nodiscard]] bool append(const OrderCommand& cmd) noexcept {
        if (!can_append(cmd.kind)) {
            return false;
        }
        const std::size_t sz = encoded_message_size(cmd.kind);
        endian::store_be16(buf_.data() + offset_, static_cast<uint16_t>(sz));
        const std::size_t written = encode_message(
            buf_.data() + offset_ + kMsgLenPrefixSize, sz, cmd);
        if (written != sz) {
            return false;
        }
        offset_ += kMsgLenPrefixSize + sz;
        ++count_;
        return true;
    }

    [[nodiscard]] std::size_t finalize() noexcept {
        write_header(buf_.data(), session_, first_seq_, count_);
        return offset_;
    }

    [[nodiscard]] std::size_t finalize_heartbeat(uint64_t next_expected_seq) noexcept {
        first_seq_ = next_expected_seq;
        count_ = kMsgCountHeartbeat;
        offset_ = kPacketHeaderSize;
        write_header(buf_.data(), session_, first_seq_, count_);
        return offset_;
    }

    [[nodiscard]] std::size_t finalize_end_of_session(uint64_t next_expected_seq) noexcept {
        first_seq_ = next_expected_seq;
        count_ = kMsgCountEndOfSession;
        offset_ = kPacketHeaderSize;
        write_header(buf_.data(), session_, first_seq_, count_);
        return offset_;
    }

    [[nodiscard]] const std::byte* data() const noexcept { return buf_.data(); }
    [[nodiscard]] std::size_t size() const noexcept { return offset_; }
    [[nodiscard]] uint16_t message_count() const noexcept { return count_; }
    [[nodiscard]] uint64_t first_seq() const noexcept { return first_seq_; }

private:
    std::array<char, kSessionIdLen> session_{};
    uint64_t first_seq_{1};
    uint16_t count_{0};
    std::size_t offset_{kPacketHeaderSize};
    std::array<std::byte, kMaxMtuPayload> buf_{};
};

}  // namespace feed::wire
