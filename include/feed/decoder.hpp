#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>

#include "feed/endian.hpp"
#include "feed/order_command.hpp"
#include "feed/protocol.hpp"

namespace feed {

enum class ParseStatus : uint8_t {
    Ok = 0,
    Heartbeat,
    EndOfSession,
    BufferTooShort,
    InvalidMessageLength,
    UnknownMessageType,
    InvalidField,
    SeqOverflow,
};

[[nodiscard]] inline const char* parse_status_name(ParseStatus status) noexcept {
    switch (status) {
        case ParseStatus::Ok: return "Ok";
        case ParseStatus::Heartbeat: return "Heartbeat";
        case ParseStatus::EndOfSession: return "EndOfSession";
        case ParseStatus::BufferTooShort: return "BufferTooShort";
        case ParseStatus::InvalidMessageLength: return "InvalidMessageLength";
        case ParseStatus::UnknownMessageType: return "UnknownMessageType";
        case ParseStatus::InvalidField: return "InvalidField";
        case ParseStatus::SeqOverflow: return "SeqOverflow";
    }
    return "Unknown";
}

struct PacketHeader {
    std::array<char, kSessionIdLen> session{};
    uint64_t first_seq{0};
    uint16_t message_count{0};
};

struct ParseResult {
    ParseStatus status{ParseStatus::Ok};
    PacketHeader header{};
    uint16_t messages_decoded{0};
};

[[nodiscard]] inline ParseStatus parse_packet_header(const std::byte* data,
                                                     std::size_t len,
                                                     PacketHeader& out) noexcept {
    if (len < wire::kPacketHeaderSize) {
        return ParseStatus::BufferTooShort;
    }
    std::memcpy(out.session.data(), data, kSessionIdLen);
    out.first_seq = endian::load_be64(data + 10);
    out.message_count = endian::load_be16(data + 18);

    if (out.message_count == wire::kMsgCountHeartbeat) {
        return ParseStatus::Heartbeat;
    }
    if (out.message_count == wire::kMsgCountEndOfSession) {
        return ParseStatus::EndOfSession;
    }
    if (out.first_seq > std::numeric_limits<uint64_t>::max() - static_cast<uint64_t>(out.message_count - 1u)) {
        return ParseStatus::SeqOverflow;
    }
    return ParseStatus::Ok;
}

[[nodiscard]] inline bool decode_side(uint8_t raw, Side& out) noexcept {
    if (raw == static_cast<uint8_t>(Side::Buy)) {
        out = Side::Buy;
        return true;
    }
    if (raw == static_cast<uint8_t>(Side::Sell)) {
        out = Side::Sell;
        return true;
    }
    return false;
}

// Decodes one ITCH-style binary message into an aligned OrderCommand.
// Alignment-safe, strict-aliasing-safe, noexcept, zero heap allocations.
[[nodiscard]] inline ParseStatus decode_message(const std::byte* msg,
                                                std::size_t msg_len,
                                                uint64_t seq_num,
                                                OrderCommand& out) noexcept {
    if (msg_len < 1) {
        return ParseStatus::BufferTooShort;
    }

    const char type = static_cast<char>(endian::load_u8(msg));
    const std::size_t expected = wire::expected_message_size(type);
    if (expected == 0) {
        return ParseStatus::UnknownMessageType;
    }
    if (msg_len != expected) {
        return ParseStatus::InvalidMessageLength;
    }

    // Overwrite every field so stale bytes from a previous reuse never leak.
    out.seq_num = seq_num;
    out.timestamp_ns = endian::load_be64(msg + 5);
    out.order_ref = 0;
    out.new_order_ref = 0;
    out.match_number = 0;
    out.stock = {' ', ' ', ' ', ' ', ' ', ' ', ' ', ' '};
    out.shares = 0;
    out.price = 0;
    out.stock_locate = endian::load_be16(msg + 1);
    out.tracking_number = endian::load_be16(msg + 3);
    out.kind = static_cast<MsgKind>(type);
    out.side = Side::Unknown;
    out.event_code = 0;
    out.reserved = 0;

    switch (out.kind) {
        case MsgKind::SystemEvent:
            out.event_code = static_cast<char>(endian::load_u8(msg + 13));
            return ParseStatus::Ok;

        case MsgKind::Add:
            if (!decode_side(endian::load_u8(msg + 21), out.side)) {
                return ParseStatus::InvalidField;
            }
            out.order_ref = endian::load_be64(msg + 13);
            out.shares = endian::load_be32(msg + 22);
            std::memcpy(out.stock.data(), msg + 26, kStockLen);
            out.price = endian::load_be32(msg + 34);
            return ParseStatus::Ok;

        case MsgKind::Cancel:
            out.order_ref = endian::load_be64(msg + 13);
            out.shares = endian::load_be32(msg + 21);
            return ParseStatus::Ok;

        case MsgKind::Modify:
            out.order_ref = endian::load_be64(msg + 13);
            out.new_order_ref = endian::load_be64(msg + 21);
            out.shares = endian::load_be32(msg + 29);
            out.price = endian::load_be32(msg + 33);
            return ParseStatus::Ok;

        case MsgKind::Execute:
            out.order_ref = endian::load_be64(msg + 13);
            out.shares = endian::load_be32(msg + 21);
            out.match_number = endian::load_be64(msg + 25);
            return ParseStatus::Ok;

        case MsgKind::Trade:
            if (!decode_side(endian::load_u8(msg + 21), out.side)) {
                return ParseStatus::InvalidField;
            }
            out.order_ref = endian::load_be64(msg + 13);
            out.shares = endian::load_be32(msg + 22);
            std::memcpy(out.stock.data(), msg + 26, kStockLen);
            out.price = endian::load_be32(msg + 34);
            out.match_number = endian::load_be64(msg + 38);
            return ParseStatus::Ok;
    }

    return ParseStatus::UnknownMessageType;
}

// Validates that every length-prefixed message block lies cleanly within [data, data + len)
// with zero trailing garbage bytes. Returns ParseStatus::Ok for data packets, Heartbeat,
// or EndOfSession (exact header-only size required for control packets).
[[nodiscard]] inline ParseStatus validate_packet_framing(const std::byte* data,
                                                         std::size_t len,
                                                         PacketHeader& header_out) noexcept {
    const ParseStatus hs = parse_packet_header(data, len, header_out);
    if (hs == ParseStatus::Heartbeat || hs == ParseStatus::EndOfSession) {
        return (len == wire::kPacketHeaderSize) ? hs : ParseStatus::InvalidMessageLength;
    }
    if (hs != ParseStatus::Ok) {
        return hs;
    }

    std::size_t pos = wire::kPacketHeaderSize;
    for (uint16_t i = 0; i < header_out.message_count; ++i) {
        if (len - pos < wire::kMsgLenPrefixSize) {
            return ParseStatus::BufferTooShort;
        }
        const std::size_t msg_len = endian::load_be16(data + pos);
        pos += wire::kMsgLenPrefixSize;
        if (msg_len == 0 || len - pos < msg_len) {
            return ParseStatus::InvalidMessageLength;
        }
        const char type = static_cast<char>(endian::load_u8(data + pos));
        const std::size_t expected = wire::expected_message_size(type);
        if (expected == 0) {
            return ParseStatus::UnknownMessageType;
        }
        if (msg_len != expected) {
            return ParseStatus::InvalidMessageLength;
        }
        if (type == static_cast<char>(MsgKind::Add) || type == static_cast<char>(MsgKind::Trade)) {
            Side side{};
            if (!decode_side(endian::load_u8(data + pos + 21), side)) {
                return ParseStatus::InvalidField;
            }
        }
        pos += msg_len;
    }

    if (pos != len) {
        return ParseStatus::InvalidMessageLength;
    }
    return ParseStatus::Ok;
}

// Validates framing first (rejecting truncated/malformed datagrams atomically before
// invoking on_command), then decodes each message zero-copy into a stack OrderCommand.
template <typename Callback>
[[nodiscard]] ParseResult decode_packet(const std::byte* data,
                                        std::size_t len,
                                        Callback&& on_command) noexcept {
    ParseResult result{};
    result.status = validate_packet_framing(data, len, result.header);
    if (result.status != ParseStatus::Ok) {
        return result;
    }

    std::size_t pos = wire::kPacketHeaderSize;
    OrderCommand cmd{};
    for (uint16_t i = 0; i < result.header.message_count; ++i) {
        const std::size_t msg_len = endian::load_be16(data + pos);
        pos += wire::kMsgLenPrefixSize;
        const ParseStatus ms = decode_message(
            data + pos, msg_len, result.header.first_seq + i, cmd);
        if (ms != ParseStatus::Ok) {
            result.status = ms;
            return result;
        }
        on_command(cmd);
        ++result.messages_decoded;
        pos += msg_len;
    }
    return result;
}

// Single-pass decoder (skips pre-validation pass) for benchmarks or callers that
// handle partial-packet rejection downstream. Still strictly bounds-checks every read.
template <typename Callback>
[[nodiscard]] ParseResult decode_packet_single_pass(const std::byte* data,
                                                    std::size_t len,
                                                    Callback&& on_command) noexcept {
    ParseResult result{};
    result.status = parse_packet_header(data, len, result.header);
    if (result.status == ParseStatus::Heartbeat || result.status == ParseStatus::EndOfSession) {
        if (len != wire::kPacketHeaderSize) {
            result.status = ParseStatus::InvalidMessageLength;
        }
        return result;
    }
    if (result.status != ParseStatus::Ok) {
        return result;
    }

    std::size_t pos = wire::kPacketHeaderSize;
    OrderCommand cmd{};
    for (uint16_t i = 0; i < result.header.message_count; ++i) {
        if (len - pos < wire::kMsgLenPrefixSize) {
            result.status = ParseStatus::BufferTooShort;
            return result;
        }
        const std::size_t msg_len = endian::load_be16(data + pos);
        pos += wire::kMsgLenPrefixSize;
        if (msg_len == 0 || len - pos < msg_len) {
            result.status = ParseStatus::InvalidMessageLength;
            return result;
        }
        const ParseStatus ms = decode_message(
            data + pos, msg_len, result.header.first_seq + i, cmd);
        if (ms != ParseStatus::Ok) {
            result.status = ms;
            return result;
        }
        on_command(cmd);
        ++result.messages_decoded;
        pos += msg_len;
    }

    if (pos != len) {
        result.status = ParseStatus::InvalidMessageLength;
    }
    return result;
}

}  // namespace feed
