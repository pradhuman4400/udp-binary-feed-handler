#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#include "feed/decoder.hpp"
#include "feed/endian.hpp"
#include "feed/order_command.hpp"
#include "feed/protocol.hpp"

namespace feed::itch50 {

// Official NASDAQ TotalView-ITCH 5.0 wire message lengths (excluding any
// SoupBinTCP / BinaryFILE / MoldUDP64 2-byte big-endian length prefix).
// Every message begins with: msg_type(1) + stock_locate(2) + tracking_num(2) + timestamp_ns(6).
inline constexpr std::size_t kCommonHeaderSize = 11;

inline constexpr std::size_t kSizeSystemEvent       = 12;  // 'S'
inline constexpr std::size_t kSizeStockDirectory    = 39;  // 'R'
inline constexpr std::size_t kSizeTradingAction     = 25;  // 'H'
inline constexpr std::size_t kSizeRegSho            = 20;  // 'Y'
inline constexpr std::size_t kSizeMarketParticipant = 26;  // 'L'
inline constexpr std::size_t kSizeMwcbDecline       = 35;  // 'V'
inline constexpr std::size_t kSizeMwcbStatus        = 12;  // 'W'
inline constexpr std::size_t kSizeIpoQuoting        = 28;  // 'K'
inline constexpr std::size_t kSizeLuldCollar        = 35;  // 'J'
inline constexpr std::size_t kSizeOperationalHalt   = 21;  // 'h'
inline constexpr std::size_t kSizeAddOrder          = 36;  // 'A'
inline constexpr std::size_t kSizeAddOrderMpid      = 40;  // 'F'
inline constexpr std::size_t kSizeOrderExecuted     = 31;  // 'E'
inline constexpr std::size_t kSizeOrderExecPrice    = 36;  // 'C'
inline constexpr std::size_t kSizeOrderCancel       = 23;  // 'X'
inline constexpr std::size_t kSizeOrderDelete       = 19;  // 'D'
inline constexpr std::size_t kSizeOrderReplace      = 35;  // 'U'
inline constexpr std::size_t kSizeTrade             = 44;  // 'P'
inline constexpr std::size_t kSizeCrossTrade        = 40;  // 'Q'
inline constexpr std::size_t kSizeBrokenTrade       = 19;  // 'B'
inline constexpr std::size_t kSizeNoii              = 50;  // 'I'
inline constexpr std::size_t kSizeRpii              = 20;  // 'N'
inline constexpr std::size_t kSizeDlcr              = 49;  // 'O'

inline constexpr std::size_t kMaxMessageSize = kSizeNoii;  // 50 B

[[nodiscard]] constexpr std::size_t expected_message_size(char msg_type) noexcept {
    switch (msg_type) {
        case 'S': return kSizeSystemEvent;
        case 'R': return kSizeStockDirectory;
        case 'H': return kSizeTradingAction;
        case 'Y': return kSizeRegSho;
        case 'L': return kSizeMarketParticipant;
        case 'V': return kSizeMwcbDecline;
        case 'W': return kSizeMwcbStatus;
        case 'K': return kSizeIpoQuoting;
        case 'J': return kSizeLuldCollar;
        case 'h': return kSizeOperationalHalt;
        case 'A': return kSizeAddOrder;
        case 'F': return kSizeAddOrderMpid;
        case 'E': return kSizeOrderExecuted;
        case 'C': return kSizeOrderExecPrice;
        case 'X': return kSizeOrderCancel;
        case 'D': return kSizeOrderDelete;
        case 'U': return kSizeOrderReplace;
        case 'P': return kSizeTrade;
        case 'Q': return kSizeCrossTrade;
        case 'B': return kSizeBrokenTrade;
        case 'I': return kSizeNoii;
        case 'N': return kSizeRpii;
        case 'O': return kSizeDlcr;
        default:  return 0;
    }
}

enum class DecodeStatus : uint8_t {
    Ok = 0,
    Skipped,  // Valid official ITCH 5.0 non-order message (e.g. 'R', 'H', 'I', ...)
    BufferTooShort,
    InvalidMessageLength,
    UnknownMessageType,
    InvalidField,
};

struct DecodeMeta {
    char raw_type{0};
    char printable{0};  // Valid for 'C' (Order Executed With Price)
    std::array<char, 4> mpid{' ', ' ', ' ', ' '};  // Valid for 'F'
    bool is_delete{false};          // True for 'D' (translated to Cancel with shares=0)
    bool is_exec_with_price{false}; // True for 'C'
    bool has_mpid{false};           // True for 'F'
};

struct StreamStats {
    uint64_t total_messages{0};
    uint64_t system_events{0};
    uint64_t directory_msgs{0};
    uint64_t add_a{0};
    uint64_t add_f{0};
    uint64_t exec_e{0};
    uint64_t exec_c{0};
    uint64_t cancel_x{0};
    uint64_t delete_d{0};
    uint64_t replace_u{0};
    uint64_t trade_p{0};
    uint64_t skipped_other{0};
    uint64_t malformed{0};
};

// Zero-allocation, alignment-safe decoder for official NASDAQ TotalView-ITCH 5.0
// messages (48-bit big-endian timestamps, 'D' Delete, 'F' Add w/ MPID, 'C' Exec w/ Price).
// Maps order-book messages into the repo's 64-byte feed::OrderCommand without changing it.
[[nodiscard]] inline DecodeStatus decode_message(const std::byte* msg,
                                                 std::size_t msg_len,
                                                 uint64_t seq_num,
                                                 OrderCommand& out,
                                                 DecodeMeta* meta = nullptr) noexcept {
    if (msg_len < 1) {
        return DecodeStatus::BufferTooShort;
    }
    const char type = static_cast<char>(endian::load_u8(msg));
    const std::size_t expected = expected_message_size(type);
    if (expected == 0) {
        return DecodeStatus::UnknownMessageType;
    }
    if (msg_len != expected) {
        return DecodeStatus::InvalidMessageLength;
    }
    if (meta) {
        *meta = DecodeMeta{};
        meta->raw_type = type;
    }

    switch (type) {
        case 'S':
        case 'A':
        case 'F':
        case 'E':
        case 'C':
        case 'X':
        case 'D':
        case 'U':
        case 'P':
            break;
        default:
            return DecodeStatus::Skipped;
    }

    out.seq_num = seq_num;
    out.stock_locate = endian::load_be16(msg + 1);
    out.tracking_number = endian::load_be16(msg + 3);
    out.timestamp_ns = endian::load_be48(msg + 5);
    out.order_ref = 0;
    out.new_order_ref = 0;
    out.match_number = 0;
    out.stock = {' ', ' ', ' ', ' ', ' ', ' ', ' ', ' '};
    out.shares = 0;
    out.price = 0;
    out.side = Side::Unknown;
    out.event_code = 0;
    out.reserved = 0;

    switch (type) {
        case 'S':
            out.kind = MsgKind::SystemEvent;
            out.event_code = static_cast<char>(endian::load_u8(msg + 11));
            return DecodeStatus::Ok;

        case 'A':
        case 'F':
            if (!decode_side(endian::load_u8(msg + 19), out.side)) {
                return DecodeStatus::InvalidField;
            }
            out.kind = MsgKind::Add;
            out.order_ref = endian::load_be64(msg + 11);
            out.shares = endian::load_be32(msg + 20);
            std::memcpy(out.stock.data(), msg + 24, kStockLen);
            out.price = endian::load_be32(msg + 32);
            if (type == 'F' && meta) {
                meta->has_mpid = true;
                std::memcpy(meta->mpid.data(), msg + 36, 4);
            }
            return DecodeStatus::Ok;

        case 'E':
            out.kind = MsgKind::Execute;
            out.order_ref = endian::load_be64(msg + 11);
            out.shares = endian::load_be32(msg + 19);
            out.match_number = endian::load_be64(msg + 23);
            return DecodeStatus::Ok;

        case 'C':
            out.kind = MsgKind::Execute;
            out.order_ref = endian::load_be64(msg + 11);
            out.shares = endian::load_be32(msg + 19);
            out.match_number = endian::load_be64(msg + 23);
            out.price = endian::load_be32(msg + 32);
            if (meta) {
                meta->is_exec_with_price = true;
                meta->printable = static_cast<char>(endian::load_u8(msg + 31));
            }
            return DecodeStatus::Ok;

        case 'X':
            out.kind = MsgKind::Cancel;
            out.order_ref = endian::load_be64(msg + 11);
            out.shares = endian::load_be32(msg + 19);
            return DecodeStatus::Ok;

        case 'D':
            out.kind = MsgKind::Cancel;
            out.order_ref = endian::load_be64(msg + 11);
            out.shares = 0;  // Full delete convention understood by ItchToLobAdapter.
            if (meta) {
                meta->is_delete = true;
            }
            return DecodeStatus::Ok;

        case 'U':
            out.kind = MsgKind::Modify;
            out.order_ref = endian::load_be64(msg + 11);
            out.new_order_ref = endian::load_be64(msg + 19);
            out.shares = endian::load_be32(msg + 27);
            out.price = endian::load_be32(msg + 31);
            return DecodeStatus::Ok;

        case 'P':
            if (!decode_side(endian::load_u8(msg + 19), out.side)) {
                return DecodeStatus::InvalidField;
            }
            out.kind = MsgKind::Trade;
            out.order_ref = endian::load_be64(msg + 11);
            out.shares = endian::load_be32(msg + 20);
            std::memcpy(out.stock.data(), msg + 24, kStockLen);
            out.price = endian::load_be32(msg + 32);
            out.match_number = endian::load_be64(msg + 36);
            return DecodeStatus::Ok;
    }
    return DecodeStatus::UnknownMessageType;
}

inline void record_stat(StreamStats& stats, char raw_type, DecodeStatus st) noexcept {
    if (st == DecodeStatus::BufferTooShort ||
        st == DecodeStatus::InvalidMessageLength ||
        st == DecodeStatus::UnknownMessageType ||
        st == DecodeStatus::InvalidField) {
        ++stats.malformed;
        return;
    }
    ++stats.total_messages;
    switch (raw_type) {
        case 'S': ++stats.system_events; break;
        case 'R': ++stats.directory_msgs; break;
        case 'A': ++stats.add_a; break;
        case 'F': ++stats.add_f; break;
        case 'E': ++stats.exec_e; break;
        case 'C': ++stats.exec_c; break;
        case 'X': ++stats.cancel_x; break;
        case 'D': ++stats.delete_d; break;
        case 'U': ++stats.replace_u; break;
        case 'P': ++stats.trade_p; break;
        default:  ++stats.skipped_other; break;
    }
}

// --- Minimal spec-compliant ITCH 5.0 encoders (for sample generation & tests) ---

inline void write_common(std::byte* dst,
                         char msg_type,
                         uint16_t stock_locate,
                         uint16_t tracking_number,
                         uint64_t timestamp_ns) noexcept {
    endian::store_u8(dst + 0, static_cast<uint8_t>(msg_type));
    endian::store_be16(dst + 1, stock_locate);
    endian::store_be16(dst + 3, tracking_number);
    endian::store_be48(dst + 5, timestamp_ns);
}

[[nodiscard]] inline std::size_t encode_system_event(std::byte* dst,
                                                     std::size_t cap,
                                                     uint16_t locate,
                                                     uint16_t tracking,
                                                     uint64_t ts_ns,
                                                     char event_code) noexcept {
    if (cap < kSizeSystemEvent) return 0;
    write_common(dst, 'S', locate, tracking, ts_ns);
    endian::store_u8(dst + 11, static_cast<uint8_t>(event_code));
    return kSizeSystemEvent;
}

[[nodiscard]] inline std::size_t encode_stock_directory(std::byte* dst,
                                                        std::size_t cap,
                                                        uint16_t locate,
                                                        uint16_t tracking,
                                                        uint64_t ts_ns,
                                                        const std::array<char, kStockLen>& stock,
                                                        uint32_t round_lot_size = 100) noexcept {
    if (cap < kSizeStockDirectory) return 0;
    std::memset(dst, ' ', kSizeStockDirectory);
    write_common(dst, 'R', locate, tracking, ts_ns);
    std::memcpy(dst + 11, stock.data(), kStockLen);
    endian::store_u8(dst + 19, 'Q');  // Market category: NASDAQ Global Select
    endian::store_u8(dst + 20, 'N');  // Financial status: Normal
    endian::store_be32(dst + 21, round_lot_size);
    endian::store_u8(dst + 25, 'N');  // Round lots only
    return kSizeStockDirectory;
}

[[nodiscard]] inline std::size_t encode_add_order(std::byte* dst,
                                                  std::size_t cap,
                                                  const OrderCommand& cmd,
                                                  bool with_mpid = false,
                                                  std::array<char, 4> mpid = {'N', 'S', 'D', 'Q'}) noexcept {
    const std::size_t sz = with_mpid ? kSizeAddOrderMpid : kSizeAddOrder;
    if (cap < sz) return 0;
    write_common(dst, with_mpid ? 'F' : 'A', cmd.stock_locate, cmd.tracking_number, cmd.timestamp_ns);
    endian::store_be64(dst + 11, cmd.order_ref);
    endian::store_u8(dst + 19, static_cast<uint8_t>(cmd.side));
    endian::store_be32(dst + 20, cmd.shares);
    std::memcpy(dst + 24, cmd.stock.data(), kStockLen);
    endian::store_be32(dst + 32, cmd.price);
    if (with_mpid) {
        std::memcpy(dst + 36, mpid.data(), 4);
    }
    return sz;
}

[[nodiscard]] inline std::size_t encode_order_execute(std::byte* dst,
                                                      std::size_t cap,
                                                      const OrderCommand& cmd,
                                                      bool with_price = false,
                                                      char printable = 'Y') noexcept {
    const std::size_t sz = with_price ? kSizeOrderExecPrice : kSizeOrderExecuted;
    if (cap < sz) return 0;
    write_common(dst, with_price ? 'C' : 'E', cmd.stock_locate, cmd.tracking_number, cmd.timestamp_ns);
    endian::store_be64(dst + 11, cmd.order_ref);
    endian::store_be32(dst + 19, cmd.shares);
    endian::store_be64(dst + 23, cmd.match_number);
    if (with_price) {
        endian::store_u8(dst + 31, static_cast<uint8_t>(printable));
        endian::store_be32(dst + 32, cmd.price);
    }
    return sz;
}

[[nodiscard]] inline std::size_t encode_order_cancel(std::byte* dst,
                                                     std::size_t cap,
                                                     const OrderCommand& cmd) noexcept {
    if (cap < kSizeOrderCancel) return 0;
    write_common(dst, 'X', cmd.stock_locate, cmd.tracking_number, cmd.timestamp_ns);
    endian::store_be64(dst + 11, cmd.order_ref);
    endian::store_be32(dst + 19, cmd.shares);
    return kSizeOrderCancel;
}

[[nodiscard]] inline std::size_t encode_order_delete(std::byte* dst,
                                                     std::size_t cap,
                                                     const OrderCommand& cmd) noexcept {
    if (cap < kSizeOrderDelete) return 0;
    write_common(dst, 'D', cmd.stock_locate, cmd.tracking_number, cmd.timestamp_ns);
    endian::store_be64(dst + 11, cmd.order_ref);
    return kSizeOrderDelete;
}

[[nodiscard]] inline std::size_t encode_order_replace(std::byte* dst,
                                                      std::size_t cap,
                                                      const OrderCommand& cmd) noexcept {
    if (cap < kSizeOrderReplace) return 0;
    write_common(dst, 'U', cmd.stock_locate, cmd.tracking_number, cmd.timestamp_ns);
    endian::store_be64(dst + 11, cmd.order_ref);
    endian::store_be64(dst + 19, cmd.new_order_ref);
    endian::store_be32(dst + 27, cmd.shares);
    endian::store_be32(dst + 31, cmd.price);
    return kSizeOrderReplace;
}

[[nodiscard]] inline std::size_t encode_trade(std::byte* dst,
                                              std::size_t cap,
                                              const OrderCommand& cmd) noexcept {
    if (cap < kSizeTrade) return 0;
    write_common(dst, 'P', cmd.stock_locate, cmd.tracking_number, cmd.timestamp_ns);
    endian::store_be64(dst + 11, cmd.order_ref);
    endian::store_u8(dst + 19, static_cast<uint8_t>(cmd.side));
    endian::store_be32(dst + 20, cmd.shares);
    std::memcpy(dst + 24, cmd.stock.data(), kStockLen);
    endian::store_be32(dst + 32, cmd.price);
    endian::store_be64(dst + 36, cmd.match_number);
    return kSizeTrade;
}

// Decodes a MoldUDP64 datagram carrying official NASDAQ ITCH 5.0 messages.
template <typename OnCommand>
[[nodiscard]] inline DecodeStatus decode_moldudp64_packet(const std::byte* data,
                                                          std::size_t len,
                                                          PacketHeader& header_out,
                                                          StreamStats& stats,
                                                          OnCommand&& on_command) noexcept {
    const ParseStatus hs = parse_packet_header(data, len, header_out);
    if (hs == ParseStatus::Heartbeat || hs == ParseStatus::EndOfSession) {
        return (len == wire::kPacketHeaderSize) ? DecodeStatus::Ok : DecodeStatus::InvalidMessageLength;
    }
    if (hs != ParseStatus::Ok) {
        ++stats.malformed;
        return DecodeStatus::BufferTooShort;
    }

    std::size_t pos = wire::kPacketHeaderSize;
    OrderCommand cmd{};
    DecodeMeta meta{};
    for (uint16_t i = 0; i < header_out.message_count; ++i) {
        if (len - pos < wire::kMsgLenPrefixSize) {
            ++stats.malformed;
            return DecodeStatus::BufferTooShort;
        }
        const std::size_t msg_len = endian::load_be16(data + pos);
        pos += wire::kMsgLenPrefixSize;
        if (msg_len == 0 || len - pos < msg_len) {
            ++stats.malformed;
            return DecodeStatus::InvalidMessageLength;
        }
        const char raw_type = static_cast<char>(endian::load_u8(data + pos));
        const DecodeStatus ds = decode_message(data + pos, msg_len, header_out.first_seq + i, cmd, &meta);
        record_stat(stats, raw_type, ds);
        if (ds == DecodeStatus::Ok) {
            on_command(cmd, meta);
        } else if (ds != DecodeStatus::Skipped) {
            return ds;
        }
        pos += msg_len;
    }
    if (pos != len) {
        ++stats.malformed;
        return DecodeStatus::InvalidMessageLength;
    }
    return DecodeStatus::Ok;
}

// --- Zero-dependency libpcap (Ethernet II + optional 802.1Q + IPv4 + UDP) helpers ---

inline constexpr uint32_t kPcapMagicUsecLE = 0xA1B2C3D4u;
inline constexpr uint32_t kPcapMagicNsecLE = 0xA1B23C4Du;
inline constexpr uint32_t kPcapMagicUsecBE = 0xD4C3B2A1u;
inline constexpr uint32_t kPcapMagicNsecBE = 0x4D3CB2A1u;
inline constexpr uint32_t kPcapLinkEthernet = 1u;

inline constexpr std::size_t kPcapGlobalHeaderSize = 24;
inline constexpr std::size_t kPcapRecordHeaderSize = 16;

struct PcapHeader {
    bool swap_endian{false};
    bool nanosecond_ts{false};
    uint32_t snaplen{0};
    uint32_t link_type{0};
};

[[nodiscard]] inline uint16_t load_u16_dir(const std::byte* p, bool swap) noexcept {
    uint16_t v{};
    std::memcpy(&v, p, sizeof(v));
    return swap ? endian::bswap16(v) : v;
}

[[nodiscard]] inline uint32_t load_u32_dir(const std::byte* p, bool swap) noexcept {
    uint32_t v{};
    std::memcpy(&v, p, sizeof(v));
    return swap ? endian::bswap32(v) : v;
}

[[nodiscard]] inline bool parse_pcap_global_header(const std::byte* data,
                                                   std::size_t len,
                                                   PcapHeader& out) noexcept {
    if (len < kPcapGlobalHeaderSize) {
        return false;
    }
    uint32_t magic{};
    std::memcpy(&magic, data, sizeof(magic));
    if (magic == kPcapMagicUsecLE) {
        out.swap_endian = false;
        out.nanosecond_ts = false;
    } else if (magic == kPcapMagicNsecLE) {
        out.swap_endian = false;
        out.nanosecond_ts = true;
    } else if (magic == kPcapMagicUsecBE) {
        out.swap_endian = true;
        out.nanosecond_ts = false;
    } else if (magic == kPcapMagicNsecBE) {
        out.swap_endian = true;
        out.nanosecond_ts = true;
    } else {
        return false;
    }
    out.snaplen = load_u32_dir(data + 16, out.swap_endian);
    out.link_type = load_u32_dir(data + 20, out.swap_endian);
    return true;
}

struct UdpPayloadView {
    std::span<const std::byte> payload{};
    uint32_t src_ip{0};
    uint32_t dst_ip{0};
    uint16_t src_port{0};
    uint16_t dst_port{0};
};

// Extracts UDP payload bytes from an Ethernet II frame (handles up to two 802.1Q/QinQ tags
// and variable-length IPv4 options). Returns false for non-IPv4 / non-UDP / truncated frames.
[[nodiscard]] inline bool extract_ethernet_ipv4_udp(const std::byte* frame,
                                                    std::size_t len,
                                                    UdpPayloadView& out) noexcept {
    out = UdpPayloadView{};
    if (len < 14) return false;

    std::size_t off = 12;
    uint16_t ethertype = endian::load_be16(frame + off);
    off += 2;

    for (int vlan = 0; vlan < 2 && (ethertype == 0x8100u || ethertype == 0x88A8u); ++vlan) {
        if (len - off < 4) return false;
        ethertype = endian::load_be16(frame + off + 2);
        off += 4;
    }
    if (ethertype != 0x0800u) return false;  // IPv4 only

    if (len - off < 20) return false;
    const uint8_t ver_ihl = endian::load_u8(frame + off);
    if ((ver_ihl >> 4) != 4u) return false;
    const std::size_t ihl_bytes = static_cast<std::size_t>(ver_ihl & 0x0Fu) * 4u;
    if (ihl_bytes < 20 || len - off < ihl_bytes) return false;

    const uint16_t ip_total_len = endian::load_be16(frame + off + 2);
    if (ip_total_len < ihl_bytes + 8u || len - off < ip_total_len) return false;

    const uint8_t proto = endian::load_u8(frame + off + 9);
    if (proto != 17u) return false;  // UDP only

    out.src_ip = endian::load_be32(frame + off + 12);
    out.dst_ip = endian::load_be32(frame + off + 16);

    const std::size_t udp_off = off + ihl_bytes;
    const uint16_t udp_len = endian::load_be16(frame + udp_off + 4);
    if (udp_len < 8u || udp_len > ip_total_len - ihl_bytes) return false;

    out.src_port = endian::load_be16(frame + udp_off + 0);
    out.dst_port = endian::load_be16(frame + udp_off + 2);
    out.payload = std::span<const std::byte>{frame + udp_off + 8u, udp_len - 8u};
    return true;
}

// Writes a minimal Ethernet II + IPv4 + UDP frame wrapping `payload` (for sample PCAPs & tests).
[[nodiscard]] inline std::size_t encode_ethernet_ipv4_udp(std::byte* dst,
                                                          std::size_t cap,
                                                          std::span<const std::byte> payload,
                                                          uint32_t src_ip,
                                                          uint32_t dst_ip,
                                                          uint16_t src_port,
                                                          uint16_t dst_port) noexcept {
    const std::size_t total = 14 + 20 + 8 + payload.size();
    if (cap < total || payload.size() > 65507) return 0;

    std::memset(dst, 0, 14);
    endian::store_be16(dst + 12, 0x0800u);  // IPv4

    std::byte* ip = dst + 14;
    std::memset(ip, 0, 20);
    endian::store_u8(ip + 0, 0x45u);  // IPv4, IHL=5 (20B)
    endian::store_be16(ip + 2, static_cast<uint16_t>(20 + 8 + payload.size()));
    endian::store_u8(ip + 8, 64u);    // TTL
    endian::store_u8(ip + 9, 17u);    // UDP
    endian::store_be32(ip + 12, src_ip);
    endian::store_be32(ip + 16, dst_ip);

    std::byte* udp = ip + 20;
    endian::store_be16(udp + 0, src_port);
    endian::store_be16(udp + 2, dst_port);
    endian::store_be16(udp + 4, static_cast<uint16_t>(8 + payload.size()));
    endian::store_be16(udp + 6, 0u);  // Checksum optional on IPv4 UDP

    if (!payload.empty()) {
        std::memcpy(udp + 8, payload.data(), payload.size());
    }
    return total;
}

}  // namespace feed::itch50
