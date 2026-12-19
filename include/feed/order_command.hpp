#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>

namespace feed {

inline constexpr std::size_t kSessionIdLen = 10;
inline constexpr std::size_t kStockLen = 8;

enum class MsgKind : uint8_t {
    SystemEvent = 'S',
    Add = 'A',
    Cancel = 'X',
    Modify = 'U',
    Execute = 'E',
    Trade = 'P',
};

enum class Side : uint8_t {
    Unknown = 0,
    Buy = 'B',
    Sell = 'S',
};

// Normalized, cache-line-sized (64 B) command designed to travel cleanly
// through SpscSeqRingBuffer into FlatTickOrderBook with zero heap allocation.
struct OrderCommand {
    uint64_t seq_num{0};
    uint64_t timestamp_ns{0};
    uint64_t order_ref{0};
    uint64_t new_order_ref{0};  // Used by Modify ('U')
    uint64_t match_number{0};   // Used by Execute ('E') and Trade ('P')
    std::array<char, kStockLen> stock{' ', ' ', ' ', ' ', ' ', ' ', ' ', ' '};
    uint32_t shares{0};
    uint32_t price{0};  // Fixed-point 4 implied decimals (123.4500 -> 1234500)
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    MsgKind kind{MsgKind::SystemEvent};
    Side side{Side::Unknown};
    char event_code{0};
    uint8_t reserved{0};

    [[nodiscard]] std::string_view stock_view() const noexcept {
        std::size_t n = kStockLen;
        while (n > 0 && stock[n - 1] == ' ') {
            --n;
        }
        return std::string_view{stock.data(), n};
    }

    bool operator==(const OrderCommand&) const = default;
};

static_assert(sizeof(OrderCommand) == 64, "OrderCommand must fit in one 64-byte cache line");
static_assert(std::is_trivially_copyable_v<OrderCommand>);
static_assert(std::is_standard_layout_v<OrderCommand>);

[[nodiscard]] inline std::array<char, kStockLen> make_stock(std::string_view ticker) noexcept {
    std::array<char, kStockLen> out{' ', ' ', ' ', ' ', ' ', ' ', ' ', ' '};
    const std::size_t n = ticker.size() < kStockLen ? ticker.size() : kStockLen;
    if (n > 0) {
        std::memcpy(out.data(), ticker.data(), n);
    }
    return out;
}

[[nodiscard]] inline const char* msg_kind_name(MsgKind kind) noexcept {
    switch (kind) {
        case MsgKind::SystemEvent: return "SystemEvent";
        case MsgKind::Add: return "Add";
        case MsgKind::Cancel: return "Cancel";
        case MsgKind::Modify: return "Modify";
        case MsgKind::Execute: return "Execute";
        case MsgKind::Trade: return "Trade";
    }
    return "Unknown";
}

}  // namespace feed
