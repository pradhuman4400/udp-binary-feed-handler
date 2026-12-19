#pragma once

#include <cstddef>
#include <cstdint>

#include "feed/order_command.hpp"

namespace feed {

// Canonical 64-bit FNV-1a checksum.
// Feeds logical fields in fixed big/little-independent byte order (LE here)
// rather than raw struct padding so results match across compilers and ABIs.
class Fnv1a64 {
public:
    static constexpr uint64_t kOffsetBasis = 14695981039346656037ULL;
    static constexpr uint64_t kPrime = 1099511628211ULL;

    constexpr Fnv1a64() noexcept = default;
    constexpr explicit Fnv1a64(uint64_t seed) noexcept : state_(seed) {}

    constexpr void update_u8(uint8_t v) noexcept {
        state_ ^= static_cast<uint64_t>(v);
        state_ *= kPrime;
    }

    constexpr void update_u16(uint16_t v) noexcept {
        update_u8(static_cast<uint8_t>(v & 0xFFu));
        update_u8(static_cast<uint8_t>((v >> 8) & 0xFFu));
    }

    constexpr void update_u32(uint32_t v) noexcept {
        update_u8(static_cast<uint8_t>(v & 0xFFu));
        update_u8(static_cast<uint8_t>((v >> 8) & 0xFFu));
        update_u8(static_cast<uint8_t>((v >> 16) & 0xFFu));
        update_u8(static_cast<uint8_t>((v >> 24) & 0xFFu));
    }

    constexpr void update_u64(uint64_t v) noexcept {
        update_u32(static_cast<uint32_t>(v & 0xFFFFFFFFu));
        update_u32(static_cast<uint32_t>((v >> 32) & 0xFFFFFFFFu));
    }

    void update_bytes(const void* data, std::size_t len) noexcept {
        const auto* bytes = static_cast<const uint8_t*>(data);
        for (std::size_t i = 0; i < len; ++i) {
            update_u8(bytes[i]);
        }
    }

    void update_command(const OrderCommand& cmd) noexcept {
        update_u64(cmd.seq_num);
        update_u8(static_cast<uint8_t>(cmd.kind));
        update_u16(cmd.stock_locate);
        update_u16(cmd.tracking_number);
        update_u64(cmd.timestamp_ns);
        update_u64(cmd.order_ref);
        update_u64(cmd.new_order_ref);
        update_u64(cmd.match_number);
        update_u8(static_cast<uint8_t>(cmd.side));
        update_u32(cmd.shares);
        update_bytes(cmd.stock.data(), cmd.stock.size());
        update_u32(cmd.price);
        update_u8(static_cast<uint8_t>(cmd.event_code));
    }

    [[nodiscard]] constexpr uint64_t value() const noexcept { return state_; }

    constexpr void reset(uint64_t seed = kOffsetBasis) noexcept { state_ = seed; }

private:
    uint64_t state_{kOffsetBasis};
};

// Hash a single OrderCommand independently (for commutative multiset verification
// even when UDP packets arrive out of order prior to TCP gap-fill reordering).
[[nodiscard]] inline uint64_t hash_command(const OrderCommand& cmd) noexcept {
    Fnv1a64 h;
    h.update_command(cmd);
    return h.value();
}

}  // namespace feed
