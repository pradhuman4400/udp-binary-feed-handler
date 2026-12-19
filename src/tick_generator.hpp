#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "feed/order_command.hpp"

namespace feed::sim {

// Deterministic SplitMix64 PRNG (zero allocation, cross-platform identical output).
class SplitMix64 {
public:
    explicit constexpr SplitMix64(uint64_t seed) noexcept : state_(seed) {}

    constexpr uint64_t next() noexcept {
        uint64_t z = (state_ += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31);
    }

private:
    uint64_t state_;
};

// Replays a realistic, deterministic sequence of ITCH-style market data messages
// spanning all 6 message types: SystemEvent, Add, Cancel, Modify, Execute, Trade.
class TickGenerator {
public:
    static constexpr std::size_t kNumSymbols = 8;

    explicit TickGenerator(uint64_t total_messages, uint64_t seed = 0xC0FFEE42ULL) noexcept
        : total_messages_(total_messages), rng_(seed) {}

    [[nodiscard]] bool has_next() const noexcept {
        return generated_ < total_messages_;
    }

    [[nodiscard]] OrderCommand next() noexcept {
        OrderCommand cmd{};
        const uint64_t seq = generated_ + 1;
        cmd.seq_num = seq;
        cmd.timestamp_ns = timestamp_ns_;
        timestamp_ns_ += 250 + (rng_.next() % 1500);
        cmd.tracking_number = static_cast<uint16_t>(seq & 0xFFFFu);

        // Session open/close bookends.
        if (seq == 1) {
            cmd.kind = MsgKind::SystemEvent;
            cmd.event_code = 'O';
            ++generated_;
            return cmd;
        }
        if (seq == 2 && total_messages_ >= 6) {
            cmd.kind = MsgKind::SystemEvent;
            cmd.event_code = 'Q';
            ++generated_;
            return cmd;
        }
        if (seq == total_messages_ && total_messages_ >= 4) {
            cmd.kind = MsgKind::SystemEvent;
            cmd.event_code = 'C';
            ++generated_;
            return cmd;
        }

        const uint64_t sym_idx = rng_.next() % kNumSymbols;
        cmd.stock_locate = static_cast<uint16_t>(sym_idx + 1);

        // Step price random walk in ticks ($0.01 = 100 in 1e-4 fixed-point).
        const int64_t delta = static_cast<int64_t>(rng_.next() % 5) - 2;
        int64_t next_px = static_cast<int64_t>(prices_[sym_idx]) + delta * 100;
        if (next_px < 10000) {
            next_px = 10000;
        }
        prices_[sym_idx] = static_cast<uint32_t>(next_px);

        const uint64_t roll = rng_.next() % 100;
        if (next_order_ref_ == 1 || roll < 35) {
            // Add Order ('A')
            cmd.kind = MsgKind::Add;
            cmd.order_ref = next_order_ref_++;
            cmd.side = (rng_.next() & 1ULL) == 0 ? Side::Buy : Side::Sell;
            cmd.shares = static_cast<uint32_t>((1 + (rng_.next() % 20)) * 100);
            cmd.stock = kSymbols[sym_idx];
            cmd.price = prices_[sym_idx];
        } else if (roll < 55) {
            // Cancel ('X')
            cmd.kind = MsgKind::Cancel;
            cmd.order_ref = 1 + (rng_.next() % (next_order_ref_ - 1));
            cmd.shares = static_cast<uint32_t>((1 + (rng_.next() % 5)) * 100);
        } else if (roll < 75) {
            // Modify / Replace ('U')
            cmd.kind = MsgKind::Modify;
            cmd.order_ref = 1 + (rng_.next() % (next_order_ref_ - 1));
            cmd.new_order_ref = next_order_ref_++;
            cmd.shares = static_cast<uint32_t>((1 + (rng_.next() % 15)) * 100);
            cmd.price = prices_[sym_idx];
        } else if (roll < 90) {
            // Execute ('E')
            cmd.kind = MsgKind::Execute;
            cmd.order_ref = 1 + (rng_.next() % (next_order_ref_ - 1));
            cmd.shares = static_cast<uint32_t>((1 + (rng_.next() % 10)) * 100);
            cmd.match_number = next_match_num_++;
        } else {
            // Trade ('P')
            cmd.kind = MsgKind::Trade;
            cmd.order_ref = 1 + (rng_.next() % (next_order_ref_ - 1));
            cmd.side = (rng_.next() & 1ULL) == 0 ? Side::Buy : Side::Sell;
            cmd.shares = static_cast<uint32_t>((1 + (rng_.next() % 10)) * 100);
            cmd.stock = kSymbols[sym_idx];
            cmd.price = prices_[sym_idx];
            cmd.match_number = next_match_num_++;
        }

        ++generated_;
        return cmd;
    }

private:
    static inline const std::array<std::array<char, kStockLen>, kNumSymbols> kSymbols{{
        make_stock("AAPL"),
        make_stock("MSFT"),
        make_stock("NVDA"),
        make_stock("GOOG"),
        make_stock("AMZN"),
        make_stock("META"),
        make_stock("TSLA"),
        make_stock("SPY"),
    }};

    std::array<uint32_t, kNumSymbols> prices_{{
        1850000, 4150000, 1280000, 1740000,
        1920000, 5120000, 2480000, 5350000,
    }};

    uint64_t total_messages_{0};
    uint64_t generated_{0};
    uint64_t timestamp_ns_{1700000000000000000ULL};
    uint64_t next_order_ref_{1};
    uint64_t next_match_num_{1};
    SplitMix64 rng_;
};

}  // namespace feed::sim
