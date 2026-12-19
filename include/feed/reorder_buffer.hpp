#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "feed/order_command.hpp"

namespace feed {

enum class ReorderStatus : uint8_t {
    EmittedInOrder = 0,
    Buffered,
    Duplicate,
    WindowOverflow,
    InvalidSeq,
};

struct ReorderStats {
    uint64_t emitted_total{0};
    uint64_t emitted_direct{0};
    uint64_t emitted_from_buffer{0};
    uint64_t buffered_events{0};
    uint64_t duplicates_dropped{0};
    uint64_t window_overflows{0};
    uint64_t max_occupancy{0};
};

// Fixed-capacity power-of-two ring reorder buffer ensuring strictly monotonic
// OrderCommand delivery (1, 2, 3, ...) across out-of-order UDP and TCP gap-fills.
// Fast path (cmd.seq_num == deliver_seq_ && buffered == 0) emits directly with
// zero copies into the ring. Zero heap allocations.
template <std::size_t WindowSize = 4096>
class ReorderBuffer {
    static_assert(WindowSize >= 2 && (WindowSize & (WindowSize - 1)) == 0,
                  "WindowSize must be a power of two >= 2");

public:
    static constexpr std::size_t kWindowSize = WindowSize;

    explicit ReorderBuffer(uint64_t initial_seq = 1) noexcept
        : deliver_seq_(initial_seq == 0 ? 1 : initial_seq) {}

    void reset(uint64_t initial_seq = 1) noexcept {
        deliver_seq_ = (initial_seq == 0 ? 1 : initial_seq);
        slot_seq_.fill(0);
        buffered_count_ = 0;
        stats_ = ReorderStats{};
    }

    template <typename EmitFn>
    [[nodiscard]] ReorderStatus submit(const OrderCommand& cmd, EmitFn&& emit) noexcept {
        const uint64_t seq = cmd.seq_num;
        if (seq == 0) {
            return ReorderStatus::InvalidSeq;
        }
        if (seq < deliver_seq_) {
            ++stats_.duplicates_dropped;
            return ReorderStatus::Duplicate;
        }

        // Hot fast path: strictly in order.
        if (seq == deliver_seq_) [[likely]] {
            emit(cmd);
            ++deliver_seq_;
            ++stats_.emitted_total;
            ++stats_.emitted_direct;

            if (buffered_count_ > 0) [[unlikely]] {
                drain(emit);
            }
            return ReorderStatus::EmittedInOrder;
        }

        const uint64_t delta = seq - deliver_seq_;
        if (delta >= WindowSize) {
            ++stats_.window_overflows;
            return ReorderStatus::WindowOverflow;
        }

        const std::size_t idx = static_cast<std::size_t>(seq & kMask);
        if (slot_seq_[idx] == seq) {
            ++stats_.duplicates_dropped;
            return ReorderStatus::Duplicate;
        }

        cmds_[idx] = cmd;
        slot_seq_[idx] = seq;
        ++buffered_count_;
        ++stats_.buffered_events;
        if (buffered_count_ > stats_.max_occupancy) {
            stats_.max_occupancy = buffered_count_;
        }
        return ReorderStatus::Buffered;
    }

    [[nodiscard]] uint64_t next_deliver_seq() const noexcept { return deliver_seq_; }
    [[nodiscard]] std::size_t buffered_count() const noexcept { return buffered_count_; }
    [[nodiscard]] bool empty() const noexcept { return buffered_count_ == 0; }
    [[nodiscard]] const ReorderStats& stats() const noexcept { return stats_; }

private:
    static constexpr uint64_t kMask = static_cast<uint64_t>(WindowSize - 1);

    template <typename EmitFn>
    void drain(EmitFn&& emit) noexcept {
        while (buffered_count_ > 0) {
            const std::size_t idx = static_cast<std::size_t>(deliver_seq_ & kMask);
            if (slot_seq_[idx] != deliver_seq_) {
                break;
            }
            emit(cmds_[idx]);
            slot_seq_[idx] = 0;
            --buffered_count_;
            ++deliver_seq_;
            ++stats_.emitted_total;
            ++stats_.emitted_from_buffer;
        }
    }

    uint64_t deliver_seq_{1};
    std::size_t buffered_count_{0};
    std::array<uint64_t, WindowSize> slot_seq_{};
    std::array<OrderCommand, WindowSize> cmds_{};
    ReorderStats stats_{};
};

}  // namespace feed
