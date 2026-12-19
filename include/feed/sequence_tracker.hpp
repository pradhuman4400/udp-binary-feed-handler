#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>

#include "feed/protocol.hpp"

namespace feed {

// Inclusive sequence range [first, last] where first <= last.
struct GapRange {
    uint64_t first{0};
    uint64_t last{0};

    [[nodiscard]] constexpr bool empty() const noexcept {
        return first == 0 && last == 0;
    }

    [[nodiscard]] constexpr bool contains(uint64_t seq) const noexcept {
        return !empty() && seq >= first && seq <= last;
    }

    [[nodiscard]] constexpr uint64_t count() const noexcept {
        return empty() ? 0 : (last - first + 1);
    }

    bool operator==(const GapRange&) const = default;
};

enum class SeqStatus : uint8_t {
    InOrder = 0,
    Duplicate,
    GapDetected,
    GapFill,
    PartialOverlap,
    Heartbeat,
    EndOfSession,
    InvalidSequence,
};

[[nodiscard]] inline const char* seq_status_name(SeqStatus status) noexcept {
    switch (status) {
        case SeqStatus::InOrder: return "InOrder";
        case SeqStatus::Duplicate: return "Duplicate";
        case SeqStatus::GapDetected: return "GapDetected";
        case SeqStatus::GapFill: return "GapFill";
        case SeqStatus::PartialOverlap: return "PartialOverlap";
        case SeqStatus::Heartbeat: return "Heartbeat";
        case SeqStatus::EndOfSession: return "EndOfSession";
        case SeqStatus::InvalidSequence: return "InvalidSequence";
    }
    return "Unknown";
}

struct SeqDecision {
    SeqStatus status{SeqStatus::InOrder};
    GapRange new_gap{};               // Populated when status == GapDetected
    uint64_t accepted_msgs{0};        // Messages newly accepted from this packet
    uint64_t duplicate_msgs{0};       // Messages skipped as already seen
    uint32_t gaps_closed{0};          // Full gap entries closed by this packet
    uint16_t accepted_range_count{0}; // Entries written into caller's accepted_out span
    bool all_accepted{false};         // Fast path: accept every message in packet
    bool all_duplicate{false};        // Fast path: skip every message in packet
    bool is_heartbeat{false};
    bool is_end_of_session{false};
    bool accepted_truncated{false};   // True if caller's accepted_out span was too small
};

struct SequenceStats {
    uint64_t packets_total{0};
    uint64_t packets_in_order{0};
    uint64_t packets_duplicate{0};
    uint64_t packets_partial_overlap{0};
    uint64_t packets_out_of_order{0};
    uint64_t packets_invalid{0};
    uint64_t heartbeats{0};
    uint64_t end_of_session{0};
    uint64_t messages_accepted{0};
    uint64_t messages_duplicate{0};
    uint64_t gap_events{0};
    uint64_t gaps_closed{0};
    uint64_t missing_messages_detected{0};
    uint64_t gap_table_overflows{0};
};

// Zero-allocation MoldUDP64 message-level sequence tracker.
// Tracks a fixed-capacity sorted list of disjoint missing ranges ready to feed
// a non-blocking TCP gap-fill recovery channel (SoupBinTCP-style).
template <std::size_t MaxPendingGaps = 64>
class SequenceTrackerBase {
    static_assert(MaxPendingGaps >= 1, "MaxPendingGaps must be at least 1");

public:
    static constexpr std::size_t kMaxPendingGaps = MaxPendingGaps;

    explicit SequenceTrackerBase(uint64_t initial_seq = 1) noexcept
        : initial_seq_(initial_seq == 0 ? 1 : initial_seq),
          expected_seq_(initial_seq == 0 ? 1 : initial_seq) {}

    void reset(uint64_t initial_seq = 1) noexcept {
        initial_seq_ = (initial_seq == 0 ? 1 : initial_seq);
        expected_seq_ = initial_seq_;
        gap_count_ = 0;
        eos_seen_ = false;
        stats_ = SequenceStats{};
    }

    // Classifies an incoming packet header and updates sequence state.
    // For partial-overlap / multi-gap fills, pass a caller-owned accepted_out
    // span to receive the exact disjoint unseen sequence ranges to accept.
    [[nodiscard]] SeqDecision on_packet(uint64_t first_seq,
                                        uint16_t message_count,
                                        std::span<GapRange> accepted_out = {}) noexcept {
        SeqDecision decision{};

        if (message_count == wire::kMsgCountHeartbeat) {
            return handle_control(first_seq, /*is_eos=*/false);
        }
        if (message_count == wire::kMsgCountEndOfSession) {
            return handle_control(first_seq, /*is_eos=*/true);
        }

        if (first_seq < initial_seq_ ||
            static_cast<uint64_t>(message_count - 1u) >=
                std::numeric_limits<uint64_t>::max() - first_seq) {
            ++stats_.packets_total;
            ++stats_.packets_invalid;
            decision.status = SeqStatus::InvalidSequence;
            decision.all_duplicate = true;
            return decision;
        }

        const uint64_t last_seq = first_seq + static_cast<uint64_t>(message_count - 1u);

        // Hot fast path: strictly in order.
        if (first_seq == expected_seq_) [[likely]] {
            expected_seq_ = last_seq + 1;
            ++stats_.packets_total;
            ++stats_.packets_in_order;
            stats_.messages_accepted += message_count;
            decision.status = SeqStatus::InOrder;
            decision.accepted_msgs = message_count;
            decision.all_accepted = true;
            return decision;
        }

        // Fast path: duplicate with no open gaps.
        if (last_seq < expected_seq_ && gap_count_ == 0) {
            ++stats_.packets_total;
            ++stats_.packets_duplicate;
            stats_.messages_duplicate += message_count;
            decision.status = SeqStatus::Duplicate;
            decision.duplicate_msgs = message_count;
            decision.all_duplicate = true;
            return decision;
        }

        // Packet starts strictly ahead of expected_seq_: open a new gap.
        if (first_seq > expected_seq_) {
            const GapRange gap{expected_seq_, first_seq - 1};
            record_gap(gap);
            expected_seq_ = last_seq + 1;
            ++stats_.packets_total;
            ++stats_.packets_out_of_order;
            ++stats_.gap_events;
            stats_.missing_messages_detected += gap.count();
            stats_.messages_accepted += message_count;

            decision.status = SeqStatus::GapDetected;
            decision.new_gap = gap;
            decision.accepted_msgs = message_count;
            decision.all_accepted = true;
            return decision;
        }

        // Slow path: first_seq < expected_seq_ and either gaps are open or packet
        // extends past expected_seq_.
        return handle_overlap_or_fill(first_seq, last_seq, message_count, accepted_out);
    }

    [[nodiscard]] uint64_t initial_seq() const noexcept { return initial_seq_; }
    [[nodiscard]] uint64_t expected_seq() const noexcept { return expected_seq_; }
    [[nodiscard]] bool has_gaps() const noexcept { return gap_count_ != 0; }
    [[nodiscard]] std::size_t pending_gap_count() const noexcept { return gap_count_; }
    [[nodiscard]] std::span<const GapRange> pending_gaps() const noexcept {
        return std::span<const GapRange>{pending_gaps_.data(), gap_count_};
    }
    [[nodiscard]] uint64_t pending_missing_messages() const noexcept {
        uint64_t total = 0;
        for (std::size_t i = 0; i < gap_count_; ++i) {
            total += pending_gaps_[i].count();
        }
        return total;
    }
    [[nodiscard]] bool end_of_session() const noexcept { return eos_seen_; }
    [[nodiscard]] const SequenceStats& stats() const noexcept { return stats_; }

private:
    [[nodiscard]] SeqDecision handle_control(uint64_t next_seq, bool is_eos) noexcept {
        SeqDecision decision{};
        decision.is_heartbeat = !is_eos;
        decision.is_end_of_session = is_eos;
        decision.all_duplicate = true;  // Control packets carry zero data messages.

        ++stats_.packets_total;
        if (is_eos) {
            ++stats_.end_of_session;
            eos_seen_ = true;
        } else {
            ++stats_.heartbeats;
        }

        if (next_seq < initial_seq_) {
            ++stats_.packets_invalid;
            decision.status = SeqStatus::InvalidSequence;
            return decision;
        }

        if (next_seq > expected_seq_) {
            const GapRange gap{expected_seq_, next_seq - 1};
            record_gap(gap);
            expected_seq_ = next_seq;
            ++stats_.gap_events;
            stats_.missing_messages_detected += gap.count();
            decision.status = SeqStatus::GapDetected;
            decision.new_gap = gap;
            return decision;
        }

        decision.status = is_eos ? SeqStatus::EndOfSession : SeqStatus::Heartbeat;
        return decision;
    }

    void record_gap(const GapRange& gap) noexcept {
        if (gap_count_ < MaxPendingGaps) {
            pending_gaps_[gap_count_++] = gap;
        } else {
            ++stats_.gap_table_overflows;
        }
    }

    [[nodiscard]] SeqDecision handle_overlap_or_fill(uint64_t first_seq,
                                                     uint64_t last_seq,
                                                     uint16_t message_count,
                                                     std::span<GapRange> accepted_out) noexcept {
        SeqDecision decision{};
        std::array<GapRange, MaxPendingGaps> next_gaps{};
        std::size_t next_count = 0;

        auto push_next = [&](const GapRange& g) noexcept {
            if (next_count < MaxPendingGaps) {
                next_gaps[next_count++] = g;
            } else {
                ++stats_.gap_table_overflows;
            }
        };

        auto emit_accepted = [&](const GapRange& r) noexcept {
            decision.accepted_msgs += r.count();
            if (!accepted_out.empty()) {
                if (decision.accepted_range_count < accepted_out.size()) {
                    accepted_out[decision.accepted_range_count++] = r;
                } else {
                    decision.accepted_truncated = true;
                }
            }
        };

        for (std::size_t i = 0; i < gap_count_; ++i) {
            const GapRange g = pending_gaps_[i];
            if (g.last < first_seq || g.first > last_seq) {
                push_next(g);
                continue;
            }

            const uint64_t ov_first = g.first > first_seq ? g.first : first_seq;
            const uint64_t ov_last = g.last < last_seq ? g.last : last_seq;
            emit_accepted(GapRange{ov_first, ov_last});

            const bool has_left = g.first < ov_first;
            const bool has_right = ov_last < g.last;
            if (!has_left && !has_right) {
                ++decision.gaps_closed;
                ++stats_.gaps_closed;
            } else {
                if (has_left) {
                    push_next(GapRange{g.first, ov_first - 1});
                }
                if (has_right) {
                    push_next(GapRange{ov_last + 1, g.last});
                }
            }
        }

        for (std::size_t i = 0; i < next_count; ++i) {
            pending_gaps_[i] = next_gaps[i];
        }
        gap_count_ = next_count;

        if (last_seq >= expected_seq_) {
            emit_accepted(GapRange{expected_seq_, last_seq});
            expected_seq_ = last_seq + 1;
        }

        decision.duplicate_msgs = static_cast<uint64_t>(message_count) - decision.accepted_msgs;
        ++stats_.packets_total;
        stats_.messages_accepted += decision.accepted_msgs;
        stats_.messages_duplicate += decision.duplicate_msgs;

        if (decision.accepted_msgs == 0) {
            ++stats_.packets_duplicate;
            decision.status = SeqStatus::Duplicate;
            decision.all_duplicate = true;
        } else if (decision.duplicate_msgs == 0) {
            ++stats_.packets_out_of_order;
            decision.status = SeqStatus::GapFill;
            decision.all_accepted = true;
        } else {
            ++stats_.packets_partial_overlap;
            decision.status = SeqStatus::PartialOverlap;
        }
        return decision;
    }

    uint64_t initial_seq_{1};
    uint64_t expected_seq_{1};
    std::array<GapRange, MaxPendingGaps> pending_gaps_{};
    std::size_t gap_count_{0};
    bool eos_seen_{false};
    SequenceStats stats_{};
};

using SequenceTracker = SequenceTrackerBase<64>;

[[nodiscard]] inline bool ranges_contain(std::span<const GapRange> ranges, uint64_t seq) noexcept {
    for (const GapRange& r : ranges) {
        if (r.contains(seq)) {
            return true;
        }
        if (seq < r.first) {
            return false;
        }
    }
    return false;
}

}  // namespace feed
