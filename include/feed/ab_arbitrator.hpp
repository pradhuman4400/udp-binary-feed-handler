#pragma once

#include <cstddef>
#include <cstdint>

#include "feed/feed_handler.hpp"

namespace feed {

enum class FeedLeg : uint8_t {
    A = 0,
    B = 1,
};

struct LegStats {
    uint64_t datagrams{0};
    uint64_t wins{0};       // Delivered first-seen data (in-order, gap-open, or overlap)
    uint64_t duplicates{0}; // Suppressed because the other leg (or earlier packet) won
    uint64_t gap_fills{0};  // Filled missing sequence(s) left by the other leg
    uint64_t parse_errors{0};
};

// Zero-allocation A/B multicast feed arbitrator.
// Feeds both redundant legs into one shared SequenceTracker; first arriving
// unseen packet wins and duplicates from the slower leg are skipped pre-decode.
template <std::size_t MaxPendingGaps = 64>
class AbArbitratorBase {
public:
    explicit AbArbitratorBase(uint64_t initial_seq = 1) noexcept
        : handler_(initial_seq) {}

    void reset(uint64_t initial_seq = 1) noexcept {
        handler_.reset(initial_seq);
        legs_[0] = LegStats{};
        legs_[1] = LegStats{};
    }

    template <typename OnCommand>
    [[nodiscard]] ProcessResult process(FeedLeg leg,
                                        const std::byte* data,
                                        std::size_t len,
                                        OnCommand&& on_command) noexcept {
        LegStats& ls = legs_[static_cast<std::size_t>(leg)];
        ++ls.datagrams;

        const ProcessResult res = handler_.process_datagram(data, len, on_command);
        if (!res.framing_valid ||
            (res.parse_status != ParseStatus::Ok &&
             res.parse_status != ParseStatus::Heartbeat &&
             res.parse_status != ParseStatus::EndOfSession)) {
            ++ls.parse_errors;
            return res;
        }

        if (res.seq.is_heartbeat || res.seq.is_end_of_session) {
            return res;
        }

        if (res.seq.status == SeqStatus::Duplicate) {
            ++ls.duplicates;
        } else if (res.seq.status == SeqStatus::GapFill) {
            ++ls.wins;
            ++ls.gap_fills;
        } else if (res.seq.status == SeqStatus::PartialOverlap) {
            ++ls.wins;
            if (res.seq.gaps_closed > 0) {
                ++ls.gap_fills;
            }
        } else if (res.seq.accepted_msgs > 0) {
            ++ls.wins;
        }
        return res;
    }

    [[nodiscard]] FeedHandlerBase<MaxPendingGaps>& handler() noexcept { return handler_; }
    [[nodiscard]] const FeedHandlerBase<MaxPendingGaps>& handler() const noexcept { return handler_; }
    [[nodiscard]] const SequenceTrackerBase<MaxPendingGaps>& tracker() const noexcept {
        return handler_.tracker();
    }
    [[nodiscard]] const LegStats& stats(FeedLeg leg) const noexcept {
        return legs_[static_cast<std::size_t>(leg)];
    }

private:
    FeedHandlerBase<MaxPendingGaps> handler_{1};
    LegStats legs_[2]{};
};

using AbArbitrator = AbArbitratorBase<64>;

}  // namespace feed
