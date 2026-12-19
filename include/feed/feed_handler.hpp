#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

#include "feed/decoder.hpp"
#include "feed/order_command.hpp"
#include "feed/protocol.hpp"
#include "feed/sequence_tracker.hpp"

namespace feed {

struct ProcessResult {
    ParseStatus parse_status{ParseStatus::Ok};
    PacketHeader header{};
    SeqDecision seq{};
    uint16_t messages_emitted{0};
    bool framing_valid{false};
};

// Combines atomic framing validation, sequence tracking (gap/dup/reorder
// detection), and zero-copy decoding into a single zero-allocation hot path.
// Ready to feed OrderCommands into SpscSeqRingBuffer -> FlatTickOrderBook.
template <std::size_t MaxPendingGaps = 64>
class FeedHandlerBase {
public:
    explicit FeedHandlerBase(uint64_t initial_seq = 1) noexcept
        : tracker_(initial_seq) {}

    void reset(uint64_t initial_seq = 1) noexcept {
        tracker_.reset(initial_seq);
        parse_errors_ = 0;
    }

    template <typename OnCommand>
    [[nodiscard]] ProcessResult process_datagram(const std::byte* data,
                                                 std::size_t len,
                                                 OnCommand&& on_command) noexcept {
        ProcessResult res{};

        // Reject malformed/truncated/invalid packets before touching sequence state.
        const ParseStatus fs = validate_packet_framing(data, len, res.header);
        res.parse_status = fs;
        if (fs != ParseStatus::Ok &&
            fs != ParseStatus::Heartbeat &&
            fs != ParseStatus::EndOfSession) {
            ++parse_errors_;
            return res;
        }
        res.framing_valid = true;

        if (fs == ParseStatus::Heartbeat || fs == ParseStatus::EndOfSession) {
            res.seq = tracker_.on_packet(res.header.first_seq, res.header.message_count);
            return res;
        }

        // Fast path: avoid touching the 1 KB accepted_ranges stack buffer on in-order traffic.
        if (res.header.first_seq == tracker_.expected_seq()) [[likely]] {
            res.seq = tracker_.on_packet(res.header.first_seq, res.header.message_count);
            if (!res.seq.all_accepted) {
                return res;
            }
            std::size_t pos = wire::kPacketHeaderSize;
            OrderCommand cmd{};
            for (uint16_t i = 0; i < res.header.message_count; ++i) {
                const std::size_t msg_len = endian::load_be16(data + pos);
                pos += wire::kMsgLenPrefixSize;
                const uint64_t msg_seq = res.header.first_seq + i;
                const ParseStatus ms = decode_message(data + pos, msg_len, msg_seq, cmd);
                if (ms != ParseStatus::Ok) {
                    res.parse_status = ms;
                    ++parse_errors_;
                    return res;
                }
                on_command(cmd);
                ++res.messages_emitted;
                pos += msg_len;
            }
            return res;
        }

        // Slow path: duplicate, gap, out-of-order fill, or partial overlap.
        std::array<GapRange, MaxPendingGaps> accepted_ranges{};
        res.seq = tracker_.on_packet(
            res.header.first_seq,
            res.header.message_count,
            std::span<GapRange>{accepted_ranges.data(), accepted_ranges.size()});

        if (res.seq.all_duplicate || res.seq.status == SeqStatus::InvalidSequence) {
            return res;
        }

        const std::span<const GapRange> accepted_span{
            accepted_ranges.data(), res.seq.accepted_range_count};

        std::size_t pos = wire::kPacketHeaderSize;
        OrderCommand cmd{};
        for (uint16_t i = 0; i < res.header.message_count; ++i) {
            const std::size_t msg_len = endian::load_be16(data + pos);
            pos += wire::kMsgLenPrefixSize;
            const uint64_t msg_seq = res.header.first_seq + i;
            if (res.seq.all_accepted || ranges_contain(accepted_span, msg_seq)) {
                const ParseStatus ms = decode_message(data + pos, msg_len, msg_seq, cmd);
                if (ms != ParseStatus::Ok) {
                    res.parse_status = ms;
                    ++parse_errors_;
                    return res;
                }
                on_command(cmd);
                ++res.messages_emitted;
            }
            pos += msg_len;
        }
        return res;
    }

    // Feeds a single message retrieved via TCP gap-fill recovery through the
    // shared SequenceTracker and zero-copy decoder. Returns true if unseen and emitted.
    template <typename OnCommand>
    [[nodiscard]] bool process_recovered_message(uint64_t seq_num,
                                                 const std::byte* msg_bytes,
                                                 std::size_t msg_len,
                                                 OnCommand&& on_command) noexcept {
        OrderCommand cmd{};
        const ParseStatus ms = decode_message(msg_bytes, msg_len, seq_num, cmd);
        if (ms != ParseStatus::Ok) {
            ++parse_errors_;
            return false;
        }
        const SeqDecision sd = tracker_.on_packet(seq_num, 1);
        if (sd.accepted_msgs == 0) {
            return false;
        }
        on_command(cmd);
        return true;
    }

    [[nodiscard]] const SequenceTrackerBase<MaxPendingGaps>& tracker() const noexcept {
        return tracker_;
    }
    [[nodiscard]] uint64_t parse_errors() const noexcept { return parse_errors_; }

private:
    SequenceTrackerBase<MaxPendingGaps> tracker_{1};
    uint64_t parse_errors_{0};
};

using FeedHandler = FeedHandlerBase<64>;

}  // namespace feed
