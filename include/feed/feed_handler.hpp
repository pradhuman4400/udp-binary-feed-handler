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
    // Maximum messages staged on the stack for single-pass atomic decoding.
    // Standard 1472-byte UDP MTU holds at most (1472 - 20) / (14 + 2) = 90 messages.
    static constexpr std::size_t kInlineStageCap = 96;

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

        // Peek header first so in-order and gap-opening MTU packets run a single
        // atomic staged decode pass, while Feed B duplicates skip decoding entirely.
        const ParseStatus hs = parse_packet_header(data, len, res.header);
        if (hs == ParseStatus::Heartbeat || hs == ParseStatus::EndOfSession) {
            if (len != wire::kPacketHeaderSize) {
                res.parse_status = ParseStatus::InvalidMessageLength;
                ++parse_errors_;
                return res;
            }
            res.parse_status = hs;
            res.framing_valid = true;
            res.seq = tracker_.on_packet(res.header.first_seq, res.header.message_count);
            return res;
        }
        if (hs != ParseStatus::Ok) {
            res.parse_status = hs;
            ++parse_errors_;
            return res;
        }

        const bool in_order_candidate = (res.header.first_seq == tracker_.expected_seq());
        const bool gap_open_candidate = (res.header.first_seq > tracker_.expected_seq());

        // Single-pass atomic decode: stage every message into the pre-allocated member
        // buffer (zero per-packet zero-init!) so a malformed trailing message cannot
        // mutate SequenceTracker or emit partial commands.
        if ((in_order_candidate || gap_open_candidate) &&
            res.header.message_count <= kInlineStageCap) [[likely]] {
            std::size_t pos = wire::kPacketHeaderSize;
            for (uint16_t i = 0; i < res.header.message_count; ++i) {
                if (len - pos < wire::kMsgLenPrefixSize) {
                    res.parse_status = ParseStatus::BufferTooShort;
                    ++parse_errors_;
                    return res;
                }
                const std::size_t msg_len = endian::load_be16(data + pos);
                pos += wire::kMsgLenPrefixSize;
                if (msg_len == 0 || len - pos < msg_len) {
                    res.parse_status = ParseStatus::InvalidMessageLength;
                    ++parse_errors_;
                    return res;
                }
                const ParseStatus ms = decode_message(
                    data + pos, msg_len, res.header.first_seq + i, staged_[i]);
                if (ms != ParseStatus::Ok) {
                    res.parse_status = ms;
                    ++parse_errors_;
                    return res;
                }
                pos += msg_len;
            }
            if (pos != len) {
                res.parse_status = ParseStatus::InvalidMessageLength;
                ++parse_errors_;
                return res;
            }

            res.parse_status = ParseStatus::Ok;
            res.framing_valid = true;
            res.seq = tracker_.on_packet(res.header.first_seq, res.header.message_count);
            if (!res.seq.all_accepted) {
                return res;
            }
            for (uint16_t i = 0; i < res.header.message_count; ++i) {
                on_command(staged_[i]);
                ++res.messages_emitted;
            }
            return res;
        }

        // Slow / jumbo path: reject malformed/truncated/invalid packets before touching
        // sequence state, and skip message decoding completely on duplicates.
        const ParseStatus fs = validate_packet_framing(data, len, res.header);
        res.parse_status = fs;
        if (fs != ParseStatus::Ok &&
            fs != ParseStatus::Heartbeat &&
            fs != ParseStatus::EndOfSession) {
            ++parse_errors_;
            return res;
        }
        res.framing_valid = true;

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
    std::array<OrderCommand, kInlineStageCap> staged_{};
    uint64_t parse_errors_{0};
};

using FeedHandler = FeedHandlerBase<64>;

}  // namespace feed
