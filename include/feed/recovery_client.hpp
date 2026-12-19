#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>

#include "feed/protocol.hpp"
#include "feed/recovery_protocol.hpp"
#include "feed/sequence_tracker.hpp"
#include "feed/socket.hpp"

namespace feed::recovery {

enum class ClientState : uint8_t {
    Disconnected = 0,
    Connecting,
    Connected,
    Failed,
};

struct RecoveryClientStats {
    uint64_t requests_queued{0};
    uint64_t requests_sent{0};
    uint64_t requests_pruned{0};
    uint64_t messages_recovered{0};
    uint64_t replays_done{0};
    uint64_t replays_errored{0};
    uint64_t bytes_recv{0};
    uint64_t bytes_sent{0};
    uint64_t queue_overflows{0};
    uint64_t invalid_frames{0};
};

// Non-blocking SoupBinTCP-style gap-fill client designed to live on the same
// Poller (epoll / WSAPoll) event loop as the UDP feed receiver(s).
// Zero heap allocations during connect, request, receive, and frame decoding.
class TcpRecoveryClient {
public:
    static constexpr std::size_t kMaxPendingRequests = 64;
    static constexpr std::size_t kRxCap = 65536;
    static constexpr std::size_t kTxCap = 4096;

    explicit TcpRecoveryClient(std::array<char, kSessionIdLen> session) noexcept
        : session_(session) {}

    [[nodiscard]] bool connect(std::string_view server_ip, uint16_t server_port) noexcept {
        close();
        const net::IoStatus st = sock_.connect_nonblocking(server_ip, server_port, true);
        if (st == net::IoStatus::Ok) {
            state_ = ClientState::Connected;
            return true;
        }
        if (st == net::IoStatus::WouldBlock) {
            state_ = ClientState::Connecting;
            return true;
        }
        state_ = ClientState::Failed;
        return false;
    }

    void close() noexcept {
        sock_.close();
        state_ = ClientState::Disconnected;
        rx_len_ = 0;
        tx_pos_ = 0;
        tx_len_ = 0;
        awaiting_response_ = false;
        active_req_ = GapRange{};
        queue_count_ = 0;
    }

    // Queues a missing range [gap.first, gap.last] if not already queued or in-flight.
    bool enqueue_gap(const GapRange& gap) noexcept {
        if (gap.empty()) {
            return true;
        }
        if (awaiting_response_ && active_req_.first <= gap.first && active_req_.last >= gap.last) {
            return true;
        }
        for (std::size_t i = 0; i < queue_count_; ++i) {
            if (queue_[i].first <= gap.first && queue_[i].last >= gap.last) {
                return true;
            }
        }
        if (queue_count_ >= kMaxPendingRequests) {
            ++stats_.queue_overflows;
            return false;
        }
        queue_[queue_count_++] = gap;
        ++stats_.requests_queued;
        return true;
    }

    // Drops queued (unsent) gap requests that are no longer pending (e.g., filled by Feed B).
    void prune_unsent(std::span<const GapRange> still_pending) noexcept {
        std::size_t write = 0;
        for (std::size_t i = 0; i < queue_count_; ++i) {
            bool needed = false;
            for (const GapRange& g : still_pending) {
                if (!(g.last < queue_[i].first || g.first > queue_[i].last)) {
                    needed = true;
                    break;
                }
            }
            if (needed) {
                queue_[write++] = queue_[i];
            } else {
                ++stats_.requests_pruned;
            }
        }
        queue_count_ = write;
    }

    [[nodiscard]] uint32_t desired_poll_events() const noexcept {
        if (state_ == ClientState::Connecting) {
            return net::kPollWritable;
        }
        if (state_ == ClientState::Connected) {
            const bool need_write = (tx_pos_ < tx_len_) || (!awaiting_response_ && queue_count_ > 0);
            return net::kPollReadable | (need_write ? net::kPollWritable : 0u);
        }
        return 0u;
    }

    // Advances non-blocking connect, send, and receive.
    // Calls on_recovered(uint64_t seq, const std::byte* msg_bytes, std::size_t msg_len)
    // for every SequencedData message received.
    template <typename OnRecovered>
    void poll_step(uint32_t ready_events, OnRecovered&& on_recovered) noexcept {
        if (state_ == ClientState::Connecting) {
            if ((ready_events & (net::kPollWritable | net::kPollError | net::kPollHangup)) != 0) {
                if (sock_.finish_connect() == net::IoStatus::Ok) {
                    state_ = ClientState::Connected;
                } else {
                    state_ = ClientState::Failed;
                    return;
                }
            } else {
                return;
            }
        }

        if (state_ != ClientState::Connected) {
            return;
        }

        if ((ready_events & (net::kPollError | net::kPollHangup)) != 0 &&
            (ready_events & net::kPollReadable) == 0) {
            state_ = ClientState::Failed;
            return;
        }

        pump_requests();
        if (!flush_tx()) {
            state_ = ClientState::Failed;
            return;
        }

        if ((ready_events & net::kPollReadable) != 0) {
            if (!read_rx()) {
                state_ = ClientState::Failed;
                return;
            }
            parse_incoming(on_recovered);
            // Immediately dispatch the next queued gap request if a reply just finished.
            pump_requests();
            if (!flush_tx()) {
                state_ = ClientState::Failed;
                return;
            }
        }
    }

    // Convenience helper to send newly queued requests immediately outside a poll event.
    void flush_pending_requests() noexcept {
        if (state_ != ClientState::Connected) {
            return;
        }
        pump_requests();
        if (!flush_tx()) {
            state_ = ClientState::Failed;
        }
    }

    [[nodiscard]] ClientState state() const noexcept { return state_; }
    [[nodiscard]] std::uintptr_t raw_handle() const noexcept { return sock_.raw_handle(); }
    [[nodiscard]] bool busy() const noexcept {
        return awaiting_response_ || queue_count_ > 0 || tx_pos_ < tx_len_;
    }
    [[nodiscard]] bool awaiting_response() const noexcept { return awaiting_response_; }
    [[nodiscard]] std::size_t queued_count() const noexcept { return queue_count_; }
    [[nodiscard]] const RecoveryClientStats& stats() const noexcept { return stats_; }

private:
    void pump_requests() noexcept {
        if (awaiting_response_ || queue_count_ == 0) {
            return;
        }
        if (tx_.size() - tx_len_ < kMaxReplayRequestFrame) {
            return;
        }
        const GapRange gap = queue_[0];
        for (std::size_t i = 1; i < queue_count_; ++i) {
            queue_[i - 1] = queue_[i];
        }
        --queue_count_;

        const ReplayRequest req{session_, gap.first, gap.count()};
        const std::size_t n = encode_replay_request(
            tx_.data() + tx_len_, tx_.size() - tx_len_, req);
        if (n == 0) {
            return;
        }
        tx_len_ += n;
        awaiting_response_ = true;
        active_req_ = gap;
        ++stats_.requests_sent;
    }

    [[nodiscard]] bool flush_tx() noexcept {
        while (tx_pos_ < tx_len_) {
            const auto res = sock_.send(tx_.data() + tx_pos_, tx_len_ - tx_pos_);
            if (res.status == net::IoStatus::Ok) {
                if (res.bytes == 0) {
                    return false;
                }
                tx_pos_ += res.bytes;
                stats_.bytes_sent += res.bytes;
                continue;
            }
            if (res.status == net::IoStatus::WouldBlock) {
                break;
            }
            return false;
        }
        if (tx_pos_ == tx_len_) {
            tx_pos_ = 0;
            tx_len_ = 0;
        }
        return true;
    }

    [[nodiscard]] bool read_rx() noexcept {
        while (rx_len_ < rx_.size()) {
            const auto res = sock_.recv(rx_.data() + rx_len_, rx_.size() - rx_len_);
            if (res.status == net::IoStatus::Ok) {
                if (res.bytes == 0) {
                    return false;
                }
                rx_len_ += res.bytes;
                stats_.bytes_recv += res.bytes;
                continue;
            }
            if (res.status == net::IoStatus::WouldBlock) {
                break;
            }
            return false;
        }
        return true;
    }

    template <typename OnRecovered>
    void parse_incoming(OnRecovered&& on_recovered) noexcept {
        std::size_t offset = 0;
        while (offset < rx_len_) {
            const ParsedFrame frame = parse_recovery_frame(rx_.data() + offset, rx_len_ - offset);
            if (frame.status == FrameStatus::NeedMoreData) {
                break;
            }
            if (frame.status == FrameStatus::InvalidFrame) {
                ++stats_.invalid_frames;
                state_ = ClientState::Failed;
                return;
            }

            switch (frame.type) {
                case RecoveryMsgType::SequencedData:
                    ++stats_.messages_recovered;
                    on_recovered(frame.data.seq_num, frame.data.msg_bytes, frame.data.msg_len);
                    break;
                case RecoveryMsgType::ReplayDone:
                    ++stats_.replays_done;
                    awaiting_response_ = false;
                    active_req_ = GapRange{};
                    break;
                case RecoveryMsgType::ReplayError:
                    ++stats_.replays_errored;
                    awaiting_response_ = false;
                    active_req_ = GapRange{};
                    break;
                case RecoveryMsgType::ReplayRequest:
                    ++stats_.invalid_frames;
                    state_ = ClientState::Failed;
                    return;
            }
            offset += frame.bytes_consumed;
        }

        if (offset > 0) {
            const std::size_t rem = rx_len_ - offset;
            if (rem > 0) {
                std::memmove(rx_.data(), rx_.data() + offset, rem);
            }
            rx_len_ = rem;
        }
    }

    std::array<char, kSessionIdLen> session_{};
    net::TcpSocket sock_{};
    ClientState state_{ClientState::Disconnected};
    std::array<std::byte, kRxCap> rx_{};
    std::size_t rx_len_{0};
    std::array<std::byte, kTxCap> tx_{};
    std::size_t tx_pos_{0};
    std::size_t tx_len_{0};
    bool awaiting_response_{false};
    GapRange active_req_{};
    std::array<GapRange, kMaxPendingRequests> queue_{};
    std::size_t queue_count_{0};
    RecoveryClientStats stats_{};
};

}  // namespace feed::recovery
