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
    Reconnecting,
    Failed,
};

struct RecoveryClientConfig {
    std::size_t max_in_flight{4};       // Pipelined ReplayRequests allowed in flight (1..8)
    uint8_t max_retries{3};             // Retries for transient OutOfRange / disconnect / timeout
    uint64_t request_timeout_ms{250};   // 0 disables timeout detection
    uint64_t retry_delay_ms{10};        // Delay before re-sending retryable OutOfRange
    uint64_t initial_backoff_ms{5};     // Initial TCP reconnect backoff
    uint64_t max_backoff_ms{200};       // Cap on exponential reconnect backoff
    bool auto_reconnect{true};          // Reconnect automatically on drop/timeout when server known
};

struct RecoveryClientStats {
    uint64_t requests_queued{0};
    uint64_t requests_sent{0};
    uint64_t requests_pruned{0};
    uint64_t messages_recovered{0};
    uint64_t replays_done{0};
    uint64_t replays_errored{0};
    uint64_t retries_scheduled{0};
    uint64_t retries_exhausted{0};
    uint64_t timeouts{0};
    uint64_t reconnect_attempts{0};
    uint64_t reconnect_successes{0};
    uint64_t max_in_flight_seen{0};
    uint64_t bytes_recv{0};
    uint64_t bytes_sent{0};
    uint64_t queue_overflows{0};
    uint64_t invalid_frames{0};
};

// Non-blocking SoupBinTCP-style gap-fill client designed to live on the same
// Poller (epoll / WSAPoll) event loop as the UDP feed receiver(s).
// Supports pipelined requests, transient OutOfRange retries, request timeouts,
// and exponential-backoff reconnect — all with zero heap allocations.
class TcpRecoveryClient {
public:
    static constexpr std::size_t kMaxPendingRequests = 64;
    static constexpr std::size_t kMaxInFlight = 8;
    static constexpr std::size_t kMaxHostLen = 63;
    static constexpr std::size_t kRxCap = 65536;
    static constexpr std::size_t kTxCap = 4096;

    explicit TcpRecoveryClient(std::array<char, kSessionIdLen> session,
                               RecoveryClientConfig cfg = {}) noexcept
        : session_(session), cfg_(sanitize_config(cfg)) {}

    void set_config(RecoveryClientConfig cfg) noexcept {
        cfg_ = sanitize_config(cfg);
    }

    [[nodiscard]] bool connect(std::string_view server_ip,
                               uint16_t server_port,
                               uint64_t now_ms = 0) noexcept {
        if (server_ip.empty() || server_ip.size() > kMaxHostLen || server_port == 0) {
            state_ = ClientState::Failed;
            return false;
        }
        std::memcpy(host_.data(), server_ip.data(), server_ip.size());
        host_[server_ip.size()] = '\0';
        host_len_ = server_ip.size();
        server_port_ = server_port;
        has_endpoint_ = true;
        current_backoff_ms_ = cfg_.initial_backoff_ms;
        return begin_connect(now_ms, /*is_reconnect=*/false);
    }

    void close() noexcept {
        sock_.close();
        ++socket_gen_;
        state_ = ClientState::Disconnected;
        rx_len_ = 0;
        tx_pos_ = 0;
        tx_len_ = 0;
        in_flight_head_ = 0;
        in_flight_count_ = 0;
        queue_count_ = 0;
        next_reconnect_ms_ = 0;
        current_backoff_ms_ = cfg_.initial_backoff_ms;
    }

    // Queues a missing range [gap.first, gap.last] if not already queued or in-flight.
    bool enqueue_gap(const GapRange& gap) noexcept {
        return enqueue_gap_internal(gap, /*attempts=*/0, /*ready_ms=*/0, /*count_queued=*/true);
    }

    // Drops queued (unsent) gap requests that are no longer pending (e.g., filled by Feed B).
    void prune_unsent(std::span<const GapRange> still_pending) noexcept {
        std::size_t write = 0;
        for (std::size_t i = 0; i < queue_count_; ++i) {
            bool needed = false;
            for (const GapRange& g : still_pending) {
                if (!(g.last < queue_[i].gap.first || g.first > queue_[i].gap.last)) {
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

    // Advances timers: checks in-flight request timeouts, triggers exponential-backoff
    // reconnects when in Reconnecting state, and flushes retry-ready queued requests.
    // Call periodically from the Poller event loop using a monotonic millisecond clock.
    void maintain(uint64_t now_ms) noexcept {
        if (state_ == ClientState::Reconnecting) {
            if (has_endpoint_ && now_ms >= next_reconnect_ms_) {
                (void)begin_connect(now_ms, /*is_reconnect=*/true);
            }
            return;
        }
        if (state_ == ClientState::Connected &&
            cfg_.request_timeout_ms > 0 &&
            in_flight_count_ > 0) {
            const InFlightReq& oldest = in_flight_[in_flight_head_];
            if (oldest.sent_ms > 0 &&
                now_ms >= oldest.sent_ms &&
                (now_ms - oldest.sent_ms) >= cfg_.request_timeout_ms) {
                ++stats_.timeouts;
                handle_transport_failure(now_ms);
                return;
            }
        }
        if (state_ == ClientState::Connected) {
            pump_requests(now_ms);
            if (!flush_tx()) {
                handle_transport_failure(now_ms);
            }
        }
    }

    [[nodiscard]] uint32_t desired_poll_events() const noexcept {
        if (state_ == ClientState::Connecting) {
            return net::kPollWritable;
        }
        if (state_ == ClientState::Connected) {
            const bool need_write = (tx_pos_ < tx_len_) ||
                                    (in_flight_count_ < cfg_.max_in_flight && queue_count_ > 0);
            return net::kPollReadable | (need_write ? net::kPollWritable : 0u);
        }
        return 0u;
    }

    // Advances non-blocking connect, send, and receive.
    // Calls on_recovered(uint64_t seq, const std::byte* msg_bytes, std::size_t msg_len)
    // for every SequencedData message received.
    template <typename OnRecovered>
    void poll_step(uint32_t ready_events,
                   OnRecovered&& on_recovered,
                   uint64_t now_ms = 0) noexcept {
        if (state_ == ClientState::Connecting) {
            if ((ready_events & (net::kPollWritable | net::kPollError | net::kPollHangup)) != 0) {
                if (sock_.finish_connect() == net::IoStatus::Ok) {
                    state_ = ClientState::Connected;
                    current_backoff_ms_ = cfg_.initial_backoff_ms;
                    if (stats_.reconnect_attempts > 0) {
                        ++stats_.reconnect_successes;
                    }
                    pump_requests(now_ms);
                    if (!flush_tx()) {
                        handle_transport_failure(now_ms);
                        return;
                    }
                } else {
                    handle_transport_failure(now_ms);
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
            handle_transport_failure(now_ms);
            return;
        }

        pump_requests(now_ms);
        if (!flush_tx()) {
            handle_transport_failure(now_ms);
            return;
        }

        if ((ready_events & net::kPollReadable) != 0) {
            if (!read_rx()) {
                handle_transport_failure(now_ms);
                return;
            }
            parse_incoming(on_recovered, now_ms);
            if (state_ != ClientState::Connected) {
                return;
            }
            // Immediately fill freed pipeline slots.
            pump_requests(now_ms);
            if (!flush_tx()) {
                handle_transport_failure(now_ms);
                return;
            }
        }
    }

    // Convenience helper to send newly queued requests immediately outside a poll event.
    void flush_pending_requests(uint64_t now_ms = 0) noexcept {
        if (state_ != ClientState::Connected) {
            return;
        }
        pump_requests(now_ms);
        if (!flush_tx()) {
            handle_transport_failure(now_ms);
        }
    }

    [[nodiscard]] ClientState state() const noexcept { return state_; }
    [[nodiscard]] std::uintptr_t raw_handle() const noexcept { return sock_.raw_handle(); }
    [[nodiscard]] uint64_t socket_generation() const noexcept { return socket_gen_; }
    [[nodiscard]] bool busy() const noexcept {
        return in_flight_count_ > 0 || queue_count_ > 0 || tx_pos_ < tx_len_;
    }
    [[nodiscard]] bool awaiting_response() const noexcept { return in_flight_count_ > 0; }
    [[nodiscard]] std::size_t in_flight_count() const noexcept { return in_flight_count_; }
    [[nodiscard]] std::size_t queued_count() const noexcept { return queue_count_; }
    [[nodiscard]] const RecoveryClientConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] const RecoveryClientStats& stats() const noexcept { return stats_; }

private:
    struct QueuedReq {
        GapRange gap{};
        uint64_t ready_ms{0};
        uint8_t attempts{0};
    };

    struct InFlightReq {
        GapRange gap{};
        uint64_t sent_ms{0};
        uint8_t attempts{0};
    };

    [[nodiscard]] static RecoveryClientConfig sanitize_config(RecoveryClientConfig c) noexcept {
        if (c.max_in_flight == 0) c.max_in_flight = 1;
        if (c.max_in_flight > kMaxInFlight) c.max_in_flight = kMaxInFlight;
        if (c.max_backoff_ms < c.initial_backoff_ms) c.max_backoff_ms = c.initial_backoff_ms;
        return c;
    }

    [[nodiscard]] bool begin_connect(uint64_t now_ms, bool is_reconnect) noexcept {
        sock_.close();
        ++socket_gen_;
        rx_len_ = 0;
        tx_pos_ = 0;
        tx_len_ = 0;
        in_flight_head_ = 0;
        in_flight_count_ = 0;
        if (is_reconnect) {
            ++stats_.reconnect_attempts;
        }
        const std::string_view ip{host_.data(), host_len_};
        const net::IoStatus st = sock_.connect_nonblocking(ip, server_port_, true);
        if (st == net::IoStatus::Ok) {
            state_ = ClientState::Connected;
            current_backoff_ms_ = cfg_.initial_backoff_ms;
            if (is_reconnect) {
                ++stats_.reconnect_successes;
            }
            pump_requests(now_ms);
            if (!flush_tx()) {
                handle_transport_failure(now_ms);
                return false;
            }
            return true;
        }
        if (st == net::IoStatus::WouldBlock) {
            state_ = ClientState::Connecting;
            return true;
        }
        schedule_failure_or_reconnect(now_ms);
        return false;
    }

    void handle_transport_failure(uint64_t now_ms) noexcept {
        sock_.close();
        ++socket_gen_;
        rx_len_ = 0;
        tx_pos_ = 0;
        tx_len_ = 0;
        requeue_in_flight(now_ms);
        schedule_failure_or_reconnect(now_ms);
    }

    void schedule_failure_or_reconnect(uint64_t now_ms) noexcept {
        if (cfg_.auto_reconnect && has_endpoint_) {
            state_ = ClientState::Reconnecting;
            const uint64_t delay = current_backoff_ms_;
            next_reconnect_ms_ = now_ms + delay;
            const uint64_t doubled = delay * 2;
            current_backoff_ms_ = (doubled > cfg_.max_backoff_ms) ? cfg_.max_backoff_ms : doubled;
        } else {
            state_ = ClientState::Failed;
        }
    }

    void requeue_in_flight(uint64_t now_ms) noexcept {
        while (in_flight_count_ > 0) {
            const InFlightReq req = in_flight_[in_flight_head_];
            in_flight_head_ = (in_flight_head_ + 1) % kMaxInFlight;
            --in_flight_count_;
            if (req.attempts <= cfg_.max_retries) {
                ++stats_.retries_scheduled;
                (void)enqueue_gap_internal(
                    req.gap, req.attempts, now_ms, /*count_queued=*/false);
            } else {
                ++stats_.retries_exhausted;
            }
        }
    }

    [[nodiscard]] bool is_covered(const GapRange& gap) const noexcept {
        for (std::size_t i = 0; i < in_flight_count_; ++i) {
            const auto& r = in_flight_[(in_flight_head_ + i) % kMaxInFlight];
            if (r.gap.first <= gap.first && r.gap.last >= gap.last) {
                return true;
            }
        }
        for (std::size_t i = 0; i < queue_count_; ++i) {
            if (queue_[i].gap.first <= gap.first && queue_[i].gap.last >= gap.last) {
                return true;
            }
        }
        return false;
    }

    bool enqueue_gap_internal(const GapRange& gap,
                              uint8_t attempts,
                              uint64_t ready_ms,
                              bool count_queued) noexcept {
        if (gap.empty() || is_covered(gap)) {
            return true;
        }
        if (queue_count_ >= kMaxPendingRequests) {
            ++stats_.queue_overflows;
            return false;
        }
        queue_[queue_count_++] = QueuedReq{gap, ready_ms, attempts};
        if (count_queued) {
            ++stats_.requests_queued;
        }
        return true;
    }

    void pop_in_flight(InFlightReq& out) noexcept {
        if (in_flight_count_ == 0) {
            out = InFlightReq{};
            return;
        }
        out = in_flight_[in_flight_head_];
        in_flight_head_ = (in_flight_head_ + 1) % kMaxInFlight;
        --in_flight_count_;
    }

    void pump_requests(uint64_t now_ms) noexcept {
        while (in_flight_count_ < cfg_.max_in_flight && queue_count_ > 0) {
            if (tx_.size() - tx_len_ < kMaxReplayRequestFrame) {
                return;
            }
            // Find the earliest queued item eligible to send (ready_ms <= now_ms, or unclocked).
            std::size_t pick = queue_count_;
            for (std::size_t i = 0; i < queue_count_; ++i) {
                if (queue_[i].ready_ms == 0 || now_ms >= queue_[i].ready_ms) {
                    pick = i;
                    break;
                }
            }
            if (pick == queue_count_) {
                return;
            }

            const QueuedReq q = queue_[pick];
            for (std::size_t i = pick + 1; i < queue_count_; ++i) {
                queue_[i - 1] = queue_[i];
            }
            --queue_count_;

            const ReplayRequest req{session_, q.gap.first, q.gap.count()};
            const std::size_t n = encode_replay_request(
                tx_.data() + tx_len_, tx_.size() - tx_len_, req);
            if (n == 0) {
                return;
            }
            tx_len_ += n;
            const std::size_t slot = (in_flight_head_ + in_flight_count_) % kMaxInFlight;
            in_flight_[slot] = InFlightReq{q.gap, now_ms, static_cast<uint8_t>(q.attempts + 1u)};
            ++in_flight_count_;
            if (in_flight_count_ > stats_.max_in_flight_seen) {
                stats_.max_in_flight_seen = in_flight_count_;
            }
            ++stats_.requests_sent;
        }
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
    void parse_incoming(OnRecovered&& on_recovered, uint64_t now_ms) noexcept {
        std::size_t offset = 0;
        while (offset < rx_len_) {
            const ParsedFrame frame = parse_recovery_frame(rx_.data() + offset, rx_len_ - offset);
            if (frame.status == FrameStatus::NeedMoreData) {
                break;
            }
            if (frame.status == FrameStatus::InvalidFrame) {
                ++stats_.invalid_frames;
                handle_transport_failure(now_ms);
                return;
            }

            switch (frame.type) {
                case RecoveryMsgType::SequencedData:
                    ++stats_.messages_recovered;
                    on_recovered(frame.data.seq_num, frame.data.msg_bytes, frame.data.msg_len);
                    break;
                case RecoveryMsgType::ReplayDone: {
                    ++stats_.replays_done;
                    InFlightReq done_req{};
                    pop_in_flight(done_req);
                    current_backoff_ms_ = cfg_.initial_backoff_ms;
                    break;
                }
                case RecoveryMsgType::ReplayError: {
                    ++stats_.replays_errored;
                    InFlightReq err_req{};
                    pop_in_flight(err_req);
                    if (frame.error.code == RecoveryErrorCode::OutOfRange &&
                        err_req.attempts > 0 &&
                        err_req.attempts <= cfg_.max_retries) {
                        ++stats_.retries_scheduled;
                        (void)enqueue_gap_internal(
                            err_req.gap,
                            err_req.attempts,
                            now_ms + cfg_.retry_delay_ms,
                            /*count_queued=*/false);
                    } else if (frame.error.code == RecoveryErrorCode::OutOfRange &&
                               err_req.attempts > cfg_.max_retries) {
                        ++stats_.retries_exhausted;
                    }
                    break;
                }
                case RecoveryMsgType::ReplayRequest:
                    ++stats_.invalid_frames;
                    handle_transport_failure(now_ms);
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
    RecoveryClientConfig cfg_{};
    std::array<char, kMaxHostLen + 1> host_{};
    std::size_t host_len_{0};
    uint16_t server_port_{0};
    bool has_endpoint_{false};
    uint64_t next_reconnect_ms_{0};
    uint64_t current_backoff_ms_{5};
    net::TcpSocket sock_{};
    uint64_t socket_gen_{0};
    ClientState state_{ClientState::Disconnected};
    std::array<std::byte, kRxCap> rx_{};
    std::size_t rx_len_{0};
    std::array<std::byte, kTxCap> tx_{};
    std::size_t tx_pos_{0};
    std::size_t tx_len_{0};
    std::array<InFlightReq, kMaxInFlight> in_flight_{};
    std::size_t in_flight_head_{0};
    std::size_t in_flight_count_{0};
    std::array<QueuedReq, kMaxPendingRequests> queue_{};
    std::size_t queue_count_{0};
    RecoveryClientStats stats_{};
};

}  // namespace feed::recovery
