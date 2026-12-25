#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <vector>

#include "feed/order_command.hpp"
#include "feed/protocol.hpp"
#include "feed/recovery_protocol.hpp"
#include "feed/socket.hpp"

namespace feed::recovery {

// Lock-free single-producer, multi-reader append-only message store for TCP gap-fills.
// Pre-allocated up front via constructor/reserve() so broadcast/record never allocates
// and never invalidates pointers read concurrently by TcpRecoveryServer.
class ReplayStore {
public:
    struct Entry {
        std::size_t offset{0};
        uint16_t len{0};
    };

    ReplayStore() = default;
    explicit ReplayStore(std::size_t max_messages) { reserve(max_messages); }

    void reserve(std::size_t max_messages) {
        entries_.assign(max_messages, Entry{});
        arena_.resize(max_messages * wire::kMaxMessageSize);
        write_offset_ = 0;
        published_.store(0, std::memory_order_relaxed);
    }

    void reset() noexcept {
        write_offset_ = 0;
        published_.store(0, std::memory_order_release);
    }

    // Appends raw ITCH message bytes for `seq` (must equal published() + 1).
    [[nodiscard]] bool record_message(uint64_t seq,
                                      const std::byte* msg_bytes,
                                      std::size_t msg_len) noexcept {
        const uint64_t cur = published_.load(std::memory_order_relaxed);
        if (seq != cur + 1 || msg_len == 0 || msg_len > wire::kMaxMessageSize) {
            return false;
        }
        const std::size_t idx = static_cast<std::size_t>(seq - 1);
        if (idx >= entries_.size() || write_offset_ + msg_len > arena_.size()) {
            return false;
        }
        std::memcpy(arena_.data() + write_offset_, msg_bytes, msg_len);
        entries_[idx] = Entry{write_offset_, static_cast<uint16_t>(msg_len)};
        write_offset_ += msg_len;
        published_.store(seq, std::memory_order_release);
        return true;
    }

    // Encodes an OrderCommand directly into the arena (seq must equal published() + 1).
    [[nodiscard]] bool record_command(const OrderCommand& cmd) noexcept {
        const uint64_t cur = published_.load(std::memory_order_relaxed);
        if (cmd.seq_num != cur + 1) {
            return false;
        }
        const std::size_t idx = static_cast<std::size_t>(cmd.seq_num - 1);
        if (idx >= entries_.size() || arena_.size() - write_offset_ < wire::kMaxMessageSize) {
            return false;
        }
        const std::size_t written = wire::encode_message(
            arena_.data() + write_offset_, arena_.size() - write_offset_, cmd);
        if (written == 0) {
            return false;
        }
        entries_[idx] = Entry{write_offset_, static_cast<uint16_t>(written)};
        write_offset_ += written;
        published_.store(cmd.seq_num, std::memory_order_release);
        return true;
    }

    // Thread-safe lookup for sequences in [1, published()].
    [[nodiscard]] std::span<const std::byte> lookup(uint64_t seq) const noexcept {
        const uint64_t pub = published_.load(std::memory_order_acquire);
        if (seq == 0 || seq > pub) {
            return {};
        }
        const Entry e = entries_[static_cast<std::size_t>(seq - 1)];
        return std::span<const std::byte>{arena_.data() + e.offset, e.len};
    }

    [[nodiscard]] uint64_t published() const noexcept {
        return published_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::size_t capacity() const noexcept { return entries_.size(); }

private:
    std::vector<Entry> entries_;
    std::vector<std::byte> arena_;
    std::size_t write_offset_{0};
    std::atomic<uint64_t> published_{0};
};

struct RecoveryServerStats {
    uint64_t clients_accepted{0};
    uint64_t clients_dropped{0};
    uint64_t requests_served{0};
    uint64_t messages_replayed{0};
    uint64_t errors_sent{0};
    uint64_t bytes_sent{0};
    uint64_t invalid_frames{0};
};

// Non-blocking SoupBinTCP-style gap-fill server driven by feed::net::Poller
// (epoll on Linux, WSAPoll on Windows). Zero heap allocations during serving.
class TcpRecoveryServer {
public:
    static constexpr std::size_t kMaxClients = 4;
    static constexpr std::size_t kRxCap = 4096;
    static constexpr std::size_t kTxCap = 65536;

    TcpRecoveryServer(const ReplayStore& store,
                      std::array<char, kSessionIdLen> session) noexcept
        : store_(store), session_(session) {}

    [[nodiscard]] bool start(std::string_view bind_ip, uint16_t port) noexcept {
        stop();
        if (!listener_.open_listener(bind_ip, port, 8, true, true)) {
            return false;
        }
        if (!poller_.valid() ||
            !poller_.add(listener_.raw_handle(), net::kPollReadable, kListenerTag)) {
            listener_.close();
            return false;
        }
        return true;
    }

    void stop() noexcept {
        for (std::size_t i = 0; i < kMaxClients; ++i) {
            close_client(i);
        }
        if (listener_.valid()) {
            (void)poller_.remove(listener_.raw_handle());
            listener_.close();
        }
    }

    // Waits up to timeout_ms for socket events and advances all client state machines.
    void poll_once(int timeout_ms = 0) noexcept {
        if (!listener_.valid()) {
            return;
        }
        std::array<net::ReadyEvent, kMaxClients + 1> events{};
        const int n = poller_.wait(events, timeout_ms);
        for (int i = 0; i < n; ++i) {
            const auto& ev = events[static_cast<std::size_t>(i)];
            if (ev.tag == kListenerTag) {
                accept_pending();
                continue;
            }
            const std::size_t idx = static_cast<std::size_t>(ev.tag - kClientTagBase);
            if (idx >= kMaxClients || !clients_[idx].sock.valid()) {
                continue;
            }
            if ((ev.events & (net::kPollError | net::kPollHangup)) != 0 &&
                (ev.events & net::kPollReadable) == 0) {
                close_client(idx);
                continue;
            }
            if ((ev.events & net::kPollWritable) != 0) {
                if (!flush_tx(idx)) {
                    close_client(idx);
                    continue;
                }
            }
            if ((ev.events & net::kPollReadable) != 0) {
                if (!read_rx(idx)) {
                    close_client(idx);
                    continue;
                }
            }
            process_client(idx);
            update_poll_interest(idx);
        }
    }

    [[nodiscard]] uint16_t bound_port() const noexcept { return listener_.bound_port(); }
    [[nodiscard]] bool running() const noexcept { return listener_.valid(); }
    [[nodiscard]] const RecoveryServerStats& stats() const noexcept { return stats_; }

private:
    static constexpr uint64_t kListenerTag = 1;
    static constexpr uint64_t kClientTagBase = 10;

    struct ClientSlot {
        net::TcpSocket sock{};
        std::array<std::byte, kRxCap> rx{};
        std::size_t rx_len{0};
        std::array<std::byte, kTxCap> tx{};
        std::size_t tx_pos{0};
        std::size_t tx_len{0};
        bool replay_active{false};
        uint64_t req_first_seq{0};
        uint64_t next_seq{0};
        uint64_t remaining{0};
        uint64_t delivered{0};
        uint32_t registered_events{0};
    };

    void accept_pending() noexcept {
        while (true) {
            net::TcpSocket incoming = listener_.accept_client(true, true);
            if (!incoming.valid()) {
                break;
            }
            std::size_t slot = kMaxClients;
            for (std::size_t i = 0; i < kMaxClients; ++i) {
                if (!clients_[i].sock.valid()) {
                    slot = i;
                    break;
                }
            }
            if (slot == kMaxClients) {
                incoming.close();
                ++stats_.clients_dropped;
                continue;
            }
            ClientSlot& c = clients_[slot];
            c.sock = std::move(incoming);
            c.rx_len = 0;
            c.tx_pos = 0;
            c.tx_len = 0;
            c.replay_active = false;
            c.req_first_seq = 0;
            c.next_seq = 0;
            c.remaining = 0;
            c.delivered = 0;
            c.registered_events = net::kPollReadable;
            if (!poller_.add(c.sock.raw_handle(), net::kPollReadable, kClientTagBase + slot)) {
                c.sock.close();
                ++stats_.clients_dropped;
                continue;
            }
            ++stats_.clients_accepted;
        }
    }

    void close_client(std::size_t idx) noexcept {
        ClientSlot& c = clients_[idx];
        if (c.sock.valid()) {
            (void)poller_.remove(c.sock.raw_handle());
            c.sock.close();
        }
        c.rx_len = 0;
        c.tx_pos = 0;
        c.tx_len = 0;
        c.replay_active = false;
        c.registered_events = 0;
    }

    void update_poll_interest(std::size_t idx) noexcept {
        ClientSlot& c = clients_[idx];
        if (!c.sock.valid()) {
            return;
        }
        const bool need_write = (c.tx_pos < c.tx_len) || c.replay_active;
        const uint32_t want = net::kPollReadable | (need_write ? net::kPollWritable : 0u);
        if (want != c.registered_events) {
            (void)poller_.modify(c.sock.raw_handle(), want, kClientTagBase + idx);
            c.registered_events = want;
        }
    }

    [[nodiscard]] bool flush_tx(std::size_t idx) noexcept {
        ClientSlot& c = clients_[idx];
        while (c.tx_pos < c.tx_len) {
            const auto res = c.sock.send(c.tx.data() + c.tx_pos, c.tx_len - c.tx_pos);
            if (res.status == net::IoStatus::Ok) {
                if (res.bytes == 0) {
                    return false;
                }
                c.tx_pos += res.bytes;
                stats_.bytes_sent += res.bytes;
                continue;
            }
            if (res.status == net::IoStatus::WouldBlock) {
                break;
            }
            return false;
        }
        if (c.tx_pos == c.tx_len) {
            c.tx_pos = 0;
            c.tx_len = 0;
        } else if (c.tx_pos >= kTxCap / 2) {
            const std::size_t rem = c.tx_len - c.tx_pos;
            std::memmove(c.tx.data(), c.tx.data() + c.tx_pos, rem);
            c.tx_pos = 0;
            c.tx_len = rem;
        }
        return true;
    }

    [[nodiscard]] bool read_rx(std::size_t idx) noexcept {
        ClientSlot& c = clients_[idx];
        while (c.rx_len < c.rx.size()) {
            const auto res = c.sock.recv(c.rx.data() + c.rx_len, c.rx.size() - c.rx_len);
            if (res.status == net::IoStatus::Ok) {
                if (res.bytes == 0) {
                    return false;  // Peer closed cleanly.
                }
                c.rx_len += res.bytes;
                continue;
            }
            if (res.status == net::IoStatus::WouldBlock) {
                break;
            }
            return false;
        }
        return true;
    }

    void process_client(std::size_t idx) noexcept {
        ClientSlot& c = clients_[idx];

        // Loop so pipelined ReplayRequest frames drain back-to-back in one poll cycle
        // while still respecting kTxCap backpressure.
        for (std::size_t iter = 0; iter < 64; ++iter) {
            // Drain next ReplayRequest frame when no replay cursor is active.
            if (!c.replay_active && c.rx_len > 0) {
                const ParsedFrame frame = parse_recovery_frame(c.rx.data(), c.rx_len);
                if (frame.status == FrameStatus::NeedMoreData) {
                    break;
                }
                if (frame.status == FrameStatus::InvalidFrame ||
                    frame.type != RecoveryMsgType::ReplayRequest) {
                    ++stats_.invalid_frames;
                    close_client(idx);
                    return;
                }

                const ReplayRequest req = frame.request;
                const bool bad_session = (req.session != session_);
                const bool bad_range_syntax =
                    (req.first_seq == 0 || req.count == 0 ||
                     (req.count - 1) > std::numeric_limits<uint64_t>::max() - req.first_seq);
                const bool out_of_range =
                    (!bad_range_syntax && (req.first_seq + (req.count - 1) > store_.published()));
                if ((bad_session || bad_range_syntax || out_of_range) &&
                    c.tx.size() - c.tx_len < kMaxReplayErrorFrame) {
                    break;
                }

                const std::size_t rem = c.rx_len - frame.bytes_consumed;
                if (rem > 0) {
                    std::memmove(c.rx.data(), c.rx.data() + frame.bytes_consumed, rem);
                }
                c.rx_len = rem;

                if (bad_session) {
                    queue_error(c, req.first_seq, req.count, RecoveryErrorCode::UnknownSession);
                    continue;
                }
                if (bad_range_syntax) {
                    queue_error(c, req.first_seq, req.count, RecoveryErrorCode::InvalidRequest);
                    continue;
                }
                if (out_of_range) {
                    queue_error(c, req.first_seq, req.count, RecoveryErrorCode::OutOfRange);
                    continue;
                }

                c.replay_active = true;
                c.req_first_seq = req.first_seq;
                c.next_seq = req.first_seq;
                c.remaining = req.count;
                c.delivered = 0;
                ++stats_.requests_served;
            }

            if (!c.replay_active) {
                break;
            }

            bool tx_full = false;
            bool finished_request = false;
            // Stream active replay messages into tx_buf.
            while (c.replay_active) {
                if (c.remaining == 0) {
                    if (c.tx.size() - c.tx_len < kMaxReplayDoneFrame) {
                        tx_full = true;
                        break;
                    }
                    const std::size_t n = encode_replay_done(
                        c.tx.data() + c.tx_len, c.tx.size() - c.tx_len,
                        ReplayDone{c.req_first_seq, c.delivered});
                    c.tx_len += n;
                    c.replay_active = false;
                    finished_request = true;
                    break;
                }

                const auto msg = store_.lookup(c.next_seq);
                if (msg.empty()) {
                    if (c.tx.size() - c.tx_len < kMaxReplayErrorFrame) {
                        tx_full = true;
                        break;
                    }
                    queue_error(c, c.next_seq, c.remaining, RecoveryErrorCode::OutOfRange);
                    c.replay_active = false;
                    finished_request = true;
                    break;
                }

                if (c.tx.size() - c.tx_len < kMaxSequencedDataFrame) {
                    tx_full = true;
                    break;
                }
                const std::size_t n = encode_sequenced_data(
                    c.tx.data() + c.tx_len, c.tx.size() - c.tx_len,
                    c.next_seq, msg.data(), msg.size());
                if (n == 0) {
                    c.replay_active = false;
                    finished_request = true;
                    break;
                }
                c.tx_len += n;
                ++c.next_seq;
                --c.remaining;
                ++c.delivered;
                ++stats_.messages_replayed;
            }

            if (tx_full || !finished_request) {
                break;
            }
        }

        if (c.tx_pos < c.tx_len) {
            if (!flush_tx(idx)) {
                close_client(idx);
            }
        }
    }

    void queue_error(ClientSlot& c,
                     uint64_t first_seq,
                     uint64_t count,
                     RecoveryErrorCode code) noexcept {
        if (c.tx.size() - c.tx_len >= kMaxReplayErrorFrame) {
            const std::size_t n = encode_replay_error(
                c.tx.data() + c.tx_len, c.tx.size() - c.tx_len,
                ReplayError{first_seq, count, code});
            c.tx_len += n;
            ++stats_.errors_sent;
        }
    }

    const ReplayStore& store_;
    std::array<char, kSessionIdLen> session_{};
    net::TcpSocket listener_{};
    net::Poller poller_{};
    std::array<ClientSlot, kMaxClients> clients_{};
    RecoveryServerStats stats_{};
};

}  // namespace feed::recovery
