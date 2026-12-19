#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "feed/checksum.hpp"
#include "feed/feed_handler.hpp"
#include "feed/protocol.hpp"
#include "feed/socket.hpp"
#include "tick_generator.hpp"

namespace {

struct Config {
    uint64_t messages = 50000;
    uint16_t msgs_per_packet = 10;
    uint16_t port = 0;
    uint64_t seed = 0xC0FFEE42ULL;
    uint64_t drop_every = 0;
    uint64_t dup_every = 0;
    uint64_t reorder_every = 0;
    uint64_t pace_us = 0;
    uint64_t heartbeat_every = 1000;
    int sockbuf_bytes = 8 * 1024 * 1024;
    bool has_expected_checksum = false;
    uint64_t expected_checksum = 0;
    std::string session = "ITCHDEMO01";
};

bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (!s || *s == '\0') {
        return false;
    }
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 0);
    if (end == s || *end != '\0') {
        return false;
    }
    out = static_cast<uint64_t>(v);
    return true;
}

void print_usage(const char* prog) {
    std::printf(
        "Usage: %s [options]\n"
        "  --messages N         Total messages to replay (default: 50000)\n"
        "  --msgs-per-packet K  Max messages per UDP datagram (default: 10)\n"
        "  --port P             Loopback UDP port (default: 0 = ephemeral)\n"
        "  --seed S             Deterministic PRNG seed (default: 0xC0FFEE42)\n"
        "  --drop-every D       Simulate dropping every D-th data packet (default: 0)\n"
        "  --dup-every U        Simulate duplicating every U-th data packet (default: 0)\n"
        "  --reorder-every R    Swap every R-th pair of adjacent packets (default: 0)\n"
        "  --heartbeat-every H  Emit heartbeat every H data packets (default: 1000)\n"
        "  --pace-us U          Sleep U microseconds between packets (default: 0)\n"
        "  --session ID         10-byte MoldUDP64 session ID (default: ITCHDEMO01)\n"
        "  --verify-expected H  Require exact FNV-1a 64-bit checksum (hex)\n",
        prog);
}

bool parse_args(int argc, char** argv, Config& cfg) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        auto need_val = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "Missing value for %s\n", name);
                return nullptr;
            }
            return argv[++i];
        };

        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            std::exit(0);
        } else if (arg == "--messages") {
            const char* v = need_val("--messages");
            if (!v || !parse_u64(v, cfg.messages) || cfg.messages == 0) return false;
        } else if (arg == "--msgs-per-packet") {
            const char* v = need_val("--msgs-per-packet");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > 90) return false;
            cfg.msgs_per_packet = static_cast<uint16_t>(tmp);
        } else if (arg == "--port") {
            const char* v = need_val("--port");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.port = static_cast<uint16_t>(tmp);
        } else if (arg == "--seed") {
            const char* v = need_val("--seed");
            if (!v || !parse_u64(v, cfg.seed)) return false;
        } else if (arg == "--drop-every") {
            const char* v = need_val("--drop-every");
            if (!v || !parse_u64(v, cfg.drop_every)) return false;
        } else if (arg == "--dup-every") {
            const char* v = need_val("--dup-every");
            if (!v || !parse_u64(v, cfg.dup_every)) return false;
        } else if (arg == "--reorder-every") {
            const char* v = need_val("--reorder-every");
            if (!v || !parse_u64(v, cfg.reorder_every)) return false;
        } else if (arg == "--heartbeat-every") {
            const char* v = need_val("--heartbeat-every");
            if (!v || !parse_u64(v, cfg.heartbeat_every)) return false;
        } else if (arg == "--pace-us") {
            const char* v = need_val("--pace-us");
            if (!v || !parse_u64(v, cfg.pace_us)) return false;
        } else if (arg == "--session") {
            const char* v = need_val("--session");
            if (!v) return false;
            cfg.session = v;
        } else if (arg == "--verify-expected") {
            const char* v = need_val("--verify-expected");
            if (!v || !parse_u64(v, cfg.expected_checksum)) return false;
            cfg.has_expected_checksum = true;
        } else {
            std::fprintf(stderr, "Unknown option: %.*s\n",
                         static_cast<int>(arg.size()), arg.data());
            return false;
        }
    }
    return true;
}

struct SenderSummary {
    uint64_t data_packets_built{0};
    uint64_t data_packets_sent{0};
    uint64_t heartbeats_sent{0};
    uint64_t packets_dropped_sim{0};
    uint64_t packets_duplicated_sim{0};
    uint64_t packets_reordered_sim{0};
    uint64_t msgs_built{0};
    uint64_t msgs_dropped_sim{0};
    uint64_t bytes_sent{0};
    uint64_t ref_stream_checksum{0};
    uint64_t ref_order_indep_digest{0};
    uint64_t send_errors{0};
};

struct StoredPacket {
    std::array<std::byte, feed::wire::kMaxMtuPayload> bytes{};
    std::size_t len{0};
    uint16_t msg_count{0};
};

void send_raw(const feed::net::UdpSocket& sock,
              const std::byte* data,
              std::size_t len,
              SenderSummary& out,
              uint64_t pace_us) {
    const auto res = sock.send(data, len);
    if (res.status == feed::net::IoStatus::Ok && res.bytes == len) {
        out.bytes_sent += len;
    } else {
        ++out.send_errors;
    }
    if (pace_us > 0) {
        std::this_thread::sleep_for(std::chrono::microseconds(pace_us));
    }
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg;
    if (!parse_args(argc, argv, cfg)) {
        print_usage(argv[0]);
        return 2;
    }

    feed::net::SocketRuntime runtime;
    if (!runtime.ok()) {
        std::fprintf(stderr, "Socket runtime init failed (error=%d)\n", runtime.error_code());
        return 1;
    }

    feed::net::UdpSocket rx;
    if (!rx.open_receiver("127.0.0.1", cfg.port, true, true, cfg.sockbuf_bytes)) {
        std::fprintf(stderr, "Failed to bind receiver on 127.0.0.1:%u (error=%d)\n",
                     cfg.port, rx.last_error());
        return 1;
    }
    const uint16_t bound_port = rx.bound_port();

    feed::net::UdpSocket tx;
    if (!tx.open_sender(false, cfg.sockbuf_bytes) || !tx.connect_peer("127.0.0.1", bound_port)) {
        std::fprintf(stderr, "Failed to open/connect sender to 127.0.0.1:%u (error=%d)\n",
                     bound_port, tx.last_error());
        return 1;
    }

    const auto session = feed::wire::make_session(cfg.session);
    SenderSummary tx_sum;
    std::atomic<bool> tx_done{false};

    // Pre-build deterministic packets inside sender thread so receiver measures wire path cleanly.
    const auto wall_start = std::chrono::steady_clock::now();
    std::thread sender([&]() {
        feed::sim::TickGenerator gen(cfg.messages, cfg.seed);
        feed::wire::PacketBuilder builder(session);
        feed::Fnv1a64 ref_stream;
        uint64_t ref_indep = 0;

        uint64_t next_seq = 1;
        StoredPacket delayed{};
        bool has_delayed = false;

        auto transmit_data_packet = [&](const StoredPacket& pkt, uint64_t pkt_index) {
            if (cfg.drop_every > 0 && (pkt_index % cfg.drop_every) == 0) {
                ++tx_sum.packets_dropped_sim;
                tx_sum.msgs_dropped_sim += pkt.msg_count;
                return;
            }
            send_raw(tx, pkt.bytes.data(), pkt.len, tx_sum, cfg.pace_us);
            ++tx_sum.data_packets_sent;

            if (cfg.dup_every > 0 && (pkt_index % cfg.dup_every) == 0) {
                send_raw(tx, pkt.bytes.data(), pkt.len, tx_sum, cfg.pace_us);
                ++tx_sum.packets_duplicated_sim;
            }
        };

        while (gen.has_next()) {
            builder.reset(next_seq);
            uint16_t packed = 0;
            while (packed < cfg.msgs_per_packet && gen.has_next()) {
                const feed::OrderCommand cmd = gen.next();
                if (!builder.can_append(cmd.kind)) {
                    // Should not happen with msgs_per_packet <= 90 and MTU payload,
                    // except if a batch exceeds 1452 bytes; keep it inside current packet.
                    break;
                }
                if (!builder.append(cmd)) {
                    break;
                }
                ref_stream.update_command(cmd);
                ref_indep += feed::hash_command(cmd);
                ++packed;
                ++next_seq;
                ++tx_sum.msgs_built;
            }

            const std::size_t pkt_len = builder.finalize();
            ++tx_sum.data_packets_built;

            StoredPacket cur{};
            std::memcpy(cur.bytes.data(), builder.data(), pkt_len);
            cur.len = pkt_len;
            cur.msg_count = packed;

            if (cfg.reorder_every > 0 && has_delayed) {
                // Emit current packet before the held packet to simulate UDP reordering.
                transmit_data_packet(cur, tx_sum.data_packets_built);
                transmit_data_packet(delayed, tx_sum.data_packets_built - 1);
                has_delayed = false;
                ++tx_sum.packets_reordered_sim;
            } else if (cfg.reorder_every > 0 &&
                       (tx_sum.data_packets_built % cfg.reorder_every) == 0 &&
                       gen.has_next()) {
                delayed = cur;
                has_delayed = true;
            } else {
                transmit_data_packet(cur, tx_sum.data_packets_built);
            }

            if (cfg.heartbeat_every > 0 &&
                (tx_sum.data_packets_built % cfg.heartbeat_every) == 0 &&
                !has_delayed) {
                const std::size_t hb_len = builder.finalize_heartbeat(next_seq);
                send_raw(tx, builder.data(), hb_len, tx_sum, cfg.pace_us);
                ++tx_sum.heartbeats_sent;
            }
        }

        if (has_delayed) {
            transmit_data_packet(delayed, tx_sum.data_packets_built);
            has_delayed = false;
        }

        // Send EndOfSession 3 times for robustness against loopback drop on shutdown.
        const std::size_t eos_len = builder.finalize_end_of_session(next_seq);
        for (int i = 0; i < 3; ++i) {
            send_raw(tx, builder.data(), eos_len, tx_sum, 0);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        tx_sum.ref_stream_checksum = ref_stream.value();
        tx_sum.ref_order_indep_digest = ref_indep;
        tx_done.store(true, std::memory_order_release);
    });

    // Receiver hot loop: zero heap allocations inside loop.
    std::array<std::byte, 2048> rx_buf{};
    feed::FeedHandler handler(1);
    feed::Fnv1a64 rx_stream;
    uint64_t rx_indep = 0;
    uint64_t rx_bytes = 0;
    uint64_t rx_datagrams = 0;
    uint64_t rx_msgs_emitted = 0;

    auto idle_since = std::chrono::steady_clock::now();
    bool idle_armed = false;

    while (true) {
        const auto io = rx.recv(rx_buf.data(), rx_buf.size());
        if (io.status == feed::net::IoStatus::Ok) {
            idle_armed = false;
            ++rx_datagrams;
            rx_bytes += io.bytes;
            const auto proc = handler.process_datagram(
                rx_buf.data(), io.bytes, [&](const feed::OrderCommand& cmd) noexcept {
                    rx_stream.update_command(cmd);
                    rx_indep += feed::hash_command(cmd);
                });
            rx_msgs_emitted += proc.messages_emitted;
            if (proc.seq.is_end_of_session) {
                // Drain any remaining buffered duplicates briefly before exiting.
                if (tx_done.load(std::memory_order_acquire) && handler.tracker().stats().end_of_session >= 3) {
                    break;
                }
            }
            continue;
        }

        if (io.status == feed::net::IoStatus::WouldBlock) {
            if (tx_done.load(std::memory_order_acquire)) {
                if (handler.tracker().end_of_session()) {
                    // Brief drain window for duplicate EOS packets.
                    if (!idle_armed) {
                        idle_since = std::chrono::steady_clock::now();
                        idle_armed = true;
                    } else if (std::chrono::steady_clock::now() - idle_since >
                               std::chrono::milliseconds(20)) {
                        break;
                    }
                } else {
                    if (!idle_armed) {
                        idle_since = std::chrono::steady_clock::now();
                        idle_armed = true;
                    } else if (std::chrono::steady_clock::now() - idle_since >
                               std::chrono::milliseconds(500)) {
                        break;
                    }
                }
            }
            (void)rx.wait_readable(5);
            continue;
        }

        std::fprintf(stderr, "Receive error: %d\n", io.error_code);
        break;
    }

    sender.join();
    const auto wall_end = std::chrono::steady_clock::now();
    const double elapsed_s =
        std::chrono::duration<double>(wall_end - wall_start).count();

    const auto& st = handler.tracker().stats();
    const uint64_t expected_checksum =
        cfg.has_expected_checksum ? cfg.expected_checksum : tx_sum.ref_stream_checksum;

    const bool lossless_mode = (cfg.drop_every == 0 && cfg.reorder_every == 0);
    const bool stream_match = (rx_stream.value() == expected_checksum);
    const bool indep_match = (rx_indep == tx_sum.ref_order_indep_digest);
    const bool msgs_match_lossless =
        (rx_msgs_emitted == tx_sum.msgs_built) && (handler.tracker().pending_gap_count() == 0);
    const bool loss_sim_verified =
        (cfg.drop_every > 0) &&
        (handler.tracker().pending_missing_messages() == tx_sum.msgs_dropped_sim) &&
        (rx_msgs_emitted + tx_sum.msgs_dropped_sim == tx_sum.msgs_built);
    const bool reorder_only_verified =
        (cfg.drop_every == 0 && cfg.reorder_every > 0) &&
        indep_match &&
        (handler.tracker().pending_gap_count() == 0) &&
        (rx_msgs_emitted == tx_sum.msgs_built);

    const bool overall_ok =
        (handler.parse_errors() == 0) &&
        (tx_sum.send_errors == 0) &&
        (lossless_mode ? (stream_match && indep_match && msgs_match_lossless)
                       : (cfg.drop_every > 0 ? loss_sim_verified : reorder_only_verified));

    std::printf("=== Loopback UDP Replay Report ===\n");
    std::printf("Endpoint          : 127.0.0.1:%u (session='%s')\n",
                bound_port, cfg.session.c_str());
    std::printf("OS Socket Buffers : SO_SNDBUF=%d B, SO_RCVBUF=%d B\n",
                tx.actual_sndbuf(), rx.actual_rcvbuf());
    std::printf("Elapsed           : %.3f ms (%.0f pkt/s, %.0f msg/s, %.2f MB/s)\n",
                elapsed_s * 1000.0,
                elapsed_s > 0.0 ? static_cast<double>(rx_datagrams) / elapsed_s : 0.0,
                elapsed_s > 0.0 ? static_cast<double>(rx_msgs_emitted) / elapsed_s : 0.0,
                elapsed_s > 0.0 ? (static_cast<double>(rx_bytes) / (1024.0 * 1024.0)) / elapsed_s : 0.0);
    std::printf("TX                : data_built=%" PRIu64 " data_sent=%" PRIu64
                " hb=%" PRIu64 " sim_drop=%" PRIu64 " sim_dup=%" PRIu64
                " sim_reorder=%" PRIu64 " msgs_built=%" PRIu64
                " msgs_sim_drop=%" PRIu64 " send_err=%" PRIu64 "\n",
                tx_sum.data_packets_built, tx_sum.data_packets_sent,
                tx_sum.heartbeats_sent, tx_sum.packets_dropped_sim,
                tx_sum.packets_duplicated_sim, tx_sum.packets_reordered_sim,
                tx_sum.msgs_built, tx_sum.msgs_dropped_sim, tx_sum.send_errors);
    std::printf("RX                : datagrams=%" PRIu64 " in_order=%" PRIu64
                " dup=%" PRIu64 " ooo=%" PRIu64 " overlap=%" PRIu64
                " hb=%" PRIu64 " eos=%" PRIu64 " parse_err=%" PRIu64 "\n",
                rx_datagrams, st.packets_in_order, st.packets_duplicate,
                st.packets_out_of_order, st.packets_partial_overlap,
                st.heartbeats, st.end_of_session, handler.parse_errors());
    std::printf("Messages          : accepted=%" PRIu64 " duplicate=%" PRIu64
                " gap_events=%" PRIu64 " gaps_closed=%" PRIu64
                " pending_gaps=%zu pending_missing=%" PRIu64 "\n",
                st.messages_accepted, st.messages_duplicate,
                st.gap_events, st.gaps_closed,
                handler.tracker().pending_gap_count(),
                handler.tracker().pending_missing_messages());

    const auto pending = handler.tracker().pending_gaps();
    if (!pending.empty()) {
        std::printf("Pending Gaps      :");
        const std::size_t show = pending.size() < 8 ? pending.size() : 8;
        for (std::size_t i = 0; i < show; ++i) {
            std::printf(" [%" PRIu64 "..%" PRIu64 "]", pending[i].first, pending[i].last);
        }
        if (pending.size() > show) {
            std::printf(" ... (+%zu more)", pending.size() - show);
        }
        std::printf("\n");
    }

    std::printf("Stream FNV-1a 64  : ref=0x%016" PRIx64 " rx=0x%016" PRIx64 " [%s]\n",
                expected_checksum, rx_stream.value(),
                stream_match ? "MATCH" : (lossless_mode ? "MISMATCH" : "EXPECTED DIFF (out-of-order/loss)"));
    std::printf("Order-Indep Dig.  : ref=0x%016" PRIx64 " rx=0x%016" PRIx64 " [%s]\n",
                tx_sum.ref_order_indep_digest, rx_indep,
                indep_match ? "MATCH" : (cfg.drop_every > 0 ? "EXPECTED DIFF (loss)" : "MISMATCH"));
    std::printf("Result            : %s\n", overall_ok ? "PASS" : "FAIL");
    return overall_ok ? 0 : 1;
}
