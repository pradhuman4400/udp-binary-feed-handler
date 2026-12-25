#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "feed/ab_arbitrator.hpp"
#include "feed/checksum.hpp"
#include "feed/protocol.hpp"
#include "feed/recovery_client.hpp"
#include "feed/recovery_server.hpp"
#include "feed/reorder_buffer.hpp"
#include "feed/socket.hpp"
#include "tick_generator.hpp"

namespace {

struct Config {
    uint64_t messages = 20000;
    uint16_t msgs_per_packet = 10;
    uint64_t seed = 0xC0FFEE42ULL;
    bool multicast = false;
    std::string group_a = "239.255.10.1";
    std::string group_b = "239.255.10.2";
    std::string mcast_iface = "127.0.0.1";
    uint16_t port_a = 0;
    uint16_t port_b = 0;
    uint16_t tcp_port = 0;
    bool ab = false;
    bool recover = true;
    uint64_t recovery_grace_ms = 0;
    uint64_t drop_every = 0;
    uint64_t drop_a = 0;
    uint64_t drop_b = 0;
    uint64_t dup_every = 0;
    uint64_t reorder_every = 0;
    uint64_t heartbeat_every = 500;
    int sockbuf_bytes = 8 * 1024 * 1024;
    bool has_expected_checksum = false;
    uint64_t expected_checksum = 0;
    std::string session = "ITCHM2DEMO";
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
        "  --messages N           Total messages to publish (default: 20000)\n"
        "  --msgs-per-packet K    Max messages per UDP packet (default: 10)\n"
        "  --seed S               PRNG seed (default: 0xC0FFEE42)\n"
        "  --multicast            Publish over UDP multicast (TTL=1, loop=1)\n"
        "  --group-a IP           Multicast group for Feed A (default: 239.255.10.1)\n"
        "  --group-b IP           Multicast group for Feed B (default: 239.255.10.2)\n"
        "  --mcast-iface IP       Interface IP for multicast (default: 127.0.0.1)\n"
        "  --port-a P             Feed A UDP port (default: 0 ephemeral, 31001 if --multicast)\n"
        "  --port-b P             Feed B UDP port (default: 0 ephemeral, 31002 if --multicast)\n"
        "  --tcp-port P           TCP recovery listener port (default: 0 ephemeral)\n"
        "  --ab                   Enable redundant A/B feed arbitration\n"
        "  --no-recover           Disable TCP gap-fill recovery client\n"
        "  --recovery-grace-ms G  Delay before requesting TCP fill in A/B mode (default: 0)\n"
        "  --drop-every D         Drop every D-th packet on Feed A (and B if drop-b unset)\n"
        "  --drop-a D             Drop every D-th packet on Feed A\n"
        "  --drop-b D             Drop every D-th packet on Feed B\n"
        "  --dup-every U          Duplicate every U-th packet\n"
        "  --reorder-every R      Swap every R-th pair of adjacent packets\n"
        "  --heartbeat-every H    Emit heartbeat every H data packets (default: 500)\n"
        "  --session ID           10-byte MoldUDP64/recovery session ID (default: ITCHM2DEMO)\n"
        "  --verify-expected H    Require exact order-sensitive FNV-1a checksum (hex)\n",
        prog);
}

bool parse_args(int argc, char** argv, Config& cfg) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        auto need = [&](const char* name) -> const char* {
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
            const char* v = need("--messages");
            if (!v || !parse_u64(v, cfg.messages) || cfg.messages == 0) return false;
        } else if (arg == "--msgs-per-packet") {
            const char* v = need("--msgs-per-packet");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > 90) return false;
            cfg.msgs_per_packet = static_cast<uint16_t>(tmp);
        } else if (arg == "--seed") {
            const char* v = need("--seed");
            if (!v || !parse_u64(v, cfg.seed)) return false;
        } else if (arg == "--multicast") {
            cfg.multicast = true;
        } else if (arg == "--group-a") {
            const char* v = need("--group-a");
            if (!v) return false;
            cfg.group_a = v;
        } else if (arg == "--group-b") {
            const char* v = need("--group-b");
            if (!v) return false;
            cfg.group_b = v;
        } else if (arg == "--mcast-iface") {
            const char* v = need("--mcast-iface");
            if (!v) return false;
            cfg.mcast_iface = v;
        } else if (arg == "--port-a") {
            const char* v = need("--port-a");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.port_a = static_cast<uint16_t>(tmp);
        } else if (arg == "--port-b") {
            const char* v = need("--port-b");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.port_b = static_cast<uint16_t>(tmp);
        } else if (arg == "--tcp-port") {
            const char* v = need("--tcp-port");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.tcp_port = static_cast<uint16_t>(tmp);
        } else if (arg == "--ab") {
            cfg.ab = true;
        } else if (arg == "--no-recover") {
            cfg.recover = false;
        } else if (arg == "--recovery-grace-ms") {
            const char* v = need("--recovery-grace-ms");
            if (!v || !parse_u64(v, cfg.recovery_grace_ms)) return false;
        } else if (arg == "--drop-every") {
            const char* v = need("--drop-every");
            if (!v || !parse_u64(v, cfg.drop_every)) return false;
        } else if (arg == "--drop-a") {
            const char* v = need("--drop-a");
            if (!v || !parse_u64(v, cfg.drop_a)) return false;
        } else if (arg == "--drop-b") {
            const char* v = need("--drop-b");
            if (!v || !parse_u64(v, cfg.drop_b)) return false;
        } else if (arg == "--dup-every") {
            const char* v = need("--dup-every");
            if (!v || !parse_u64(v, cfg.dup_every)) return false;
        } else if (arg == "--reorder-every") {
            const char* v = need("--reorder-every");
            if (!v || !parse_u64(v, cfg.reorder_every)) return false;
        } else if (arg == "--heartbeat-every") {
            const char* v = need("--heartbeat-every");
            if (!v || !parse_u64(v, cfg.heartbeat_every)) return false;
        } else if (arg == "--session") {
            const char* v = need("--session");
            if (!v) return false;
            cfg.session = v;
        } else if (arg == "--verify-expected") {
            const char* v = need("--verify-expected");
            if (!v || !parse_u64(v, cfg.expected_checksum)) return false;
            cfg.has_expected_checksum = true;
        } else {
            std::fprintf(stderr, "Unknown option: %.*s\n",
                         static_cast<int>(arg.size()), arg.data());
            return false;
        }
    }

    if (cfg.drop_every > 0) {
        if (cfg.drop_a == 0) cfg.drop_a = cfg.drop_every;
        if (cfg.drop_b == 0) cfg.drop_b = cfg.drop_every;
    }
    if (cfg.multicast) {
        if (cfg.port_a == 0) cfg.port_a = 31001;
        if (cfg.port_b == 0) cfg.port_b = 31002;
    }
    return true;
}

struct StoredPacket {
    std::array<std::byte, feed::wire::kMaxMtuPayload> bytes{};
    std::size_t len{0};
};

struct TxSummary {
    uint64_t data_packets{0};
    uint64_t msgs_built{0};
    uint64_t ref_stream_checksum{0};
    uint64_t ref_indep_digest{0};
    uint64_t sent_a{0};
    uint64_t sent_b{0};
    uint64_t drop_a{0};
    uint64_t drop_b{0};
    uint64_t send_errors{0};
};

enum PollTag : uint64_t {
    kTagFeedA = 1,
    kTagFeedB = 2,
    kTagTcp   = 3,
};

}  // namespace

int main(int argc, char** argv) {
    Config cfg;
    if (!parse_args(argc, argv, cfg)) {
        print_usage(argv[0]);
        return 2;
    }

    feed::net::SocketRuntime runtime;
    if (!runtime.ok()) {
        std::fprintf(stderr, "SocketRuntime init failed (%d)\n", runtime.error_code());
        return 1;
    }

    const auto session = feed::wire::make_session(cfg.session);

    // Pre-reserve lock-free replay store so broadcast never reallocates while serving TCP fills.
    feed::recovery::ReplayStore replay_store(static_cast<std::size_t>(cfg.messages));
    feed::recovery::TcpRecoveryServer tcp_server(replay_store, session);
    if (!tcp_server.start("127.0.0.1", cfg.tcp_port)) {
        std::fprintf(stderr, "Failed to start TCP recovery server\n");
        return 1;
    }
    const uint16_t bound_tcp_port = tcp_server.bound_port();

    // Open Feed A (and optional Feed B) receivers.
    feed::net::UdpSocket rx_a;
    feed::net::UdpSocket rx_b;
    const std::string_view bind_ip = cfg.multicast ? "0.0.0.0" : "127.0.0.1";

    if (!rx_a.open_receiver(bind_ip, cfg.port_a, true, true, cfg.sockbuf_bytes)) {
        std::fprintf(stderr, "Failed to bind Feed A on %.*s:%u (err=%d)\n",
                     static_cast<int>(bind_ip.size()), bind_ip.data(),
                     cfg.port_a, rx_a.last_error());
        return 1;
    }
    if (cfg.multicast && !rx_a.join_multicast(cfg.group_a, cfg.mcast_iface)) {
        std::fprintf(stderr, "Feed A failed to join multicast %s on iface %s (err=%d)\n",
                     cfg.group_a.c_str(), cfg.mcast_iface.c_str(), rx_a.last_error());
        return 1;
    }

    if (cfg.ab) {
        if (!rx_b.open_receiver(bind_ip, cfg.port_b, true, true, cfg.sockbuf_bytes)) {
            std::fprintf(stderr, "Failed to bind Feed B on %.*s:%u (err=%d)\n",
                         static_cast<int>(bind_ip.size()), bind_ip.data(),
                         cfg.port_b, rx_b.last_error());
            return 1;
        }
        if (cfg.multicast && !rx_b.join_multicast(cfg.group_b, cfg.mcast_iface)) {
            std::fprintf(stderr, "Feed B failed to join multicast %s on iface %s (err=%d)\n",
                         cfg.group_b.c_str(), cfg.mcast_iface.c_str(), rx_b.last_error());
            return 1;
        }
    }

    // Open sender sockets.
    feed::net::UdpSocket tx_a;
    feed::net::UdpSocket tx_b;
    const std::string_view dest_a = cfg.multicast ? std::string_view(cfg.group_a) : "127.0.0.1";
    const std::string_view dest_b = cfg.multicast ? std::string_view(cfg.group_b) : "127.0.0.1";
    const uint16_t port_a = cfg.multicast ? cfg.port_a : rx_a.bound_port();
    const uint16_t port_b = cfg.multicast ? cfg.port_b : rx_b.bound_port();

    auto setup_tx = [&](feed::net::UdpSocket& s, std::string_view dest, uint16_t port) -> bool {
        if (!s.open_sender(false, cfg.sockbuf_bytes)) {
            return false;
        }
        if (cfg.multicast) {
            if (!s.set_multicast_iface(cfg.mcast_iface) ||
                !s.set_multicast_ttl(1) ||
                !s.set_multicast_loop(true)) {
                return false;
            }
        }
        return s.connect_peer(dest, port);
    };

    if (!setup_tx(tx_a, dest_a, port_a)) {
        std::fprintf(stderr, "Failed to setup Feed A sender (err=%d)\n", tx_a.last_error());
        return 1;
    }
    if (cfg.ab && !setup_tx(tx_b, dest_b, port_b)) {
        std::fprintf(stderr, "Failed to setup Feed B sender (err=%d)\n", tx_b.last_error());
        return 1;
    }

    // Register sockets on unified Poller (epoll on Linux, WSAPoll on Windows).
    feed::net::Poller poller;
    if (!poller.valid() || !poller.add(rx_a.raw_handle(), feed::net::kPollReadable, kTagFeedA)) {
        std::fprintf(stderr, "Failed to register Feed A on Poller\n");
        return 1;
    }
    if (cfg.ab && !poller.add(rx_b.raw_handle(), feed::net::kPollReadable, kTagFeedB)) {
        std::fprintf(stderr, "Failed to register Feed B on Poller\n");
        return 1;
    }

    feed::recovery::TcpRecoveryClient tcp_client(session);
    uint32_t tcp_reg_events = 0;
    std::uintptr_t tcp_reg_handle = feed::net::kInvalidSocketHandle;
    uint64_t tcp_reg_gen = 0;
    auto now_ms = []() noexcept -> uint64_t {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
    };
    if (cfg.recover) {
        if (!tcp_client.connect("127.0.0.1", bound_tcp_port, now_ms())) {
            std::fprintf(stderr, "Failed to initiate TCP recovery connect\n");
            return 1;
        }
        tcp_reg_events = tcp_client.desired_poll_events();
        tcp_reg_handle = tcp_client.raw_handle();
        tcp_reg_gen = tcp_client.socket_generation();
        if (tcp_reg_events != 0 &&
            tcp_reg_handle != feed::net::kInvalidSocketHandle &&
            !poller.add(tcp_reg_handle, tcp_reg_events, kTagTcp)) {
            std::fprintf(stderr, "Failed to register TCP recovery socket on Poller\n");
            return 1;
        }
    }

    // Run TCP recovery server on its own event-loop thread.
    std::atomic<bool> stop_server{false};
    std::thread server_thread([&]() {
        while (!stop_server.load(std::memory_order_acquire)) {
            tcp_server.poll_once(2);
        }
    });

    // Run publisher / multicast broadcaster thread.
    TxSummary tx_sum;
    std::atomic<bool> tx_done{false};
    const auto wall_start = std::chrono::steady_clock::now();

    std::thread pub_thread([&]() {
        feed::sim::TickGenerator gen(cfg.messages, cfg.seed);
        feed::wire::PacketBuilder builder(session);
        feed::Fnv1a64 ref_stream;
        uint64_t ref_indep = 0;

        uint64_t next_seq = 1;
        StoredPacket delayed{};
        bool has_delayed = false;

        auto emit_pkt = [&](const StoredPacket& pkt, uint64_t pkt_idx) {
            const bool drop_leg_a = (cfg.drop_a > 0 && (pkt_idx % cfg.drop_a) == 0);
            const bool drop_leg_b = (cfg.drop_b > 0 && (pkt_idx % cfg.drop_b) == 0);

            if (drop_leg_a) {
                ++tx_sum.drop_a;
            } else {
                const auto r = tx_a.send(pkt.bytes.data(), pkt.len);
                if (r.status == feed::net::IoStatus::Ok) {
                    ++tx_sum.sent_a;
                } else {
                    ++tx_sum.send_errors;
                }
                if (cfg.dup_every > 0 && (pkt_idx % cfg.dup_every) == 0) {
                    (void)tx_a.send(pkt.bytes.data(), pkt.len);
                    ++tx_sum.sent_a;
                }
            }

            if (cfg.ab) {
                if (drop_leg_b) {
                    ++tx_sum.drop_b;
                } else {
                    const auto r = tx_b.send(pkt.bytes.data(), pkt.len);
                    if (r.status == feed::net::IoStatus::Ok) {
                        ++tx_sum.sent_b;
                    } else {
                        ++tx_sum.send_errors;
                    }
                    if (cfg.dup_every > 0 && (pkt_idx % cfg.dup_every) == 0) {
                        (void)tx_b.send(pkt.bytes.data(), pkt.len);
                        ++tx_sum.sent_b;
                    }
                }
            }
        };

        while (gen.has_next()) {
            builder.reset(next_seq);
            uint16_t packed = 0;
            while (packed < cfg.msgs_per_packet && gen.has_next()) {
                const feed::OrderCommand cmd = gen.next();
                if (!builder.can_append(cmd.kind) || !builder.append(cmd)) {
                    break;
                }
                // Record into ReplayStore BEFORE sending UDP so recovery always finds it.
                (void)replay_store.record_command(cmd);
                ref_stream.update_command(cmd);
                ref_indep += feed::hash_command(cmd);
                ++packed;
                ++next_seq;
                ++tx_sum.msgs_built;
            }

            const std::size_t pkt_len = builder.finalize();
            ++tx_sum.data_packets;

            StoredPacket cur{};
            std::memcpy(cur.bytes.data(), builder.data(), pkt_len);
            cur.len = pkt_len;

            if (cfg.reorder_every > 0 && has_delayed) {
                emit_pkt(cur, tx_sum.data_packets);
                emit_pkt(delayed, tx_sum.data_packets - 1);
                has_delayed = false;
            } else if (cfg.reorder_every > 0 &&
                       (tx_sum.data_packets % cfg.reorder_every) == 0 &&
                       gen.has_next()) {
                delayed = cur;
                has_delayed = true;
            } else {
                emit_pkt(cur, tx_sum.data_packets);
            }

            if (cfg.heartbeat_every > 0 &&
                (tx_sum.data_packets % cfg.heartbeat_every) == 0 &&
                !has_delayed) {
                const std::size_t hb_len = builder.finalize_heartbeat(next_seq);
                (void)tx_a.send(builder.data(), hb_len);
                if (cfg.ab) {
                    (void)tx_b.send(builder.data(), hb_len);
                }
            }
        }

        if (has_delayed) {
            emit_pkt(delayed, tx_sum.data_packets);
        }

        const std::size_t eos_len = builder.finalize_end_of_session(next_seq);
        for (int i = 0; i < 3; ++i) {
            (void)tx_a.send(builder.data(), eos_len);
            if (cfg.ab) {
                (void)tx_b.send(builder.data(), eos_len);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        tx_sum.ref_stream_checksum = ref_stream.value();
        tx_sum.ref_indep_digest = ref_indep;
        tx_done.store(true, std::memory_order_release);
    });

    // Receiver event loop: Feed A (+ Feed B) + TCP recovery socket + ReorderBuffer.
    constexpr std::size_t kReorderWindow = 32768;
    auto reorder = std::make_unique<feed::ReorderBuffer<kReorderWindow>>(1);
    feed::AbArbitrator arb(1);
    feed::Fnv1a64 ordered_stream;
    uint64_t ordered_indep = 0;
    uint64_t ordered_count = 0;
    std::array<std::byte, 2048> rx_buf{};
    std::array<feed::net::ReadyEvent, 4> ready{};

    auto emit_ordered = [&](const feed::OrderCommand& cmd) noexcept {
        ordered_stream.update_command(cmd);
        ordered_indep += feed::hash_command(cmd);
        ++ordered_count;
    };

    auto submit_cmd = [&](const feed::OrderCommand& cmd) noexcept {
        (void)reorder->submit(cmd, emit_ordered);
    };

    auto first_gap_seen_at = std::chrono::steady_clock::now();
    bool gap_timer_armed = false;

    auto sync_tcp_interest = [&]() {
        if (!cfg.recover) {
            return;
        }
        const std::uintptr_t cur_handle = tcp_client.raw_handle();
        const uint64_t cur_gen = tcp_client.socket_generation();
        if (cur_handle == feed::net::kInvalidSocketHandle) {
            if (tcp_reg_handle != feed::net::kInvalidSocketHandle && tcp_reg_events != 0) {
                (void)poller.remove(tcp_reg_handle);
            }
            tcp_reg_handle = feed::net::kInvalidSocketHandle;
            tcp_reg_gen = cur_gen;
            tcp_reg_events = 0;
            return;
        }
        const uint32_t want = tcp_client.desired_poll_events();
        if (want == 0) {
            if (tcp_reg_events != 0) {
                (void)poller.remove(tcp_reg_handle);
                tcp_reg_events = 0;
                tcp_reg_handle = feed::net::kInvalidSocketHandle;
                tcp_reg_gen = cur_gen;
            }
        } else if (cur_handle != tcp_reg_handle || cur_gen != tcp_reg_gen) {
            if (tcp_reg_handle != feed::net::kInvalidSocketHandle && tcp_reg_events != 0) {
                (void)poller.remove(tcp_reg_handle);
            }
            if (poller.add(cur_handle, want, kTagTcp)) {
                tcp_reg_handle = cur_handle;
                tcp_reg_gen = cur_gen;
                tcp_reg_events = want;
            } else {
                tcp_reg_handle = feed::net::kInvalidSocketHandle;
                tcp_reg_gen = cur_gen;
                tcp_reg_events = 0;
            }
        } else if (want != tcp_reg_events) {
            (void)poller.modify(cur_handle, want, kTagTcp);
            tcp_reg_events = want;
        }
    };

    auto schedule_recovery = [&]() {
        if (!cfg.recover) {
            return;
        }
        const uint64_t t_ms = now_ms();
        tcp_client.maintain(t_ms);
        const auto pending = arb.tracker().pending_gaps();
        if (pending.empty()) {
            gap_timer_armed = false;
            tcp_client.prune_unsent(pending);
            sync_tcp_interest();
            return;
        }
        if (cfg.recovery_grace_ms > 0) {
            const auto now = std::chrono::steady_clock::now();
            if (!gap_timer_armed) {
                first_gap_seen_at = now;
                gap_timer_armed = true;
                sync_tcp_interest();
                return;
            }
            if (std::chrono::duration_cast<std::chrono::milliseconds>(now - first_gap_seen_at)
                    .count() < static_cast<int64_t>(cfg.recovery_grace_ms)) {
                sync_tcp_interest();
                return;
            }
        }
        tcp_client.prune_unsent(pending);
        for (const auto& g : pending) {
            (void)tcp_client.enqueue_gap(g);
        }
        tcp_client.flush_pending_requests(t_ms);
        sync_tcp_interest();
    };

    auto drain_udp = [&](const feed::net::UdpSocket& sock, feed::FeedLeg leg) {
        while (true) {
            const auto io = sock.recv(rx_buf.data(), rx_buf.size());
            if (io.status == feed::net::IoStatus::Ok) {
                (void)arb.process(leg, rx_buf.data(), io.bytes, submit_cmd);
                continue;
            }
            break;
        }
    };

    auto idle_since = std::chrono::steady_clock::now();
    bool idle_armed = false;
    const auto hard_deadline = wall_start + std::chrono::seconds(5);

    while (std::chrono::steady_clock::now() < hard_deadline) {
        const int n = poller.wait(ready, 1);
        for (int i = 0; i < n; ++i) {
            const auto& ev = ready[static_cast<std::size_t>(i)];
            if (ev.tag == kTagFeedA) {
                drain_udp(rx_a, feed::FeedLeg::A);
                idle_armed = false;
            } else if (ev.tag == kTagFeedB) {
                drain_udp(rx_b, feed::FeedLeg::B);
                idle_armed = false;
            } else if (ev.tag == kTagTcp && cfg.recover) {
                tcp_client.poll_step(
                    ev.events,
                    [&](uint64_t seq, const std::byte* msg, std::size_t len) noexcept {
                        (void)arb.handler().process_recovered_message(seq, msg, len, submit_cmd);
                    },
                    now_ms());
                idle_armed = false;
            }
        }

        schedule_recovery();

        if (tx_done.load(std::memory_order_acquire)) {
            const bool complete =
                (ordered_count == tx_sum.msgs_built) &&
                !arb.tracker().has_gaps() &&
                reorder->empty() &&
                (!cfg.recover || !tcp_client.busy());
            if (complete) {
                break;
            }
            if (!idle_armed) {
                idle_since = std::chrono::steady_clock::now();
                idle_armed = true;
            } else {
                const auto wait_ms = cfg.recover ? 500 : 150;
                if (std::chrono::steady_clock::now() - idle_since >
                    std::chrono::milliseconds(wait_ms)) {
                    break;
                }
            }
        }
    }

    pub_thread.join();
    stop_server.store(true, std::memory_order_release);
    server_thread.join();
    const auto wall_end = std::chrono::steady_clock::now();
    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(wall_end - wall_start).count();

    const uint64_t expected_checksum =
        cfg.has_expected_checksum ? cfg.expected_checksum : tx_sum.ref_stream_checksum;
    const bool stream_match = (ordered_stream.value() == expected_checksum);
    const bool indep_match = (ordered_indep == tx_sum.ref_indep_digest);
    const auto& la = arb.stats(feed::FeedLeg::A);
    const auto& lb = arb.stats(feed::FeedLeg::B);
    const auto& st = arb.tracker().stats();
    const auto& rs = reorder->stats();
    const auto& cs = tcp_client.stats();
    const auto& ss = tcp_server.stats();

    const bool ok = cfg.recover
        ? (stream_match && indep_match &&
           ordered_count == tx_sum.msgs_built &&
           !arb.tracker().has_gaps() &&
           reorder->empty() &&
           arb.handler().parse_errors() == 0 &&
           rs.window_overflows == 0 &&
           tx_sum.send_errors == 0)
        : (arb.handler().parse_errors() == 0 && tx_sum.send_errors == 0);

    std::printf("=== Milestone 2 Pipeline Demo Report ===\n");
    std::printf("Transport         : %s | Poller=%s | A/B=%s | TCP Recovery=%s\n",
                cfg.multicast ? "UDP Multicast" : "UDP Loopback Unicast",
                feed::net::Poller::backend_name(),
                cfg.ab ? "ON" : "OFF",
                cfg.recover ? "ON" : "OFF");
    if (cfg.multicast) {
        std::printf("Endpoints         : A=%s:%u", cfg.group_a.c_str(), port_a);
        if (cfg.ab) std::printf(" B=%s:%u", cfg.group_b.c_str(), port_b);
        std::printf(" (iface=%s) | TCP=127.0.0.1:%u\n", cfg.mcast_iface.c_str(), bound_tcp_port);
    } else {
        std::printf("Endpoints         : A=127.0.0.1:%u", port_a);
        if (cfg.ab) std::printf(" B=127.0.0.1:%u", port_b);
        std::printf(" | TCP=127.0.0.1:%u\n", bound_tcp_port);
    }
    std::printf("Elapsed           : %.3f ms (session='%s')\n", elapsed_ms, cfg.session.c_str());
    std::printf("TX                : pkts=%" PRIu64 " msgs=%" PRIu64
                " sent_a=%" PRIu64 " drop_a=%" PRIu64,
                tx_sum.data_packets, tx_sum.msgs_built, tx_sum.sent_a, tx_sum.drop_a);
    if (cfg.ab) {
        std::printf(" sent_b=%" PRIu64 " drop_b=%" PRIu64, tx_sum.sent_b, tx_sum.drop_b);
    }
    std::printf(" send_err=%" PRIu64 "\n", tx_sum.send_errors);

    std::printf("Arbitration A     : dgrams=%" PRIu64 " wins=%" PRIu64
                " dups=%" PRIu64 " gap_fills=%" PRIu64 " parse_err=%" PRIu64 "\n",
                la.datagrams, la.wins, la.duplicates, la.gap_fills, la.parse_errors);
    if (cfg.ab) {
        std::printf("Arbitration B     : dgrams=%" PRIu64 " wins=%" PRIu64
                    " dups=%" PRIu64 " gap_fills=%" PRIu64 " parse_err=%" PRIu64 "\n",
                    lb.datagrams, lb.wins, lb.duplicates, lb.gap_fills, lb.parse_errors);
    }
    std::printf("Sequence Tracker  : gap_events=%" PRIu64 " gaps_closed=%" PRIu64
                " pending_gaps=%zu pending_missing=%" PRIu64 "\n",
                st.gap_events, st.gaps_closed,
                arb.tracker().pending_gap_count(),
                arb.tracker().pending_missing_messages());
    std::printf("TCP Recovery      : req_sent=%" PRIu64 " req_pruned=%" PRIu64
                " msgs_recovered=%" PRIu64 " replays_done=%" PRIu64
                " srv_replayed=%" PRIu64 " err=%" PRIu64 "\n",
                cs.requests_sent, cs.requests_pruned, cs.messages_recovered,
                cs.replays_done, ss.messages_replayed,
                cs.replays_errored + ss.errors_sent);
    std::printf("ReorderBuffer     : emitted=%" PRIu64 " direct=%" PRIu64
                " from_buf=%" PRIu64 " dup_drop=%" PRIu64
                " max_occ=%" PRIu64 " overflow=%" PRIu64 "\n",
                rs.emitted_total, rs.emitted_direct, rs.emitted_from_buffer,
                rs.duplicates_dropped, rs.max_occupancy, rs.window_overflows);
    std::printf("Ordered FNV-1a 64 : ref=0x%016" PRIx64 " rx=0x%016" PRIx64 " [%s]\n",
                expected_checksum, ordered_stream.value(),
                stream_match ? "MATCH" : (cfg.recover ? "MISMATCH" : "UNRECOVERED DIFF"));
    std::printf("Order-Indep Dig.  : ref=0x%016" PRIx64 " rx=0x%016" PRIx64 " [%s]\n",
                tx_sum.ref_indep_digest, ordered_indep,
                indep_match ? "MATCH" : (cfg.recover ? "MISMATCH" : "UNRECOVERED DIFF"));
    std::printf("Result            : %s\n", ok ? "PASS" : "FAIL");
    return ok ? 0 : 1;
}
