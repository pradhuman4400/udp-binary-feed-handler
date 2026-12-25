#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

#include "batched_spsc.hpp"
#include "consistent_tick_generator.hpp"
#include "feed/ab_arbitrator.hpp"
#include "feed/checksum.hpp"
#include "feed/lob_adapter.hpp"
#include "feed/myalloc_memory.hpp"
#include "feed/protocol.hpp"
#include "feed/recovery_client.hpp"
#include "feed/recovery_server.hpp"
#include "feed/reorder_buffer.hpp"
#include "feed/socket.hpp"
#include "hdr_histogram.hpp"
#include "lob/flat_tick_book.hpp"
#include "platform.hpp"
#include "spsc_seq_ring_buffer.hpp"
#include "tick_generator.hpp"

namespace {

enum class GenMode : uint8_t {
    ConsistentL3 = 0,     // Exchange-consistent ITCH L3 (all 6 types, rejected=0, snapshot parity)
    ConsistentMatch = 1,  // Crossing order-entry flow (real FIFO trades, rejected=0, snapshot parity)
    Legacy = 2,           // Original 8-symbol TickGenerator (golden checksum 0xdf1d148553322a33)
};

enum class RingKind : uint8_t {
    SpscSeq = 0,  // Zero-copy per-slot sequence SPSC ring
    Batched = 1,  // Coherency-amortized batched SPSC ring
};

enum class MapKind : uint8_t {
    Swiss = 0,   // SSE2 16-wide SIMD open-addressing map
    Open = 1,    // Tombstone-free linear-probing map
    Direct = 2,  // Direct-indexed array (dense sequential OrderIds)
};

const char* gen_mode_name(GenMode m) noexcept {
    switch (m) {
        case GenMode::ConsistentL3: return "consistent-l3";
        case GenMode::ConsistentMatch: return "consistent-match";
        case GenMode::Legacy: return "legacy";
    }
    return "unknown";
}

const char* ring_kind_name(RingKind r) noexcept {
    return (r == RingKind::SpscSeq) ? "spsc-seq" : "batched";
}

const char* map_kind_name(MapKind m) noexcept {
    switch (m) {
        case MapKind::Swiss: return "swiss";
        case MapKind::Open: return "open";
        case MapKind::Direct: return "direct";
    }
    return "unknown";
}

struct Config {
    uint64_t messages = 50000;
    uint16_t msgs_per_packet = 10;
    uint64_t seed = 0xC0FFEE42ULL;
    GenMode mode = GenMode::ConsistentL3;
    RingKind ring = RingKind::SpscSeq;
    MapKind map = MapKind::Swiss;
    std::size_t max_live_orders = 32768;
    uint64_t busy_spin_iters = 2000;
    bool hot_checksum = true;
    uint16_t target_locate = 1;  // 1 = AAPL, 0 = all symbols
    bool multicast = false;
    std::string group_a = "239.255.10.1";
    std::string group_b = "239.255.10.2";
    std::string mcast_iface = "127.0.0.1";
    uint16_t port_a = 0;
    uint16_t port_b = 0;
    bool ab = true;
    uint64_t recovery_grace_ms = 2;
    uint64_t drop_a = 200;
    uint64_t drop_b = 400;
    uint64_t dup_every = 100;
    uint64_t reorder_every = 80;
    uint64_t heartbeat_every = 500;
    std::size_t batch_size = 32;
    int busy_poll_us = 0;
    std::string session = "ITCHSTACK1";
};

bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (!s || *s == '\0') return false;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 0);
    if (end == s || *end != '\0') return false;
    out = static_cast<uint64_t>(v);
    return true;
}

void print_usage(const char* prog) {
    std::printf(
        "Usage: %s [options]\n"
        "  --mode M               consistent | match | legacy (default: consistent)\n"
        "  --ring R               spsc-seq | batched (default: spsc-seq)\n"
        "  --map M                swiss | open | direct (default: swiss)\n"
        "  --max-live-orders L    Cache-tight live-order capacity for book & adapter (default: 32768)\n"
        "  --busy-spin-iters N    Adaptive non-blocking spin iterations before Poller::wait (default: 2000)\n"
        "  --no-hot-checksum      Skip FNV-1a stream hashing on feed-handler thread\n"
        "  --messages N           Total ITCH messages to replay (default: 50000)\n"
        "  --msgs-per-packet K    Max messages per UDP packet (default: 10)\n"
        "  --locate L             Target stock_locate for book (1=AAPL, 0=all; default: 1)\n"
        "  --multicast            Use UDP multicast (TTL=1, loop=1)\n"
        "  --no-ab                Single feed leg only\n"
        "  --batch-size B         Max datagrams per recv_batch/recvmmsg call (1..64, default: 32)\n"
        "  --busy-poll-us U       Request Linux SO_BUSY_POLL microseconds (default: 0 = off)\n"
        "  --drop-a D             Drop every D-th packet on Feed A (default: 200)\n"
        "  --drop-b D             Drop every D-th packet on Feed B (default: 400)\n"
        "  --dup-every U          Duplicate every U-th packet (default: 100)\n"
        "  --reorder-every R      Swap every R-th adjacent packet pair (default: 80)\n"
        "  --recovery-grace-ms G  A/B grace delay before TCP request (default: 2)\n",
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
        } else if (arg == "--mode") {
            const char* v = need("--mode");
            if (!v) return false;
            const std::string_view m(v);
            if (m == "consistent") cfg.mode = GenMode::ConsistentL3;
            else if (m == "match") cfg.mode = GenMode::ConsistentMatch;
            else if (m == "legacy") cfg.mode = GenMode::Legacy;
            else {
                std::fprintf(stderr, "Unknown --mode '%s'\n", v);
                return false;
            }
        } else if (arg == "--ring") {
            const char* v = need("--ring");
            if (!v) return false;
            const std::string_view r(v);
            if (r == "spsc-seq") cfg.ring = RingKind::SpscSeq;
            else if (r == "batched") cfg.ring = RingKind::Batched;
            else {
                std::fprintf(stderr, "Unknown --ring '%s'\n", v);
                return false;
            }
        } else if (arg == "--map") {
            const char* v = need("--map");
            if (!v) return false;
            const std::string_view m(v);
            if (m == "swiss") cfg.map = MapKind::Swiss;
            else if (m == "open") cfg.map = MapKind::Open;
            else if (m == "direct") cfg.map = MapKind::Direct;
            else {
                std::fprintf(stderr, "Unknown --map '%s'\n", v);
                return false;
            }
        } else if (arg == "--max-live-orders") {
            const char* v = need("--max-live-orders");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp < 64) return false;
            cfg.max_live_orders = static_cast<std::size_t>(tmp);
        } else if (arg == "--busy-spin-iters") {
            const char* v = need("--busy-spin-iters");
            if (!v || !parse_u64(v, cfg.busy_spin_iters)) return false;
        } else if (arg == "--no-hot-checksum") {
            cfg.hot_checksum = false;
        } else if (arg == "--messages") {
            const char* v = need("--messages");
            if (!v || !parse_u64(v, cfg.messages) || cfg.messages == 0) return false;
        } else if (arg == "--msgs-per-packet") {
            const char* v = need("--msgs-per-packet");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > 90) return false;
            cfg.msgs_per_packet = static_cast<uint16_t>(tmp);
        } else if (arg == "--locate") {
            const char* v = need("--locate");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.target_locate = static_cast<uint16_t>(tmp);
        } else if (arg == "--multicast") {
            cfg.multicast = true;
        } else if (arg == "--no-ab") {
            cfg.ab = false;
        } else if (arg == "--batch-size") {
            const char* v = need("--batch-size");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > feed::net::UdpSocket::kMaxBatchSize) {
                return false;
            }
            cfg.batch_size = static_cast<std::size_t>(tmp);
        } else if (arg == "--busy-poll-us") {
            const char* v = need("--busy-poll-us");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 1000000) return false;
            cfg.busy_poll_us = static_cast<int>(tmp);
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
        } else if (arg == "--recovery-grace-ms") {
            const char* v = need("--recovery-grace-ms");
            if (!v || !parse_u64(v, cfg.recovery_grace_ms)) return false;
        } else {
            std::fprintf(stderr, "Unknown option: %.*s\n",
                         static_cast<int>(arg.size()), arg.data());
            return false;
        }
    }
    if (cfg.multicast) {
        if (cfg.port_a == 0) cfg.port_a = 32001;
        if (cfg.port_b == 0) cfg.port_b = 32002;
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
    uint64_t ref_trades{0};
    uint64_t ref_traded_qty{0};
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

constexpr std::size_t kRingCapacity = 16384;
constexpr std::size_t kReorderWindow = 32768;
constexpr std::size_t kBookTicks = 65536;
constexpr lob::Price  kBookBasePrice = 0;  // Covers $0.00..$655.35 in cents.
constexpr std::size_t kDatagramStride = 2048;

constexpr uint64_t kShutdownSeq = std::numeric_limits<uint64_t>::max();
// Bit 63 marks messages delivered via ReorderBuffer drain or TCP recovery so the
// engine thread separates steady-state wire->book latency from recovery bursts.
constexpr uint64_t kRecoveredFlagBit = uint64_t{1} << 63;

using SeqRing = lfq::SpscSeqRingBuffer<lob::WireOrderMsg, kRingCapacity>;
using BatchedRing = lfq::BatchedSpscRingBuffer<lob::WireOrderMsg, kRingCapacity, 64>;
using LatencyHist = lfq::HdrHistogram<6, 36>;  // ~18.5 KiB L1D-resident, <=1.56% rel err

struct ParityResult {
    bool ok{true};
    std::string reason{};
};

ParityResult compare_snapshots(const feed::sim::RefBookSnapshot& ref,
                               const lob::BookSnapshot& actual) {
    if (ref.total_orders != actual.total_orders) {
        return {false, "total_orders mismatch"};
    }
    if (ref.bid_total_qty != actual.bid_total_qty || ref.ask_total_qty != actual.ask_total_qty) {
        return {false, "side total_qty mismatch"};
    }
    auto check_levels = [&](const std::vector<feed::sim::RefLevel>& rlvls,
                            const std::vector<lob::LevelSnapshot>& alvls,
                            const char* side_name) -> ParityResult {
        if (rlvls.size() != alvls.size()) {
            return {false, std::string(side_name) + " level count mismatch"};
        }
        for (std::size_t i = 0; i < rlvls.size(); ++i) {
            if (rlvls[i].price_ticks != alvls[i].price ||
                rlvls[i].total_qty != alvls[i].total_qty ||
                rlvls[i].orders.size() != alvls[i].orders.size()) {
                return {false, std::string(side_name) + " level summary mismatch"};
            }
            for (std::size_t j = 0; j < rlvls[i].orders.size(); ++j) {
                const auto& ro = rlvls[i].orders[j];
                const auto& ao = alvls[i].orders[j];
                const lob::Side expected_side =
                    (ro.side == feed::Side::Buy) ? lob::Side::Buy : lob::Side::Sell;
                if (ro.order_id != ao.id || ro.price_ticks != ao.price ||
                    ro.qty != ao.qty || expected_side != ao.side) {
                    return {false, std::string(side_name) + " FIFO order mismatch"};
                }
            }
        }
        return {true, {}};
    };
    if (auto r = check_levels(ref.bids, actual.bids, "BID"); !r.ok) return r;
    if (auto r = check_levels(ref.asks, actual.asks, "ASK"); !r.ok) return r;
    return {true, {}};
}

void print_latency_row(const char* label, const LatencyHist& h, double ghz) {
    if (h.count() == 0) {
        std::printf("%-24s: (0 samples)\n", label);
        return;
    }
    const uint64_t p50 = h.percentile(0.50);
    const uint64_t p99 = h.percentile(0.99);
    const uint64_t p999 = h.percentile(0.999);
    std::printf("%-24s: n=%" PRIu64 " | mean=%.1f ns | p50=%" PRIu64 " cyc (%.1f ns) | p99=%" PRIu64
                " cyc (%.1f ns) | p99.9=%" PRIu64 " cyc (%.1f ns) | max=%" PRIu64 " cyc (%.1f ns)\n",
                label, h.count(), h.mean() / ghz,
                p50, static_cast<double>(p50) / ghz,
                p99, static_cast<double>(p99) / ghz,
                p999, static_cast<double>(p999) / ghz,
                h.max(), static_cast<double>(h.max()) / ghz);
}

template <typename RingT, typename MapT>
int run_pipeline(const Config& cfg, double tsc_ghz, int feed_core, int engine_core) {
    using OrderBook = lob::FlatTickOrderBook<kBookTicks, MapT>;
    constexpr bool kIsSeqRing = std::is_same_v<RingT, SeqRing>;
    constexpr bool kIsDirectMap = std::is_same_v<MapT, lob::DirectOrderIndex>;

    // DirectOrderIndex requires dense IDs in [1, max_id]; Swiss/Open size tightly to live orders.
    const std::size_t book_capacity = kIsDirectMap
        ? static_cast<std::size_t>(cfg.messages * 2 + 64)
        : cfg.max_live_orders;

    const auto session = feed::wire::make_session(cfg.session);

    // Allocate core pipeline objects through custom-memory-allocator (myalloc).
    auto reorder = feed::mem::make_myalloc_unique<feed::ReorderBuffer<kReorderWindow>>(uint64_t{1});
    auto ring = feed::mem::make_myalloc_unique<RingT>();
    auto book = feed::mem::make_myalloc_unique<OrderBook>(kBookBasePrice, book_capacity);
    auto adapter = feed::mem::make_myalloc_unique<feed::integration::ItchToLobAdapter>(
        cfg.max_live_orders, cfg.target_locate, 100u, kBookBasePrice);
    book->prefault();

    feed::recovery::ReplayStore replay_store(static_cast<std::size_t>(cfg.messages));
    feed::recovery::TcpRecoveryServer tcp_server(replay_store, session);
    if (!tcp_server.start("127.0.0.1", 0)) {
        std::fprintf(stderr, "Failed to start TCP recovery server\n");
        return 1;
    }

    constexpr int kSockBuf = 8 * 1024 * 1024;
    feed::net::UdpSocket rx_a;
    feed::net::UdpSocket rx_b;
    const std::string_view bind_ip = cfg.multicast ? "0.0.0.0" : "127.0.0.1";
    if (!rx_a.open_receiver(bind_ip, cfg.port_a, true, true, kSockBuf)) {
        std::fprintf(stderr, "Failed to bind Feed A (%d)\n", rx_a.last_error());
        return 1;
    }
    if (cfg.multicast && !rx_a.join_multicast(cfg.group_a, cfg.mcast_iface)) {
        std::fprintf(stderr, "Feed A multicast join failed (%d)\n", rx_a.last_error());
        return 1;
    }
    bool busy_poll_active = false;
    if (cfg.busy_poll_us > 0) {
        busy_poll_active = rx_a.set_busy_poll(cfg.busy_poll_us);
    }

    if (cfg.ab) {
        if (!rx_b.open_receiver(bind_ip, cfg.port_b, true, true, kSockBuf)) {
            std::fprintf(stderr, "Failed to bind Feed B (%d)\n", rx_b.last_error());
            return 1;
        }
        if (cfg.multicast && !rx_b.join_multicast(cfg.group_b, cfg.mcast_iface)) {
            std::fprintf(stderr, "Feed B multicast join failed (%d)\n", rx_b.last_error());
            return 1;
        }
        if (cfg.busy_poll_us > 0) {
            (void)rx_b.set_busy_poll(cfg.busy_poll_us);
        }
    }

    auto setup_tx = [&](feed::net::UdpSocket& s, std::string_view dest, uint16_t port) -> bool {
        if (!s.open_sender(false, kSockBuf)) return false;
        if (cfg.multicast &&
            (!s.set_multicast_iface(cfg.mcast_iface) ||
             !s.set_multicast_ttl(1) ||
             !s.set_multicast_loop(true))) {
            return false;
        }
        return s.connect_peer(dest, port);
    };

    feed::net::UdpSocket tx_a;
    feed::net::UdpSocket tx_b;
    const std::string_view dest_a = cfg.multicast ? std::string_view(cfg.group_a) : "127.0.0.1";
    const std::string_view dest_b = cfg.multicast ? std::string_view(cfg.group_b) : "127.0.0.1";
    const uint16_t port_a = cfg.multicast ? cfg.port_a : rx_a.bound_port();
    const uint16_t port_b = cfg.multicast ? cfg.port_b : rx_b.bound_port();
    if (!setup_tx(tx_a, dest_a, port_a) || (cfg.ab && !setup_tx(tx_b, dest_b, port_b))) {
        std::fprintf(stderr, "Failed to open sender sockets\n");
        return 1;
    }

    feed::net::Poller poller;
    if (!poller.valid() || !poller.add(rx_a.raw_handle(), feed::net::kPollReadable, kTagFeedA)) {
        std::fprintf(stderr, "Failed to add Feed A to Poller\n");
        return 1;
    }
    if (cfg.ab && !poller.add(rx_b.raw_handle(), feed::net::kPollReadable, kTagFeedB)) {
        std::fprintf(stderr, "Failed to add Feed B to Poller\n");
        return 1;
    }

    auto now_ms = []() noexcept -> uint64_t {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
    };
    feed::recovery::TcpRecoveryClient tcp_client(session);
    if (!tcp_client.connect("127.0.0.1", tcp_server.bound_port(), now_ms())) {
        std::fprintf(stderr, "Failed to connect TCP recovery client\n");
        return 1;
    }
    uint32_t tcp_reg_events = tcp_client.desired_poll_events();
    std::uintptr_t tcp_reg_handle = tcp_client.raw_handle();
    uint64_t tcp_reg_gen = tcp_client.socket_generation();
    if (!poller.add(tcp_reg_handle, tcp_reg_events, kTagTcp)) {
        std::fprintf(stderr, "Failed to add TCP socket to Poller\n");
        return 1;
    }

    // Matching-engine thread pinned to distinct physical core.
    lob::CountingSink exec_sink;
    uint64_t lob_cmds_processed = 0;
    bool engine_pinned = false;
    LatencyHist steady_wire_to_book_hist;
    LatencyHist recovered_ring_to_book_hist;

    std::thread engine_thread([&]() {
        engine_pinned = lfq::pin_current_thread(engine_core);
        if constexpr (kIsSeqRing) {
            while (true) {
                const lob::WireOrderMsg* slot = nullptr;
                while ((slot = ring->try_peek()) == nullptr) {
                    lfq::cpu_relax();
                }
                if (slot->seq == kShutdownSeq) [[unlikely]] {
                    ring->consume();
                    break;
                }
                const uint64_t seq = slot->seq;
                const uint64_t enq_tsc = slot->enqueue_tsc;
                book->process(slot->cmd, exec_sink);
                ring->consume();
                const uint64_t done_tsc = lfq::rdtsc_end();
                if (done_tsc >= enq_tsc) {
                    if ((seq & kRecoveredFlagBit) != 0) {
                        recovered_ring_to_book_hist.record(done_tsc - enq_tsc);
                    } else {
                        steady_wire_to_book_hist.record(done_tsc - enq_tsc);
                    }
                }
                ++lob_cmds_processed;
            }
        } else {
            lob::WireOrderMsg msg{};
            while (true) {
                ring->pop_spin(msg);
                if (msg.seq == kShutdownSeq) [[unlikely]] {
                    ring->flush_consumer();
                    break;
                }
                book->process(msg.cmd, exec_sink);
                const uint64_t done_tsc = lfq::rdtsc_end();
                if (done_tsc >= msg.enqueue_tsc) {
                    if ((msg.seq & kRecoveredFlagBit) != 0) {
                        recovered_ring_to_book_hist.record(done_tsc - msg.enqueue_tsc);
                    } else {
                        steady_wire_to_book_hist.record(done_tsc - msg.enqueue_tsc);
                    }
                }
                ++lob_cmds_processed;
            }
        }
    });

    // TCP recovery server thread.
    std::atomic<bool> stop_server{false};
    std::thread server_thread([&]() {
        while (!stop_server.load(std::memory_order_acquire)) {
            tcp_server.poll_once(2);
        }
    });

    // Publisher / multicast broadcaster thread.
    TxSummary tx_sum;
    feed::sim::RefBookSnapshot ref_snapshot{};
    std::atomic<bool> tx_done{false};
    const auto wall_start = std::chrono::steady_clock::now();

    std::thread pub_thread([&]() {
        feed::wire::PacketBuilder builder(session);
        feed::Fnv1a64 ref_stream;
        uint64_t next_seq = 1;
        StoredPacket delayed{};
        bool has_delayed = false;

        auto emit_pkt = [&](const StoredPacket& pkt, uint64_t pkt_idx) {
            if (cfg.drop_a > 0 && (pkt_idx % cfg.drop_a) == 0) {
                ++tx_sum.drop_a;
            } else if (tx_a.send(pkt.bytes.data(), pkt.len).status == feed::net::IoStatus::Ok) {
                ++tx_sum.sent_a;
                if (cfg.dup_every > 0 && (pkt_idx % cfg.dup_every) == 0) {
                    (void)tx_a.send(pkt.bytes.data(), pkt.len);
                    ++tx_sum.sent_a;
                }
            } else {
                ++tx_sum.send_errors;
            }
            if (cfg.ab) {
                if (cfg.drop_b > 0 && (pkt_idx % cfg.drop_b) == 0) {
                    ++tx_sum.drop_b;
                } else if (tx_b.send(pkt.bytes.data(), pkt.len).status == feed::net::IoStatus::Ok) {
                    ++tx_sum.sent_b;
                    if (cfg.dup_every > 0 && (pkt_idx % cfg.dup_every) == 0) {
                        (void)tx_b.send(pkt.bytes.data(), pkt.len);
                        ++tx_sum.sent_b;
                    }
                } else {
                    ++tx_sum.send_errors;
                }
            }
        };

        auto pump_stream = [&](auto& gen) {
            while (gen.has_next()) {
                builder.reset(next_seq);
                uint16_t packed = 0;
                while (packed < cfg.msgs_per_packet && gen.has_next()) {
                    const feed::OrderCommand cmd = gen.next();
                    if (!builder.can_append(cmd.kind) || !builder.append(cmd)) {
                        break;
                    }
                    (void)replay_store.record_command(cmd);
                    ref_stream.update_command(cmd);
                    ++packed;
                    ++next_seq;
                    ++tx_sum.msgs_built;
                }
                const std::size_t len = builder.finalize();
                ++tx_sum.data_packets;

                StoredPacket cur{};
                std::memcpy(cur.bytes.data(), builder.data(), len);
                cur.len = len;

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
                    if (cfg.ab) (void)tx_b.send(builder.data(), hb_len);
                }
            }
        };

        if (cfg.mode == GenMode::Legacy) {
            feed::sim::TickGenerator gen(cfg.messages, cfg.seed);
            pump_stream(gen);
        } else {
            const auto cmode = (cfg.mode == GenMode::ConsistentMatch)
                ? feed::sim::ConsistentMode::CrossingMatch
                : feed::sim::ConsistentMode::ExchangeL3;
            feed::sim::ConsistentTickGenerator gen(
                cfg.messages, cmode, cfg.seed,
                cfg.target_locate == 0 ? uint16_t{1} : cfg.target_locate, "AAPL");
            pump_stream(gen);
            ref_snapshot = gen.reference_book().snapshot();
            tx_sum.ref_trades = gen.reference_book().trade_count();
            tx_sum.ref_traded_qty = gen.reference_book().traded_qty();
        }

        if (has_delayed) {
            emit_pkt(delayed, tx_sum.data_packets);
        }
        const std::size_t eos_len = builder.finalize_end_of_session(next_seq);
        for (int i = 0; i < 3; ++i) {
            (void)tx_a.send(builder.data(), eos_len);
            if (cfg.ab) (void)tx_b.send(builder.data(), eos_len);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        tx_sum.ref_stream_checksum = ref_stream.value();
        tx_done.store(true, std::memory_order_release);
    });

    // Feed-handler loop pinned to its own distinct physical core.
    const bool feed_pinned = lfq::pin_current_thread(feed_core);
    feed::AbArbitrator arb(1);
    feed::Fnv1a64 ordered_stream;
    uint64_t ordered_count = 0;
    uint64_t lob_cmds_pushed = 0;
    uint64_t batch_calls = 0;
    uint64_t batch_datagrams = 0;
    uint64_t current_wire_rx_tsc = 0;
    bool current_from_recovery = false;

    auto rx_slab = feed::mem::MyAllocBuffer<std::byte>(
        feed::net::UdpSocket::kMaxBatchSize * kDatagramStride);
    std::array<std::size_t, feed::net::UdpSocket::kMaxBatchSize> rx_lens{};
    std::array<feed::net::ReadyEvent, 4> ready{};

    auto flush_ring = [&]() noexcept {
        if constexpr (!kIsSeqRing) {
            ring->flush_producer();
        }
    };

    auto push_to_book = [&](const lob::OrderCommand& lcmd) noexcept {
        const uint64_t raw_seq = lob_cmds_pushed + 1;
        const uint64_t tagged_seq = current_from_recovery ? (raw_seq | kRecoveredFlagBit) : raw_seq;
        const uint64_t ts = current_from_recovery ? lfq::rdtsc_start() : current_wire_rx_tsc;
        if constexpr (kIsSeqRing) {
            lob::WireOrderMsg* slot = nullptr;
            while ((slot = ring->try_reserve()) == nullptr) {
                lfq::cpu_relax();
            }
            slot->cmd = lcmd;
            slot->seq = tagged_seq;
            slot->enqueue_tsc = ts;
            ring->commit();
        } else {
            lob::WireOrderMsg msg{};
            msg.cmd = lcmd;
            msg.seq = tagged_seq;
            msg.enqueue_tsc = ts;
            ring->push_spin(msg);
        }
        ++lob_cmds_pushed;
    };

    auto emit_ordered = [&](const feed::OrderCommand& cmd) noexcept {
        // Publish into SPSC ring FIRST so the engine core wakes before checksum hashing.
        adapter->translate(cmd, push_to_book);
        if (cfg.hot_checksum) {
            ordered_stream.update_command(cmd);
        }
        ++ordered_count;
    };

    auto submit_cmd = [&](const feed::OrderCommand& cmd) noexcept {
        const bool was_empty = reorder->empty();
        const bool is_direct = (cmd.seq_num == reorder->next_deliver_seq()) && was_empty;
        const bool saved_recovery = current_from_recovery;
        if (!is_direct) {
            current_from_recovery = true;
        }
        (void)reorder->submit(cmd, emit_ordered);
        current_from_recovery = saved_recovery;
    };

    auto first_gap_seen = std::chrono::steady_clock::now();
    bool gap_timer_armed = false;

    auto sync_tcp = [&]() {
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
        if (want == 0 && tcp_reg_events != 0) {
            (void)poller.remove(tcp_reg_handle);
            tcp_reg_handle = feed::net::kInvalidSocketHandle;
            tcp_reg_gen = cur_gen;
            tcp_reg_events = 0;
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
        const uint64_t t_ms = now_ms();
        tcp_client.maintain(t_ms);
        const auto pending = arb.tracker().pending_gaps();
        if (pending.empty()) {
            gap_timer_armed = false;
            tcp_client.prune_unsent(pending);
            sync_tcp();
            return;
        }
        if (cfg.recovery_grace_ms > 0) {
            const auto now = std::chrono::steady_clock::now();
            if (!gap_timer_armed) {
                first_gap_seen = now;
                gap_timer_armed = true;
                sync_tcp();
                return;
            }
            if (std::chrono::duration_cast<std::chrono::milliseconds>(now - first_gap_seen)
                    .count() < static_cast<int64_t>(cfg.recovery_grace_ms)) {
                sync_tcp();
                return;
            }
        }
        tcp_client.prune_unsent(pending);
        for (const auto& g : pending) {
            (void)tcp_client.enqueue_gap(g);
        }
        tcp_client.flush_pending_requests(t_ms);
        sync_tcp();
    };

    auto drain_udp = [&](const feed::net::UdpSocket& sock, feed::FeedLeg leg) -> bool {
        bool any = false;
        while (true) {
            const auto br = sock.recv_batch(
                rx_slab.data(), kDatagramStride, cfg.batch_size, rx_lens);
            if (br.status != feed::net::IoStatus::Ok || br.count == 0) {
                break;
            }
            any = true;
            const uint64_t rx_tsc = lfq::rdtsc_start();
            ++batch_calls;
            batch_datagrams += br.count;
            current_from_recovery = false;
            current_wire_rx_tsc = rx_tsc;
            for (std::size_t i = 0; i < br.count; ++i) {
                (void)arb.process(leg, rx_slab.data() + i * kDatagramStride,
                                  rx_lens[i], submit_cmd);
            }
            flush_ring();
            if (br.count < cfg.batch_size) {
                break;
            }
        }
        return any;
    };

    auto dispatch_poll = [&](int timeout_ms) {
        flush_ring();
        const int n = poller.wait(ready, timeout_ms);
        for (int i = 0; i < n; ++i) {
            const auto& ev = ready[static_cast<std::size_t>(i)];
            if (ev.tag == kTagFeedA) {
                (void)drain_udp(rx_a, feed::FeedLeg::A);
            } else if (ev.tag == kTagFeedB) {
                (void)drain_udp(rx_b, feed::FeedLeg::B);
            } else if (ev.tag == kTagTcp) {
                current_from_recovery = true;
                tcp_client.poll_step(
                    ev.events,
                    [&](uint64_t seq, const std::byte* msg, std::size_t len) noexcept {
                        (void)arb.handler().process_recovered_message(seq, msg, len, submit_cmd);
                    },
                    now_ms());
                flush_ring();
                current_from_recovery = false;
            }
        }
        return n > 0;
    };

    auto idle_since = std::chrono::steady_clock::now();
    bool idle_armed = false;
    uint64_t spin = 0;
    const auto hard_deadline = wall_start + std::chrono::seconds(15);

    while (std::chrono::steady_clock::now() < hard_deadline) {
        bool did_work = false;
        if (drain_udp(rx_a, feed::FeedLeg::A)) did_work = true;
        if (cfg.ab && drain_udp(rx_b, feed::FeedLeg::B)) did_work = true;

        // Avoid starving TcpRecoveryServer / publisher on low-core hosts while gaps are open.
        const bool recovering = tcp_client.busy() || arb.tracker().has_gaps();
        if (did_work) {
            spin = 0;
            idle_armed = false;
        } else if (!recovering && cfg.busy_spin_iters > 0 && spin < cfg.busy_spin_iters) {
            ++spin;
            lfq::cpu_relax();
        } else {
            if (dispatch_poll(1)) {
                idle_armed = false;
            }
            spin = 0;
        }
        schedule_recovery();

        if (tx_done.load(std::memory_order_acquire)) {
            if (ordered_count == tx_sum.msgs_built &&
                !arb.tracker().has_gaps() &&
                reorder->empty() &&
                !tcp_client.busy()) {
                break;
            }
            if (!idle_armed) {
                idle_since = std::chrono::steady_clock::now();
                idle_armed = true;
            } else if (std::chrono::steady_clock::now() - idle_since >
                       std::chrono::milliseconds(2000)) {
                break;
            }
        }
    }

    // Signal pinned matching-engine thread to drain and exit.
    lob::WireOrderMsg stop_msg{};
    stop_msg.seq = kShutdownSeq;
    ring->push_spin(stop_msg);
    flush_ring();

    pub_thread.join();
    engine_thread.join();
    stop_server.store(true, std::memory_order_release);
    server_thread.join();

    const auto wall_end = std::chrono::steady_clock::now();
    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(wall_end - wall_start).count();

    const auto inv = book->validate_invariants();
    const auto tob = book->top_of_book();
    const auto myalloc_stats = feed::mem::query_myalloc_stats();
    const int myalloc_verify = my_alloc_verify_heap();

    const auto& la = arb.stats(feed::FeedLeg::A);
    const auto& lb = arb.stats(feed::FeedLeg::B);
    const auto& cs = tcp_client.stats();
    const auto& as = adapter->stats();

    const bool stream_match = !cfg.hot_checksum ||
                              (ordered_stream.value() == tx_sum.ref_stream_checksum);
    ParityResult parity{true, {}};
    bool trades_match = true;
    bool zero_rejects_ok = true;
    if (cfg.mode != GenMode::Legacy) {
        parity = compare_snapshots(ref_snapshot, book->snapshot());
        zero_rejects_ok = (exec_sink.rejected == 0) &&
                          (as.untracked_refs == 0) &&
                          (as.table_full == 0);
        if (cfg.mode == GenMode::ConsistentMatch) {
            trades_match = (exec_sink.trades == tx_sum.ref_trades) &&
                           (exec_sink.traded_qty == tx_sum.ref_traded_qty);
        }
    }

    const bool ok = stream_match &&
                    (ordered_count == tx_sum.msgs_built) &&
                    (lob_cmds_processed == lob_cmds_pushed) &&
                    !arb.tracker().has_gaps() &&
                    reorder->empty() &&
                    inv.ok &&
                    parity.ok &&
                    trades_match &&
                    zero_rejects_ok &&
                    (myalloc_verify == 0);

    const double avg_batch = batch_calls > 0
        ? static_cast<double>(batch_datagrams) / static_cast<double>(batch_calls)
        : 0.0;

    std::printf("=== End-to-End 4-Repo Trading Pipeline Report ===\n");
    std::printf("Mode / Stack      : mode=%s | ring=%s | map=%s | live_cap=%zu | spin=%" PRIu64 " | csum=%s\n",
                gen_mode_name(cfg.mode), ring_kind_name(cfg.ring), map_kind_name(cfg.map),
                cfg.max_live_orders, cfg.busy_spin_iters, cfg.hot_checksum ? "post-commit" : "off");
    std::printf("Transport         : %s | Poller=%s | Batch=%s (size=%zu, avg=%.2f) | SO_BUSY_POLL=%s\n",
                cfg.multicast ? "UDP Multicast" : "UDP Loopback Unicast",
                feed::net::Poller::backend_name(),
                feed::net::UdpSocket::recv_batch_backend_name(),
                cfg.batch_size, avg_batch,
                cfg.busy_poll_us == 0 ? "off" : (busy_poll_active ? "enabled" : "unsupported"));
    std::printf("Core Pinning      : feed_core=%d (%s) | engine_core=%d (%s) | TSC=%.3f GHz\n",
                feed_core, feed_pinned ? "pinned" : "unpinned",
                engine_core, engine_pinned ? "pinned" : "unpinned", tsc_ghz);
    std::printf("Elapsed           : %.3f ms (%" PRIu64 " ITCH msgs, %" PRIu64 " LOB cmds)\n",
                elapsed_ms, ordered_count, lob_cmds_processed);
    std::printf("Arbitration       : A(wins=%" PRIu64 " dup=%" PRIu64 " fill=%" PRIu64 ")",
                la.wins, la.duplicates, la.gap_fills);
    if (cfg.ab) {
        std::printf(" | B(wins=%" PRIu64 " dup=%" PRIu64 " fill=%" PRIu64 ")",
                    lb.wins, lb.duplicates, lb.gap_fills);
    }
    std::printf(" | TCP(req=%" PRIu64 " recov=%" PRIu64 " max_if=%" PRIu64 " err=%" PRIu64 " reconn=%" PRIu64 ")\n",
                cs.requests_sent, cs.messages_recovered, cs.max_in_flight_seen,
                cs.replays_errored, cs.reconnect_attempts);
    if (cfg.hot_checksum) {
        std::printf("Ordered FNV-1a 64 : ref=0x%016" PRIx64 " rx=0x%016" PRIx64 " [%s]\n",
                    tx_sum.ref_stream_checksum, ordered_stream.value(),
                    stream_match ? "MATCH" : "MISMATCH");
    } else {
        std::printf("Ordered FNV-1a 64 : [SKIPPED (--no-hot-checksum)]\n");
    }
    std::printf("Adapter           : adds=%" PRIu64 " cancels=%" PRIu64 " mods=%" PRIu64
                " replaces=%" PRIu64 " execs=%" PRIu64 " prints=%" PRIu64
                " filtered=%" PRIu64 " untracked=%" PRIu64 " full=%" PRIu64 "\n",
                as.adds_emitted, as.cancels_emitted, as.modifies_emitted,
                as.replaces_emitted, as.executes_emitted, as.trade_prints,
                as.itch_filtered_out, as.untracked_refs, as.table_full);
    std::printf("FlatTickOrderBook : accepted=%" PRIu64 " cancelled=%" PRIu64
                " modified=%" PRIu64 " trades=%" PRIu64 " traded_qty=%" PRIu64
                " rejected=%" PRIu64 " active=%zu | invariants=[%s]\n",
                exec_sink.accepted, exec_sink.cancelled, exec_sink.modified,
                exec_sink.trades, exec_sink.traded_qty, exec_sink.rejected,
                book->active_orders(), inv.ok ? "PASS" : "FAIL");
    if (!inv.ok) {
        std::printf("  Invariant err   : %s\n", inv.message.c_str());
    }
    if (cfg.mode != GenMode::Legacy) {
        std::printf("Ref Book Parity   : snapshot=[%s]", parity.ok ? "MATCH" : "MISMATCH");
        if (!parity.ok) std::printf(" (%s)", parity.reason.c_str());
        if (cfg.mode == GenMode::ConsistentMatch) {
            std::printf(" | trades ref=%" PRIu64 "/%" PRIu64 " actual=%" PRIu64 "/%" PRIu64 " [%s]",
                        tx_sum.ref_trades, tx_sum.ref_traded_qty,
                        exec_sink.trades, exec_sink.traded_qty,
                        trades_match ? "MATCH" : "MISMATCH");
        }
        std::printf("\n");
    }
    std::printf("Top of Book       : bid=%s%" PRId64 " (%" PRIu64 ") | ask=%s%" PRId64 " (%" PRIu64 ")\n",
                tob.has_bid ? "" : "none(", tob.has_bid ? tob.best_bid : 0, tob.bid_qty,
                tob.has_ask ? "" : "none(", tob.has_ask ? tob.best_ask : 0, tob.ask_qty);
    print_latency_row("Steady Wire->Book", steady_wire_to_book_hist, tsc_ghz);
    print_latency_row("Recov/Buf Ring->Book", recovered_ring_to_book_hist, tsc_ghz);
    std::printf("OrderMap Memory   : book=%zu B | adapter=%zu B | hdr_hist=%zu B\n",
                book->order_map_memory_bytes(), adapter->map_memory_bytes(),
                LatencyHist::memory_bytes());
    std::printf("myalloc Telemetry : allocs=%" PRIu64 " frees=%" PRIu64
                " direct_mmap=%" PRIu64 " os_mapped=%" PRIu64 " B peak=%" PRIu64
                " B | verify_heap=[%s]\n",
                myalloc_stats.total_alloc_calls, myalloc_stats.total_free_calls,
                myalloc_stats.direct_mmap_allocs, myalloc_stats.os_mapped_bytes,
                myalloc_stats.peak_os_mapped_bytes, myalloc_verify == 0 ? "PASS" : "FAIL");
    std::printf("Result            : %s\n", ok ? "PASS" : "FAIL");
    if (!ok) {
        std::printf("Failure flags     : stream_match=%d ordered=%" PRIu64 "/%" PRIu64
                    " lob=%" PRIu64 "/%" PRIu64 " has_gaps=%d reorder_empty=%d"
                    " inv=%d parity=%d trades=%d zero_rej=%d myalloc=%d\n",
                    stream_match ? 1 : 0, ordered_count, tx_sum.msgs_built,
                    lob_cmds_processed, lob_cmds_pushed,
                    arb.tracker().has_gaps() ? 1 : 0, reorder->empty() ? 1 : 0,
                    inv.ok ? 1 : 0, parity.ok ? 1 : 0, trades_match ? 1 : 0,
                    zero_rejects_ok ? 1 : 0, myalloc_verify);
    }
    return ok ? 0 : 1;
}

template <typename RingT>
int dispatch_map(const Config& cfg, double tsc_ghz, int feed_core, int engine_core) {
    switch (cfg.map) {
        case MapKind::Swiss:
            return run_pipeline<RingT, lob::SwissOrderMap>(cfg, tsc_ghz, feed_core, engine_core);
        case MapKind::Open:
            return run_pipeline<RingT, lob::OpenAddressingOrderMap>(cfg, tsc_ghz, feed_core, engine_core);
        case MapKind::Direct:
            return run_pipeline<RingT, lob::DirectOrderIndex>(cfg, tsc_ghz, feed_core, engine_core);
    }
    return 2;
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
        std::fprintf(stderr, "SocketRuntime init failed (%d)\n", runtime.error_code());
        return 1;
    }

    const double tsc_ghz = lfq::calibrate_tsc_ghz(40);
    const auto cores = lfq::select_distinct_physical_cores(2);
    const int feed_core = cores[0];
    const int engine_core = cores[1];

    if (cfg.ring == RingKind::SpscSeq) {
        return dispatch_map<SeqRing>(cfg, tsc_ghz, feed_core, engine_core);
    }
    return dispatch_map<BatchedRing>(cfg, tsc_ghz, feed_core, engine_core);
}
