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
#include <vector>

#include "feed/ab_arbitrator.hpp"
#include "feed/checksum.hpp"
#include "feed/lob_adapter.hpp"
#include "feed/myalloc_memory.hpp"
#include "feed/protocol.hpp"
#include "feed/recovery_client.hpp"
#include "feed/recovery_server.hpp"
#include "feed/reorder_buffer.hpp"
#include "feed/socket.hpp"
#include "lob/flat_tick_book.hpp"
#include "platform.hpp"
#include "shm_transport.hpp"
#include "spmc_broadcast.hpp"
#include "spsc_seq_ring_buffer.hpp"
#include "tick_generator.hpp"

namespace {

constexpr std::size_t kMaxSymbols = 8;
constexpr std::size_t kMaxShards = 4;
constexpr std::size_t kBookTicks = 65536;
constexpr std::size_t kShardRingCap = 4096;
constexpr std::size_t kFanoutCap = 4096;
constexpr std::size_t kShmCap = 1024;
constexpr uint64_t kShutdownSeq = std::numeric_limits<uint64_t>::max();

constexpr std::array<const char*, kMaxSymbols> kTickers = {
    "AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOG", "TSLA", "AMD"
};

struct Config {
    uint64_t messages = 40000;
    std::size_t symbols = 8;
    std::size_t shards = 4;
    uint16_t msgs_per_packet = 10;
    uint64_t seed = 0x51A0D500ULL;
    bool enable_fanout = true;
    bool enable_shm_ipc = true;
    bool enable_stp_check = true;
    uint64_t drop_a = 200;
    uint64_t drop_b = 400;
    uint64_t reorder_every = 80;
    uint64_t busy_spin_iters = 0;  // Safe default for CI/low-core hosts
};

bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (!s || *s == '\0') return false;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 0);
    if (end == s || *end != '\0') return false;
    out = static_cast<uint64_t>(v);
    return true;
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
        if (arg == "--messages") {
            const char* v = need("--messages");
            if (!v || !parse_u64(v, cfg.messages) || cfg.messages == 0) return false;
        } else if (arg == "--symbols") {
            const char* v = need("--symbols");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > kMaxSymbols) return false;
            cfg.symbols = static_cast<std::size_t>(tmp);
        } else if (arg == "--shards") {
            const char* v = need("--shards");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > kMaxShards) return false;
            cfg.shards = static_cast<std::size_t>(tmp);
        } else if (arg == "--no-fanout") {
            cfg.enable_fanout = false;
        } else if (arg == "--no-shm") {
            cfg.enable_shm_ipc = false;
        } else if (arg == "--no-stp") {
            cfg.enable_stp_check = false;
        } else if (arg == "--drop-a") {
            const char* v = need("--drop-a");
            if (!v || !parse_u64(v, cfg.drop_a)) return false;
        } else if (arg == "--drop-b") {
            const char* v = need("--drop-b");
            if (!v || !parse_u64(v, cfg.drop_b)) return false;
        } else if (arg == "--reorder-every") {
            const char* v = need("--reorder-every");
            if (!v || !parse_u64(v, cfg.reorder_every)) return false;
        } else if (arg == "--busy-spin-iters") {
            const char* v = need("--busy-spin-iters");
            if (!v || !parse_u64(v, cfg.busy_spin_iters)) return false;
        } else {
            std::fprintf(stderr, "Unknown option: %.*s\n", static_cast<int>(arg.size()), arg.data());
            return false;
        }
    }
    return true;
}

// Multi-symbol exchange-consistent ITCH generator across locate IDs [1..symbols].
struct MultiSymbolGenerator {
    struct LiveOrder {
        uint64_t ref;
        uint32_t qty;
        uint32_t price;
        feed::Side side;
    };
    std::vector<std::vector<LiveOrder>> live_by_sym;
    feed::sim::SplitMix64 rng;
    std::size_t symbols;
    uint64_t total;
    uint64_t generated{0};
    uint64_t next_ref{10000};
    uint64_t match_no{1};
    uint64_t ts_ns{34200'000'000'000ULL};

    MultiSymbolGenerator(uint64_t total_msgs, std::size_t num_symbols, uint64_t seed)
        : live_by_sym(num_symbols), rng(seed), symbols(num_symbols), total(total_msgs) {}

    [[nodiscard]] bool has_next() const noexcept { return generated < total; }

    [[nodiscard]] feed::OrderCommand next() noexcept {
        feed::OrderCommand cmd{};
        const uint64_t seq = generated + 1;
        cmd.seq_num = seq;
        cmd.timestamp_ns = ts_ns;
        ts_ns += 150 + (rng.next() % 500);
        if (seq == 1) {
            cmd.kind = feed::MsgKind::SystemEvent;
            cmd.event_code = 'O';
            ++generated;
            return cmd;
        }
        const std::size_t sym = static_cast<std::size_t>(rng.next() % symbols);
        const uint16_t locate = static_cast<uint16_t>(sym + 1);
        cmd.stock_locate = locate;
        auto& live = live_by_sym[sym];
        const uint32_t base_mid = 1500000u + static_cast<uint32_t>(sym * 25000u);
        const uint64_t roll = rng.next() % 100;

        if (live.size() < 24 || roll < 50) {
            const bool buy = (rng.next() & 1u) != 0;
            const uint32_t spread = static_cast<uint32_t>((1 + (rng.next() % 20)) * 100u);
            cmd.kind = feed::MsgKind::Add;
            cmd.stock = feed::make_stock(kTickers[sym]);
            cmd.side = buy ? feed::Side::Buy : feed::Side::Sell;
            cmd.order_ref = next_ref++;
            cmd.shares = static_cast<uint32_t>((1 + (rng.next() % 8)) * 100u);
            cmd.price = buy ? (base_mid - spread) : (base_mid + spread);
            live.push_back(LiveOrder{cmd.order_ref, cmd.shares, cmd.price, cmd.side});
        } else if (roll < 70) {
            const std::size_t idx = static_cast<std::size_t>(rng.next() % live.size());
            cmd.kind = feed::MsgKind::Cancel;
            cmd.order_ref = live[idx].ref;
            cmd.shares = (live[idx].qty > 100) ? 100u : 0u;  // 0 = full delete
            if (cmd.shares == 0 || cmd.shares >= live[idx].qty) {
                live[idx] = live.back();
                live.pop_back();
            } else {
                live[idx].qty -= cmd.shares;
            }
        } else if (roll < 85) {
            const std::size_t idx = static_cast<std::size_t>(rng.next() % live.size());
            cmd.kind = feed::MsgKind::Modify;
            cmd.order_ref = live[idx].ref;
            cmd.new_order_ref = next_ref++;
            cmd.shares = static_cast<uint32_t>((1 + (rng.next() % 6)) * 100u);
            cmd.price = live[idx].price;
            live[idx].ref = cmd.new_order_ref;
            live[idx].qty = cmd.shares;
        } else if (roll < 95) {
            const std::size_t idx = static_cast<std::size_t>(rng.next() % live.size());
            cmd.kind = feed::MsgKind::Execute;
            cmd.order_ref = live[idx].ref;
            cmd.shares = (live[idx].qty > 100) ? 100u : live[idx].qty;
            cmd.match_number = match_no++;
            if (cmd.shares >= live[idx].qty) {
                live[idx] = live.back();
                live.pop_back();
            } else {
                live[idx].qty -= cmd.shares;
            }
        } else {
            cmd.kind = feed::MsgKind::Trade;
            cmd.stock = feed::make_stock(kTickers[sym]);
            cmd.side = feed::Side::Buy;
            cmd.shares = 100;
            cmd.price = base_mid;
            cmd.match_number = match_no++;
        }
        ++generated;
        return cmd;
    }
};

struct ShardMsg {
    feed::OrderCommand cmd{};
};
static_assert(sizeof(ShardMsg) == 64);
static_assert(std::is_trivially_copyable_v<ShardMsg>);
static_assert(std::is_standard_layout_v<ShardMsg>);

// Runs a deterministic private-order-entry Self-Trade Prevention verification pass
// through FlatTickOrderBook (public ITCH anonymizes trader_id, so STP applies on OE path).
struct StpReport {
    bool ok{true};
    uint64_t stp_events{0};
    uint64_t trades{0};
};

StpReport verify_stp_policies() {
    StpReport rep{};
    auto run_case = [&](lob::StpPolicy policy,
                        uint64_t expected_active,
                        uint64_t expected_stp_reports) -> bool {
        lob::FlatTickOrderBook<1024, lob::SwissOrderMap> book(100, 64);
        struct Sink {
            uint64_t trades{0};
            uint64_t stp{0};
            void operator()(const lob::ExecReport& r) noexcept {
                if (r.exec_type == lob::ExecType::Trade) ++trades;
                if ((r.reserved & lob::kExecFlagStp) != 0) ++stp;
            }
        } sink;

        lob::OrderCommand maker{};
        maker.order_id = 1;
        maker.price = 150;
        maker.qty = 100;
        maker.trader_id = 42;
        maker.cmd_type = lob::CmdType::Add;
        maker.side = lob::Side::Sell;
        maker.stp = policy;
        book.process(maker, sink);

        lob::OrderCommand aggressor{};
        aggressor.order_id = 2;
        aggressor.price = 150;
        aggressor.qty = 100;
        aggressor.trader_id = 42;  // Same trader -> must trigger STP, zero trade
        aggressor.cmd_type = lob::CmdType::Add;
        aggressor.side = lob::Side::Buy;
        aggressor.stp = policy;
        book.process(aggressor, sink);

        rep.stp_events += sink.stp;
        rep.trades += sink.trades;
        const auto inv = book.validate_invariants();
        return inv.ok && sink.trades == 0 && sink.stp == expected_stp_reports &&
               book.active_orders() == expected_active;
    };

    const bool c1 = run_case(lob::StpPolicy::CancelResting, 1, 1);    // maker gone, aggressor rests
    const bool c2 = run_case(lob::StpPolicy::CancelAggressor, 1, 1);  // aggressor gone, maker stays
    const bool c3 = run_case(lob::StpPolicy::CancelBoth, 0, 2);       // both cancelled
    rep.ok = c1 && c2 && c3 && (rep.trades == 0);
    return rep;
}

// Verifies cross-process-ready offset-free SharedMemoryRegion + ShmSpscRingBuffer.
struct ShmReport {
    bool ok{true};
    uint64_t messages{0};
    uint64_t checksum{0};
};

ShmReport run_shm_ipc_roundtrip(const std::vector<feed::OrderCommand>& sample) {
    ShmReport rep{};
    using ShmRing = lfq::ShmSpscRingBuffer<feed::OrderCommand, kShmCap>;
    const std::string name = "udp_feed_shm_" + std::to_string(
        std::chrono::steady_clock::now().time_since_epoch().count() & 0xFFFFFF);

    try {
        auto owner = lfq::SharedMemoryRegion<ShmRing>::create(name, /*try_lock_pages=*/false);
        auto peer = lfq::SharedMemoryRegion<ShmRing>::open(name);
        if (!peer.get()->validate_peer()) {
            rep.ok = false;
            return rep;
        }

        feed::Fnv1a64 ref_hash;
        feed::Fnv1a64 rx_hash;
        std::thread consumer([&]() {
            feed::OrderCommand msg{};
            for (std::size_t i = 0; i < sample.size(); ++i) {
                peer.get()->pop_spin(msg);
                rx_hash.update_command(msg);
            }
        });

        for (const auto& cmd : sample) {
            ref_hash.update_command(cmd);
            owner.get()->push_spin(cmd);
        }
        consumer.join();

        rep.messages = sample.size();
        rep.checksum = rx_hash.value();
        rep.ok = (ref_hash.value() == rx_hash.value());
    } catch (...) {
        rep.ok = false;
    }
    return rep;
}

uint64_t now_ms() noexcept {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg;
    if (!parse_args(argc, argv, cfg)) {
        return 2;
    }

    feed::net::SocketRuntime runtime;
    if (!runtime.ok()) {
        std::fprintf(stderr, "SocketRuntime init failed (%d)\n", runtime.error_code());
        return 1;
    }

    const auto session = feed::wire::make_session("MULTISHARD");
    const auto cores = lfq::select_distinct_physical_cores(cfg.shards + 1);

    // Pre-allocate shard SPSC rings and per-symbol adapters/books via myalloc.
    using ShardRing = lfq::SpscSeqRingBuffer<ShardMsg, kShardRingCap>;
    using BookType = lob::FlatTickOrderBook<kBookTicks, lob::SwissOrderMap>;
    using FanoutRing = lfq::SpmcBroadcastBuffer<feed::OrderCommand, kFanoutCap, 2>;

    struct ShardCtx {
        std::size_t id{0};
        feed::mem::MyAllocUniquePtr<ShardRing> ring{};
        std::vector<std::size_t> sym_indices{};
        std::vector<feed::mem::MyAllocUniquePtr<feed::integration::ItchToLobAdapter>> adapters{};
        std::vector<feed::mem::MyAllocUniquePtr<BookType>> books{};
        std::vector<lob::CountingSink> sinks{};
        uint64_t msgs_processed{0};
        uint64_t lob_cmds{0};
        bool inv_ok{true};
    };

    std::vector<ShardCtx> shards(cfg.shards);
    std::array<std::size_t, kMaxSymbols> sym_to_shard{};
    std::array<std::size_t, kMaxSymbols> sym_to_local{};
    for (std::size_t s = 0; s < cfg.shards; ++s) {
        shards[s].id = s;
        shards[s].ring = feed::mem::make_myalloc_unique<ShardRing>();
    }
    for (std::size_t sym = 0; sym < cfg.symbols; ++sym) {
        const std::size_t s = sym % cfg.shards;
        sym_to_shard[sym] = s;
        sym_to_local[sym] = shards[s].sym_indices.size();
        shards[s].sym_indices.push_back(sym);
        shards[s].adapters.push_back(
            feed::mem::make_myalloc_unique<feed::integration::ItchToLobAdapter>(
                std::size_t{16384}, static_cast<uint16_t>(sym + 1), 100u, lob::Price{0}));
        shards[s].books.push_back(
            feed::mem::make_myalloc_unique<BookType>(lob::Price{0}, std::size_t{16384}));
        shards[s].sinks.emplace_back();
    }

    auto reorder = feed::mem::make_myalloc_unique<feed::ReorderBuffer<32768>>(uint64_t{1});
    feed::mem::MyAllocUniquePtr<FanoutRing> fanout{};
    if (cfg.enable_fanout) {
        fanout = feed::mem::make_myalloc_unique<FanoutRing>();
    }

    // Two independent SPMC broadcast consumers (zero-copy shared slots):
    //   consumer 0: analytics / message counter
    //   consumer 1: audit / ordered FNV-1a drop-copy logger
    std::atomic<uint64_t> fanout_c0_count{0};
    std::atomic<uint64_t> fanout_c1_count{0};
    std::atomic<uint64_t> fanout_c1_hash{0};
    std::thread fanout_t0;
    std::thread fanout_t1;
    if (cfg.enable_fanout) {
        fanout_t0 = std::thread([&]() {
            uint64_t n = 0;
            while (true) {
                const feed::OrderCommand* p = fanout->try_peek(0);
                if (!p) {
                    lfq::cpu_relax();
                    continue;
                }
                if (p->seq_num == kShutdownSeq) {
                    fanout->consume(0);
                    break;
                }
                ++n;
                fanout->consume(0);
            }
            fanout_c0_count.store(n, std::memory_order_release);
        });
        fanout_t1 = std::thread([&]() {
            uint64_t n = 0;
            feed::Fnv1a64 audit;
            while (true) {
                const feed::OrderCommand* p = fanout->try_peek(1);
                if (!p) {
                    lfq::cpu_relax();
                    continue;
                }
                if (p->seq_num == kShutdownSeq) {
                    fanout->consume(1);
                    break;
                }
                audit.update_command(*p);
                ++n;
                fanout->consume(1);
            }
            fanout_c1_count.store(n, std::memory_order_release);
            fanout_c1_hash.store(audit.value(), std::memory_order_release);
        });
    }

    // Launch one independent worker thread per shard.
    std::vector<std::thread> shard_threads;
    shard_threads.reserve(cfg.shards);
    for (std::size_t s = 0; s < cfg.shards; ++s) {
        shard_threads.emplace_back([&, s]() {
            (void)lfq::pin_current_thread(cores[1 + (s % cores.size())]);
            ShardCtx& ctx = shards[s];
            while (true) {
                const ShardMsg* slot = nullptr;
                while ((slot = ctx.ring->try_peek()) == nullptr) {
                    lfq::cpu_relax();
                }
                if (slot->cmd.seq_num == kShutdownSeq) [[unlikely]] {
                    ctx.ring->consume();
                    break;
                }
                const feed::OrderCommand cmd = slot->cmd;
                ctx.ring->consume();
                ++ctx.msgs_processed;
                if (cmd.stock_locate >= 1 && cmd.stock_locate <= cfg.symbols) {
                    const std::size_t local = sym_to_local[cmd.stock_locate - 1];
                    ctx.adapters[local]->translate(cmd, [&](const lob::OrderCommand& lcmd) noexcept {
                        ctx.books[local]->process(lcmd, ctx.sinks[local]);
                        ++ctx.lob_cmds;
                    });
                }
            }
            for (const auto& b : ctx.books) {
                if (!b->validate_invariants().ok) {
                    ctx.inv_ok = false;
                }
            }
        });
    }

    // Set up A/B loopback UDP + resilient pipelined TCP recovery.
    feed::recovery::ReplayStore replay_store(static_cast<std::size_t>(cfg.messages));
    feed::recovery::TcpRecoveryServer tcp_server(replay_store, session);
    if (!tcp_server.start("127.0.0.1", 0)) {
        std::fprintf(stderr, "Failed to start TCP recovery server\n");
        return 1;
    }

    constexpr int kSockBuf = 8 * 1024 * 1024;
    feed::net::UdpSocket rx_a, rx_b, tx_a, tx_b;
    if (!rx_a.open_receiver("127.0.0.1", 0, true, true, kSockBuf) ||
        !rx_b.open_receiver("127.0.0.1", 0, true, true, kSockBuf) ||
        !tx_a.open_sender(false, kSockBuf) ||
        !tx_b.open_sender(false, kSockBuf) ||
        !tx_a.connect_peer("127.0.0.1", rx_a.bound_port()) ||
        !tx_b.connect_peer("127.0.0.1", rx_b.bound_port())) {
        std::fprintf(stderr, "Failed to open UDP sockets\n");
        return 1;
    }

    feed::net::Poller poller;
    constexpr uint64_t kTagA = 1, kTagB = 2, kTagTcp = 3;
    if (!poller.valid() ||
        !poller.add(rx_a.raw_handle(), feed::net::kPollReadable, kTagA) ||
        !poller.add(rx_b.raw_handle(), feed::net::kPollReadable, kTagB)) {
        std::fprintf(stderr, "Failed to register UDP sockets on Poller\n");
        return 1;
    }

    feed::recovery::TcpRecoveryClient tcp_client(session);
    if (!tcp_client.connect("127.0.0.1", tcp_server.bound_port(), now_ms())) {
        std::fprintf(stderr, "Failed to connect TCP recovery client\n");
        return 1;
    }
    std::uintptr_t tcp_reg_handle = tcp_client.raw_handle();
    uint64_t tcp_reg_gen = tcp_client.socket_generation();
    uint32_t tcp_reg_events = tcp_client.desired_poll_events();
    (void)poller.add(tcp_reg_handle, tcp_reg_events, kTagTcp);

    std::atomic<bool> stop_server{false};
    std::thread server_thread([&]() {
        while (!stop_server.load(std::memory_order_acquire)) {
            tcp_server.poll_once(2);
        }
    });

    uint64_t ref_checksum = 0;
    uint64_t msgs_built = 0;
    std::vector<feed::OrderCommand> shm_sample;
    if (cfg.enable_shm_ipc) {
        shm_sample.reserve(2048);
    }
    std::atomic<bool> tx_done{false};
    const auto wall_start = std::chrono::steady_clock::now();

    std::thread pub_thread([&]() {
        MultiSymbolGenerator gen(cfg.messages, cfg.symbols, cfg.seed);
        feed::wire::PacketBuilder builder(session);
        feed::Fnv1a64 ref_hash;
        struct Pkt {
            std::array<std::byte, feed::wire::kMaxMtuPayload> b{};
            std::size_t len{0};
        } delayed{};
        bool has_delayed = false;
        uint64_t pkt_idx = 0;
        uint64_t next_seq = 1;

        auto emit_pkt = [&](const Pkt& p, uint64_t idx) {
            if (cfg.drop_a == 0 || (idx % cfg.drop_a) != 0) {
                (void)tx_a.send(p.b.data(), p.len);
            }
            if (cfg.drop_b == 0 || (idx % cfg.drop_b) != 0) {
                (void)tx_b.send(p.b.data(), p.len);
            }
        };

        while (gen.has_next()) {
            builder.reset(next_seq);
            uint16_t packed = 0;
            while (packed < cfg.msgs_per_packet && gen.has_next()) {
                const feed::OrderCommand cmd = gen.next();
                if (!builder.can_append(cmd.kind) || !builder.append(cmd)) break;
                (void)replay_store.record_command(cmd);
                ref_hash.update_command(cmd);
                if (cfg.enable_shm_ipc && shm_sample.size() < 2048) {
                    shm_sample.push_back(cmd);
                }
                ++packed;
                ++next_seq;
                ++msgs_built;
            }
            const std::size_t len = builder.finalize();
            ++pkt_idx;
            Pkt cur{};
            std::memcpy(cur.b.data(), builder.data(), len);
            cur.len = len;

            if (cfg.reorder_every > 0 && has_delayed) {
                emit_pkt(cur, pkt_idx);
                emit_pkt(delayed, pkt_idx - 1);
                has_delayed = false;
            } else if (cfg.reorder_every > 0 && (pkt_idx % cfg.reorder_every) == 0 && gen.has_next()) {
                delayed = cur;
                has_delayed = true;
            } else {
                emit_pkt(cur, pkt_idx);
            }
        }
        if (has_delayed) {
            emit_pkt(delayed, pkt_idx);
        }
        const std::size_t eos = builder.finalize_end_of_session(next_seq);
        for (int i = 0; i < 3; ++i) {
            (void)tx_a.send(builder.data(), eos);
            (void)tx_b.send(builder.data(), eos);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ref_checksum = ref_hash.value();
        tx_done.store(true, std::memory_order_release);
    });

    (void)lfq::pin_current_thread(cores[0]);
    feed::AbArbitrator arb(1);
    feed::Fnv1a64 ordered_hash;
    uint64_t ordered_count = 0;

    auto dispatch_ordered = [&](const feed::OrderCommand& cmd) noexcept {
        ordered_hash.update_command(cmd);
        ++ordered_count;

        // Mirror every decoded command to both SPMC broadcast consumers (zero copy per consumer).
        if (cfg.enable_fanout) {
            feed::OrderCommand* fslot = nullptr;
            while ((fslot = fanout->try_reserve()) == nullptr) {
                lfq::cpu_relax();
            }
            *fslot = cmd;
            fanout->commit();
        }

        // Route stock_locate -> shard SPSC ring (lock-free, zero cross-shard sharing).
        if (cmd.stock_locate >= 1 && cmd.stock_locate <= cfg.symbols) {
            const std::size_t s = sym_to_shard[cmd.stock_locate - 1];
            ShardMsg* slot = nullptr;
            while ((slot = shards[s].ring->try_reserve()) == nullptr) {
                lfq::cpu_relax();
            }
            slot->cmd = cmd;
            shards[s].ring->commit();
        }
    };

    auto submit_cmd = [&](const feed::OrderCommand& cmd) noexcept {
        (void)reorder->submit(cmd, dispatch_ordered);
    };

    auto sync_tcp = [&]() {
        const std::uintptr_t cur = tcp_client.raw_handle();
        const uint64_t cur_gen = tcp_client.socket_generation();
        if (cur == feed::net::kInvalidSocketHandle) {
            if (tcp_reg_handle != feed::net::kInvalidSocketHandle && tcp_reg_events != 0) {
                (void)poller.remove(tcp_reg_handle);
            }
            tcp_reg_handle = feed::net::kInvalidSocketHandle;
            tcp_reg_gen = cur_gen;
            tcp_reg_events = 0;
            return;
        }
        const uint32_t want = tcp_client.desired_poll_events();
        if (cur != tcp_reg_handle || cur_gen != tcp_reg_gen) {
            if (tcp_reg_handle != feed::net::kInvalidSocketHandle && tcp_reg_events != 0) {
                (void)poller.remove(tcp_reg_handle);
            }
            if (poller.add(cur, want, kTagTcp)) {
                tcp_reg_handle = cur;
                tcp_reg_gen = cur_gen;
                tcp_reg_events = want;
            }
        } else if (want != tcp_reg_events) {
            (void)poller.modify(cur, want, kTagTcp);
            tcp_reg_events = want;
        }
    };

    auto rx_slab = feed::mem::MyAllocBuffer<std::byte>(feed::net::UdpSocket::kMaxBatchSize * 2048);
    std::array<std::size_t, feed::net::UdpSocket::kMaxBatchSize> rx_lens{};
    std::array<feed::net::ReadyEvent, 4> ready{};

    auto drain_udp = [&](const feed::net::UdpSocket& sock, feed::FeedLeg leg) {
        while (true) {
            const auto br = sock.recv_batch(rx_slab.data(), 2048, 32, rx_lens);
            if (br.status != feed::net::IoStatus::Ok || br.count == 0) break;
            for (std::size_t i = 0; i < br.count; ++i) {
                (void)arb.process(leg, rx_slab.data() + i * 2048, rx_lens[i], submit_cmd);
            }
            if (br.count < 32) break;
        }
    };

    auto first_gap = std::chrono::steady_clock::now();
    bool gap_armed = false;
    auto idle_since = std::chrono::steady_clock::now();
    bool idle_armed = false;
    const auto hard_deadline = wall_start + std::chrono::seconds(15);

    while (std::chrono::steady_clock::now() < hard_deadline) {
        const int n = poller.wait(ready, 1);
        for (int i = 0; i < n; ++i) {
            const auto& ev = ready[static_cast<std::size_t>(i)];
            if (ev.tag == kTagA) {
                drain_udp(rx_a, feed::FeedLeg::A);
                idle_armed = false;
            } else if (ev.tag == kTagB) {
                drain_udp(rx_b, feed::FeedLeg::B);
                idle_armed = false;
            } else if (ev.tag == kTagTcp) {
                tcp_client.poll_step(
                    ev.events,
                    [&](uint64_t seq, const std::byte* msg, std::size_t len) noexcept {
                        (void)arb.handler().process_recovered_message(seq, msg, len, submit_cmd);
                    },
                    now_ms());
                idle_armed = false;
            }
        }

        const uint64_t t_ms = now_ms();
        tcp_client.maintain(t_ms);
        const auto pending = arb.tracker().pending_gaps();
        if (pending.empty()) {
            gap_armed = false;
            tcp_client.prune_unsent(pending);
        } else {
            const auto now = std::chrono::steady_clock::now();
            if (!gap_armed) {
                first_gap = now;
                gap_armed = true;
            } else if (std::chrono::duration_cast<std::chrono::milliseconds>(now - first_gap).count() >= 2) {
                tcp_client.prune_unsent(pending);
                for (const auto& g : pending) (void)tcp_client.enqueue_gap(g);
                tcp_client.flush_pending_requests(t_ms);
            }
        }
        sync_tcp();

        if (tx_done.load(std::memory_order_acquire)) {
            if (ordered_count == msgs_built &&
                !arb.tracker().has_gaps() &&
                reorder->empty() &&
                !tcp_client.busy()) {
                break;
            }
            if (!idle_armed) {
                idle_since = std::chrono::steady_clock::now();
                idle_armed = true;
            } else if (std::chrono::steady_clock::now() - idle_since > std::chrono::milliseconds(2000)) {
                break;
            }
        }
    }

    // Shutdown shard workers and SPMC fan-out consumers cleanly.
    for (auto& ctx : shards) {
        ShardMsg* slot = nullptr;
        while ((slot = ctx.ring->try_reserve()) == nullptr) {
            lfq::cpu_relax();
        }
        slot->cmd.seq_num = kShutdownSeq;
        ctx.ring->commit();
    }
    if (cfg.enable_fanout) {
        feed::OrderCommand* fslot = nullptr;
        while ((fslot = fanout->try_reserve()) == nullptr) {
            lfq::cpu_relax();
        }
        fslot->seq_num = kShutdownSeq;
        fanout->commit();
        fanout_t0.join();
        fanout_t1.join();
    }
    pub_thread.join();
    for (auto& t : shard_threads) {
        t.join();
    }
    stop_server.store(true, std::memory_order_release);
    server_thread.join();

    const auto wall_end = std::chrono::steady_clock::now();
    const double elapsed_ms = std::chrono::duration<double, std::milli>(wall_end - wall_start).count();

    uint64_t total_shard_msgs = 0;
    uint64_t total_lob_cmds = 0;
    uint64_t total_rejected = 0;
    uint64_t total_untracked = 0;
    uint64_t total_active = 0;
    bool all_inv_ok = true;
    for (const auto& ctx : shards) {
        total_shard_msgs += ctx.msgs_processed;
        total_lob_cmds += ctx.lob_cmds;
        if (!ctx.inv_ok) all_inv_ok = false;
        for (const auto& s : ctx.sinks) {
            total_rejected += s.rejected;
        }
        for (const auto& a : ctx.adapters) {
            total_untracked += a->stats().untracked_refs;
        }
        for (const auto& b : ctx.books) {
            total_active += b->active_orders();
        }
    }

    const bool stream_ok = (ordered_count == msgs_built) && (ordered_hash.value() == ref_checksum);
    const bool fanout_ok = !cfg.enable_fanout ||
                           (fanout_c0_count.load() == msgs_built &&
                            fanout_c1_count.load() == msgs_built &&
                            fanout_c1_hash.load() == ref_checksum);

    ShmReport shm_rep{};
    if (cfg.enable_shm_ipc) {
        shm_rep = run_shm_ipc_roundtrip(shm_sample);
    }
    StpReport stp_rep{};
    if (cfg.enable_stp_check) {
        stp_rep = verify_stp_policies();
    }
    const int myalloc_ok = my_alloc_verify_heap();

    const bool ok = stream_ok &&
                    !arb.tracker().has_gaps() &&
                    reorder->empty() &&
                    all_inv_ok &&
                    (total_rejected == 0) &&
                    (total_untracked == 0) &&
                    fanout_ok &&
                    shm_rep.ok &&
                    stp_rep.ok &&
                    (myalloc_ok == 0);

    std::printf("=== Multi-Symbol Sharded + Sibling Features Report ===\n");
    std::printf("Topology          : symbols=%zu | shards=%zu | elapsed=%.3f ms | msgs=%" PRIu64 "\n",
                cfg.symbols, cfg.shards, elapsed_ms, ordered_count);
    std::printf("TCP Recovery      : req=%" PRIu64 " recov=%" PRIu64 " max_in_flight=%" PRIu64 " err=%" PRIu64 "\n",
                tcp_client.stats().requests_sent, tcp_client.stats().messages_recovered,
                tcp_client.stats().max_in_flight_seen, tcp_client.stats().replays_errored);
    std::printf("Ordered FNV-1a 64 : ref=0x%016" PRIx64 " rx=0x%016" PRIx64 " [%s]\n",
                ref_checksum, ordered_hash.value(), stream_ok ? "MATCH" : "MISMATCH");
    std::printf("Sharded Books     : shard_msgs=%" PRIu64 " lob_cmds=%" PRIu64
                " active=%" PRIu64 " rejected=%" PRIu64 " untracked=%" PRIu64 " invariants=[%s]\n",
                total_shard_msgs, total_lob_cmds, total_active, total_rejected, total_untracked,
                all_inv_ok ? "PASS" : "FAIL");
    for (const auto& ctx : shards) {
        std::printf("  shard[%zu]        : symbols=%zu msgs=%" PRIu64 " lob_cmds=%" PRIu64 " inv=[%s]\n",
                    ctx.id, ctx.sym_indices.size(), ctx.msgs_processed, ctx.lob_cmds,
                    ctx.inv_ok ? "PASS" : "FAIL");
    }
    if (cfg.enable_fanout) {
        std::printf("SPMC Broadcast    : c0=%" PRIu64 " c1=%" PRIu64 " c1_hash=0x%016" PRIx64 " [%s]\n",
                    fanout_c0_count.load(), fanout_c1_count.load(),
                    fanout_c1_hash.load(), fanout_ok ? "PASS" : "FAIL");
    }
    if (cfg.enable_shm_ipc) {
        std::printf("SHM SPSC IPC      : msgs=%" PRIu64 " hash=0x%016" PRIx64 " [%s]\n",
                    shm_rep.messages, shm_rep.checksum, shm_rep.ok ? "PASS" : "FAIL");
    }
    if (cfg.enable_stp_check) {
        std::printf("STP Policies      : stp_events=%" PRIu64 " self_trades=%" PRIu64 " [%s]\n",
                    stp_rep.stp_events, stp_rep.trades, stp_rep.ok ? "PASS" : "FAIL");
    }
    std::printf("myalloc Heap      : verify_heap=[%s]\n", myalloc_ok == 0 ? "PASS" : "FAIL");
    std::printf("Result            : %s\n", ok ? "PASS" : "FAIL");
    return ok ? 0 : 1;
}
