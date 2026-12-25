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
#include <thread>
#include <vector>

#include "feed/checksum.hpp"
#include "feed/decoder.hpp"
#include "feed/feed_handler.hpp"
#include "feed/protocol.hpp"
#include "feed/socket.hpp"
#include "tick_generator.hpp"

#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
#include <intrin.h>
#define FEED_HAS_RDTSC 1
#elif (defined(__GNUC__) || defined(__clang__)) && (defined(__x86_64__) || defined(__i386__))
#include <x86intrin.h>
#define FEED_HAS_RDTSC 1
#else
#define FEED_HAS_RDTSC 0
#endif

namespace {

inline uint64_t tsc_start() noexcept {
#if FEED_HAS_RDTSC
    _mm_lfence();
    const uint64_t t = __rdtsc();
    _mm_lfence();
    return t;
#else
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
#endif
}

inline uint64_t tsc_end() noexcept {
#if FEED_HAS_RDTSC
    unsigned int aux = 0;
    const uint64_t t = __rdtscp(&aux);
    _mm_lfence();
    return t;
#else
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
#endif
}

template <typename T>
inline void do_not_optimize(T const& value) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    asm volatile("" : : "r,m"(value) : "memory");
#else
    volatile const T* p = &value;
    (void)*p;
#endif
}

double calibrate_tsc_ghz() noexcept {
#if FEED_HAS_RDTSC
    std::array<double, 3> samples{};
    for (double& s : samples) {
        const auto c0 = std::chrono::steady_clock::now();
        const uint64_t t0 = tsc_start();
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        const uint64_t t1 = tsc_end();
        const auto c1 = std::chrono::steady_clock::now();
        const double ns = static_cast<double>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(c1 - c0).count());
        s = (ns > 0.0) ? static_cast<double>(t1 - t0) / ns : 1.0;
    }
    std::sort(samples.begin(), samples.end());
    return samples[1];
#else
    return 1.0;
#endif
}

struct Percentiles {
    uint64_t min{0};
    uint64_t p50{0};
    uint64_t p95{0};
    uint64_t p99{0};
    uint64_t p999{0};
    uint64_t max{0};
};

Percentiles summarize(std::vector<uint64_t>& samples) {
    std::sort(samples.begin(), samples.end());
    auto at = [&](double q) -> uint64_t {
        const std::size_t idx =
            static_cast<std::size_t>(q * static_cast<double>(samples.size() - 1));
        return samples[idx];
    };
    return Percentiles{
        samples.front(),
        at(0.50),
        at(0.95),
        at(0.99),
        at(0.999),
        samples.back(),
    };
}

void print_row(const char* label, const Percentiles& p, double ghz) {
    std::printf("%-28s %6" PRIu64 " (%5.1f)  %6" PRIu64 " (%5.1f)  %6" PRIu64 " (%5.1f)  %6" PRIu64 " (%5.1f)  %6" PRIu64 " (%5.1f)\n",
                label,
                p.min, static_cast<double>(p.min) / ghz,
                p.p50, static_cast<double>(p.p50) / ghz,
                p.p99, static_cast<double>(p.p99) / ghz,
                p.p999, static_cast<double>(p.p999) / ghz,
                p.max, static_cast<double>(p.max) / ghz);
}

struct EncodedMsg {
    std::array<std::byte, feed::wire::kMaxMessageSize> bytes{};
    std::size_t len{0};
};

void bench_single_message(double ghz, std::size_t iters) {
    std::printf("\n=== Parse-Only Single Message Latency: cycles (ns) ===\n");
    std::printf("%-28s %14s  %14s  %14s  %14s  %14s\n",
                "Benchmark", "min", "p50", "p99", "p99.9", "max");

    feed::OrderCommand add_cmd{};
    add_cmd.kind = feed::MsgKind::Add;
    add_cmd.stock_locate = 1;
    add_cmd.tracking_number = 7;
    add_cmd.timestamp_ns = 1700000000000000001ULL;
    add_cmd.order_ref = 123456789ULL;
    add_cmd.side = feed::Side::Buy;
    add_cmd.shares = 500;
    add_cmd.stock = feed::make_stock("NVDA");
    add_cmd.price = 1284500;

    feed::OrderCommand trade_cmd = add_cmd;
    trade_cmd.kind = feed::MsgKind::Trade;
    trade_cmd.match_number = 987654321ULL;

    feed::OrderCommand mod_cmd{};
    mod_cmd.kind = feed::MsgKind::Modify;
    mod_cmd.stock_locate = 2;
    mod_cmd.timestamp_ns = 1700000000000000002ULL;
    mod_cmd.order_ref = 123456789ULL;
    mod_cmd.new_order_ref = 123456790ULL;
    mod_cmd.shares = 300;
    mod_cmd.price = 1285000;

    std::vector<uint64_t> samples(iters);
    feed::OrderCommand out{};
    uint64_t sink = 0;

    auto run_fixed = [&](const char* name, const feed::OrderCommand& cmd) {
        EncodedMsg enc{};
        enc.len = feed::wire::encode_message(enc.bytes.data(), enc.bytes.size(), cmd);
        for (std::size_t i = 0; i < 10000; ++i) {
            const auto st = feed::decode_message(enc.bytes.data(), enc.len, i + 1, out);
            sink += static_cast<uint64_t>(st) + out.price + out.shares;
        }
        for (std::size_t i = 0; i < iters; ++i) {
            const uint64_t t0 = tsc_start();
            const auto st = feed::decode_message(enc.bytes.data(), enc.len, i + 1, out);
            do_not_optimize(out);
            do_not_optimize(st);
            const uint64_t t1 = tsc_end();
            samples[i] = t1 - t0;
            sink += out.order_ref;
        }
        print_row(name, summarize(samples), ghz);
    };

    run_fixed("decode_message Add (38B)", add_cmd);
    run_fixed("decode_message Modify (37B)", mod_cmd);
    run_fixed("decode_message Trade (46B)", trade_cmd);

    // Mixed stream (realistic L1-hot rotation of 1024 encoded messages).
    constexpr std::size_t kPool = 1024;
    std::vector<EncodedMsg> pool(kPool);
    feed::sim::TickGenerator gen(kPool, 0xBEEF1234ULL);
    for (std::size_t i = 0; i < kPool; ++i) {
        const auto c = gen.next();
        pool[i].len = feed::wire::encode_message(pool[i].bytes.data(), pool[i].bytes.size(), c);
    }
    for (std::size_t i = 0; i < iters; ++i) {
        const auto& m = pool[i & (kPool - 1)];
        const uint64_t t0 = tsc_start();
        const auto st = feed::decode_message(m.bytes.data(), m.len, i + 1, out);
        do_not_optimize(out);
        do_not_optimize(st);
        const uint64_t t1 = tsc_end();
        samples[i] = t1 - t0;
        sink += out.timestamp_ns;
    }
    print_row("decode_message Mixed (pool)", summarize(samples), ghz);
    do_not_optimize(sink);
}

void bench_packet_decode(double ghz, std::size_t iters) {
    std::printf("\n=== Full Packet Decode + SequenceTracker Latency: cycles (ns) ===\n");
    std::printf("%-28s %14s  %14s  %14s  %14s  %14s\n",
                "Benchmark", "min", "p50", "p99", "p99.9", "max");

    constexpr uint16_t kMsgsPerPkt = 10;
    const auto session = feed::wire::make_session("ITCHBENCH1");
    feed::wire::PacketBuilder builder(session);
    feed::sim::TickGenerator gen(static_cast<uint64_t>(iters) * kMsgsPerPkt + 2000, 0x12345678ULL);

    struct WirePkt {
        std::array<std::byte, feed::wire::kMaxMtuPayload> bytes{};
        std::size_t len{0};
    };
    constexpr std::size_t kPool = 256;
    std::vector<WirePkt> pool(kPool);
    uint64_t seq = 1;
    for (std::size_t i = 0; i < kPool; ++i) {
        builder.reset(seq);
        for (uint16_t j = 0; j < kMsgsPerPkt; ++j) {
            (void)builder.append(gen.next());
            ++seq;
        }
        pool[i].len = builder.finalize();
        std::memcpy(pool[i].bytes.data(), builder.data(), pool[i].len);
    }

    // Rewrite header seq cleanly per iteration inside a scratch copy? Better:
    // keep pool sequential and reset handler every kPool packets so zero memcpy overhead.
    std::vector<uint64_t> samples(iters);
    feed::FeedHandler handler(1);
    uint64_t sink = 0;

    // 1. Atomic checked decode_packet (no tracker).
    for (std::size_t i = 0; i < iters; ++i) {
        const auto& p = pool[i & (kPool - 1)];
        const uint64_t t0 = tsc_start();
        const auto res = feed::decode_packet(
            p.bytes.data(), p.len, [&](const feed::OrderCommand& cmd) noexcept {
                sink += cmd.price;
            });
        do_not_optimize(res);
        do_not_optimize(sink);
        const uint64_t t1 = tsc_end();
        samples[i] = t1 - t0;
    }
    print_row("decode_packet (10 msgs)", summarize(samples), ghz);

    // 2. Single-pass decode_packet_single_pass (no tracker).
    for (std::size_t i = 0; i < iters; ++i) {
        const auto& p = pool[i & (kPool - 1)];
        const uint64_t t0 = tsc_start();
        const auto res = feed::decode_packet_single_pass(
            p.bytes.data(), p.len, [&](const feed::OrderCommand& cmd) noexcept {
                sink += cmd.price;
            });
        do_not_optimize(res);
        do_not_optimize(sink);
        const uint64_t t1 = tsc_end();
        samples[i] = t1 - t0;
    }
    print_row("decode_single_pass (10)", summarize(samples), ghz);

    // 3. Full FeedHandler (validate + SequenceTracker + decode, in-order).
    handler.reset(1);
    for (std::size_t i = 0; i < iters; ++i) {
        const std::size_t slot = i & (kPool - 1);
        if (slot == 0) {
            handler.reset(1);
        }
        const auto& p = pool[slot];
        const uint64_t t0 = tsc_start();
        const auto res = handler.process_datagram(
            p.bytes.data(), p.len, [&](const feed::OrderCommand& cmd) noexcept {
                sink += cmd.price;
            });
        do_not_optimize(res);
        do_not_optimize(sink);
        const uint64_t t1 = tsc_end();
        samples[i] = t1 - t0;
    }
    print_row("FeedHandler 1-pass (10)", summarize(samples), ghz);
    do_not_optimize(sink);
}

void bench_loopback_udp(uint64_t total_packets, uint16_t msgs_per_packet, bool use_batch) {
    std::printf("\n=== Loopback UDP Throughput (%s, 127.0.0.1, %u msgs/pkt) ===\n",
                use_batch ? feed::net::UdpSocket::recv_batch_backend_name() : "single-recv",
                msgs_per_packet);

    feed::net::SocketRuntime runtime;
    if (!runtime.ok()) {
        std::printf("Socket runtime failed.\n");
        return;
    }

    constexpr int kSockBuf = 8 * 1024 * 1024;
    feed::net::UdpSocket rx;
    if (!rx.open_receiver("127.0.0.1", 0, true, true, kSockBuf)) {
        std::printf("Receiver bind failed.\n");
        return;
    }
    feed::net::UdpSocket tx;
    if (!tx.open_sender(false, kSockBuf) || !tx.connect_peer("127.0.0.1", rx.bound_port())) {
        std::printf("Sender connect failed.\n");
        return;
    }

    const auto session = feed::wire::make_session("ITCHBENCH1");
    feed::wire::PacketBuilder builder(session);
    feed::sim::TickGenerator gen(total_packets * msgs_per_packet, 0xCAFEBABEULL);

    struct WirePkt {
        std::array<std::byte, feed::wire::kMaxMtuPayload> bytes{};
        std::size_t len{0};
    };
    std::vector<WirePkt> packets(static_cast<std::size_t>(total_packets));
    uint64_t seq = 1;
    uint64_t total_bytes = 0;
    for (uint64_t i = 0; i < total_packets; ++i) {
        builder.reset(seq);
        for (uint16_t j = 0; j < msgs_per_packet; ++j) {
            (void)builder.append(gen.next());
            ++seq;
        }
        packets[i].len = builder.finalize();
        std::memcpy(packets[i].bytes.data(), builder.data(), packets[i].len);
        total_bytes += packets[i].len;
    }

    WirePkt eos{};
    eos.len = builder.finalize_end_of_session(seq);
    std::memcpy(eos.bytes.data(), builder.data(), eos.len);

    std::atomic<bool> tx_done{false};
    const auto t0 = std::chrono::steady_clock::now();

    std::thread sender([&]() {
        for (const auto& p : packets) {
            (void)tx.send(p.bytes.data(), p.len);
        }
        for (int i = 0; i < 3; ++i) {
            (void)tx.send(eos.bytes.data(), eos.len);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        tx_done.store(true, std::memory_order_release);
    });

    constexpr std::size_t kStride = 2048;
    constexpr std::size_t kBatch = 32;
    std::vector<std::byte> rx_slab(kBatch * kStride);
    std::array<std::size_t, kBatch> rx_lens{};
    feed::FeedHandler handler(1);
    uint64_t rx_pkts = 0;
    uint64_t rx_msgs = 0;
    uint64_t rx_bytes = 0;
    uint64_t sink = 0;
    auto idle_since = std::chrono::steady_clock::now();
    bool idle_armed = false;

    while (true) {
        if (use_batch) {
            const auto br = rx.recv_batch(rx_slab.data(), kStride, kBatch, rx_lens);
            if (br.status == feed::net::IoStatus::Ok && br.count > 0) {
                idle_armed = false;
                bool eos_done = false;
                for (std::size_t i = 0; i < br.count; ++i) {
                    ++rx_pkts;
                    rx_bytes += rx_lens[i];
                    const auto res = handler.process_datagram(
                        rx_slab.data() + i * kStride, rx_lens[i],
                        [&](const feed::OrderCommand& cmd) noexcept {
                            sink += cmd.price;
                        });
                    rx_msgs += res.messages_emitted;
                    if (res.seq.is_end_of_session && tx_done.load(std::memory_order_acquire) &&
                        handler.tracker().stats().end_of_session >= 3) {
                        eos_done = true;
                        break;
                    }
                }
                if (eos_done) break;
                continue;
            }
            if (br.status == feed::net::IoStatus::WouldBlock) {
                if (tx_done.load(std::memory_order_acquire)) {
                    if (!idle_armed) {
                        idle_since = std::chrono::steady_clock::now();
                        idle_armed = true;
                    } else if (std::chrono::steady_clock::now() - idle_since >
                               std::chrono::milliseconds(handler.tracker().end_of_session() ? 20 : 250)) {
                        break;
                    }
                }
                continue;
            }
            break;
        }

        const auto io = rx.recv(rx_slab.data(), kStride);
        if (io.status == feed::net::IoStatus::Ok) {
            idle_armed = false;
            ++rx_pkts;
            rx_bytes += io.bytes;
            const auto res = handler.process_datagram(
                rx_slab.data(), io.bytes, [&](const feed::OrderCommand& cmd) noexcept {
                    sink += cmd.price;
                });
            rx_msgs += res.messages_emitted;
            if (res.seq.is_end_of_session && tx_done.load(std::memory_order_acquire) &&
                handler.tracker().stats().end_of_session >= 3) {
                break;
            }
            continue;
        }
        if (io.status == feed::net::IoStatus::WouldBlock) {
            if (tx_done.load(std::memory_order_acquire)) {
                if (!idle_armed) {
                    idle_since = std::chrono::steady_clock::now();
                    idle_armed = true;
                } else if (std::chrono::steady_clock::now() - idle_since >
                           std::chrono::milliseconds(handler.tracker().end_of_session() ? 20 : 250)) {
                    break;
                }
            }
            continue;
        }
        break;
    }

    sender.join();
    const auto t1 = std::chrono::steady_clock::now();
    const double elapsed_s = std::chrono::duration<double>(t1 - t0).count();
    const uint64_t missing = handler.tracker().pending_missing_messages();

    std::printf("SO_SNDBUF=%d B, SO_RCVBUF=%d B, avg_pkt=%.1f B\n",
                tx.actual_sndbuf(), rx.actual_rcvbuf(),
                static_cast<double>(total_bytes) / static_cast<double>(total_packets));
    std::printf("Sent: %" PRIu64 " pkts (%" PRIu64 " msgs) | Recv: %" PRIu64 " pkts (%" PRIu64 " msgs) | Missing: %" PRIu64 " msgs\n",
                total_packets, total_packets * msgs_per_packet, rx_pkts, rx_msgs, missing);
    std::printf("Elapsed: %.2f ms | %.0f pkt/s | %.0f msg/s | %.2f MB/s\n",
                elapsed_s * 1000.0,
                static_cast<double>(rx_pkts) / elapsed_s,
                static_cast<double>(rx_msgs) / elapsed_s,
                (static_cast<double>(rx_bytes) / (1024.0 * 1024.0)) / elapsed_s);
    do_not_optimize(sink);
}

}  // namespace

int main() {
    const double ghz = calibrate_tsc_ghz();
    std::printf("=== Feed Handler Benchmark ===\n");
#if FEED_HAS_RDTSC
    std::printf("Timer: serialized RDTSC/RDTSCP (calibrated %.3f GHz)\n", ghz);
#else
    std::printf("Timer: steady_clock fallback (ns)\n");
#endif
    std::printf("OrderCommand size: %zu bytes\n", sizeof(feed::OrderCommand));

    bench_single_message(ghz, 100000);
    bench_packet_decode(ghz, 50000);
    bench_loopback_udp(20000, 10, false);
    bench_loopback_udp(20000, 10, true);
    return 0;
}
