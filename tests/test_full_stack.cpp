#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

#include "consistent_tick_generator.hpp"
#include "feed/ab_arbitrator.hpp"
#include "feed/checksum.hpp"
#include "feed/itch50.hpp"
#include "feed/lob_adapter.hpp"
#include "feed/myalloc_memory.hpp"
#include "feed/protocol.hpp"
#include "feed/recovery_client.hpp"
#include "feed/recovery_server.hpp"
#include "feed/reorder_buffer.hpp"
#include "feed/socket.hpp"
#include "lob/flat_tick_book.hpp"
#include "spsc_seq_ring_buffer.hpp"

namespace {

int g_failures = 0;
int g_tests = 0;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "FAIL [%s:%d]: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                         \
        }                                                                         \
    } while (0)

#define RUN_TEST(fn)                                          \
    do {                                                      \
        ++g_tests;                                            \
        const int before = g_failures;                        \
        fn();                                                 \
        std::printf("[%s] %s\n",                              \
                    g_failures == before ? "PASS" : "FAIL", #fn); \
    } while (0)

void test_myalloc_wrapper() {
    {
        auto p = feed::mem::make_myalloc_unique<feed::ReorderBuffer<256>>(uint64_t{1});
        CHECK(p != nullptr);
        CHECK((reinterpret_cast<std::uintptr_t>(p.get()) % 64) == 0);
        feed::mem::MyAllocBuffer<uint64_t> buf(1024);
        CHECK(buf.data() != nullptr);
        CHECK((reinterpret_cast<std::uintptr_t>(buf.data()) % 64) == 0);
        buf[512] = 0xDEADBEEFCAFEULL;
        CHECK(buf[512] == 0xDEADBEEFCAFEULL);
    }
    const auto st = feed::mem::query_myalloc_stats();
    CHECK(st.total_alloc_calls >= 2);
    CHECK(my_alloc_verify_heap() == 0);
}

void test_itch_to_lob_adapter() {
    feed::integration::ItchToLobAdapter adapter(1024, 1, 100, 0);
    std::vector<lob::OrderCommand> out;
    auto emit = [&](const lob::OrderCommand& c) noexcept { out.push_back(c); };

    // System event -> ignored.
    feed::OrderCommand sys{};
    sys.kind = feed::MsgKind::SystemEvent;
    sys.event_code = 'O';
    adapter.translate(sys, emit);
    CHECK(out.empty());

    // Wrong symbol (locate=2) -> filtered out.
    feed::OrderCommand other{};
    other.kind = feed::MsgKind::Add;
    other.stock_locate = 2;
    other.order_ref = 99;
    adapter.translate(other, emit);
    CHECK(out.empty());

    // Add buy 500 @ $185.0000 -> 18500 ticks.
    feed::OrderCommand add{};
    add.kind = feed::MsgKind::Add;
    add.stock_locate = 1;
    add.order_ref = 10;
    add.side = feed::Side::Buy;
    add.shares = 500;
    add.price = 1850000;
    adapter.translate(add, emit);
    CHECK(out.size() == 1);
    CHECK(out[0].cmd_type == lob::CmdType::Add && out[0].order_id == 10 &&
          out[0].price == 18500 && out[0].qty == 500 && out[0].side == lob::Side::Buy);

    // Partial cancel 200 -> Modify qty=300 @ 18500.
    feed::OrderCommand cx{};
    cx.kind = feed::MsgKind::Cancel;
    cx.stock_locate = 1;
    cx.order_ref = 10;
    cx.shares = 200;
    adapter.translate(cx, emit);
    CHECK(out.size() == 2);
    CHECK(out[1].cmd_type == lob::CmdType::Modify && out[1].qty == 300 && out[1].price == 18500);

    // Replace 10 -> 11, qty=400 @ $185.0500 -> Cancel(10) + Add(11, Buy, 400, 18505).
    feed::OrderCommand rep{};
    rep.kind = feed::MsgKind::Modify;
    rep.stock_locate = 1;
    rep.order_ref = 10;
    rep.new_order_ref = 11;
    rep.shares = 400;
    rep.price = 1850500;
    adapter.translate(rep, emit);
    CHECK(out.size() == 4);
    CHECK(out[2].cmd_type == lob::CmdType::Cancel && out[2].order_id == 10);
    CHECK(out[3].cmd_type == lob::CmdType::Add && out[3].order_id == 11 &&
          out[3].side == lob::Side::Buy && out[3].qty == 400 && out[3].price == 18505);

    // Execute 400 (full fill) -> Cancel(11).
    feed::OrderCommand ex{};
    ex.kind = feed::MsgKind::Execute;
    ex.stock_locate = 1;
    ex.order_ref = 11;
    ex.shares = 400;
    adapter.translate(ex, emit);
    CHECK(out.size() == 5);
    CHECK(out[4].cmd_type == lob::CmdType::Cancel && out[4].order_id == 11);

    // Trade print -> ignored.
    feed::OrderCommand tr{};
    tr.kind = feed::MsgKind::Trade;
    tr.stock_locate = 1;
    adapter.translate(tr, emit);
    CHECK(out.size() == 5);
    CHECK(adapter.stats().trade_prints == 1);
    CHECK(adapter.stats().itch_filtered_out == 1);
}

void test_sparse_64bit_order_refs() {
    constexpr uint64_t kRef1 = 0x00123456789ABCDEULL;
    constexpr uint64_t kRef2 = 0xFEDCBA9876543210ULL;
    constexpr uint64_t kRef3 = 0x7000000000000007ULL;

    feed::integration::ItchToLobAdapter adapter(std::size_t{64}, 1, 100, 0);
    auto book = feed::mem::make_myalloc_unique<
        lob::FlatTickOrderBook<65536, lob::SwissOrderMap>>(lob::Price{0}, std::size_t{64});
    lob::CountingSink sink;
    auto push = [&](const lob::OrderCommand& lcmd) noexcept {
        book->process(lcmd, sink);
    };

    feed::OrderCommand add{};
    add.kind = feed::MsgKind::Add;
    add.stock_locate = 1;
    add.order_ref = kRef1;
    add.side = feed::Side::Buy;
    add.shares = 500;
    add.price = 1850000;
    adapter.translate(add, push);

    feed::OrderCommand rep{};
    rep.kind = feed::MsgKind::Modify;
    rep.stock_locate = 1;
    rep.order_ref = kRef1;
    rep.new_order_ref = kRef2;
    rep.shares = 400;
    rep.price = 1850500;
    adapter.translate(rep, push);

    feed::OrderCommand sell{};
    sell.kind = feed::MsgKind::Add;
    sell.stock_locate = 1;
    sell.order_ref = kRef3;
    sell.side = feed::Side::Sell;
    sell.shares = 150;
    sell.price = 1851000;
    adapter.translate(sell, push);

    CHECK(sink.rejected == 0);
    CHECK(adapter.stats().untracked_refs == 0);
    CHECK(adapter.active_refs() == 2);
    CHECK(book->active_orders() == 2);
    CHECK(book->validate_invariants().ok);
    const auto tob = book->top_of_book();
    CHECK(tob.has_bid && tob.best_bid == 18505 && tob.bid_qty == 400);
    CHECK(tob.has_ask && tob.best_ask == 18510 && tob.ask_qty == 150);

    // Cancel kRef2 -> only kRef3 remains.
    feed::OrderCommand cx{};
    cx.kind = feed::MsgKind::Cancel;
    cx.stock_locate = 1;
    cx.order_ref = kRef2;
    cx.shares = 0;
    adapter.translate(cx, push);
    CHECK(adapter.active_refs() == 1);
    CHECK(book->active_orders() == 1);
    CHECK(book->validate_invariants().ok);
    CHECK(my_alloc_verify_heap() == 0);
}

void test_full_stack_recovery_to_book() {
    feed::net::SocketRuntime runtime;
    CHECK(runtime.ok());

    const auto session = feed::wire::make_session("STACKTEST1");
    auto ring = feed::mem::make_myalloc_unique<lfq::SpscSeqRingBuffer<lob::WireOrderMsg, 1024>>();
    auto book = feed::mem::make_myalloc_unique<
        lob::FlatTickOrderBook<65536, lob::SwissOrderMap>>(lob::Price{0}, std::size_t{4096});
    auto reorder = feed::mem::make_myalloc_unique<feed::ReorderBuffer<256>>(uint64_t{1});
    feed::integration::ItchToLobAdapter adapter(128, 1, 100, 0);

    // Build 4 ITCH messages: Buy 500@100.00, Sell 200@100.00 (crosses -> 200 trade!),
    // Buy 300@99.90, Sell 100@100.10.
    std::array<feed::OrderCommand, 4> cmds{};
    cmds[0].seq_num = 1; cmds[0].kind = feed::MsgKind::Add; cmds[0].stock_locate = 1;
    cmds[0].order_ref = 1; cmds[0].side = feed::Side::Buy; cmds[0].shares = 500; cmds[0].price = 1000000;
    cmds[1].seq_num = 2; cmds[1].kind = feed::MsgKind::Add; cmds[1].stock_locate = 1;
    cmds[1].order_ref = 2; cmds[1].side = feed::Side::Sell; cmds[1].shares = 200; cmds[1].price = 1000000;
    cmds[2].seq_num = 3; cmds[2].kind = feed::MsgKind::Add; cmds[2].stock_locate = 1;
    cmds[2].order_ref = 3; cmds[2].side = feed::Side::Buy; cmds[2].shares = 300; cmds[2].price = 999000;
    cmds[3].seq_num = 4; cmds[3].kind = feed::MsgKind::Add; cmds[3].stock_locate = 1;
    cmds[3].order_ref = 4; cmds[3].side = feed::Side::Sell; cmds[3].shares = 100; cmds[3].price = 1001000;

    feed::recovery::ReplayStore store(cmds.size());
    feed::Fnv1a64 ref_stream;
    for (const auto& c : cmds) {
        CHECK(store.record_command(c));
        ref_stream.update_command(c);
    }

    feed::recovery::TcpRecoveryServer server(store, session);
    CHECK(server.start("127.0.0.1", 0));

    feed::recovery::TcpRecoveryClient client(session);
    CHECK(client.connect("127.0.0.1", server.bound_port()));
    feed::net::Poller poller;
    uint32_t reg = client.desired_poll_events();
    CHECK(poller.add(client.raw_handle(), reg, 1));

    // Pinned consumer thread using zero-copy try_peek/consume on SpscSeqRingBuffer.
    lob::CountingSink sink;
    std::thread consumer([&]() {
        while (true) {
            const lob::WireOrderMsg* slot = nullptr;
            while ((slot = ring->try_peek()) == nullptr) {
                lfq::cpu_relax();
            }
            if (slot->seq == UINT64_MAX) {
                ring->consume();
                break;
            }
            book->process(slot->cmd, sink);
            ring->consume();
        }
    });

    feed::AbArbitrator arb(1);
    feed::Fnv1a64 got_stream;
    uint64_t pushed = 0;
    auto submit = [&](const feed::OrderCommand& c) noexcept {
        (void)reorder->submit(c, [&](const feed::OrderCommand& ord) noexcept {
            got_stream.update_command(ord);
            adapter.translate(ord, [&](const lob::OrderCommand& lcmd) noexcept {
                lob::WireOrderMsg* slot = nullptr;
                while ((slot = ring->try_reserve()) == nullptr) {
                    lfq::cpu_relax();
                }
                slot->cmd = lcmd;
                slot->seq = ++pushed;
                slot->enqueue_tsc = 0;
                ring->commit();
            });
        });
    };

    // Deliver seq 1 and seq 4 over UDP-like feed, dropping [2..3] to force TCP gap-fill!
    feed::wire::PacketBuilder b1, b4;
    b1.reset(1); CHECK(b1.append(cmds[0])); const std::size_t l1 = b1.finalize();
    b4.reset(4); CHECK(b4.append(cmds[3])); const std::size_t l4 = b4.finalize();
    (void)arb.process(feed::FeedLeg::A, b1.data(), l1, submit);
    (void)arb.process(feed::FeedLeg::A, b4.data(), l4, submit);
    CHECK(arb.tracker().pending_gap_count() == 1);
    CHECK(client.enqueue_gap(feed::GapRange{2, 3}));

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (arb.tracker().has_gaps() && std::chrono::steady_clock::now() < deadline) {
        server.poll_once(1);
        const uint32_t want = client.desired_poll_events();
        if (want != reg) {
            (void)poller.modify(client.raw_handle(), want, 1);
            reg = want;
        }
        std::array<feed::net::ReadyEvent, 2> evs{};
        const int n = poller.wait(evs, 1);
        if (n > 0) {
            client.poll_step(evs[0].events, [&](uint64_t seq, const std::byte* msg, std::size_t len) noexcept {
                (void)arb.handler().process_recovered_message(seq, msg, len, submit);
            });
        }
    }

    lob::WireOrderMsg stop{};
    stop.seq = UINT64_MAX;
    ring->push_spin(stop);
    consumer.join();

    const auto inv = book->validate_invariants();
    const auto tob = book->top_of_book();
    CHECK(got_stream.value() == ref_stream.value());
    CHECK(!arb.tracker().has_gaps());
    CHECK(reorder->empty());
    CHECK(pushed == 4);
    CHECK(sink.trades == 1 && sink.traded_qty == 200);
    CHECK(tob.has_bid && tob.best_bid == 10000 && tob.bid_qty == 300);
    CHECK(tob.has_ask && tob.best_ask == 10010 && tob.ask_qty == 100);
    CHECK(book->active_orders() == 3);
    CHECK(inv.ok);
    CHECK(my_alloc_verify_heap() == 0);
}

bool snapshots_equal(const feed::sim::RefBookSnapshot& ref,
                     const lob::BookSnapshot& actual) {
    if (ref.total_orders != actual.total_orders ||
        ref.bid_total_qty != actual.bid_total_qty ||
        ref.ask_total_qty != actual.ask_total_qty ||
        ref.bids.size() != actual.bids.size() ||
        ref.asks.size() != actual.asks.size()) {
        return false;
    }
    auto eq_side = [](const std::vector<feed::sim::RefLevel>& r,
                      const std::vector<lob::LevelSnapshot>& a) {
        for (std::size_t i = 0; i < r.size(); ++i) {
            if (r[i].price_ticks != a[i].price ||
                r[i].total_qty != a[i].total_qty ||
                r[i].orders.size() != a[i].orders.size()) {
                return false;
            }
            for (std::size_t j = 0; j < r[i].orders.size(); ++j) {
                const lob::Side s = (r[i].orders[j].side == feed::Side::Buy)
                    ? lob::Side::Buy : lob::Side::Sell;
                if (r[i].orders[j].order_id != a[i].orders[j].id ||
                    r[i].orders[j].price_ticks != a[i].orders[j].price ||
                    r[i].orders[j].qty != a[i].orders[j].qty ||
                    s != a[i].orders[j].side) {
                    return false;
                }
            }
        }
        return true;
    };
    return eq_side(ref.bids, actual.bids) && eq_side(ref.asks, actual.asks);
}

void test_consistent_exchange_l3_parity() {
    constexpr std::size_t kMsgs = 5000;
    feed::sim::ConsistentTickGenerator gen(
        kMsgs, feed::sim::ConsistentMode::ExchangeL3, 0x1337C0DEULL, 1, "AAPL");
    feed::integration::ItchToLobAdapter adapter(kMsgs * 2 + 64, 1, 100, 0);
    auto book = feed::mem::make_myalloc_unique<lob::FlatTickOrderBook<65536, lob::SwissOrderMap>>(lob::Price{0}, std::size_t{65536});
    lob::CountingSink sink;

    while (gen.has_next()) {
        const feed::OrderCommand cmd = gen.next();
        adapter.translate(cmd, [&](const lob::OrderCommand& lcmd) noexcept {
            book->process(lcmd, sink);
        });
    }

    CHECK(sink.rejected == 0);
    CHECK(adapter.stats().untracked_refs == 0);
    CHECK(adapter.stats().trade_prints > 0);
    CHECK(adapter.stats().executes_emitted > 0);
    CHECK(adapter.stats().replaces_emitted > 0);
    CHECK(book->validate_invariants().ok);
    CHECK(snapshots_equal(gen.reference_book().snapshot(), book->snapshot()));
    CHECK(my_alloc_verify_heap() == 0);
}

void test_consistent_crossing_match_parity() {
    constexpr std::size_t kMsgs = 5000;
    feed::sim::ConsistentTickGenerator gen(
        kMsgs, feed::sim::ConsistentMode::CrossingMatch, 0xABCD9876ULL, 1, "AAPL");
    feed::integration::ItchToLobAdapter adapter(kMsgs * 2 + 64, 1, 100, 0);
    auto book = feed::mem::make_myalloc_unique<lob::FlatTickOrderBook<65536, lob::SwissOrderMap>>(lob::Price{0}, std::size_t{65536});
    lob::CountingSink sink;

    while (gen.has_next()) {
        const feed::OrderCommand cmd = gen.next();
        adapter.translate(cmd, [&](const lob::OrderCommand& lcmd) noexcept {
            book->process(lcmd, sink);
        });
    }

    CHECK(sink.rejected == 0);
    CHECK(adapter.stats().untracked_refs == 0);
    CHECK(gen.reference_book().trade_count() > 0);
    CHECK(sink.trades == gen.reference_book().trade_count());
    CHECK(sink.traded_qty == gen.reference_book().traded_qty());
    CHECK(book->validate_invariants().ok);
    CHECK(snapshots_equal(gen.reference_book().snapshot(), book->snapshot()));
    CHECK(my_alloc_verify_heap() == 0);
}

void test_udp_recv_batch() {
    feed::net::SocketRuntime runtime;
    CHECK(runtime.ok());

    feed::net::UdpSocket rx;
    CHECK(rx.open_receiver("127.0.0.1", 0, true, true, 1024 * 1024));
    feed::net::UdpSocket tx;
    CHECK(tx.open_sender(false, 1024 * 1024));
    CHECK(tx.connect_peer("127.0.0.1", rx.bound_port()));

    constexpr int kCount = 8;
    feed::wire::PacketBuilder b;
    for (int i = 0; i < kCount; ++i) {
        const std::size_t len = b.finalize_heartbeat(static_cast<uint64_t>(i + 1));
        CHECK(tx.send(b.data(), len).status == feed::net::IoStatus::Ok);
    }

    constexpr std::size_t kStride = 128;
    std::array<std::byte, 16 * kStride> slab{};
    std::array<std::size_t, 16> lens{};
    int total_got = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (total_got < kCount && std::chrono::steady_clock::now() < deadline) {
        const auto br = rx.recv_batch(slab.data(), kStride, 16, lens);
        if (br.status == feed::net::IoStatus::Ok) {
            for (std::size_t i = 0; i < br.count; ++i) {
                CHECK(lens[i] == feed::wire::kPacketHeaderSize);
                feed::PacketHeader hdr{};
                CHECK(feed::parse_packet_header(
                          slab.data() + i * kStride, lens[i], hdr) ==
                      feed::ParseStatus::Heartbeat);
                ++total_got;
            }
        } else if (br.status == feed::net::IoStatus::WouldBlock) {
            (void)rx.wait_readable(50);
        } else {
            CHECK(false);
            break;
        }
    }
    CHECK(total_got == kCount);
}

void test_itch50_to_lob_delete_and_mpid() {
    auto adapter = feed::mem::make_myalloc_unique<feed::integration::ItchToLobAdapter>(
        std::size_t{256}, uint16_t{1}, 100u, lob::Price{0});
    auto book = feed::mem::make_myalloc_unique<lob::FlatTickOrderBook<65536, lob::SwissOrderMap>>(
        lob::Price{0}, std::size_t{256});
    lob::CountingSink sink;
    std::array<std::byte, feed::itch50::kMaxMessageSize> buf{};
    feed::OrderCommand decoded{};
    feed::itch50::DecodeMeta meta{};

    feed::OrderCommand add{};
    add.stock_locate = 1;
    add.timestamp_ns = 34200'000'000'001ULL;
    add.order_ref = 0xDEAD'BEEF'0000'0001ULL;
    add.side = feed::Side::Buy;
    add.shares = 500;
    add.stock = feed::make_stock("AAPL");
    add.price = 1850000u;

    const std::size_t n_f = feed::itch50::encode_add_order(buf.data(), buf.size(), add, true, {'G', 'S', 'C', 'O'});
    CHECK(feed::itch50::decode_message(buf.data(), n_f, 1, decoded, &meta) == feed::itch50::DecodeStatus::Ok);
    CHECK(meta.has_mpid);
    adapter->translate(decoded, [&](const lob::OrderCommand& lc) noexcept { book->process(lc, sink); });
    CHECK(book->active_orders() == 1);
    CHECK(book->top_of_book().bid_qty == 500);

    // Partial 'C' (Order Executed with Price): leaves 300 shares resting.
    feed::OrderCommand exec = add;
    exec.shares = 200;
    exec.price = 1850100u;
    exec.match_number = 77;
    const std::size_t n_c = feed::itch50::encode_order_execute(buf.data(), buf.size(), exec, true, 'Y');
    CHECK(feed::itch50::decode_message(buf.data(), n_c, 2, decoded, &meta) == feed::itch50::DecodeStatus::Ok);
    adapter->translate(decoded, [&](const lob::OrderCommand& lc) noexcept { book->process(lc, sink); });
    CHECK(book->active_orders() == 1);
    CHECK(book->top_of_book().bid_qty == 300);

    // Full 'D' (Order Delete): removes remaining 300 shares cleanly.
    const std::size_t n_d = feed::itch50::encode_order_delete(buf.data(), buf.size(), add);
    CHECK(feed::itch50::decode_message(buf.data(), n_d, 3, decoded, &meta) == feed::itch50::DecodeStatus::Ok);
    adapter->translate(decoded, [&](const lob::OrderCommand& lc) noexcept { book->process(lc, sink); });
    CHECK(book->active_orders() == 0);
    CHECK(sink.rejected == 0);
    CHECK(book->validate_invariants().ok);
}

}  // namespace

int main() {
    RUN_TEST(test_myalloc_wrapper);
    RUN_TEST(test_itch_to_lob_adapter);
    RUN_TEST(test_sparse_64bit_order_refs);
    RUN_TEST(test_full_stack_recovery_to_book);
    RUN_TEST(test_consistent_exchange_l3_parity);
    RUN_TEST(test_consistent_crossing_match_parity);
    RUN_TEST(test_udp_recv_batch);
    RUN_TEST(test_itch50_to_lob_delete_and_mpid);
    std::printf("\nSummary: %d full-stack tests run, %d failure(s)\n", g_tests, g_failures);
    return g_failures == 0 ? 0 : 1;
}
