#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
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
        auto p = feed::mem::make_myalloc_unique<feed::ReorderBuffer<256>>(1);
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

void test_full_stack_recovery_to_book() {
    feed::net::SocketRuntime runtime;
    CHECK(runtime.ok());

    const auto session = feed::wire::make_session("STACKTEST1");
    auto ring = feed::mem::make_myalloc_unique<lfq::SpscSeqRingBuffer<lob::WireOrderMsg, 1024>>();
    auto book = feed::mem::make_myalloc_unique<lob::FlatTickOrderBook<65536>>(0, 4096);
    auto reorder = feed::mem::make_myalloc_unique<feed::ReorderBuffer<256>>(1);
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

    // Pinned consumer thread running FlatTickOrderBook.
    lob::CountingSink sink;
    std::thread consumer([&]() {
        lob::WireOrderMsg msg{};
        while (true) {
            ring->pop_spin(msg);
            if (msg.seq == UINT64_MAX) break;
            book->process(msg.cmd, sink);
        }
    });

    feed::AbArbitrator arb(1);
    feed::Fnv1a64 got_stream;
    uint64_t pushed = 0;
    auto submit = [&](const feed::OrderCommand& c) noexcept {
        (void)reorder->submit(c, [&](const feed::OrderCommand& ord) noexcept {
            got_stream.update_command(ord);
            adapter.translate(ord, [&](const lob::OrderCommand& lcmd) noexcept {
                lob::WireOrderMsg w{};
                w.cmd = lcmd;
                w.seq = ++pushed;
                ring->push_spin(w);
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

}  // namespace

int main() {
    RUN_TEST(test_myalloc_wrapper);
    RUN_TEST(test_itch_to_lob_adapter);
    RUN_TEST(test_full_stack_recovery_to_book);
    std::printf("\nSummary: %d full-stack tests run, %d failure(s)\n", g_tests, g_failures);
    return g_failures == 0 ? 0 : 1;
}
