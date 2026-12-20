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
#include <new>
#include <span>
#include <thread>
#include <vector>

#include "feed/ab_arbitrator.hpp"
#include "feed/checksum.hpp"
#include "feed/decoder.hpp"
#include "feed/endian.hpp"
#include "feed/feed_handler.hpp"
#include "feed/order_command.hpp"
#include "feed/protocol.hpp"
#include "feed/recovery_client.hpp"
#include "feed/recovery_protocol.hpp"
#include "feed/recovery_server.hpp"
#include "feed/reorder_buffer.hpp"
#include "feed/sequence_tracker.hpp"
#include "feed/socket.hpp"
#include "../src/tick_generator.hpp"

// Global allocation counter to prove zero heap allocations on the hot path.
namespace {

std::atomic<bool> g_track_allocs{false};
std::atomic<std::size_t> g_alloc_count{0};

}  // namespace

void* operator new(std::size_t sz) {
    if (g_track_allocs.load(std::memory_order_relaxed)) {
        g_alloc_count.fetch_add(1, std::memory_order_relaxed);
    }
    void* p = std::malloc(sz == 0 ? 1 : sz);
    if (!p) {
        throw std::bad_alloc{};
    }
    return p;
}

void* operator new[](std::size_t sz) {
    if (g_track_allocs.load(std::memory_order_relaxed)) {
        g_alloc_count.fetch_add(1, std::memory_order_relaxed);
    }
    void* p = std::malloc(sz == 0 ? 1 : sz);
    if (!p) {
        throw std::bad_alloc{};
    }
    return p;
}

void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

namespace {

int g_failures = 0;
int g_tests_run = 0;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "FAIL [%s:%d]: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

#define RUN_TEST(fn)                                  \
    do {                                              \
        ++g_tests_run;                                \
        const int before = g_failures;                \
        fn();                                         \
        std::printf("[%s] %s\n",                      \
                    g_failures == before ? "PASS" : "FAIL", #fn); \
    } while (0)

std::vector<feed::OrderCommand> make_sample_commands() {
    std::vector<feed::OrderCommand> cmds;
    {
        feed::OrderCommand c{};
        c.seq_num = 1;
        c.kind = feed::MsgKind::SystemEvent;
        c.stock_locate = 0;
        c.tracking_number = 1;
        c.timestamp_ns = 1700000000000000100ULL;
        c.event_code = 'O';
        cmds.push_back(c);
    }
    {
        feed::OrderCommand c{};
        c.seq_num = 2;
        c.kind = feed::MsgKind::Add;
        c.stock_locate = 1;
        c.tracking_number = 2;
        c.timestamp_ns = 1700000000000000200ULL;
        c.order_ref = 1001ULL;
        c.side = feed::Side::Buy;
        c.shares = 500;
        c.stock = feed::make_stock("AAPL");
        c.price = 1854200;
        cmds.push_back(c);
    }
    {
        feed::OrderCommand c{};
        c.seq_num = 3;
        c.kind = feed::MsgKind::Cancel;
        c.stock_locate = 1;
        c.tracking_number = 3;
        c.timestamp_ns = 1700000000000000300ULL;
        c.order_ref = 1001ULL;
        c.shares = 100;
        cmds.push_back(c);
    }
    {
        feed::OrderCommand c{};
        c.seq_num = 4;
        c.kind = feed::MsgKind::Modify;
        c.stock_locate = 1;
        c.tracking_number = 4;
        c.timestamp_ns = 1700000000000000400ULL;
        c.order_ref = 1001ULL;
        c.new_order_ref = 1002ULL;
        c.shares = 400;
        c.price = 1854500;
        cmds.push_back(c);
    }
    {
        feed::OrderCommand c{};
        c.seq_num = 5;
        c.kind = feed::MsgKind::Execute;
        c.stock_locate = 1;
        c.tracking_number = 5;
        c.timestamp_ns = 1700000000000000500ULL;
        c.order_ref = 1002ULL;
        c.shares = 200;
        c.match_number = 90001ULL;
        cmds.push_back(c);
    }
    {
        feed::OrderCommand c{};
        c.seq_num = 6;
        c.kind = feed::MsgKind::Trade;
        c.stock_locate = 2;
        c.tracking_number = 6;
        c.timestamp_ns = 1700000000000000600ULL;
        c.order_ref = 2001ULL;
        c.side = feed::Side::Sell;
        c.shares = 300;
        c.stock = feed::make_stock("BRK.B   ");
        c.price = 4251000;
        c.match_number = 90002ULL;
        cmds.push_back(c);
    }
    return cmds;
}

void test_endian_unaligned() {
    std::array<std::byte, 32> buf{};
    for (std::size_t off = 0; off < 8; ++off) {
        feed::endian::store_be16(buf.data() + off, 0x1234u);
        CHECK(feed::endian::load_be16(buf.data() + off) == 0x1234u);
        CHECK(std::to_integer<uint8_t>(buf[off]) == 0x12u);
        CHECK(std::to_integer<uint8_t>(buf[off + 1]) == 0x34u);

        feed::endian::store_be32(buf.data() + off, 0x89ABCDEFu);
        CHECK(feed::endian::load_be32(buf.data() + off) == 0x89ABCDEFu);

        feed::endian::store_be64(buf.data() + off, 0x0102030405060708ULL);
        CHECK(feed::endian::load_be64(buf.data() + off) == 0x0102030405060708ULL);
        CHECK(std::to_integer<uint8_t>(buf[off]) == 0x01u);
        CHECK(std::to_integer<uint8_t>(buf[off + 7]) == 0x08u);
    }
}

void test_protocol_roundtrip_and_alignment() {
    const auto cmds = make_sample_commands();
    feed::wire::PacketBuilder builder(feed::wire::make_session("TEST0001"));
    builder.reset(1);
    for (const auto& c : cmds) {
        CHECK(builder.append(c));
    }
    const std::size_t pkt_len = builder.finalize();

    // Test at unaligned offsets 0..7.
    std::array<std::byte, feed::wire::kMaxMtuPayload + 16> scratch{};
    for (std::size_t off = 0; off < 8; ++off) {
        std::memcpy(scratch.data() + off, builder.data(), pkt_len);
        std::array<feed::OrderCommand, 6> decoded{};
        std::size_t n = 0;
        const auto res = feed::decode_packet(
            scratch.data() + off, pkt_len,
            [&](const feed::OrderCommand& c) noexcept {
                if (n < decoded.size()) {
                    decoded[n] = c;
                }
                ++n;
            });
        CHECK(res.status == feed::ParseStatus::Ok);
        CHECK(res.messages_decoded == cmds.size());
        CHECK(n == cmds.size());
        CHECK(res.header.first_seq == 1);
        CHECK(res.header.message_count == cmds.size());
        CHECK(std::string_view(res.header.session.data(), feed::kSessionIdLen) == "TEST0001  ");
        for (std::size_t i = 0; i < cmds.size(); ++i) {
            CHECK(decoded[i] == cmds[i]);
        }
        CHECK(decoded[1].stock_view() == "AAPL");
        CHECK(decoded[5].stock_view() == "BRK.B");
    }

    // Verify reusing a dirty OrderCommand leaves no stale fields behind.
    std::array<std::byte, feed::wire::kMaxMessageSize> raw{};
    const std::size_t len = feed::wire::encode_message(raw.data(), raw.size(), cmds[0]);
    feed::OrderCommand dirty = cmds[5];
    const auto st = feed::decode_message(raw.data(), len, 1, dirty);
    CHECK(st == feed::ParseStatus::Ok);
    CHECK(dirty == cmds[0]);
}

void test_malformed_packets() {
    const auto cmds = make_sample_commands();
    feed::wire::PacketBuilder builder;
    builder.reset(1);
    CHECK(builder.append(cmds[1]));
    const std::size_t pkt_len = builder.finalize();

    auto noop = [](const feed::OrderCommand&) noexcept {};

    // Truncated headers.
    for (std::size_t t : {std::size_t{0}, std::size_t{1}, std::size_t{10}, std::size_t{19}}) {
        const auto res = feed::decode_packet(builder.data(), t, noop);
        CHECK(res.status == feed::ParseStatus::BufferTooShort);
    }

    // Truncated length prefix and body.
    CHECK(feed::decode_packet(builder.data(), 21, noop).status == feed::ParseStatus::BufferTooShort);
    CHECK(feed::decode_packet(builder.data(), pkt_len - 1, noop).status ==
          feed::ParseStatus::InvalidMessageLength);

    // Trailing garbage byte.
    std::array<std::byte, 128> buf{};
    std::memcpy(buf.data(), builder.data(), pkt_len);
    buf[pkt_len] = std::byte{0xAA};
    CHECK(feed::decode_packet(buf.data(), pkt_len + 1, noop).status ==
          feed::ParseStatus::InvalidMessageLength);

    // Unknown message type.
    std::memcpy(buf.data(), builder.data(), pkt_len);
    buf[feed::wire::kPacketHeaderSize + 2] = std::byte{'Z'};
    CHECK(feed::decode_packet(buf.data(), pkt_len, noop).status ==
          feed::ParseStatus::UnknownMessageType);

    // Invalid side byte (rejected atomically before callback fires).
    std::memcpy(buf.data(), builder.data(), pkt_len);
    buf[feed::wire::kPacketHeaderSize + 2 + 21] = std::byte{'Q'};
    int emitted = 0;
    const auto bad_side = feed::decode_packet(buf.data(), pkt_len, [&](const feed::OrderCommand&) noexcept {
        ++emitted;
    });
    CHECK(bad_side.status == feed::ParseStatus::InvalidField);
    CHECK(emitted == 0);

    // Sequence overflow.
    feed::wire::PacketBuilder ov;
    ov.reset(std::numeric_limits<uint64_t>::max() - 1);
    CHECK(ov.append(cmds[0]));
    CHECK(ov.append(cmds[0]));
    CHECK(ov.append(cmds[0]));
    const std::size_t ov_len = ov.finalize();
    CHECK(feed::decode_packet(ov.data(), ov_len, noop).status == feed::ParseStatus::SeqOverflow);

    // Heartbeat / EOS with extra trailing bytes rejected.
    const std::size_t hb_len = builder.finalize_heartbeat(10);
    CHECK(feed::decode_packet(builder.data(), hb_len, noop).status == feed::ParseStatus::Heartbeat);
    std::memcpy(buf.data(), builder.data(), hb_len);
    CHECK(feed::decode_packet(buf.data(), hb_len + 1, noop).status ==
          feed::ParseStatus::InvalidMessageLength);

    const std::size_t eos_len = builder.finalize_end_of_session(10);
    CHECK(feed::decode_packet(builder.data(), eos_len, noop).status ==
          feed::ParseStatus::EndOfSession);

    // MTU cap enforcement in PacketBuilder.
    feed::wire::PacketBuilder full;
    full.reset(1);
    int added = 0;
    while (full.append(cmds[5])) {
        ++added;
    }
    CHECK(added == 30);  // (1472 - 20) / (46 + 2) == 30
    CHECK(!full.can_append(cmds[5].kind));
    CHECK(full.finalize() <= feed::wire::kMaxMtuPayload);
}

void test_zero_heap_allocations() {
    const auto cmds = make_sample_commands();
    std::array<std::byte, feed::wire::kMaxMtuPayload> pkt{};
    std::size_t pkt_len = 0;

    g_alloc_count.store(0, std::memory_order_relaxed);
    g_track_allocs.store(true, std::memory_order_relaxed);

    feed::wire::PacketBuilder builder;
    builder.reset(1);
    for (const auto& c : cmds) {
        (void)builder.append(c);
    }
    pkt_len = builder.finalize();
    std::memcpy(pkt.data(), builder.data(), pkt_len);

    feed::FeedHandler handler(1);
    feed::Fnv1a64 cs;
    uint64_t count = 0;
    const auto r1 = handler.process_datagram(
        pkt.data(), pkt_len, [&](const feed::OrderCommand& c) noexcept {
            cs.update_command(c);
            ++count;
        });

    // Trigger duplicate and gap/fill paths too.
    const auto r2 = handler.process_datagram(pkt.data(), pkt_len, [&](const feed::OrderCommand&) noexcept {});
    builder.reset(10);
    (void)builder.append(cmds[0]);
    const std::size_t gap_len = builder.finalize();
    const auto r3 = handler.process_datagram(builder.data(), gap_len, [&](const feed::OrderCommand&) noexcept {});
    builder.reset(7);
    (void)builder.append(cmds[0]);
    (void)builder.append(cmds[1]);
    (void)builder.append(cmds[2]);
    const std::size_t fill_len = builder.finalize();
    const auto r4 = handler.process_datagram(builder.data(), fill_len, [&](const feed::OrderCommand&) noexcept {});

    g_track_allocs.store(false, std::memory_order_relaxed);

    CHECK(g_alloc_count.load(std::memory_order_relaxed) == 0);
    CHECK(r1.messages_emitted == 6 && count == 6);
    CHECK(r2.seq.status == feed::SeqStatus::Duplicate);
    CHECK(r3.seq.status == feed::SeqStatus::GapDetected);
    CHECK(r4.seq.status == feed::SeqStatus::GapFill);
    CHECK(!handler.tracker().has_gaps());
}

void test_sequence_tracker_edge_cases() {
    feed::SequenceTracker tr(1);
    std::array<feed::GapRange, 64> acc{};

    // In-order [1..3].
    auto d = tr.on_packet(1, 3, acc);
    CHECK(d.status == feed::SeqStatus::InOrder && d.all_accepted && d.accepted_msgs == 3);
    CHECK(tr.expected_seq() == 4);

    // Exact duplicate [1..3].
    d = tr.on_packet(1, 3, acc);
    CHECK(d.status == feed::SeqStatus::Duplicate && d.all_duplicate && d.duplicate_msgs == 3);

    // Gap: receive [8..10] -> missing [4..7].
    d = tr.on_packet(8, 3, acc);
    CHECK(d.status == feed::SeqStatus::GapDetected);
    CHECK((d.new_gap == feed::GapRange{4, 7}));
    CHECK(tr.pending_gap_count() == 1);
    CHECK(tr.pending_missing_messages() == 4);

    // Partial overlap across gap: [2..6] -> accept ONLY [4..6], leave [7..7].
    d = tr.on_packet(2, 5, acc);
    CHECK(d.status == feed::SeqStatus::PartialOverlap);
    CHECK(d.accepted_msgs == 3 && d.duplicate_msgs == 2);
    CHECK(d.accepted_range_count == 1 && (acc[0] == feed::GapRange{4, 6}));
    CHECK(tr.pending_gap_count() == 1 && (tr.pending_gaps()[0] == feed::GapRange{7, 7}));

    // Close final missing message [7..7].
    d = tr.on_packet(7, 1, acc);
    CHECK(d.status == feed::SeqStatus::GapFill && d.gaps_closed == 1 && d.all_accepted);
    CHECK(!tr.has_gaps());

    // Middle-split gap fill: [11..11] ok, [18..20] opens [12..17].
    CHECK(tr.on_packet(11, 1, acc).status == feed::SeqStatus::InOrder);
    d = tr.on_packet(18, 3, acc);
    CHECK(d.status == feed::SeqStatus::GapDetected && (d.new_gap == feed::GapRange{12, 17}));
    d = tr.on_packet(14, 2, acc);
    CHECK(d.status == feed::SeqStatus::GapFill && d.gaps_closed == 0);
    CHECK(tr.pending_gap_count() == 2);
    CHECK((tr.pending_gaps()[0] == feed::GapRange{12, 13}));
    CHECK((tr.pending_gaps()[1] == feed::GapRange{16, 17}));
    // Close both sides with one overlapping packet [12..18].
    d = tr.on_packet(12, 7, acc);
    CHECK(d.status == feed::SeqStatus::PartialOverlap);
    CHECK(d.accepted_msgs == 4 && d.duplicate_msgs == 3 && d.gaps_closed == 2);
    CHECK(d.accepted_range_count == 2);
    CHECK((acc[0] == feed::GapRange{12, 13}));
    CHECK((acc[1] == feed::GapRange{16, 17}));
    CHECK(!tr.has_gaps());

    // Overlap extending beyond expected_seq_: [19..23] when expected=21.
    d = tr.on_packet(19, 5, acc);
    CHECK(d.status == feed::SeqStatus::PartialOverlap);
    CHECK(d.accepted_msgs == 3 && d.duplicate_msgs == 2);
    CHECK(d.accepted_range_count == 1 && (acc[0] == feed::GapRange{21, 23}));
    CHECK(tr.expected_seq() == 24);

    // Heartbeat detecting silent gap [24..26].
    d = tr.on_packet(24, feed::wire::kMsgCountHeartbeat);
    CHECK(d.status == feed::SeqStatus::Heartbeat && d.is_heartbeat);
    d = tr.on_packet(27, feed::wire::kMsgCountHeartbeat);
    CHECK(d.status == feed::SeqStatus::GapDetected && d.is_heartbeat);
    CHECK((d.new_gap == feed::GapRange{24, 26}));
    CHECK(tr.expected_seq() == 27);

    // Invalid sequences.
    CHECK(tr.on_packet(0, 1).status == feed::SeqStatus::InvalidSequence);
    CHECK(tr.on_packet(std::numeric_limits<uint64_t>::max(), 1).status ==
          feed::SeqStatus::InvalidSequence);

    // Gap table overflow safety with small capacity.
    feed::SequenceTrackerBase<4> tiny(1);
    for (uint64_t i = 0; i < 6; ++i) {
        (void)tiny.on_packet(2 + i * 2, 1);
    }
    CHECK(tiny.pending_gap_count() == 4);
    CHECK(tiny.stats().gap_table_overflows == 2);
}

void test_known_checksum_sensitivity() {
    const auto cmds = make_sample_commands();
    feed::Fnv1a64 h;
    for (const auto& c : cmds) {
        h.update_command(c);
    }
    const uint64_t golden = h.value();
    std::printf("  [info] sample 6-msg golden FNV-1a 64: 0x%016" PRIx64 "\n", golden);

    // Golden constant independently computed by a Python reference implementation.
    constexpr uint64_t kExpectedGolden = 0xafacc448b50dfe22ULL;
    CHECK(golden == kExpectedGolden);

    // Any single-field mutation must change the checksum.
    auto mut = cmds;
    mut[1].price += 1;
    feed::Fnv1a64 hm;
    for (const auto& c : mut) {
        hm.update_command(c);
    }
    CHECK(hm.value() != golden);
}

void test_loopback_udp_in_order_and_gap_fill() {
    feed::net::SocketRuntime runtime;
    CHECK(runtime.ok());

    feed::net::UdpSocket rx;
    CHECK(rx.open_receiver("127.0.0.1", 0, true, true, 1024 * 1024));
    feed::net::UdpSocket tx;
    CHECK(tx.open_sender(false, 1024 * 1024));
    CHECK(tx.connect_peer("127.0.0.1", rx.bound_port()));

    const auto cmds = make_sample_commands();
    feed::wire::PacketBuilder b1, b2, b3, hb, eos;
    b1.reset(1);
    CHECK(b1.append(cmds[0]) && b1.append(cmds[1]));
    const std::size_t l1 = b1.finalize();

    b2.reset(3);
    CHECK(b2.append(cmds[2]) && b2.append(cmds[3]));
    const std::size_t l2 = b2.finalize();

    b3.reset(5);
    CHECK(b3.append(cmds[4]) && b3.append(cmds[5]));
    const std::size_t l3 = b3.finalize();

    const std::size_t lhb = hb.finalize_heartbeat(7);
    const std::size_t leos = eos.finalize_end_of_session(7);

    // Send out of order with duplicate: b1, b3 (gap [3..4]!), b1 (dup!), b2 (fill!), hb, eos.
    CHECK(tx.send(b1.data(), l1).status == feed::net::IoStatus::Ok);
    CHECK(tx.send(b3.data(), l3).status == feed::net::IoStatus::Ok);
    CHECK(tx.send(b1.data(), l1).status == feed::net::IoStatus::Ok);
    CHECK(tx.send(b2.data(), l2).status == feed::net::IoStatus::Ok);
    CHECK(tx.send(hb.data(), lhb).status == feed::net::IoStatus::Ok);
    CHECK(tx.send(eos.data(), leos).status == feed::net::IoStatus::Ok);

    uint64_t expected_indep = 0;
    for (const auto& c : cmds) {
        expected_indep += feed::hash_command(c);
    }

    feed::FeedHandler handler(1);
    std::array<std::byte, 2048> buf{};
    uint64_t got_indep = 0;
    uint64_t got_msgs = 0;
    int rx_count = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);

    while (!handler.tracker().end_of_session() &&
           std::chrono::steady_clock::now() < deadline) {
        const auto io = rx.recv(buf.data(), buf.size());
        if (io.status == feed::net::IoStatus::Ok) {
            ++rx_count;
            const auto res = handler.process_datagram(
                buf.data(), io.bytes, [&](const feed::OrderCommand& c) noexcept {
                    got_indep += feed::hash_command(c);
                    ++got_msgs;
                });
            CHECK(res.framing_valid);
        } else if (io.status == feed::net::IoStatus::WouldBlock) {
            (void)rx.wait_readable(50);
        } else {
            CHECK(false);
            break;
        }
    }

    CHECK(rx_count == 6);
    CHECK(got_msgs == 6);
    CHECK(got_indep == expected_indep);
    CHECK(handler.tracker().end_of_session());
    CHECK(!handler.tracker().has_gaps());
    CHECK(handler.tracker().stats().gap_events == 1);
    CHECK(handler.tracker().stats().gaps_closed == 1);
    CHECK(handler.tracker().stats().packets_duplicate == 1);
    CHECK(handler.tracker().stats().heartbeats == 1);
    CHECK(handler.parse_errors() == 0);
}

void test_recovery_protocol_framing() {
    const auto session = feed::wire::make_session("RECOV01");
    std::array<std::byte, 512> stream{};
    std::size_t off = 0;

    // Coalesce all 4 frame types into one contiguous byte stream.
    const std::size_t n1 = feed::recovery::encode_replay_request(
        stream.data() + off, stream.size() - off,
        feed::recovery::ReplayRequest{session, 42, 7});
    CHECK(n1 > 0);
    off += n1;

    const auto cmds = make_sample_commands();
    std::array<std::byte, feed::wire::kMaxMessageSize> msg{};
    const std::size_t mlen = feed::wire::encode_message(msg.data(), msg.size(), cmds[1]);
    const std::size_t n2 = feed::recovery::encode_sequenced_data(
        stream.data() + off, stream.size() - off, 42, msg.data(), mlen);
    CHECK(n2 > 0);
    off += n2;

    const std::size_t n3 = feed::recovery::encode_replay_done(
        stream.data() + off, stream.size() - off,
        feed::recovery::ReplayDone{42, 7});
    CHECK(n3 > 0);
    off += n3;

    const std::size_t n4 = feed::recovery::encode_replay_error(
        stream.data() + off, stream.size() - off,
        feed::recovery::ReplayError{99, 5, feed::recovery::RecoveryErrorCode::OutOfRange});
    CHECK(n4 > 0);
    off += n4;

    // Verify byte-by-byte fragmentation yields NeedMoreData until complete.
    for (std::size_t partial = 0; partial < n1; ++partial) {
        CHECK(feed::recovery::parse_recovery_frame(stream.data(), partial).status ==
              feed::recovery::FrameStatus::NeedMoreData);
    }

    // Parse all 4 coalesced frames at unaligned offset +1.
    std::array<std::byte, 520> unaligned{};
    std::memcpy(unaligned.data() + 1, stream.data(), off);
    std::size_t pos = 0;

    auto f1 = feed::recovery::parse_recovery_frame(unaligned.data() + 1 + pos, off - pos);
    CHECK(f1.status == feed::recovery::FrameStatus::Ok);
    CHECK(f1.type == feed::recovery::RecoveryMsgType::ReplayRequest);
    CHECK(f1.request.session == session && f1.request.first_seq == 42 && f1.request.count == 7);
    pos += f1.bytes_consumed;

    auto f2 = feed::recovery::parse_recovery_frame(unaligned.data() + 1 + pos, off - pos);
    CHECK(f2.status == feed::recovery::FrameStatus::Ok);
    CHECK(f2.type == feed::recovery::RecoveryMsgType::SequencedData);
    CHECK(f2.data.seq_num == 42 && f2.data.msg_len == mlen);
    feed::OrderCommand decoded{};
    CHECK(feed::decode_message(f2.data.msg_bytes, f2.data.msg_len, 2, decoded) ==
          feed::ParseStatus::Ok);
    CHECK(decoded == cmds[1]);
    pos += f2.bytes_consumed;

    auto f3 = feed::recovery::parse_recovery_frame(unaligned.data() + 1 + pos, off - pos);
    CHECK(f3.status == feed::recovery::FrameStatus::Ok);
    CHECK(f3.type == feed::recovery::RecoveryMsgType::ReplayDone);
    CHECK(f3.done.first_seq == 42 && f3.done.delivered_count == 7);
    pos += f3.bytes_consumed;

    auto f4 = feed::recovery::parse_recovery_frame(unaligned.data() + 1 + pos, off - pos);
    CHECK(f4.status == feed::recovery::FrameStatus::Ok);
    CHECK(f4.type == feed::recovery::RecoveryMsgType::ReplayError);
    CHECK(f4.error.code == feed::recovery::RecoveryErrorCode::OutOfRange);
    pos += f4.bytes_consumed;
    CHECK(pos == off);

    // Invalid payload length rejected.
    std::array<std::byte, 4> bad{std::byte{0x00}, std::byte{0x00}, std::byte{'R'}, std::byte{0}};
    CHECK(feed::recovery::parse_recovery_frame(bad.data(), bad.size()).status ==
          feed::recovery::FrameStatus::InvalidFrame);
}

void test_reorder_buffer() {
    feed::ReorderBuffer<16> rb(1);
    std::vector<uint64_t> emitted;
    auto emit = [&](const feed::OrderCommand& c) noexcept { emitted.push_back(c.seq_num); };

    auto mk = [](uint64_t seq) {
        feed::OrderCommand c{};
        c.seq_num = seq;
        return c;
    };

    CHECK(rb.submit(mk(1), emit) == feed::ReorderStatus::EmittedInOrder);
    CHECK(rb.submit(mk(4), emit) == feed::ReorderStatus::Buffered);
    CHECK(rb.submit(mk(3), emit) == feed::ReorderStatus::Buffered);
    CHECK(rb.submit(mk(4), emit) == feed::ReorderStatus::Duplicate);
    CHECK(rb.submit(mk(1), emit) == feed::ReorderStatus::Duplicate);
    CHECK(rb.submit(mk(20), emit) == feed::ReorderStatus::WindowOverflow);  // 20 - 2 >= 16
    CHECK(rb.buffered_count() == 2);
    CHECK(emitted.size() == 1);

    // Closing hole at 2 drains 2, 3, 4 in strict order.
    CHECK(rb.submit(mk(2), emit) == feed::ReorderStatus::EmittedInOrder);
    CHECK(rb.empty());
    CHECK(emitted.size() == 4);
    CHECK(emitted[0] == 1 && emitted[1] == 2 && emitted[2] == 3 && emitted[3] == 4);
    CHECK(rb.stats().emitted_direct == 2);
    CHECK(rb.stats().emitted_from_buffer == 2);
    CHECK(rb.stats().duplicates_dropped == 2);
    CHECK(rb.stats().window_overflows == 1);
}

void test_ab_arbitrator() {
    const auto cmds = make_sample_commands();
    feed::wire::PacketBuilder b1, b2, b3;
    b1.reset(1);
    CHECK(b1.append(cmds[0]) && b1.append(cmds[1]));
    const std::size_t l1 = b1.finalize();
    b2.reset(3);
    CHECK(b2.append(cmds[2]) && b2.append(cmds[3]));
    const std::size_t l2 = b2.finalize();
    b3.reset(5);
    CHECK(b3.append(cmds[4]) && b3.append(cmds[5]));
    const std::size_t l3 = b3.finalize();

    feed::AbArbitrator arb(1);
    std::vector<uint64_t> seen;
    auto on_cmd = [&](const feed::OrderCommand& c) noexcept { seen.push_back(c.seq_num); };

    // A delivers pkt1, A drops pkt2, A delivers pkt3 -> B fills pkt2 and duplicates pkt1/pkt3.
    (void)arb.process(feed::FeedLeg::A, b1.data(), l1, on_cmd);
    (void)arb.process(feed::FeedLeg::B, b1.data(), l1, on_cmd);  // B dup
    (void)arb.process(feed::FeedLeg::A, b3.data(), l3, on_cmd);  // A gap [3..4]
    (void)arb.process(feed::FeedLeg::B, b2.data(), l2, on_cmd);  // B rescues gap [3..4]!
    (void)arb.process(feed::FeedLeg::B, b3.data(), l3, on_cmd);  // B dup

    CHECK(seen.size() == 6);
    CHECK(!arb.tracker().has_gaps());
    CHECK(arb.stats(feed::FeedLeg::A).wins == 2);
    CHECK(arb.stats(feed::FeedLeg::A).duplicates == 0);
    CHECK(arb.stats(feed::FeedLeg::B).wins == 1);
    CHECK(arb.stats(feed::FeedLeg::B).gap_fills == 1);
    CHECK(arb.stats(feed::FeedLeg::B).duplicates == 2);
}

void test_tcp_recovery_end_to_end() {
    feed::net::SocketRuntime runtime;
    CHECK(runtime.ok());

    const auto session = feed::wire::make_session("TCPTEST01");
    const auto cmds = make_sample_commands();
    feed::Fnv1a64 ref_stream;
    feed::recovery::ReplayStore store(cmds.size());
    for (const auto& c : cmds) {
        CHECK(store.record_command(c));
        ref_stream.update_command(c);
    }

    feed::recovery::TcpRecoveryServer server(store, session);
    CHECK(server.start("127.0.0.1", 0));
    const uint16_t tcp_port = server.bound_port();

    feed::recovery::TcpRecoveryClient client(session);
    CHECK(client.connect("127.0.0.1", tcp_port));

    feed::net::Poller client_poller;
    CHECK(client_poller.valid());
    uint32_t reg = client.desired_poll_events();
    CHECK(client_poller.add(client.raw_handle(), reg, 1));

    // Simulate UDP receiving only [1] and [5..6] (gaps: [2..4]!).
    feed::FeedHandler handler(1);
    feed::ReorderBuffer<32> reorder(1);
    feed::Fnv1a64 got_stream;
    uint64_t got_count = 0;
    auto emit_ordered = [&](const feed::OrderCommand& c) noexcept {
        got_stream.update_command(c);
        ++got_count;
    };
    auto submit = [&](const feed::OrderCommand& c) noexcept {
        (void)reorder.submit(c, emit_ordered);
    };

    feed::wire::PacketBuilder p1, p3;
    p1.reset(1);
    CHECK(p1.append(cmds[0]));
    const std::size_t lp1 = p1.finalize();
    p3.reset(5);
    CHECK(p3.append(cmds[4]) && p3.append(cmds[5]));
    const std::size_t lp3 = p3.finalize();

    (void)handler.process_datagram(p1.data(), lp1, submit);
    (void)handler.process_datagram(p3.data(), lp3, submit);
    CHECK(handler.tracker().pending_gap_count() == 1);
    CHECK((handler.tracker().pending_gaps()[0] == feed::GapRange{2, 4}));
    CHECK(reorder.buffered_count() == 2);

    // Enqueue gap [2..4] and step server + client until recovered with zero heap allocs.
    CHECK(client.enqueue_gap(feed::GapRange{2, 4}));
    // Enqueue duplicate of already-queued gap: must not add a second request.
    CHECK(client.enqueue_gap(feed::GapRange{2, 4}));
    CHECK(client.queued_count() == 1);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    g_alloc_count.store(0, std::memory_order_relaxed);
    g_track_allocs.store(true, std::memory_order_relaxed);

    while (handler.tracker().has_gaps() && std::chrono::steady_clock::now() < deadline) {
        server.poll_once(1);
        const uint32_t want = client.desired_poll_events();
        if (want != reg) {
            (void)client_poller.modify(client.raw_handle(), want, 1);
            reg = want;
        }
        std::array<feed::net::ReadyEvent, 2> evs{};
        const int n = client_poller.wait(evs, 1);
        if (n > 0) {
            client.poll_step(evs[0].events, [&](uint64_t seq, const std::byte* msg, std::size_t len) noexcept {
                (void)handler.process_recovered_message(seq, msg, len, submit);
            });
        }
    }

    g_track_allocs.store(false, std::memory_order_relaxed);

    CHECK(g_alloc_count.load(std::memory_order_relaxed) == 0);
    CHECK(!handler.tracker().has_gaps());
    CHECK(reorder.empty());
    CHECK(got_count == cmds.size());
    CHECK(got_stream.value() == ref_stream.value());
    CHECK(client.stats().requests_sent == 1);
    CHECK(client.stats().messages_recovered == 3);
    CHECK(client.stats().replays_done == 1);
    CHECK(server.stats().messages_replayed == 3);

    // Verify server reports OutOfRange cleanly without closing connection.
    CHECK(client.enqueue_gap(feed::GapRange{99, 100}));
    client.flush_pending_requests();
    const auto err_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (client.stats().replays_errored == 0 && std::chrono::steady_clock::now() < err_deadline) {
        server.poll_once(1);
        std::array<feed::net::ReadyEvent, 2> evs{};
        const int n = client_poller.wait(evs, 1);
        if (n > 0) {
            client.poll_step(evs[0].events, [](uint64_t, const std::byte*, std::size_t) noexcept {});
        }
    }
    CHECK(client.stats().replays_errored == 1);
    CHECK(server.stats().errors_sent == 1);

    // Verify UnknownSession error handling using a second client.
    feed::recovery::TcpRecoveryClient bad_client(feed::wire::make_session("WRONG0001"));
    CHECK(bad_client.connect("127.0.0.1", tcp_port));
    feed::net::Poller bad_poller;
    uint32_t bad_reg = bad_client.desired_poll_events();
    CHECK(bad_poller.add(bad_client.raw_handle(), bad_reg, 1));
    CHECK(bad_client.enqueue_gap(feed::GapRange{1, 1}));
    const auto bad_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (bad_client.stats().replays_errored == 0 && std::chrono::steady_clock::now() < bad_deadline) {
        server.poll_once(1);
        const uint32_t want = bad_client.desired_poll_events();
        if (want != bad_reg) {
            (void)bad_poller.modify(bad_client.raw_handle(), want, 1);
            bad_reg = want;
        }
        std::array<feed::net::ReadyEvent, 2> evs{};
        const int n = bad_poller.wait(evs, 1);
        if (n > 0) {
            bad_client.poll_step(evs[0].events, [](uint64_t, const std::byte*, std::size_t) noexcept {});
        }
    }
    CHECK(bad_client.stats().replays_errored == 1);
}

void test_multicast_loopback() {
    feed::net::SocketRuntime runtime;
    CHECK(runtime.ok());

    constexpr const char* kGroup = "239.255.42.1";
    constexpr uint16_t kPort = 31442;

    feed::net::UdpSocket rx;
    if (!rx.open_receiver("0.0.0.0", kPort, true, true, 1024 * 1024) ||
        !rx.join_multicast(kGroup, "127.0.0.1")) {
        std::printf("  [skip] multicast join unavailable on 127.0.0.1 (err=%d)\n", rx.last_error());
        return;
    }

    feed::net::UdpSocket tx;
    if (!tx.open_sender(false, 1024 * 1024) ||
        !tx.set_multicast_iface("127.0.0.1") ||
        !tx.set_multicast_ttl(1) ||
        !tx.set_multicast_loop(true) ||
        !tx.connect_peer(kGroup, kPort)) {
        std::printf("  [skip] multicast sender setup unavailable (err=%d)\n", tx.last_error());
        return;
    }

    const auto cmds = make_sample_commands();
    feed::wire::PacketBuilder b;
    b.reset(cmds[1].seq_num);
    CHECK(b.append(cmds[1]));
    const std::size_t len = b.finalize();
    CHECK(tx.send(b.data(), len).status == feed::net::IoStatus::Ok);

    std::array<std::byte, 2048> buf{};
    const auto st = rx.wait_readable(250);
    if (st != feed::net::IoStatus::Ok) {
        std::printf("  [skip] multicast loopback packet not delivered by host OS stack\n");
        return;
    }
    const auto io = rx.recv(buf.data(), buf.size());
    CHECK(io.status == feed::net::IoStatus::Ok);
    feed::OrderCommand got{};
    const auto res = feed::decode_packet(buf.data(), io.bytes, [&](const feed::OrderCommand& c) noexcept {
        got = c;
    });
    CHECK(res.status == feed::ParseStatus::Ok && res.messages_decoded == 1);
    CHECK(got == cmds[1]);
}

void test_randomized_seq_reorder_ab_fuzz() {
    // 200 deterministic trials (~100k msgs) mixing drops on A/B legs, duplicates,
    // out-of-order shuffling, partial-overlap retransmits, silent-gap heartbeats,
    // and TCP gap-fill recovery (including duplicate fills of already-seen ranges).
    struct FuzzPkt {
        std::array<std::byte, feed::wire::kMaxMtuPayload> bytes{};
        std::size_t len{0};
        feed::FeedLeg leg{feed::FeedLeg::A};
    };

    feed::sim::SplitMix64 rng(0xFEEDFACE12345678ULL);
    const auto sample = make_sample_commands();
    auto reorder = feed::ReorderBuffer<1024>(1);
    std::vector<feed::OrderCommand> truth;
    std::vector<uint8_t> seen;
    std::vector<FuzzPkt> in_flight;

    constexpr int kTrials = 200;
    uint64_t total_msgs_fuzzed = 0;

    for (int trial = 0; trial < kTrials; ++trial) {
        const std::size_t n_msgs = 200 + static_cast<std::size_t>(rng.next() % 401);
        total_msgs_fuzzed += n_msgs;

        truth.resize(n_msgs);
        feed::Fnv1a64 ref_cs;
        for (std::size_t i = 0; i < n_msgs; ++i) {
            feed::OrderCommand c = sample[i % sample.size()];
            c.seq_num = static_cast<uint64_t>(i + 1);
            c.timestamp_ns += static_cast<uint64_t>(trial) * 10000ULL + static_cast<uint64_t>(i);
            if (c.kind == feed::MsgKind::Add ||
                c.kind == feed::MsgKind::Modify ||
                c.kind == feed::MsgKind::Trade) {
                c.price += static_cast<uint32_t>(i * 10);
            }
            truth[i] = c;
            ref_cs.update_command(c);
        }

        in_flight.clear();
        feed::wire::PacketBuilder builder(feed::wire::make_session("FUZZ0001"));
        std::size_t pos = 0;
        while (pos < n_msgs) {
            const std::size_t batch = 1 + static_cast<std::size_t>(rng.next() % 10);
            const std::size_t end = (pos + batch <= n_msgs) ? (pos + batch) : n_msgs;
            builder.reset(static_cast<uint64_t>(pos + 1));
            for (std::size_t i = pos; i < end; ++i) {
                CHECK(builder.append(truth[i]));
            }
            const std::size_t pkt_len = builder.finalize();

            auto enqueue_leg = [&](feed::FeedLeg leg) {
                FuzzPkt fp{};
                std::memcpy(fp.bytes.data(), builder.data(), pkt_len);
                fp.len = pkt_len;
                fp.leg = leg;
                in_flight.push_back(fp);
            };

            // Independent per-leg loss (~25% each) and occasional duplication (~20%).
            if ((rng.next() % 100) >= 25) {
                enqueue_leg(feed::FeedLeg::A);
                if ((rng.next() % 100) < 20) enqueue_leg(feed::FeedLeg::A);
            }
            if ((rng.next() % 100) >= 25) {
                enqueue_leg(feed::FeedLeg::B);
                if ((rng.next() % 100) < 20) enqueue_leg(feed::FeedLeg::B);
            }

            // Occasional partial-overlap retransmit shifting left by 1..3 messages.
            if (pos >= 3 && (rng.next() % 100) < 25) {
                const std::size_t ov_start = pos - (1 + static_cast<std::size_t>(rng.next() % 3));
                const std::size_t ov_end = (end + 1 <= n_msgs && (rng.next() & 1ULL)) ? (end + 1) : end;
                builder.reset(static_cast<uint64_t>(ov_start + 1));
                for (std::size_t i = ov_start; i < ov_end; ++i) {
                    CHECK(builder.append(truth[i]));
                }
                FuzzPkt ov{};
                ov.len = builder.finalize();
                std::memcpy(ov.bytes.data(), builder.data(), ov.len);
                ov.leg = (rng.next() & 1ULL) ? feed::FeedLeg::A : feed::FeedLeg::B;
                in_flight.push_back(ov);
            }

            // Occasional heartbeat carrying next sequence number (reveals silent tail loss).
            if ((rng.next() % 100) < 15) {
                FuzzPkt hb{};
                hb.len = builder.finalize_heartbeat(static_cast<uint64_t>(end + 1));
                std::memcpy(hb.bytes.data(), builder.data(), hb.len);
                hb.leg = feed::FeedLeg::A;
                in_flight.push_back(hb);
            }

            pos = end;
        }

        // Fisher-Yates shuffle to simulate arbitrary UDP reordering across both legs.
        for (std::size_t i = in_flight.size(); i > 1; --i) {
            const std::size_t j = static_cast<std::size_t>(rng.next() % i);
            std::swap(in_flight[i - 1], in_flight[j]);
        }

        // Use a larger gap table than default 64 because randomized 25% loss across
        // 600 shuffled packets can briefly open >64 disjoint missing intervals.
        feed::AbArbitratorBase<256> arb(1);
        reorder.reset(1);
        seen.assign(n_msgs, 0);
        feed::Fnv1a64 got_cs;
        uint64_t emitted = 0;

        auto emit_ordered = [&](const feed::OrderCommand& c) noexcept {
            const std::size_t idx = static_cast<std::size_t>(c.seq_num - 1);
            if (idx < seen.size()) {
                ++seen[idx];
            }
            got_cs.update_command(c);
            ++emitted;
        };
        auto submit = [&](const feed::OrderCommand& c) noexcept {
            (void)reorder.submit(c, emit_ordered);
        };

        g_alloc_count.store(0, std::memory_order_relaxed);
        g_track_allocs.store(true, std::memory_order_relaxed);

        for (const auto& fp : in_flight) {
            const auto res = arb.process(fp.leg, fp.bytes.data(), fp.len, submit);
            CHECK(res.framing_valid);
        }

        // Tail EOS reveals any dropped suffix past the last delivered packet.
        const std::size_t eos_len =
            builder.finalize_end_of_session(static_cast<uint64_t>(n_msgs + 1));
        (void)arb.process(feed::FeedLeg::A, builder.data(), eos_len, submit);

        // Simulated TCP gap-fill draining every pending gap (plus occasional dup fill).
        std::array<std::byte, feed::wire::kMaxMessageSize> raw{};
        std::array<feed::GapRange, 256> gaps_copy{};
        const auto pending = arb.tracker().pending_gaps();
        const std::size_t gap_n = pending.size();
        for (std::size_t i = 0; i < gap_n; ++i) {
            gaps_copy[i] = pending[i];
        }
        for (std::size_t i = 0; i < gap_n; ++i) {
            for (uint64_t seq = gaps_copy[i].first; seq <= gaps_copy[i].last; ++seq) {
                const std::size_t mlen = feed::wire::encode_message(
                    raw.data(), raw.size(), truth[static_cast<std::size_t>(seq - 1)]);
                CHECK(arb.handler().process_recovered_message(seq, raw.data(), mlen, submit));
                // Duplicate recovery delivery must be suppressed cleanly.
                CHECK(!arb.handler().process_recovered_message(seq, raw.data(), mlen, submit));
            }
        }

        g_track_allocs.store(false, std::memory_order_relaxed);

        CHECK(g_alloc_count.load(std::memory_order_relaxed) == 0);
        CHECK(arb.tracker().stats().gap_table_overflows == 0);
        CHECK(!arb.tracker().has_gaps());
        CHECK(reorder.empty());
        CHECK(reorder.stats().window_overflows == 0);
        CHECK(arb.handler().parse_errors() == 0);
        CHECK(emitted == n_msgs);
        CHECK(got_cs.value() == ref_cs.value());
        for (std::size_t i = 0; i < n_msgs; ++i) {
            CHECK(seen[i] == 1);
        }
    }

    std::printf("  [info] fuzzed %d trials / %" PRIu64 " msgs with 0 heap allocs\n",
                kTrials, total_msgs_fuzzed);
}

}  // namespace

int main() {
    RUN_TEST(test_endian_unaligned);
    RUN_TEST(test_protocol_roundtrip_and_alignment);
    RUN_TEST(test_malformed_packets);
    RUN_TEST(test_zero_heap_allocations);
    RUN_TEST(test_sequence_tracker_edge_cases);
    RUN_TEST(test_known_checksum_sensitivity);
    RUN_TEST(test_loopback_udp_in_order_and_gap_fill);
    RUN_TEST(test_recovery_protocol_framing);
    RUN_TEST(test_reorder_buffer);
    RUN_TEST(test_ab_arbitrator);
    RUN_TEST(test_tcp_recovery_end_to_end);
    RUN_TEST(test_multicast_loopback);
    RUN_TEST(test_randomized_seq_reorder_ab_fuzz);

    std::printf("\nSummary: %d tests run, %d failure(s)\n", g_tests_run, g_failures);
    return g_failures == 0 ? 0 : 1;
}
