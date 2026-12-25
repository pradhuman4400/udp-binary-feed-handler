#include <array>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <string_view>
#include <vector>

#include "feed/checksum.hpp"
#include "feed/endian.hpp"
#include "feed/itch50.hpp"
#include "feed/order_command.hpp"
#include "feed/protocol.hpp"

#ifdef FEED_WITH_FULL_STACK
#include "feed/lob_adapter.hpp"
#include "feed/myalloc_memory.hpp"
#include "lob/flat_tick_book.hpp"
#endif

namespace {

enum class InputFormat : uint8_t {
    BinaryFile = 0,  // NASDAQ ITCH 5.0 BinaryFILE: [uint16_t len_be][itch_msg]
    Pcap = 1,        // libpcap Ethernet/IPv4/UDP containing MoldUDP64 ITCH 5.0 packets
};

struct Config {
    std::string input_path;
    std::string write_sample_path;
    InputFormat format = InputFormat::BinaryFile;
    uint64_t sample_messages = 10000;
    uint16_t target_locate = 1;  // 0 = all symbols
    uint16_t filter_port = 0;    // 0 = accept all UDP ports in PCAP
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
        "  --file PATH            Read official ITCH 5.0 BinaryFILE ([be16 len][msg]...)\n"
        "  --pcap PATH            Read libpcap Ethernet/IPv4/UDP MoldUDP64 ITCH 5.0 capture\n"
        "  --write-sample PATH    Generate spec-compliant ITCH 5.0 sample file (.itch or .pcap)\n"
        "  --sample-messages N    Order messages in generated sample (default: 10000)\n"
        "  --locate L             Target stock_locate for book replay (1=AAPL, 0=all; default: 1)\n"
        "  --port P               Filter PCAP UDP destination port (default: 0 = any)\n",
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
        } else if (arg == "--file") {
            const char* v = need("--file");
            if (!v) return false;
            cfg.input_path = v;
            cfg.format = InputFormat::BinaryFile;
        } else if (arg == "--pcap") {
            const char* v = need("--pcap");
            if (!v) return false;
            cfg.input_path = v;
            cfg.format = InputFormat::Pcap;
        } else if (arg == "--write-sample") {
            const char* v = need("--write-sample");
            if (!v) return false;
            cfg.write_sample_path = v;
        } else if (arg == "--sample-messages") {
            const char* v = need("--sample-messages");
            if (!v || !parse_u64(v, cfg.sample_messages) || cfg.sample_messages == 0) return false;
        } else if (arg == "--locate") {
            const char* v = need("--locate");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.target_locate = static_cast<uint16_t>(tmp);
        } else if (arg == "--port") {
            const char* v = need("--port");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp > 65535) return false;
            cfg.filter_port = static_cast<uint16_t>(tmp);
        } else {
            std::fprintf(stderr, "Unknown option: %.*s\n",
                         static_cast<int>(arg.size()), arg.data());
            return false;
        }
    }
    return true;
}

uint64_t splitmix64(uint64_t& state) noexcept {
    uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

// Emits a valid ITCH 5.0 message stream exercising 'R', 'S', 'A', 'F', 'E', 'C', 'X', 'D', 'U', 'P'.
template <typename EmitMsg>
void generate_sample_itch50(uint64_t count, EmitMsg&& emit) {
    struct Live {
        uint64_t ref;
        uint32_t qty;
        uint32_t price;
        feed::Side side;
    };
    std::vector<Live> live;
    live.reserve(4096);

    std::array<std::byte, feed::itch50::kMaxMessageSize> buf{};
    const auto aapl = feed::make_stock("AAPL");
    const uint16_t locate = 1;
    uint64_t rng = 0x17C45000ULL;
    uint64_t ts_ns = 34200'000'000'000ULL;  // 09:30:00.000000000 since midnight (fits 48-bit)
    uint64_t next_ref = 1000;
    uint64_t match_no = 1;

    std::size_t n = feed::itch50::encode_stock_directory(buf.data(), buf.size(), locate, 0, ts_ns, aapl);
    emit(buf.data(), n);
    ts_ns += 500;
    n = feed::itch50::encode_system_event(buf.data(), buf.size(), 0, 0, ts_ns, 'O');
    emit(buf.data(), n);

    for (uint64_t i = 0; i < count; ++i) {
        ts_ns += 250 + (splitmix64(rng) & 0x3FFu);
        const uint64_t roll = splitmix64(rng) % 100;
        feed::OrderCommand cmd{};
        cmd.stock_locate = locate;
        cmd.tracking_number = 1;
        cmd.timestamp_ns = ts_ns;
        cmd.stock = aapl;

        if (live.size() < 64 || roll < 42) {
            const bool buy = (splitmix64(rng) & 1u) != 0;
            const uint32_t base = buy ? 1840000u : 1840500u;
            const uint32_t offset = static_cast<uint32_t>((splitmix64(rng) % 20) * 100u);
            cmd.side = buy ? feed::Side::Buy : feed::Side::Sell;
            cmd.order_ref = next_ref++;
            cmd.shares = static_cast<uint32_t>((1 + (splitmix64(rng) % 10)) * 100u);
            cmd.price = buy ? (base - offset) : (base + offset);
            live.push_back(Live{cmd.order_ref, cmd.shares, cmd.price, cmd.side});
            const bool mpid = (roll & 3u) == 0;
            n = feed::itch50::encode_add_order(buf.data(), buf.size(), cmd, mpid, {'N', 'S', 'D', 'Q'});
            emit(buf.data(), n);
        } else if (roll < 56) {
            const std::size_t idx = static_cast<std::size_t>(splitmix64(rng) % live.size());
            cmd.order_ref = live[idx].ref;
            cmd.shares = (live[idx].qty > 100) ? 100u : live[idx].qty;
            if (cmd.shares >= live[idx].qty) {
                live[idx] = live.back();
                live.pop_back();
            } else {
                live[idx].qty -= cmd.shares;
            }
            n = feed::itch50::encode_order_cancel(buf.data(), buf.size(), cmd);
            emit(buf.data(), n);
        } else if (roll < 70) {
            const std::size_t idx = static_cast<std::size_t>(splitmix64(rng) % live.size());
            cmd.order_ref = live[idx].ref;
            live[idx] = live.back();
            live.pop_back();
            n = feed::itch50::encode_order_delete(buf.data(), buf.size(), cmd);
            emit(buf.data(), n);
        } else if (roll < 82) {
            const std::size_t idx = static_cast<std::size_t>(splitmix64(rng) % live.size());
            cmd.order_ref = live[idx].ref;
            cmd.new_order_ref = next_ref++;
            cmd.shares = static_cast<uint32_t>((1 + (splitmix64(rng) % 8)) * 100u);
            cmd.price = live[idx].price;
            live[idx].ref = cmd.new_order_ref;
            live[idx].qty = cmd.shares;
            n = feed::itch50::encode_order_replace(buf.data(), buf.size(), cmd);
            emit(buf.data(), n);
        } else if (roll < 95) {
            const std::size_t idx = static_cast<std::size_t>(splitmix64(rng) % live.size());
            cmd.order_ref = live[idx].ref;
            cmd.shares = (live[idx].qty > 100) ? 100u : live[idx].qty;
            cmd.match_number = match_no++;
            cmd.price = live[idx].price;
            const bool with_px = (roll & 1u) != 0;
            if (cmd.shares >= live[idx].qty) {
                live[idx] = live.back();
                live.pop_back();
            } else {
                live[idx].qty -= cmd.shares;
            }
            n = feed::itch50::encode_order_execute(buf.data(), buf.size(), cmd, with_px, 'Y');
            emit(buf.data(), n);
        } else {
            cmd.order_ref = 0;
            cmd.side = feed::Side::Buy;
            cmd.shares = 100;
            cmd.price = 1840200u;
            cmd.match_number = match_no++;
            n = feed::itch50::encode_trade(buf.data(), buf.size(), cmd);
            emit(buf.data(), n);
        }
    }
    n = feed::itch50::encode_system_event(buf.data(), buf.size(), 0, 0, ts_ns + 500, 'C');
    emit(buf.data(), n);
}

bool write_binaryfile_sample(const std::string& path, uint64_t msgs) {
    std::ofstream out(path, std::ios::binary);
    if (!out) return false;
    uint64_t written = 0;
    generate_sample_itch50(msgs, [&](const std::byte* data, std::size_t len) {
        std::array<std::byte, 2> pfx{};
        feed::endian::store_be16(pfx.data(), static_cast<uint16_t>(len));
        out.write(reinterpret_cast<const char*>(pfx.data()), 2);
        out.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(len));
        ++written;
    });
    std::printf("Wrote %" PRIu64 " ITCH 5.0 BinaryFILE messages to %s\n", written, path.c_str());
    return static_cast<bool>(out);
}

bool write_pcap_sample(const std::string& path, uint64_t msgs) {
    std::ofstream out(path, std::ios::binary);
    if (!out) return false;
    std::array<std::byte, 24> gh{};
    const uint32_t magic = feed::itch50::kPcapMagicNsecLE;
    const uint16_t maj = 2, min = 4;
    const uint32_t snap = 65535, link = feed::itch50::kPcapLinkEthernet;
    std::memcpy(gh.data() + 0, &magic, 4);
    std::memcpy(gh.data() + 4, &maj, 2);
    std::memcpy(gh.data() + 6, &min, 2);
    std::memcpy(gh.data() + 16, &snap, 4);
    std::memcpy(gh.data() + 20, &link, 4);
    out.write(reinterpret_cast<const char*>(gh.data()), 24);

    const auto session = feed::wire::make_session("ITCH50PCAP");
    std::array<std::byte, feed::wire::kMaxMtuPayload> mold{};
    std::array<std::byte, 2048> eth{};
    std::size_t mold_off = feed::wire::kPacketHeaderSize;
    uint64_t first_seq = 1;
    uint64_t next_seq = 1;
    uint16_t pkt_msgs = 0;
    uint64_t pkts_written = 0;

    auto flush_pkt = [&]() {
        if (pkt_msgs == 0) return;
        feed::wire::write_header(mold.data(), session, first_seq, pkt_msgs);
        const std::size_t frame_len = feed::itch50::encode_ethernet_ipv4_udp(
            eth.data(), eth.size(),
            std::span<const std::byte>{mold.data(), mold_off},
            0x0A000001u, 0xEFFF0A01u, 40000, 31001);
        std::array<std::byte, 16> rh{};
        const uint32_t ts_s = static_cast<uint32_t>(pkts_written / 1000);
        const uint32_t ts_ns = static_cast<uint32_t>((pkts_written % 1000) * 1000);
        const uint32_t fl = static_cast<uint32_t>(frame_len);
        std::memcpy(rh.data() + 0, &ts_s, 4);
        std::memcpy(rh.data() + 4, &ts_ns, 4);
        std::memcpy(rh.data() + 8, &fl, 4);
        std::memcpy(rh.data() + 12, &fl, 4);
        out.write(reinterpret_cast<const char*>(rh.data()), 16);
        out.write(reinterpret_cast<const char*>(eth.data()), static_cast<std::streamsize>(frame_len));
        ++pkts_written;
        first_seq = next_seq;
        pkt_msgs = 0;
        mold_off = feed::wire::kPacketHeaderSize;
    };

    generate_sample_itch50(msgs, [&](const std::byte* data, std::size_t len) {
        if (mold_off + 2 + len > mold.size() || pkt_msgs >= 10) {
            flush_pkt();
        }
        feed::endian::store_be16(mold.data() + mold_off, static_cast<uint16_t>(len));
        std::memcpy(mold.data() + mold_off + 2, data, len);
        mold_off += 2 + len;
        ++pkt_msgs;
        ++next_seq;
    });
    flush_pkt();
    std::printf("Wrote %" PRIu64 " MoldUDP64 ITCH 5.0 UDP frames (%" PRIu64 " msgs) to %s\n",
                pkts_written, next_seq - 1, path.c_str());
    return static_cast<bool>(out);
}

bool ends_with(std::string_view s, std::string_view suf) noexcept {
    return s.size() >= suf.size() && s.substr(s.size() - suf.size()) == suf;
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg;
    if (!parse_args(argc, argv, cfg)) {
        print_usage(argv[0]);
        return 2;
    }

    if (!cfg.write_sample_path.empty()) {
        const bool ok = ends_with(cfg.write_sample_path, ".pcap")
            ? write_pcap_sample(cfg.write_sample_path, cfg.sample_messages)
            : write_binaryfile_sample(cfg.write_sample_path, cfg.sample_messages);
        if (!ok) {
            std::fprintf(stderr, "Failed writing sample file %s\n", cfg.write_sample_path.c_str());
            return 1;
        }
        if (cfg.input_path.empty()) {
            return 0;
        }
    }

    if (cfg.input_path.empty()) {
        print_usage(argv[0]);
        return 2;
    }

    std::ifstream in(cfg.input_path, std::ios::binary);
    if (!in) {
        std::fprintf(stderr, "Failed to open input %s\n", cfg.input_path.c_str());
        return 1;
    }

    feed::itch50::StreamStats stats{};
    feed::Fnv1a64 stream_hash;
    uint64_t decoded_cmds = 0;
    uint64_t pcap_packets = 0;
    uint64_t pcap_udp_matched = 0;

#ifdef FEED_WITH_FULL_STACK
    auto adapter = feed::mem::make_myalloc_unique<feed::integration::ItchToLobAdapter>(
        std::size_t{65536}, cfg.target_locate, 100u, lob::Price{0});
    auto book = feed::mem::make_myalloc_unique<lob::FlatTickOrderBook<65536, lob::SwissOrderMap>>(
        lob::Price{0}, std::size_t{65536});
    lob::CountingSink sink;
#endif

    auto on_cmd = [&](const feed::OrderCommand& cmd, const feed::itch50::DecodeMeta&) noexcept {
        stream_hash.update_command(cmd);
        ++decoded_cmds;
#ifdef FEED_WITH_FULL_STACK
        adapter->translate(cmd, [&](const lob::OrderCommand& lcmd) noexcept {
            book->process(lcmd, sink);
        });
#endif
    };

    const auto t0 = std::chrono::steady_clock::now();
    uint64_t seq = 1;

    if (cfg.format == InputFormat::BinaryFile) {
        std::array<std::byte, 256> msg_buf{};
        std::array<std::byte, 2> len_buf{};
        feed::OrderCommand cmd{};
        feed::itch50::DecodeMeta meta{};
        while (in.read(reinterpret_cast<char*>(len_buf.data()), 2)) {
            const uint16_t msg_len = feed::endian::load_be16(len_buf.data());
            if (msg_len == 0) {
                break;  // SoupBinTCP/BinaryFILE end marker
            }
            if (msg_len > msg_buf.size()) {
                ++stats.malformed;
                std::fprintf(stderr, "Message length %u exceeds buffer\n", msg_len);
                return 1;
            }
            if (!in.read(reinterpret_cast<char*>(msg_buf.data()), msg_len)) {
                ++stats.malformed;
                break;
            }
            const char raw_type = static_cast<char>(feed::endian::load_u8(msg_buf.data()));
            const auto ds = feed::itch50::decode_message(msg_buf.data(), msg_len, seq++, cmd, &meta);
            feed::itch50::record_stat(stats, raw_type, ds);
            if (ds == feed::itch50::DecodeStatus::Ok) {
                on_cmd(cmd, meta);
            } else if (ds != feed::itch50::DecodeStatus::Skipped) {
                std::fprintf(stderr, "Malformed ITCH 5.0 message type='%c' len=%u\n", raw_type, msg_len);
                return 1;
            }
        }
    } else {
        std::array<std::byte, feed::itch50::kPcapGlobalHeaderSize> gh_bytes{};
        if (!in.read(reinterpret_cast<char*>(gh_bytes.data()), gh_bytes.size())) {
            std::fprintf(stderr, "Truncated PCAP global header\n");
            return 1;
        }
        feed::itch50::PcapHeader ph{};
        if (!feed::itch50::parse_pcap_global_header(gh_bytes.data(), gh_bytes.size(), ph)) {
            std::fprintf(stderr, "Invalid PCAP magic/header\n");
            return 1;
        }
        if (ph.link_type != feed::itch50::kPcapLinkEthernet) {
            std::fprintf(stderr, "Unsupported PCAP link_type=%u (expected Ethernet=1)\n", ph.link_type);
            return 1;
        }
        std::vector<std::byte> frame_buf(65536);
        std::array<std::byte, feed::itch50::kPcapRecordHeaderSize> rh_bytes{};
        while (in.read(reinterpret_cast<char*>(rh_bytes.data()), rh_bytes.size())) {
            const uint32_t incl_len = feed::itch50::load_u32_dir(rh_bytes.data() + 8, ph.swap_endian);
            if (incl_len > frame_buf.size()) {
                frame_buf.resize(incl_len);
            }
            if (!in.read(reinterpret_cast<char*>(frame_buf.data()), incl_len)) {
                break;
            }
            ++pcap_packets;
            feed::itch50::UdpPayloadView udp{};
            if (!feed::itch50::extract_ethernet_ipv4_udp(frame_buf.data(), incl_len, udp)) {
                continue;
            }
            if (cfg.filter_port != 0 && udp.dst_port != cfg.filter_port) {
                continue;
            }
            ++pcap_udp_matched;
            feed::PacketHeader hdr{};
            (void)feed::itch50::decode_moldudp64_packet(
                udp.payload.data(), udp.payload.size(), hdr, stats, on_cmd);
        }
    }

    const auto t1 = std::chrono::steady_clock::now();
    const double elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();

    std::printf("=== NASDAQ ITCH 5.0 Replay Report ===\n");
    std::printf("Input             : %s (%s)\n", cfg.input_path.c_str(),
                cfg.format == InputFormat::BinaryFile ? "BinaryFILE" : "PCAP/MoldUDP64");
    if (cfg.format == InputFormat::Pcap) {
        std::printf("PCAP Frames       : total=%" PRIu64 " | udp_matched=%" PRIu64 "\n",
                    pcap_packets, pcap_udp_matched);
    }
    std::printf("Elapsed           : %.3f ms | msgs=%" PRIu64 " | decoded_cmds=%" PRIu64 " | malformed=%" PRIu64 "\n",
                elapsed_ms, stats.total_messages, decoded_cmds, stats.malformed);
    std::printf("Breakdown         : R=%" PRIu64 " S=%" PRIu64 " A=%" PRIu64 " F=%" PRIu64
                " E=%" PRIu64 " C=%" PRIu64 " X=%" PRIu64 " D=%" PRIu64
                " U=%" PRIu64 " P=%" PRIu64 " other=%" PRIu64 "\n",
                stats.directory_msgs, stats.system_events, stats.add_a, stats.add_f,
                stats.exec_e, stats.exec_c, stats.cancel_x, stats.delete_d,
                stats.replace_u, stats.trade_p, stats.skipped_other);
    std::printf("Ordered FNV-1a 64 : 0x%016" PRIx64 "\n", stream_hash.value());
#ifdef FEED_WITH_FULL_STACK
    const auto inv = book->validate_invariants();
    const auto tob = book->top_of_book();
    std::printf("FlatTickOrderBook : active=%zu | rejected=%" PRIu64 " | invariants=[%s] | "
                "bid=%" PRId64 " (%" PRIu64 ") | ask=%" PRId64 " (%" PRIu64 ")\n",
                book->active_orders(), sink.rejected, inv.ok ? "PASS" : "FAIL",
                tob.has_bid ? tob.best_bid : 0, tob.bid_qty,
                tob.has_ask ? tob.best_ask : 0, tob.ask_qty);
    return (stats.malformed == 0 && inv.ok && sink.rejected == 0) ? 0 : 1;
#else
    return stats.malformed == 0 ? 0 : 1;
#endif
}
