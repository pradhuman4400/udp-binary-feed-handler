# UDP Binary Market Data Feed Handler (Milestones 1 & 2)

> **Key Results (Windows, GCC 14.2 `-O3`):** **1.28 M msg/s** loopback UDP · **21.4 ns** p50 single-message parse · **79.7 ns** p50 10-msg packet decode (`decode_single_pass`) · 4-repo wired stack passing A/B multicast + TCP gap-fill recovery + `FlatTickOrderBook` invariants + `myalloc` heap check.

Zero-allocation, alignment-safe C++23/C++20 binary market data feed handler modeled after **MoldUDP64** (packet framing & message-level sequencing), **NASDAQ ITCH 5.0** (fixed-size big-endian binary messages), and **SoupBinTCP** (framed TCP gap-fill recovery).

Includes both the tight Milestone 1 loopback replay harness and the full Milestone 2 pipeline: **UDP multicast broadcaster**, **A/B feed arbitration**, **`epoll`/`WSAPoll` non-blocking multiplexing**, **TCP gap-fill recovery server/client**, and a **fixed-capacity reorder buffer** restoring exact order-sensitive checksums.

## Layout

- `include/feed/endian.hpp` — Alignment-safe big-endian load/store helpers (`std::memcpy` + `std::byteswap` in C++23 / `__builtin_bswap*` in C++20). Avoids unaligned `reinterpret_cast` and compiles cleanly under `-O3 -Wstrict-aliasing=2 -Werror`.
- `include/feed/order_command.hpp` — Normalized 64-byte trivially copyable, standard-layout `OrderCommand` (one cache line) suitable for direct SPSC ring-buffer handoff.
- `include/feed/protocol.hpp` — Packed wire struct specifications (`#pragma pack(push, 1)`), exact size assertions, zero-alloc message encoder, and MTU-bounded `PacketBuilder`.
- `include/feed/decoder.hpp` — Atomic packet framing validation (`validate_packet_framing`), zero-copy `decode_message`, `decode_packet`, and `decode_packet_single_pass`.
- `include/feed/sequence_tracker.hpp` — MoldUDP64 message-level sequence tracker with a fixed-capacity sorted disjoint gap table (detects in-order, duplicates, gaps, heartbeats revealing silent gaps, partial overlaps, and out-of-order gap fills with zero heap allocation).
- `include/feed/feed_handler.hpp` — `FeedHandler` combining atomic framing validation, `SequenceTracker`, zero-copy decode (with in-order fast path), and `process_recovered_message()` for TCP fills.
- `include/feed/ab_arbitrator.hpp` — Zero-allocation A/B redundant feed arbitrator sharing one `SequenceTracker` (first unseen packet wins; slower-leg duplicates skipped pre-decode; per-leg wins/dups/gap-fill stats).
- `include/feed/recovery_protocol.hpp` — SoupBinTCP-style framed big-endian recovery protocol (`ReplayRequest`, `SequencedData`, `ReplayDone`, `ReplayError`) handling TCP fragmentation and coalescing.
- `include/feed/recovery_server.hpp` — Lock-free append-only `ReplayStore` (pre-allocated, single-producer/multi-reader) and non-blocking `TcpRecoveryServer`.
- `include/feed/recovery_client.hpp` — Non-blocking `TcpRecoveryClient` with fixed-capacity request dedup queue and `prune_unsent()` (cancels queued gaps already rescued by Feed B).
- `include/feed/reorder_buffer.hpp` — Power-of-two fixed circular `ReorderBuffer` delivering `OrderCommand`s in strict monotonic sequence order (zero-copy direct fast path when no gap is open).
- `include/feed/checksum.hpp` — Canonical field-wise 64-bit FNV-1a checksum (`Fnv1a64`) and per-message hash helper for order-independent diagnostics.
- `include/feed/socket.hpp` & `src/socket.cpp` — RAII `UdpSocket` (unicast + multicast TX/RX options), `TcpSocket` (non-blocking connect/listen/accept/nodelay), and fixed-capacity `Poller` (**real `epoll` on Linux, `WSAPoll` on Windows**, `poll` on other POSIX), keeping all OS headers out of public headers.
- `include/feed/myalloc_memory.hpp` — RAII C++ wrapper over `custom-memory-allocator` (`my_aligned_alloc`, `my_free`, `my_alloc_get_stats`, `my_alloc_verify_heap`) providing 64-byte cache-line-aligned allocations for pipeline objects and adapter tables.
- `include/feed/lob_adapter.hpp` — Zero-allocation (post-init) `ItchToLobAdapter` translating ITCH `feed::OrderCommand` (64 B) → `lob::OrderCommand` (32 B) for `FlatTickOrderBook` (tracks per-`order_ref` `{price_ticks, qty, side}` in a `myalloc`-backed table so partial cancels `'X'`, replaces `'U'`, and executions `'E'` translate cleanly).
- `src/full_stack_demo.cpp` — Complete 4-repo end-to-end pipeline: broadcaster (unicast or `--multicast`) + `TcpRecoveryServer` + pinned `Poller`/A/B feed-handler core (`feed::AbArbitrator` + `ReorderBuffer` + `ItchToLobAdapter`) → `lfq::SpscSeqRingBuffer<lob::WireOrderMsg, 16384>` → pinned consumer core running `lob::FlatTickOrderBook<65536>`, backed by `myalloc`.
- `tests/test_full_stack.cpp` — 3 integration tests verifying `myalloc` wrapper alignment/heap integrity, `ItchToLobAdapter` translations, and end-to-end TCP gap-fill → `ReorderBuffer` → `SpscSeqRingBuffer` → `FlatTickOrderBook` invariants.
- `third_party/` — Git submodules linking the three sibling repos (`custom-memory-allocator`, `Lock-free-ring-buffer`, `limit-order-book-engine`).
- `src/tick_generator.hpp` — Deterministic PRNG (`SplitMix64`) tick replay generator covering all 6 message types.
- `src/replay_driver.cpp` — Milestone 1 loopback UDP replay CLI with optional simulated packet drop, duplication, reordering, heartbeats, and checksum verification.
- `src/pipeline_demo.cpp` — Milestone 2 end-to-end publisher/multicast broadcaster + TCP recovery server + `Poller` receiver with optional A/B arbitration, grace timer, and `ReorderBuffer`.
- `src/bench_feed.cpp` — Serialized `rdtsc`/`rdtscp` parse-only latency benchmark (cycles + ns) and loopback UDP throughput benchmark.
- `tests/test_feed.cpp` — 12 self-contained unit & integration tests (zero-alloc `operator new` guard, Python-verified golden checksum, fragmented recovery framing, `ReorderBuffer`, `AbArbitrator`, end-to-end TCP recovery + error codes, and real UDP multicast loopback).

## Wire Protocol

Packet header (20 bytes, MoldUDP64 layout):

| Offset | Size | Field | Notes |
|---:|---:|---|---|
| 0 | 10 | `session` | ASCII session ID, space-padded |
| 10 | 8 | `sequence_number` | Big-endian 1-based seq of first message (or next expected on heartbeat/EOS) |
| 18 | 2 | `message_count` | Big-endian; `0x0000` = heartbeat, `0xFFFF` = end-of-session |

Each message in a data packet is preceded by a 2-byte big-endian length prefix. Timestamps use 8-byte big-endian nanoseconds (simplified from ITCH's 48-bit field):

| Type | Name | Size (bytes) |
|---|---|---:|
| `'S'` | System Event | 14 |
| `'A'` | Add Order | 38 |
| `'X'` | Order Cancel | 25 |
| `'U'` | Order Modify / Replace | 37 |
| `'E'` | Order Executed | 33 |
| `'P'` | Trade (Non-Cross) | 46 |

## Build & Run

Windows (MSYS2 `g++` / `mingw32-make`) or Linux (`make`):

```bash
mingw32-make -j4 all          # or: make -j4 all  (STD=c++20 also supported)
./build/test_feed             # 12 unit + zero-alloc + TCP recovery + multicast tests
./build/replay_driver --messages 50000 --msgs-per-packet 10 --verify-expected 0xdf1d148553322a33
./build/replay_driver --messages 50000 --msgs-per-packet 10 --drop-every 500
./build/replay_driver --messages 50000 --msgs-per-packet 10 --dup-every 100
./build/replay_driver --messages 50000 --msgs-per-packet 10 --reorder-every 100

# Milestone 2: TCP gap-fill recovery, A/B arbitration, and UDP multicast
./build/pipeline_demo --messages 20000 --drop-every 200 --reorder-every 50 --dup-every 75
./build/pipeline_demo --messages 20000 --ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75 --recovery-grace-ms 2
./build/pipeline_demo --messages 20000 --multicast --ab --drop-a 150 --drop-b 300 --recovery-grace-ms 2

# Full 4-repo wired pipeline (requires submodules: git clone --recurse-submodules ...)
./build/test_full_stack
./build/full_stack_demo --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100
./build/full_stack_demo --messages 50000 --multicast --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100

./build/bench_feed
```

CMake (Linux / Windows when `cmake` is available):

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

## Baseline Results (Windows, MSYS2 GCC 14.2.0, `-std=c++23 -O3`)

Calibrated serialized RDTSC/RDTSCP timer: **2.611 GHz** (note: `lfence + rdtsc + rdtscp + lfence` fencing itself adds overhead to single-message readings).

### Parse-Only Latency — cycles (ns)

| Benchmark | min | p50 | p99 | p99.9 |
|---|---:|---:|---:|---:|
| `decode_message Add (38B)` | 54 (20.7) | 66 (25.3) | 112 (42.9) | 114 (43.7) |
| `decode_message Modify (37B)` | 52 (19.9) | 56 (21.4) | 60 (23.0) | 60 (23.0) |
| `decode_message Trade (46B)` | 52 (19.9) | 56 (21.4) | 66 (25.3) | 76 (29.1) |
| `decode_message Mixed (pool)` | 50 (19.1) | 56 (21.4) | 76 (29.1) | 96 (36.8) |
| `decode_packet (10 msgs)` | 178 (68.2) | 254 (97.3) | 436 (167.0) | 552 (211.4) |
| `decode_single_pass (10 msgs)` | 132 (50.6) | 208 (79.7) | 364 (139.4) | 932 (357.0) |
| `FeedHandler (10 msgs)` | 192 (73.5) | 268 (102.6) | 502 (192.3) | 852 (326.3) |

### Loopback UDP Throughput (`127.0.0.1`, 10 msgs/pkt, avg 392.5 B)

- Socket buffers: `SO_SNDBUF=8 MiB`, `SO_RCVBUF=8 MiB`
- `20,000` data packets + 3 EOS (`20,003` datagrams, `200,000` messages) in `156.08 ms`
- **128,158 pkt/s** | **1,281,389 msg/s** | **47.97 MB/s** | **0 missing messages**

### Milestone 2 Verification (`pipeline_demo`, 20,000 msgs, exact `Ordered FNV-1a 64 = 0x6fa503994f7adf6c`)

- **Single-feed loss + reorder + dup + TCP recovery** (`--drop-every 200 --reorder-every 50 --dup-every 75`): `40` gap events closed, `24` TCP requests (`240` msgs recovered), `1,480` msgs drained from `ReorderBuffer`, **ordered checksum MATCH**.
- **A/B arbitration + simultaneous drops + grace timer** (`--ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75 --recovery-grace-ms 2`): Feed B rescued all `10` Feed-A-only drops; TCP fired only for the `10` simultaneous A+B drops (`100` msgs recovered), **ordered checksum MATCH**.
- **UDP Multicast A/B + loss + TCP recovery** (`--multicast --ab --drop-a 150 --drop-b 300 --recovery-grace-ms 2`, `239.255.10.1:31001` & `239.255.10.2:31002`): Feed B absorbed single-leg drops (`wins=19`, `dups=1975`); TCP fired only for the `6` simultaneous drops (`60` msgs recovered), **ordered checksum MATCH**.

### End-to-End 4-Repo Stack (`full_stack_demo`, 50,000 ITCH msgs, `AAPL` `locate=1`)

Wired pipeline: `udp-binary-feed-handler` + `custom-memory-allocator` (`myalloc`) + `Lock-free-ring-buffer` (`lfq::SpscSeqRingBuffer`) + `limit-order-book-engine` (`lob::FlatTickOrderBook`):

- Both **UDP Loopback Unicast** and **UDP Multicast** (`239.255.10.1:32001` & `239.255.10.2:32002`) with `--drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100`:
  - Core pinning (distinct physical cores): `feed_core=0`, `engine_core=2` (calibrated `2.611 GHz`)
  - TCP recovery fired only for the exact `12` simultaneous A+B drops (`120` msgs recovered, `err=0`)
  - `Ordered FNV-1a 64`: **`0xdf1d148553322a33` [MATCH]**
  - `FlatTickOrderBook`: `2,509` LOB cmds → `accepted=1268`, `cancelled=16`, `modified=19`, `trades=1910`, `traded_qty=1037100`, `active=232`, `bid=18413 (500) | ask=18420 (3500)`, **`validate_invariants() [PASS]`**
  - `SpscSeqRingBuffer` → `FlatTickOrderBook` latency (p50): **`923 cyc (353.5 ns)`** (unicast), **`1389 cyc (531.9 ns)`** (multicast). *(Note: both the unicast/multicast p50 spread and p99/max spikes reflect Windows OS preemption/scheduling overhead on the 4-thread desktop harness; Linux `epoll` + isolated cores remove most of that tail.)*
  - `myalloc`: `5` live 64B-aligned `direct_mmap` allocations (`3,194,880 B`), **`my_alloc_verify_heap() [PASS]`**. On Linux, `LD_PRELOAD=libmyalloc.so` also intercepts `FlatTickOrderBook`'s internal `SlabPool` / level allocations.

### Windows Winsock vs. Linux Notes

`Poller` automatically selects **`epoll`** on Linux and **`WSAPoll`** on Windows. For peak Linux throughput and tail latency:

- Replace single `recv()` with `recvmmsg()` to amortize syscall cost across bursts
- Enable `SO_BUSY_POLL`, isolate CPU cores (`isolcpus`), and pin feed + engine threads
- Size `SO_RCVBUF` against `net.core.rmem_max`
- Optionally run with `LD_PRELOAD=third_party/custom-memory-allocator/build/libmyalloc.so` to interpose `FlatTickOrderBook`'s internal `SlabPool` and level arrays as well
