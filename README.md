# UDP Binary Market Data Feed Handler (Milestones 1 & 2)

> **Key Results (Windows, GCC 14.2 `-O3`):** **1.28 M msg/s** loopback UDP · **21.4 ns** p50 single-message parse · **79.7 ns** p50 10-msg packet decode (`decode_single_pass`) · 4-repo wired stack passing A/B multicast + TCP gap-fill recovery + `FlatTickOrderBook` invariants + `myalloc` heap check.

Zero-allocation, alignment-safe C++23/C++20 binary market data feed handler modeled after **MoldUDP64** (packet framing & message-level sequencing), **NASDAQ ITCH 5.0** (fixed-size big-endian binary messages), and **SoupBinTCP** (framed TCP gap-fill recovery).

Includes both the tight Milestone 1 loopback replay harness and the full Milestone 2 pipeline: **UDP multicast broadcaster**, **A/B feed arbitration**, **`epoll`/`WSAPoll` non-blocking multiplexing**, **`recvmmsg` batch receive & `SO_BUSY_POLL` hooks**, **TCP gap-fill recovery server/client**, **fixed-capacity reorder buffer**, and **exchange-consistent ground-truth book parity verification**.

## Architecture

```mermaid
flowchart LR
    subgraph PUB["Publisher / Broadcaster"]
        GEN["ConsistentTickGenerator / TickGenerator"]
        STORE["ReplayStore (lock-free append-only)"]
        TCPS["TcpRecoveryServer (SoupBinTCP)"]
        GEN --> STORE
        STORE --> TCPS
    end

    subgraph NET["Transport"]
        UDPA["UDP Feed A (Multicast / Unicast)"]
        UDPB["UDP Feed B (Redundant Leg)"]
        TCPC_WIRE["TCP Gap-Fill Channel"]
    end

    GEN --> UDPA
    GEN --> UDPB
    TCPS <--> TCPC_WIRE

    subgraph FEED["Feed Handler Thread (Pinned Core 0)"]
        POLL["Poller (epoll / WSAPoll) + recv_batch (recvmmsg)"]
        ARB["AbArbitrator + SequenceTracker"]
        TCPC["TcpRecoveryClient (dedup + prune_unsent)"]
        REORD["ReorderBuffer (strict seq order)"]
        ADAPT["ItchToLobAdapter (64B ITCH -> 32B LOB)"]
        POLL --> ARB
        ARB -.->|"gap ranges"| TCPC
        TCPC <--> TCPC_WIRE
        TCPC -.->|"recovered msgs"| ARB
        ARB --> REORD --> ADAPT
    end

    UDPA --> POLL
    UDPB --> POLL

    RING["lfq::SpscSeqRingBuffer (try_reserve/try_peek zero-copy)"]
    BOOK["lob::FlatTickOrderBook (SwissOrderMap SSE2, Pinned Core 2)"]
    ALLOC["myalloc (custom-memory-allocator, 64B-aligned startup arenas)"]

    ADAPT --> RING --> BOOK
    ALLOC -.->|"ReorderBuffer, Adapter"| FEED
    ALLOC -.->|"ring storage"| RING
    ALLOC -.->|"book wrapper"| BOOK
```

## Layout

- `include/feed/endian.hpp` — Alignment-safe big-endian load/store helpers (`std::memcpy` + `std::byteswap` in C++23 / `__builtin_bswap*` in C++20), including 48-bit `load_be48`/`store_be48` for official ITCH 5.0 timestamps. Avoids unaligned `reinterpret_cast` and compiles cleanly under `-O3 -Wstrict-aliasing=2 -Werror`.
- `include/feed/itch50.hpp` & `src/itch50_replay.cpp` — Official NASDAQ TotalView-ITCH 5.0 wire decoder (exact sizes for all 23 message types, 48-bit BE timestamps, `'F'` Add w/ MPID, `'C'` Executed w/ Price, `'D'` Order Delete, non-order skip) plus BinaryFILE (`[be16 len][msg]`) and zero-dependency libpcap (LE/BE, Ethernet II + up to two 802.1Q VLAN tags + IPv4 + UDP → MoldUDP64) replay CLI with `--write-sample`.
- `include/feed/order_command.hpp` — Normalized 64-byte trivially copyable, standard-layout `OrderCommand` (one cache line) suitable for direct SPSC ring-buffer handoff.
- `include/feed/protocol.hpp` — Packed wire struct specifications (`#pragma pack(push, 1)`), exact size assertions, zero-alloc message encoder, and MTU-bounded `PacketBuilder`.
- `include/feed/decoder.hpp` — Atomic packet framing validation (`validate_packet_framing`), zero-copy `decode_message`, `decode_packet`, and `decode_packet_single_pass`.
- `include/feed/sequence_tracker.hpp` — MoldUDP64 message-level sequence tracker with a fixed-capacity sorted disjoint gap table (detects in-order, duplicates, gaps, heartbeats revealing silent gaps, partial overlaps, and out-of-order gap fills with zero heap allocation).
- `include/feed/feed_handler.hpp` — `FeedHandler` combining header peek, single-pass atomic staged decoding into a pre-allocated member buffer (MTU packets up to 96 msgs; jumbo fallback to `validate_packet_framing`), pre-decode duplicate skip for Feed B, `SequenceTracker`, and `process_recovered_message()` for TCP fills.
- `include/feed/ab_arbitrator.hpp` — Zero-allocation A/B redundant feed arbitrator sharing one `SequenceTracker` (first unseen packet wins; slower-leg duplicates skipped pre-decode; per-leg wins/dups/gap-fill stats).
- `include/feed/recovery_protocol.hpp` — SoupBinTCP-style framed big-endian recovery protocol (`ReplayRequest`, `SequencedData`, `ReplayDone`, `ReplayError`) handling TCP fragmentation and coalescing.
- `include/feed/recovery_server.hpp` — Lock-free append-only `ReplayStore` (pre-allocated, single-producer/multi-reader) and non-blocking `TcpRecoveryServer` draining pipelined requests back-to-back within `kTxCap`.
- `include/feed/recovery_client.hpp` — Non-blocking `TcpRecoveryClient` with pipelined in-flight window (`max_in_flight` 1..8), fixed-capacity dedup queue, `prune_unsent()`, transient `OutOfRange` retries, request timeouts, and exponential-backoff auto-reconnect (`maintain(now_ms)`), zero heap allocations.
- `include/feed/reorder_buffer.hpp` — Power-of-two fixed circular `ReorderBuffer` delivering `OrderCommand`s in strict monotonic sequence order (zero-copy direct fast path when no gap is open).
- `include/feed/checksum.hpp` — Canonical field-wise 64-bit FNV-1a checksum (`Fnv1a64`) and per-message hash helper for order-independent diagnostics.
- `include/feed/socket.hpp` & `src/socket.cpp` — RAII `UdpSocket` (unicast + multicast TX/RX, `recv_batch()` using **`recvmmsg()`** on Linux / bounded `recv()` loop on Windows, and **`set_busy_poll()`** for Linux `SO_BUSY_POLL`), `TcpSocket`, and fixed-capacity `Poller` (**real `epoll` on Linux, `WSAPoll` on Windows**, `poll` on other POSIX), keeping all OS headers out of public headers.
- `include/feed/myalloc_memory.hpp` — RAII C++ wrapper over `custom-memory-allocator` (`my_aligned_alloc`, `my_free`, `my_alloc_get_stats`, `my_alloc_verify_heap`) providing 64-byte cache-line-aligned allocations for pipeline objects and adapter tables.
- `include/feed/lob_adapter.hpp` — Zero-allocation (post-init) `ItchToLobAdapter` translating ITCH `feed::OrderCommand` (64 B) → `lob::OrderCommand` (40 B, with `timestamp`, `trader_id`, and `StpPolicy`) for `FlatTickOrderBook`. Uses `lob::SwissOrderMap` (SSE2 16-wide SIMD) + a `myalloc`-backed `OrderState` pool with recycled indices, supporting arbitrary sparse 64-bit exchange `order_ref`s bounded by live orders.
- `src/full_stack_demo.cpp` — Complete 4-repo end-to-end single-symbol pipeline: broadcaster (unicast or `--multicast`) + `TcpRecoveryServer` + pinned `Poller`/A/B feed-handler core (`feed::AbArbitrator` + `ReorderBuffer` + `ItchToLobAdapter`) → zero-copy `lfq::SpscSeqRingBuffer<lob::WireOrderMsg, 16384>` (`try_reserve`/`commit` + `try_peek`/`consume`) → pinned consumer core running `lob::FlatTickOrderBook<65536, lob::SwissOrderMap>`, measured with L1-resident `lfq::HdrHistogram<6, 36>` (`18,992 B`) and backed by `myalloc`.
- `src/multicore_stack_demo.cpp` — Multi-symbol sharded pipeline (`stock_locate % shards` across independent pinned shard workers with zero cross-shard sharing) + `lfq::SpmcBroadcastBuffer` zero-copy 2-consumer fan-out + `lfq::ShmSpscRingBuffer` / `SharedMemoryRegion` IPC round-trip + `lob::StpPolicy` (`CancelResting`/`CancelAggressor`/`CancelBoth`) verification.
- `tests/test_full_stack.cpp` — 8 integration tests verifying `myalloc` wrapper alignment/heap integrity, `ItchToLobAdapter` translations, sparse 64-bit `order_ref` handling via `SwissOrderMap`, zero-copy SPSC + TCP gap-fill → `FlatTickOrderBook` invariants, `ExchangeL3` & `CrossingMatch` FIFO `ReferenceBook` parity (`rejected=0`, `untracked=0`), `UdpSocket::recv_batch()`, and official ITCH 5.0 `'F'`/`'C'`/`'D'` → `FlatTickOrderBook`.
- `third_party/` — Git submodules linking the three sibling repos (`custom-memory-allocator`, `Lock-free-ring-buffer` @ `839c343`, `limit-order-book-engine` @ `40f4830`).
- `src/tick_generator.hpp` — Deterministic PRNG (`SplitMix64`) multi-symbol tick replay generator covering all 6 message types.
- `src/consistent_tick_generator.hpp` — Exchange-consistent single-symbol ITCH generator backed by an independent `std::map` + `std::deque` FIFO `ReferenceBook` (`ExchangeL3` exercises all 6 types with non-crossing `'A'`; `CrossingMatch` drives real FIFO trades — both achieve `rejected=0`, `untracked=0`, and full snapshot parity).
- `scripts/bench_linux.sh` & `.github/workflows/bench_linux.yml` — Turnkey Linux benchmark script (`epoll` + `recvmmsg` + `SO_BUSY_POLL=50 us` + `perf stat` + `glibc` vs `LD_PRELOAD=libmyalloc.so`) and manual `workflow_dispatch` GitHub Actions workflow (shared Ubuntu VM, not bare-metal `isolcpus`).
- `src/replay_driver.cpp` — Milestone 1 loopback UDP replay CLI with optional simulated packet drop, duplication, reordering, heartbeats, and checksum verification.
- `src/pipeline_demo.cpp` — Milestone 2 end-to-end publisher/multicast broadcaster + TCP recovery server + `Poller` receiver with optional A/B arbitration, grace timer, and `ReorderBuffer`.
- `src/bench_feed.cpp` — Serialized `rdtsc`/`rdtscp` parse-only latency benchmark (cycles + ns) and loopback UDP throughput benchmark.
- `tests/test_feed.cpp` — 16 self-contained unit & integration tests (zero-alloc `operator new` guard, Python-verified golden checksum, fragmented recovery framing, `ReorderBuffer`, `AbArbitrator`, end-to-end TCP recovery + error codes, pipelining/retry/reconnect, single-pass `FeedHandler` atomicity, official ITCH 5.0 + 802.1Q VLAN PCAP decoding, real UDP multicast loopback, and a 200-trial / 80,967-msg randomized drop/dup/reorder/partial-overlap/heartbeat fuzz test with 0 heap allocations).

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
./build/test_feed             # 16 unit + zero-alloc + TCP recovery/pipeline + ITCH5.0/PCAP + multicast + fuzz tests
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
./build/full_stack_demo --mode consistent --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100
./build/full_stack_demo --mode match --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100
./build/full_stack_demo --mode consistent --messages 50000 --multicast --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100

# Ring / OrderMap / busy-spin ablations (lossless steady-state)
./build/full_stack_demo --mode consistent --ring spsc-seq --map direct --busy-spin-iters 2000 --drop-a 0 --drop-b 0 --dup-every 0 --reorder-every 0
./build/full_stack_demo --mode consistent --ring batched  --map swiss  --busy-spin-iters 2000 --drop-a 0 --drop-b 0 --dup-every 0 --reorder-every 0
./build/full_stack_demo --mode consistent --ring spsc-seq --map swiss  --busy-spin-iters 2000 --no-hot-checksum --drop-a 0 --drop-b 0 --dup-every 0 --reorder-every 0

# ITCH 5.0 BinaryFILE & PCAP/MoldUDP64 replay
./build/itch50_replay --write-sample build/sample.itch --sample-messages 20000 --file build/sample.itch
./build/itch50_replay --write-sample build/sample.pcap --sample-messages 20000 --pcap build/sample.pcap

# Multi-symbol sharding + SPMC fan-out + SHM SPSC IPC + STP verification
./build/multicore_stack_demo --messages 40000 --symbols 8 --shards 4

# Linux fast-path benchmark (epoll + recvmmsg + SO_BUSY_POLL + perf + LD_PRELOAD=libmyalloc.so)
bash scripts/bench_linux.sh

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
| `FeedHandler (10 msgs, 2-pass baseline)` | 192 (73.5) | 268 (102.6) | 502 (192.3) | 852 (326.3) |
| `FeedHandler 1-pass (10, member staged)` | 230 (88.1) | 314 (120.3) | **438 (167.8)** | **650 (248.9)** |

*(Single-pass staged decoding writes 10 × 64 B into a pre-allocated member buffer before committing `SequenceTracker`, eliminating the second wire scan and cutting p99/p99.9 variance; after removing per-packet zero-init of the 6 KB buffer, p50 dropped from 594 cyc / 227.5 ns to 314 cyc / 120.3 ns.)*

### Loopback UDP Throughput (`127.0.0.1`, 10 msgs/pkt, avg 392.5 B)

- Socket buffers: `SO_SNDBUF=8 MiB`, `SO_RCVBUF=8 MiB`
- `20,000` data packets + 3 EOS (`20,003` datagrams, `200,000` messages) in `156.08 ms`
- **128,158 pkt/s** | **1,281,389 msg/s** | **47.97 MB/s** | **0 missing messages**

### Milestone 2 Verification (`pipeline_demo`, 20,000 msgs, exact `Ordered FNV-1a 64 = 0x6fa503994f7adf6c`)

- **Single-feed loss + reorder + dup + TCP recovery** (`--drop-every 200 --reorder-every 50 --dup-every 75`): `40` gap events closed, `24` TCP requests (`240` msgs recovered), `1,480` msgs drained from `ReorderBuffer`, **ordered checksum MATCH**.
- **A/B arbitration + simultaneous drops + grace timer** (`--ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75 --recovery-grace-ms 2`): Feed B rescued all `10` Feed-A-only drops; TCP fired only for the `10` simultaneous A+B drops (`100` msgs recovered), **ordered checksum MATCH**.
- **UDP Multicast A/B + loss + TCP recovery** (`--multicast --ab --drop-a 150 --drop-b 300 --recovery-grace-ms 2`, `239.255.10.1:31001` & `239.255.10.2:31002`): Feed B absorbed single-leg drops (`wins=19`, `dups=1975`); TCP fired only for the `6` simultaneous drops (`60` msgs recovered), **ordered checksum MATCH**.

### End-to-End 4-Repo Stack (`full_stack_demo`, 50,000 ITCH msgs, `AAPL` `locate=1`)

Wired pipeline: `udp-binary-feed-handler` + `custom-memory-allocator` (`myalloc`) + `Lock-free-ring-buffer` (`lfq::SpscSeqRingBuffer` zero-copy + `lfq::HdrHistogram`) + `limit-order-book-engine` (`lob::FlatTickOrderBook<65536, lob::SwissOrderMap>`), with `--drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100` (`feed_core=0`, `engine_core=2`, `Poller=WSAPoll`, `Batch=recv-loop`, `TCP` fired only for simultaneous A+B drops, `err=0`):

- **`--mode consistent` (all 6 ITCH types):**
  - `55,961` LOB cmds (`adds=22574`, `cancels=5385`, `mods=4447`, `replaces=8539`, `execs=6477`, `prints=2575`)
  - **`filtered=0`, `untracked=0`, `rejected=0`**, `active=13593`, `bid=18361 (714800) | ask=18362 (442500)`
  - `Ordered FNV-1a 64`: **`0x6341a95900131135` [MATCH]** · `validate_invariants()` **[PASS]** · **`Ref Book Parity: snapshot=[MATCH]`** (exact FIFO order-for-order equality against independent `ReferenceBook`)
  - `OrderMap Memory`: tightening `--max-live-orders` from `262144` → `32768` cut `book` `SwissOrderMap` **8.0×** (`8,912,912 B` → `1,114,128 B`), `adapter` map **2.0×** (`2,228,240 B` → `1,114,128 B`), and `myalloc` mapped bytes **30%** (`4,530,176 B` → `3,190,784 B`), **`verify_heap=[PASS]`**
- **`--mode match` (Crossing order-entry mode):**
  - `58,497` LOB cmds (`adds=30814`, `cancels=10683`, `replaces=8500`)
  - **`filtered=0`, `untracked=0`, `rejected=0`**, `active=54`, `bid=18792 (1300) | ask=18793 (100)`
  - `Ordered FNV-1a 64`: **`0x6e995c7d23d795fb` [MATCH]** · **`trades=18210 / traded_qty=5647300 [MATCH]`** · **`Ref Book Parity: snapshot=[MATCH]`** · `validate_invariants()` **[PASS]**

#### Ablation Matrix (`50,000` ITCH msgs, `consistent-l3`, lossless, `--max-live-orders 32768`, Windows desktop)

| Config (`ring` / `map` / `spin` / `csum`) | `book` Map Mem | Elapsed | `Steady Wire->Book` p50 | Mean | p99 |
|---|---:|---:|---:|---:|---:|
| `spsc-seq` / `swiss` / `spin=0` (pure `WSAPoll`) | 1.11 MB | 269.1 ms | 4,607.5 ns | 112.9 µs | 2.18 ms |
| `spsc-seq` / `swiss` / `spin=2000` / `post-commit` | 1.11 MB | **206.5 ms** | 4,019.2 ns | 167.3 µs | 2.48 ms |
| `batched` (64) / `swiss` / `spin=2000` / `post-commit` | 1.11 MB | 229.6 ms | 5,587.9 ns | **84.5 µs** | **1.23 ms** |
| `spsc-seq` / `open` / `spin=2000` / `post-commit` | 1.05 MB | 246.6 ms | 3,725.1 ns | 166.7 µs | 2.23 ms |
| `spsc-seq` / `direct` / `spin=2000` / `post-commit` | **400 KB** | 215.9 ms | **2,867.3 ns** | **79.7 µs** | 1.37 ms |
| `spsc-seq` / `swiss` / `spin=2000` / `csum=off` | 1.11 MB | 230.6 ms | 3,283.9 ns | 147.0 µs | 2.03 ms |

- **Takeaways:** Adaptive busy-spin (`spin=2000`) beat pure `WSAPoll` (`-23%` elapsed, `-13%` p50). `spsc-seq` beat `batched` on p50 wake-up latency (`4.02 µs` vs `5.59 µs`) while `batched` halved mean/p99 coherency tail (`84.5 µs` / `1.23 ms`). `DirectOrderIndex` (`400 KB` L2-hot) achieved the lowest p50 (`2.87 µs`) when IDs are dense. Under lossy recovery (`--drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100`), the drained `Recov/Buf Ring->Book` burst hit **`820.7 ns` p50**. *(Single-run desktop Windows scheduling introduces ms-level p99 preemption noise — run `bash scripts/bench_linux.sh` on native Linux with `isolcpus` for clean tail numbers.)*

- **Separated Latency Histograms (`lfq::HdrHistogram<6, 36>`, `18,992 B` L1-resident):**
  - `Steady Wire->Book` measures direct in-order UDP `recv_batch` → `FlatTickOrderBook::process()` done; `Recov/Buf Ring->Book` isolates messages drained from `ReorderBuffer` or TCP recovery.
  - *(Note: on the 4-thread Windows desktop harness, `SpscSeqRingBuffer` → `FlatTickOrderBook` p50 measured `353.5 ns` unicast / `531.9 ns` multicast in the earlier single-hop `--mode legacy` run, and `3.1–4.1 us` p50 / ms-level p99+ spikes in the later full `Wire->Book` runs reflect Windows CPU frequency scaling and OS preemption/scheduling overhead. Use `bash scripts/bench_linux.sh` on native Linux with `epoll` + `recvmmsg` + `SO_BUSY_POLL` + `isolcpus` for clean tail latency.)*
- **Batch Receive Note (`bench_feed`):**
  - In a single isolated Windows comparison run, `recv_batch` (`recv-loop` fallback) delivered `663,892 msg/s` vs `618,229 msg/s` for `single-recv` (`+7.4%`) on the same run (invariant TSC stayed `2.611 GHz` while desktop power scaling reduced absolute rate vs. the earlier `1.28 M msg/s` baseline). On Linux, `recv_batch()` dispatches straight to **`recvmmsg()`** in one syscall.

### ITCH 5.0 Replay & Multi-Symbol / Sibling Integration (Windows, GCC 14.2 `-O3`)

- **`itch50_replay` (20,003 messages: `R=1 S=2 A=6230 F=2240 E=1399 C=1186 X=2743 D=2827 U=2411 P=964`, `malformed=0`):**
  - BinaryFILE: `2.593 ms`, `Ordered FNV-1a 64 = 0x2ed312e5249ca24c`
  - PCAP/MoldUDP64 (`2,001` Ethernet/IPv4/UDP frames): `1.853 ms`, `Ordered FNV-1a 64 = 0x2ed312e5249ca24c` (byte-for-byte parity)
- **`multicore_stack_demo` (`symbols=8`, `shards=4`, `40,000` msgs, A/B loss + reorder + pipelined TCP recovery):**
  - `TCP`: `req=10`, `recov=100`, `max_in_flight=2`, `err=0` · `Ordered FNV-1a 64 = 0xafae214789176a8e [MATCH]`
  - Sharded books: `39,999` routed msgs (`~10k`/shard), `44,003` LOB cmds, `active=18180`, `rejected=0`, `untracked=0`, `invariants=[PASS]`
  - `SPMC Broadcast`: `c0=40000`, `c1=40000`, `c1_hash=0xafae214789176a8e [PASS]` · `SHM SPSC IPC`: `2048` msgs `[PASS]` · `STP Policies`: `4` STP events, `0` self-trades `[PASS]` · `myalloc verify_heap=[PASS]`

### Windows Winsock vs. Linux Notes

`Poller` automatically selects **`epoll`** on Linux and **`WSAPoll`** on Windows, and `UdpSocket::recv_batch()` selects **`recvmmsg()`** on Linux and a bounded `recv()` loop on Windows. For peak Linux throughput and tail latency, run `bash scripts/bench_linux.sh`, which configures `recvmmsg()` + `--busy-poll-us 50` (`SO_BUSY_POLL`), collects `perf stat` counters, and compares `glibc` vs `LD_PRELOAD=third_party/custom-memory-allocator/build/libmyalloc.so` (add `isolcpus` and size `SO_RCVBUF` against `net.core.rmem_max` for production-like tail latency).
