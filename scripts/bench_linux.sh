#!/usr/bin/env bash
set -euo pipefail

# Linux benchmark harness: builds with epoll + recvmmsg + SO_BUSY_POLL support,
# runs tests, collects perf hardware counters (when available), and compares
# glibc vs LD_PRELOAD=libmyalloc.so.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "=== Environment ==="
uname -a
g++ --version | head -n 1
echo "net.core.rmem_max = $(sysctl -n net.core.rmem_max 2>/dev/null || echo 'N/A')"
echo "net.core.busy_poll = $(sysctl -n net.core.busy_poll 2>/dev/null || echo 'N/A')"

echo
echo "=== Building Release (epoll + recvmmsg + SO_BUSY_POLL) ==="
make -j"$(nproc)" ARCH="-march=native" all

echo
echo "=== Unit & Integration Tests ==="
./build/test_feed
./build/test_full_stack

echo
echo "=== Parse-Only + Loopback UDP Benchmarks (single-recv vs recvmmsg) ==="
./build/bench_feed

echo
echo "=== Full-Stack Pipeline: consistent-l3 (SO_BUSY_POLL=50 us, batch=32) ==="
./build/full_stack_demo --mode consistent --messages 50000 --batch-size 32 --busy-poll-us 50 \
    --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100

echo
echo "=== Full-Stack Pipeline: consistent-match (SO_BUSY_POLL=50 us, batch=32) ==="
./build/full_stack_demo --mode match --messages 50000 --batch-size 32 --busy-poll-us 50 \
    --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100

echo
echo "=== ITCH 5.0 BinaryFILE & PCAP/MoldUDP64 Replay ==="
./build/itch50_replay --write-sample build/sample.itch --sample-messages 50000 --file build/sample.itch
./build/itch50_replay --write-sample build/sample.pcap --sample-messages 50000 --pcap build/sample.pcap

echo
echo "=== Multi-Symbol Sharded + SPMC Fan-Out + SHM IPC + STP ==="
./build/multicore_stack_demo --messages 40000 --symbols 8 --shards 4

if command -v perf >/dev/null 2>&1; then
    echo
    echo "=== perf stat (cycles, instructions, cache & branch misses) ==="
    perf stat -e cycles,instructions,cache-references,cache-misses,branch-instructions,branch-misses \
        ./build/full_stack_demo --mode consistent --messages 100000 --batch-size 32 --busy-poll-us 50 \
        --drop-a 0 --drop-b 0 --dup-every 0 --reorder-every 0 || \
        echo "(perf stat skipped: check kernel.perf_event_paranoid)"
fi

if [ -f "third_party/custom-memory-allocator/Makefile" ]; then
    echo
    echo "=== Allocator Comparison: glibc vs LD_PRELOAD=libmyalloc.so ==="
    make -C third_party/custom-memory-allocator -j"$(nproc)" lib
    echo "--- Baseline (glibc) ---"
    ./build/full_stack_demo --mode match --messages 50000 --drop-a 0 --drop-b 0 --dup-every 0 --reorder-every 0
    echo "--- Interposed (LD_PRELOAD=libmyalloc.so) ---"
    LD_PRELOAD="$ROOT_DIR/third_party/custom-memory-allocator/build/libmyalloc.so" \
        ./build/full_stack_demo --mode match --messages 50000 --drop-a 0 --drop-b 0 --dup-every 0 --reorder-every 0
fi
