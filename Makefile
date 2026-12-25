CC       ?= gcc
CXX      ?= g++
STD      ?= c++23
OPT      ?= -O3
ARCH     ?=
WARN     := -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2 -Werror
CFLAGS   := -std=c11 -O2 -Wall -Wextra -Werror -pthread -Ithird_party/custom-memory-allocator/include -Ithird_party/custom-memory-allocator/src
CXXFLAGS := -std=$(STD) $(OPT) $(ARCH) $(WARN) -Iinclude -Isrc
TP_INCS  := -isystem third_party/custom-memory-allocator/include -isystem third_party/Lock-free-ring-buffer/include -isystem third_party/limit-order-book-engine/include
LDFLAGS  := -pthread

ifeq ($(OS),Windows_NT)
    EXE     := .exe
    LIBS    := -lws2_32
    MKDIR   := cmd /C if not exist build mkdir build
    RMDIR   := cmd /C if exist build rmdir /S /Q build
else
    EXE     :=
    LIBS    :=
    MKDIR   := mkdir -p build
    RMDIR   := rm -rf build
endif

BUILD           := build
TEST_BIN        := $(BUILD)/test_feed$(EXE)
TEST_STACK_BIN  := $(BUILD)/test_full_stack$(EXE)
REPLAY_BIN      := $(BUILD)/replay_driver$(EXE)
PIPELINE_BIN    := $(BUILD)/pipeline_demo$(EXE)
FULL_STACK_BIN  := $(BUILD)/full_stack_demo$(EXE)
MULTICORE_BIN   := $(BUILD)/multicore_stack_demo$(EXE)
ITCH50_BIN      := $(BUILD)/itch50_replay$(EXE)
BENCH_BIN       := $(BUILD)/bench_feed$(EXE)
MYALLOC_OBJS    := $(BUILD)/myalloc_os.o $(BUILD)/myalloc_core.o

.PHONY: all test replay pipeline full-stack multicore itch50 bench clean

all: $(TEST_BIN) $(REPLAY_BIN) $(PIPELINE_BIN) $(ITCH50_BIN) $(BENCH_BIN) $(TEST_STACK_BIN) $(FULL_STACK_BIN) $(MULTICORE_BIN)

$(BUILD)/socket.o: src/socket.cpp include/feed/socket.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(BUILD)/myalloc_os.o: third_party/custom-memory-allocator/src/os_platform.c
	$(MKDIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(BUILD)/myalloc_core.o: third_party/custom-memory-allocator/src/allocator.c
	$(MKDIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(TEST_BIN): tests/test_feed.cpp $(BUILD)/socket.o include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) tests/test_feed.cpp $(BUILD)/socket.o -o $@ $(LDFLAGS) $(LIBS)

$(REPLAY_BIN): src/replay_driver.cpp src/tick_generator.hpp $(BUILD)/socket.o include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) src/replay_driver.cpp $(BUILD)/socket.o -o $@ $(LDFLAGS) $(LIBS)

$(PIPELINE_BIN): src/pipeline_demo.cpp src/tick_generator.hpp $(BUILD)/socket.o include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) src/pipeline_demo.cpp $(BUILD)/socket.o -o $@ $(LDFLAGS) $(LIBS)

$(BENCH_BIN): src/bench_feed.cpp src/tick_generator.hpp $(BUILD)/socket.o include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) src/bench_feed.cpp $(BUILD)/socket.o -o $@ $(LDFLAGS) $(LIBS)

$(ITCH50_BIN): src/itch50_replay.cpp include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) src/itch50_replay.cpp -o $@ $(LDFLAGS)

$(TEST_STACK_BIN): tests/test_full_stack.cpp src/consistent_tick_generator.hpp src/tick_generator.hpp $(BUILD)/socket.o $(MYALLOC_OBJS) include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) $(TP_INCS) tests/test_full_stack.cpp $(BUILD)/socket.o $(MYALLOC_OBJS) -o $@ $(LDFLAGS) $(LIBS)

$(FULL_STACK_BIN): src/full_stack_demo.cpp src/consistent_tick_generator.hpp src/tick_generator.hpp $(BUILD)/socket.o $(MYALLOC_OBJS) include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) $(TP_INCS) src/full_stack_demo.cpp $(BUILD)/socket.o $(MYALLOC_OBJS) -o $@ $(LDFLAGS) $(LIBS)

$(MULTICORE_BIN): src/multicore_stack_demo.cpp src/tick_generator.hpp $(BUILD)/socket.o $(MYALLOC_OBJS) include/feed/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) $(TP_INCS) src/multicore_stack_demo.cpp $(BUILD)/socket.o $(MYALLOC_OBJS) -o $@ $(LDFLAGS) $(LIBS)

test: $(TEST_BIN) $(TEST_STACK_BIN)
	./$(TEST_BIN)
	./$(TEST_STACK_BIN)

replay: $(REPLAY_BIN)
	./$(REPLAY_BIN) --messages 50000 --msgs-per-packet 10

pipeline: $(PIPELINE_BIN)
	./$(PIPELINE_BIN) --ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75

full-stack: $(FULL_STACK_BIN)
	./$(FULL_STACK_BIN) --mode consistent --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100
	./$(FULL_STACK_BIN) --mode match --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100

multicore: $(MULTICORE_BIN)
	./$(MULTICORE_BIN) --messages 40000 --symbols 8 --shards 4

itch50: $(ITCH50_BIN)
	./$(ITCH50_BIN) --write-sample $(BUILD)/sample.itch --sample-messages 10000 --file $(BUILD)/sample.itch
	./$(ITCH50_BIN) --write-sample $(BUILD)/sample.pcap --sample-messages 10000 --pcap $(BUILD)/sample.pcap

bench: $(BENCH_BIN)
	./$(BENCH_BIN)

clean:
	$(RMDIR)
