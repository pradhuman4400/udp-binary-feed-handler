CXX      ?= g++
STD      ?= c++23
OPT      ?= -O3
ARCH     ?=
WARN     := -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2 -Werror
CXXFLAGS := -std=$(STD) $(OPT) $(ARCH) $(WARN) -Iinclude -Isrc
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

BUILD        := build
TEST_BIN     := $(BUILD)/test_feed$(EXE)
REPLAY_BIN   := $(BUILD)/replay_driver$(EXE)
PIPELINE_BIN := $(BUILD)/pipeline_demo$(EXE)
BENCH_BIN    := $(BUILD)/bench_feed$(EXE)

.PHONY: all test replay pipeline bench clean

all: $(TEST_BIN) $(REPLAY_BIN) $(PIPELINE_BIN) $(BENCH_BIN)

$(BUILD)/socket.o: src/socket.cpp include/feed/socket.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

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

test: $(TEST_BIN)
	./$(TEST_BIN)

replay: $(REPLAY_BIN)
	./$(REPLAY_BIN) --messages 50000 --msgs-per-packet 10

pipeline: $(PIPELINE_BIN)
	./$(PIPELINE_BIN) --ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75

bench: $(BENCH_BIN)
	./$(BENCH_BIN)

clean:
	$(RMDIR)
