cmake_minimum_required(VERSION 3.20)
project(udp_feed_handler LANGUAGES C CXX)

set(CMAKE_C_STANDARD 11)
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED OFF)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

add_library(feed_core STATIC src/socket.cpp)
target_include_directories(feed_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(feed_core PRIVATE
        -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2)
elseif(MSVC)
    target_compile_options(feed_core PRIVATE /W4)
endif()

if(WIN32)
    target_link_libraries(feed_core PUBLIC ws2_32)
endif()

find_package(Threads REQUIRED)

add_executable(test_feed tests/test_feed.cpp)
target_link_libraries(test_feed PRIVATE feed_core Threads::Threads)

add_executable(replay_driver src/replay_driver.cpp)
target_include_directories(replay_driver PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(replay_driver PRIVATE feed_core Threads::Threads)

add_executable(pipeline_demo src/pipeline_demo.cpp)
target_include_directories(pipeline_demo PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(pipeline_demo PRIVATE feed_core Threads::Threads)

add_executable(bench_feed src/bench_feed.cpp)
target_include_directories(bench_feed PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(bench_feed PRIVATE feed_core Threads::Threads)

add_executable(itch50_replay src/itch50_replay.cpp)
target_link_libraries(itch50_replay PRIVATE feed_core)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    foreach(tgt test_feed replay_driver pipeline_demo bench_feed itch50_replay)
        target_compile_options(${tgt} PRIVATE
            -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2)
    endforeach()
endif()

enable_testing()
add_test(NAME feed_unit_and_loopback COMMAND test_feed)
add_test(NAME replay_lossless COMMAND replay_driver --messages 50000 --msgs-per-packet 10)
add_test(NAME pipeline_ab_recovery COMMAND pipeline_demo --ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75)

# Optional full-stack integration when sibling submodules are present.
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/custom-memory-allocator/src/allocator.c"
   AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/Lock-free-ring-buffer/include/spsc_seq_ring_buffer.hpp"
   AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/limit-order-book-engine/include/lob/flat_tick_book.hpp")
    add_library(myalloc_core STATIC
        third_party/custom-memory-allocator/src/os_platform.c
        third_party/custom-memory-allocator/src/allocator.c)
    target_include_directories(myalloc_core
        PUBLIC  ${CMAKE_CURRENT_SOURCE_DIR}/third_party/custom-memory-allocator/include
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/third_party/custom-memory-allocator/src)
    target_link_libraries(myalloc_core PUBLIC Threads::Threads)

    foreach(tgt test_full_stack full_stack_demo multicore_stack_demo)
        if("${tgt}" STREQUAL "test_full_stack")
            add_executable(${tgt} tests/test_full_stack.cpp)
        elseif("${tgt}" STREQUAL "full_stack_demo")
            add_executable(${tgt} src/full_stack_demo.cpp)
        else()
            add_executable(${tgt} src/multicore_stack_demo.cpp)
        endif()
        target_include_directories(${tgt} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_include_directories(${tgt} SYSTEM PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/third_party/Lock-free-ring-buffer/include
            ${CMAKE_CURRENT_SOURCE_DIR}/third_party/limit-order-book-engine/include)
        target_link_libraries(${tgt} PRIVATE feed_core myalloc_core Threads::Threads)
        if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
            target_compile_options(${tgt} PRIVATE
                -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2)
        endif()
    endforeach()

    add_test(NAME full_stack_unit COMMAND test_full_stack)
    add_test(NAME full_stack_consistent_l3 COMMAND full_stack_demo --mode consistent --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100)
    add_test(NAME full_stack_consistent_match COMMAND full_stack_demo --mode match --messages 50000 --drop-a 200 --drop-b 400 --reorder-every 80 --dup-every 100)
    add_test(NAME multicore_sharded_spmc_shm_stp COMMAND multicore_stack_demo --messages 40000 --symbols 8 --shards 4)
endif()
