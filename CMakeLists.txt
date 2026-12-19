cmake_minimum_required(VERSION 3.20)
project(udp_feed_handler LANGUAGES CXX)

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

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    foreach(tgt test_feed replay_driver pipeline_demo bench_feed)
        target_compile_options(${tgt} PRIVATE
            -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2)
    endforeach()
endif()

enable_testing()
add_test(NAME feed_unit_and_loopback COMMAND test_feed)
add_test(NAME replay_lossless COMMAND replay_driver --messages 50000 --msgs-per-packet 10)
add_test(NAME pipeline_ab_recovery COMMAND pipeline_demo --ab --drop-a 100 --drop-b 200 --reorder-every 50 --dup-every 75)
