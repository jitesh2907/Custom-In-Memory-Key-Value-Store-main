cmake_minimum_required(VERSION 3.15)
project(CustomKeyValueStore VERSION 2.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(ENABLE_TSAN "Enable ThreadSanitizer" OFF)

if(MSVC)
    add_compile_options(/W4 /EHsc /O2)
else()
    add_compile_options(-Wall -Wextra -pedantic -O3)
    if(ENABLE_ASAN)
        add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
        add_link_options(-fsanitize=address)
    endif()
    if(ENABLE_TSAN)
        add_compile_options(-fsanitize=thread)
        add_link_options(-fsanitize=thread)
    endif()
endif()

include_directories(include)

set(CORE_SOURCES
    src/storage_engine.cpp
    src/protocol.cpp
    src/command_router.cpp
    src/tcp_server.cpp
    src/aof.cpp
)

add_library(kvstore_core STATIC ${CORE_SOURCES})

if(WIN32)
    target_link_libraries(kvstore_core PUBLIC ws2_32)
endif()

# Main Server Executable
add_executable(kvstore_server src/main.cpp)
target_link_libraries(kvstore_server PRIVATE kvstore_core)

# Unit and Integration Test Executable
add_executable(kvstore_tests tests/test_main.cpp)
target_link_libraries(kvstore_tests PRIVATE kvstore_core)

# Multi-Threaded Benchmark Harness
add_executable(kvstore_benchmark src/benchmark.cpp)
target_link_libraries(kvstore_benchmark PRIVATE kvstore_core)

enable_testing()
add_test(NAME AllTests COMMAND kvstore_tests)
