cmake_minimum_required(VERSION 3.15)
project(CustomKeyValueStore VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(MSVC)
    add_compile_options(/W4 /EHsc)
else()
    add_compile_options(-Wall -Wextra -pedantic -O2)
endif()

include_directories(include)

set(CORE_SOURCES
    src/storage_engine.cpp
    src/protocol.cpp
    src/command_router.cpp
    src/tcp_server.cpp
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

enable_testing()
add_test(NAME AllTests COMMAND kvstore_tests)
