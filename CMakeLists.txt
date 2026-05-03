cmake_minimum_required(VERSION 3.20)
project(tcpserver CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_compile_options(-O3 -march=native -Wall -Wextra)

# ── Kernel version check ──────────────────────────────────────────────────────
execute_process(COMMAND uname -r OUTPUT_VARIABLE KERNEL_VERSION OUTPUT_STRIP_TRAILING_WHITESPACE)
string(REGEX MATCH "^([0-9]+)\\.([0-9]+)" _kv "${KERNEL_VERSION}")
if(_kv)
    if(CMAKE_MATCH_1 LESS 5 OR (CMAKE_MATCH_1 EQUAL 5 AND CMAKE_MATCH_2 LESS 19))
        message(WARNING "Kernel ${KERNEL_VERSION}: IORING_OP_MULTISHOT_ACCEPT requires >= 5.19")
    else()
        message(STATUS "Kernel ${KERNEL_VERSION} OK (>= 5.19)")
    endif()
endif()

# ── Library ───────────────────────────────────────────────────────────────────
add_library(tcpserver STATIC
    src/IoUring.cpp
    src/EventLoop.cpp
    src/TcpConnection.cpp
    src/TcpServer.cpp
    src/Timer.cpp
)

target_include_directories(tcpserver PUBLIC
    include
    include/fastlog
    include/buffer
    include/timeutils
)
target_include_directories(tcpserver PRIVATE src)

# ── Example echo server ───────────────────────────────────────────────────────
add_executable(tcpserver_echo src/main.cpp)
target_link_libraries(tcpserver_echo PRIVATE tcpserver)

# ── Tests ─────────────────────────────────────────────────────────────────────
include(FetchContent)
FetchContent_Declare(googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.14.0
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)
enable_testing()

add_executable(tcpserver_tests tests/test_server.cpp)
target_link_libraries(tcpserver_tests PRIVATE tcpserver GTest::gtest_main)
include(GoogleTest)
gtest_discover_tests(tcpserver_tests)
