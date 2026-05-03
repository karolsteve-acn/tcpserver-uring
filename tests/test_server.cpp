#include <gtest/gtest.h>
#include "tcpserver/TcpServer.hpp"
#include "tcpserver/TcpConnection.hpp"
#include "tcpserver/EventLoop.hpp"
#include "buffer/ProtoBuffer.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <thread>
#include <chrono>
#include <atomic>
#include <mutex>
#include <vector>
#include <cstring>

static int connect_to(int port) {
    int s = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port   = htons((uint16_t)port);
    inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
    if (::connect(s, (sockaddr*)&a, sizeof(a)) != 0) { ::close(s); return -1; }
    return s;
}

// Helper: spin up a TcpServer with its own EventLoop in a background thread.
// Returns port and a stop lambda.
struct ServerFixture {
    std::unique_ptr<EventLoop>  loop;
    std::unique_ptr<TcpServer>  server;
    std::thread                 loop_thread;

    std::atomic<int> connect_count{0};
    std::atomic<int> disconnect_count{0};
    std::vector<uint8_t> received;
    std::mutex recv_mu;

    explicit ServerFixture(int port = 0) {
        loop   = std::make_unique<EventLoop>();
        server = std::make_unique<TcpServer>(loop.get(), (uint16_t)port,
                    "test", 1, 0, 0, 0, 512, 0);
        server->set_pool_size(1);

        server->set_on_connection_state_change([this](auto c) {
            if (c->is_connected()) connect_count.fetch_add(1);
            else                   disconnect_count.fetch_add(1);
        });
        server->set_on_data_received([this](auto c, ProtoBuffer* buf, int64_t) {
            std::lock_guard<std::mutex> lk(recv_mu);
            auto* p = buf->bytes();
            received.insert(received.end(), p, p + buf->remaining());
            c->write_buffer(buf);   // echo
        });

        loop_thread = std::thread([this]() { loop->loop(); });
        // Wait for loop to actually start before calling start()
        for (int i = 0; i < 200 && !loop->is_running(); ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        server->start();
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    int port() const { return server->listen_port(); }

    ~ServerFixture() {
        loop->quit();
        if (loop_thread.joinable()) loop_thread.join();
    }
};

// ── Tests ──────────────────────────────────────────────────────────────────────

TEST(TcpServer, StartsAndStops) {
    ServerFixture f(0);
    EXPECT_GT(f.port(), 0);
}

TEST(TcpServer, OnConnectFires) {
    ServerFixture f(0);
    int fd = connect_to(f.port());
    ASSERT_GT(fd, 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (f.connect_count.load() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

    EXPECT_EQ(f.connect_count.load(), 1);
    ::close(fd);
}

TEST(TcpServer, OnDisconnectFires) {
    ServerFixture f(0);
    int fd = connect_to(f.port());
    ASSERT_GT(fd, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ::close(fd);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (f.disconnect_count.load() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

    EXPECT_EQ(f.disconnect_count.load(), 1);
}

TEST(TcpServer, OnDataReceived) {
    ServerFixture f(0);
    int fd = connect_to(f.port());
    ASSERT_GT(fd, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    const char msg[] = "hello uring";
    ::send(fd, msg, sizeof(msg)-1, 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard<std::mutex> lk(f.recv_mu);
            if (f.received.size() >= sizeof(msg)-1) break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    {
        std::lock_guard<std::mutex> lk(f.recv_mu);
        ASSERT_EQ(f.received.size(), sizeof(msg)-1);
        EXPECT_EQ(memcmp(f.received.data(), msg, sizeof(msg)-1), 0);
    }
    ::close(fd);
}

TEST(TcpServer, Echo1MB) {
    ServerFixture f(0);
    int fd = connect_to(f.port());
    ASSERT_GT(fd, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    const size_t SZ = 1024 * 1024;
    std::vector<uint8_t> payload(SZ);
    for (size_t i = 0; i < SZ; ++i) payload[i] = (uint8_t)(i & 0xFF);

    size_t sent = 0;
    while (sent < SZ) {
        ssize_t r = ::send(fd, payload.data()+sent, SZ-sent, 0);
        ASSERT_GT(r, 0);
        sent += (size_t)r;
    }

    std::vector<uint8_t> echo;
    echo.reserve(SZ);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (echo.size() < SZ && std::chrono::steady_clock::now() < deadline) {
        uint8_t tmp[65536];
        ssize_t r = ::recv(fd, tmp, sizeof(tmp), MSG_DONTWAIT);
        if (r > 0) echo.insert(echo.end(), tmp, tmp+r);
        else if (r == 0) break;
        else if (errno != EAGAIN) break;
        else std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    ASSERT_EQ(echo.size(), SZ);
    EXPECT_EQ(echo, payload);
    ::close(fd);
}

TEST(TcpServer, HundredConcurrentConnections) {
    ServerFixture f(0);
    const int N = 100;
    std::vector<int> fds(N);
    for (int i = 0; i < N; ++i) {
        fds[i] = connect_to(f.port());
        ASSERT_GT(fds[i], 0);
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
    while (f.connect_count.load() < N && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(f.connect_count.load(), N);

    for (int fd : fds) ::close(fd);

    deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
    while (f.disconnect_count.load() < N && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(f.disconnect_count.load(), N);
}
