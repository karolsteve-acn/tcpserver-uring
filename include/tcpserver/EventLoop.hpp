#pragma once
#include "fastlog/not_copyable.hpp"
#include <functional>
#include <memory>
#include <thread>
#include <mutex>
#include <vector>
#include <cstdint>

class TcpConnection;

// One EventLoop owns one io_uring ring and one thread.
// The public API matches the original exactly for callers that use
// run(), queue(), runAt(), runAfter(), runEvery(), assertInLoopThread().
class EventLoop : notcopyable {
public:
    EventLoop();
    ~EventLoop();

    void loop();
    void quit();
    void wakeup();

    // Thread-safe: schedule cb on this loop's thread.
    void run(std::function<void()> const& to_run);
    void queue(std::function<void()> const& to_run);

    void assertInLoopThread();
    bool isInLoopThread() const {
        // m_loop_thread_id is set when loop() starts; fall back to construction thread
        auto lid = m_loop_thread_id.load(std::memory_order_acquire);
        if (lid != std::thread::id{}) return lid == std::this_thread::get_id();
        return m_thread_id == std::this_thread::get_id();
    }

    // Timer helpers — same signatures as original
    void runAt(int64_t time_ms, std::function<void()> const& cb);
    void runAfter(int64_t delay_ms, std::function<void()> const& cb);
    void runEvery(int64_t interval_ms, std::function<void()> const& cb);

    // Called by TcpServer to start accepting on this loop
    void start_accept(int server_fd,
                      std::function<void(int fd, const char* ip, int16_t port, int family)> cb);

    // Register an accepted connection with this loop (thread-safe)
    void register_connection(std::shared_ptr<TcpConnection> conn);

    // Send data to a connection (thread-safe)
    void send_conn(TcpConnection* conn, const uint8_t* data, size_t len);

    // Close a connection (thread-safe)
    void close_conn(TcpConnection* conn);

    // Shared per-loop read scratch buffer (2 MB, matches original READ_BUFFER_SIZE)
    class ProtoBuffer* network_buffer();

    // Returns true once loop() has started running (useful for tests/startup sync)
    bool is_running() const;

private:
    struct Impl;
    Impl* m_impl;
    const std::thread::id m_thread_id;
    std::atomic<std::thread::id> m_loop_thread_id{};
};
