#include "tcpserver/EventLoop.hpp"
#include "tcpserver/TcpConnection.hpp"
#include "IoUring.h"
#include "buffer/ProtoBuffer.h"
#include "timeutils/TimeUtils.hpp"
#include "fastlog/FastLog.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <fcntl.h>
#include <cstring>
#include <cerrno>
#include <cassert>
#include <mutex>
#include <vector>
#include <functional>
#include <unordered_map>
#include <algorithm>

// ── Timer scheduling (simple sorted list, fired by 1-second io_uring timeout) ──
struct TimerEntry {
    int64_t  fire_at_ms;
    int64_t  interval_ms; // 0 = one-shot
    std::function<void()> cb;
    uint64_t id;
};

// ── Per-connection recv buffer (64 KB) ──
struct ConnBuf {
    std::vector<uint8_t> data;
    ConnBuf() : data(65536) {}
};

// ── wake pipe ops ──────────────────────────────────────────────────────────────
static constexpr int RECV_BUF_SIZE = 65536;

struct EventLoop::Impl {
    IoUring   ring;
    int       server_fd{-1};
    int       wake_pipe[2]{-1, -1};   // write-end poked for wakeup/queue
    std::atomic<bool> looping{false};
    bool      quit_flag{false};

    std::thread::id loop_thread_id;

    // Pending callbacks queued from other threads
    std::mutex            queue_mu;
    std::vector<std::function<void()>> pending;

    // Timers
    std::mutex               timer_mu;
    std::vector<TimerEntry>  timers;
    uint64_t                 next_timer_id{1};

    // Per-fd receive buffers and connection map
    std::unordered_map<int, ConnBuf>                             recv_bufs;
    std::unordered_map<int, std::shared_ptr<TcpConnection>>      conns;

    // Accept callback (set by start_accept)
    std::function<void(int, const char*, int16_t, int)> accept_cb;
    sockaddr_in  accept_addr{};
    socklen_t    accept_addrlen{sizeof(sockaddr_in)};

    // Shared network buffer (like original EventLoop::network_buffer())
    ProtoBuffer* net_buf{nullptr};

    // send buffers: copies of data to send, keyed by fd
    // We only have one outstanding SEND per fd at a time
    struct SendState {
        std::vector<uint8_t> buf;
        size_t               offset{0};
        bool                 in_flight{false};
    };
    std::unordered_map<int, SendState> send_states;

    void do_pending() {
        std::vector<std::function<void()>> local;
        {
            std::lock_guard<std::mutex> lk(queue_mu);
            local.swap(pending);
        }
        for (auto& f : local) f();
    }

    void fire_timers() {
        int64_t now = TimeUtils::current_time_in_millis();
        std::vector<TimerEntry> to_fire;
        {
            std::lock_guard<std::mutex> lk(timer_mu);
            auto it = timers.begin();
            while (it != timers.end()) {
                if (it->fire_at_ms <= now) {
                    to_fire.push_back(*it);
                    if (it->interval_ms > 0)
                        it->fire_at_ms = now + it->interval_ms;
                    else
                        it = timers.erase(it);
                    continue;
                }
                ++it;
            }
        }
        for (auto& e : to_fire) e.cb();
    }

    // Submit a RECV for fd (called after accept or after previous RECV CQE)
    void arm_recv(int fd) {
        auto& cb = recv_bufs[fd];
        ring.prep_recv(fd, cb.data.data(), RECV_BUF_SIZE,
                       encode_ud(OpType::RECV, fd));
        ring.submit();
    }

    // Try to flush pending send for fd
    void try_send(int fd) {
        auto it = send_states.find(fd);
        if (it == send_states.end()) return;
        auto& ss = it->second;
        if (ss.in_flight || ss.offset >= ss.buf.size()) return;
        ss.in_flight = true;
        ring.prep_send(fd,
                       ss.buf.data() + ss.offset,
                       ss.buf.size() - ss.offset,
                       encode_ud(OpType::SEND, fd));
        ring.submit();
    }

    // Gracefully begin closing fd
    void begin_close(int fd) {
        auto cit = conns.find(fd);
        if (cit == conns.end()) return;
        auto& conn = cit->second;
        conn->on_closed();
        ring.prep_close(fd, encode_ud(OpType::CLOSE, fd));
        ring.submit();
    }
};

// ── EventLoop public API ───────────────────────────────────────────────────────

EventLoop::EventLoop()
    : m_impl(new Impl()),
      m_thread_id(std::this_thread::get_id())
{
    m_impl->loop_thread_id = m_thread_id;
    if (::pipe2(m_impl->wake_pipe, O_NONBLOCK | O_CLOEXEC) != 0)
        throw std::runtime_error("pipe2 failed");
}

EventLoop::~EventLoop() {
    delete m_impl->net_buf;
    if (m_impl->wake_pipe[0] >= 0) ::close(m_impl->wake_pipe[0]);
    if (m_impl->wake_pipe[1] >= 0) ::close(m_impl->wake_pipe[1]);
    delete m_impl;
}

void EventLoop::assertInLoopThread() {
    if (!isInLoopThread()) {
        DEBUG_F("EventLoop: called from wrong thread!");
        std::abort();
    }
}

void EventLoop::wakeup() {
    uint8_t b = 1;
    (void)::write(m_impl->wake_pipe[1], &b, 1);
}

void EventLoop::run(std::function<void()> const& cb) {
    if (isInLoopThread()) { cb(); return; }
    queue(cb);
}

void EventLoop::queue(std::function<void()> const& cb) {
    {
        std::lock_guard<std::mutex> lk(m_impl->queue_mu);
        m_impl->pending.push_back(cb);
    }
    wakeup();
}

ProtoBuffer* EventLoop::network_buffer() {
    if (!m_impl->net_buf)
        m_impl->net_buf = new ProtoBuffer(2 * 1024 * 1024);
    return m_impl->net_buf;
}

void EventLoop::start_accept(int server_fd,
    std::function<void(int, const char*, int16_t, int)> cb)
{
    m_impl->server_fd = server_fd;
    m_impl->accept_cb = std::move(cb);
}

void EventLoop::send_conn(TcpConnection* conn, const uint8_t* data, size_t len) {
    int fd = conn->fd();
    run([this, fd, vec = std::vector<uint8_t>(data, data + len)]() mutable {
        if (m_impl->conns.find(fd) == m_impl->conns.end()) return;
        auto& ss = m_impl->send_states[fd];
        if (ss.offset >= ss.buf.size()) {
            ss.buf    = std::move(vec);
            ss.offset = 0;
        } else {
            ss.buf.insert(ss.buf.end(), vec.begin(), vec.end());
        }
        m_impl->try_send(fd);
    });
}

void EventLoop::close_conn(TcpConnection* conn) {
    int fd = conn->fd();
    run([this, fd]() { m_impl->begin_close(fd); });
}

void EventLoop::runAt(int64_t time_ms, std::function<void()> const& cb) {
    std::lock_guard<std::mutex> lk(m_impl->timer_mu);
    m_impl->timers.push_back({time_ms, 0, cb, m_impl->next_timer_id++});
}
void EventLoop::runAfter(int64_t delay_ms, std::function<void()> const& cb) {
    runAt(TimeUtils::current_time_in_millis() + delay_ms, cb);
}
void EventLoop::runEvery(int64_t interval_ms, std::function<void()> const& cb) {
    std::lock_guard<std::mutex> lk(m_impl->timer_mu);
    m_impl->timers.push_back(
        {TimeUtils::current_time_in_millis() + interval_ms, interval_ms, cb, m_impl->next_timer_id++});
}

void EventLoop::quit() {
    m_impl->quit_flag = true;
    // If loop() hasn't started yet, the wakeup will be delivered once it does
    // (the RECV on wake_pipe is armed before the first submit_and_wait).
    wakeup();
}

bool EventLoop::is_running() const {
    return m_impl->looping.load(std::memory_order_acquire);
}

// ── Main event loop ────────────────────────────────────────────────────────────

void EventLoop::loop() {
    assert(!m_impl->looping.load());
    m_impl->quit_flag = false;
    m_impl->loop_thread_id = std::this_thread::get_id();
    m_loop_thread_id.store(std::this_thread::get_id(), std::memory_order_release);
    m_impl->ring.setup(4096);

    // Arm accept if a server_fd was registered
    if (m_impl->server_fd >= 0) {
        m_impl->ring.prep_multishot_accept(
            m_impl->server_fd,
            &m_impl->accept_addr,
            &m_impl->accept_addrlen,
            encode_ud(OpType::ACCEPT, m_impl->server_fd));
    }

    // Wake pipe read
    m_impl->recv_bufs[m_impl->wake_pipe[0]].data.resize(64);
    m_impl->ring.prep_recv(m_impl->wake_pipe[0],
        m_impl->recv_bufs[m_impl->wake_pipe[0]].data.data(), 64,
        encode_ud(OpType::WAKE, m_impl->wake_pipe[0]));

    // 1-second periodic timeout for timers + timeouts
    static constexpr uint64_t ONE_SEC_NS = 1'000'000'000ULL;
    m_impl->ring.prep_timeout(ONE_SEC_NS, encode_ud(OpType::TIMEOUT, 0));
    m_impl->ring.submit();
    m_impl->looping.store(true, std::memory_order_release);

    io_uring_cqe* cqes[256];

    while (!m_impl->quit_flag) {
        m_impl->ring.submit_and_wait(1, 1000);
        int n = m_impl->ring.peek_completions(cqes, 256);

        for (int i = 0; i < n; ++i) {
            auto* cqe = cqes[i];
            OpType op = decode_op(cqe->user_data);
            int32_t fd = decode_fd(cqe->user_data);

            switch (op) {

            case OpType::ACCEPT: {
                if (cqe->res >= 0) {
                    int client_fd = cqe->res;
                    // TCP_NODELAY
                    int yes = 1;
                    ::setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));

                    char ip[INET6_ADDRSTRLEN] = {};
                    inet_ntop(m_impl->accept_addr.sin_family,
                              &m_impl->accept_addr.sin_addr, ip, sizeof(ip));
                    int16_t port = ntohs(m_impl->accept_addr.sin_port);

                    if (m_impl->accept_cb)
                        m_impl->accept_cb(client_fd, ip, port,
                                          m_impl->accept_addr.sin_family);

                    m_impl->arm_recv(client_fd);
                }
                // Resubmit multishot if MORE flag not set
                if (!(cqe->flags & IORING_CQE_F_MORE)) {
                    m_impl->ring.prep_multishot_accept(
                        m_impl->server_fd,
                        &m_impl->accept_addr,
                        &m_impl->accept_addrlen,
                        encode_ud(OpType::ACCEPT, m_impl->server_fd));
                    m_impl->ring.submit();
                }
                break;
            }

            case OpType::RECV: {
                if (cqe->res > 0) {
                    auto cit = m_impl->conns.find(fd);
                    if (cit != m_impl->conns.end()) {
                        int64_t now = TimeUtils::current_time_in_millis();
                        auto& rb = m_impl->recv_bufs[fd];
                        cit->second->on_recv(rb.data.data(), (size_t)cqe->res, now);
                    }
                    m_impl->arm_recv(fd);
                } else {
                    // 0 = peer closed, <0 = error
                    m_impl->begin_close(fd);
                }
                break;
            }

            case OpType::SEND: {
                auto sit = m_impl->send_states.find(fd);
                if (sit == m_impl->send_states.end()) break;
                auto& ss = sit->second;
                ss.in_flight = false;
                if (cqe->res < 0) {
                    m_impl->begin_close(fd);
                    break;
                }
                ss.offset += (size_t)cqe->res;
                if (ss.offset >= ss.buf.size()) {
                    // all sent
                    auto cit = m_impl->conns.find(fd);
                    if (cit != m_impl->conns.end())
                        cit->second->on_send_complete();
                    ss.buf.clear();
                    ss.offset = 0;
                } else {
                    // partial — keep going
                    m_impl->try_send(fd);
                }
                break;
            }

            case OpType::CLOSE: {
                m_impl->conns.erase(fd);
                m_impl->recv_bufs.erase(fd);
                m_impl->send_states.erase(fd);
                break;
            }

            case OpType::TIMEOUT: {
                m_impl->fire_timers();
                m_impl->ring.prep_timeout(ONE_SEC_NS, encode_ud(OpType::TIMEOUT, 0));
                m_impl->ring.submit();
                break;
            }

            case OpType::WAKE: {
                // drain pipe
                uint8_t tmp[64];
                while (::read(m_impl->wake_pipe[0], tmp, sizeof(tmp)) > 0) {}
                // rearm
                m_impl->ring.prep_recv(m_impl->wake_pipe[0],
                    m_impl->recv_bufs[m_impl->wake_pipe[0]].data.data(), 64,
                    encode_ud(OpType::WAKE, m_impl->wake_pipe[0]));
                m_impl->ring.submit();
                break;
            }
            }
        }

        m_impl->ring.advance_cq((unsigned)n);
        m_impl->do_pending();
    }

    // Cleanup: close all tracked connections
    for (auto& [cfd, conn] : m_impl->conns) {
        conn->on_closed();
        ::close(cfd);
    }
    m_impl->conns.clear();
    m_impl->recv_bufs.clear();
    m_impl->send_states.clear();

    m_impl->looping.store(false, std::memory_order_release);
}

void EventLoop::register_connection(std::shared_ptr<TcpConnection> conn) {
    int fd = conn->fd();
    run([this, fd, conn]() {
        m_impl->conns[fd] = conn;
    });
}
