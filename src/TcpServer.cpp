#include "tcpserver/TcpServer.hpp"
#include "tcpserver/EventLoop.hpp"
#include "tcpserver/TcpConnection.hpp"
#include "fastlog/FastLog.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <thread>
#include <cassert>
#include <utility>
#include <stdexcept>
#include <cstring>

static int make_server_socket(uint16_t port, int32_t snd_buff, int32_t rcv_buff,
                               int32_t keep_alive, int32_t backlog, bool linger,
                               uint16_t* actual_port = nullptr) {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_TCP);
    if (fd < 0) throw std::runtime_error("socket() failed");

    int on = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &on, sizeof(on));
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,  &on, sizeof(on));

    if (snd_buff > 0) ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &snd_buff, sizeof(snd_buff));
    if (rcv_buff > 0) ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcv_buff, sizeof(rcv_buff));
    if (keep_alive)   ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &keep_alive, sizeof(keep_alive));

    if (linger) {
        struct linger lg{}; lg.l_onoff = 1; lg.l_linger = 0;
        ::setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
    }

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port);

    if (::bind(fd, (sockaddr*)&addr, sizeof(addr)) != 0) {
        ::close(fd);
        throw std::runtime_error(std::string("bind() failed: ") + strerror(errno));
    }

    int bl = backlog > SOMAXCONN ? SOMAXCONN : backlog;
    if (::listen(fd, bl) != 0) {
        ::close(fd);
        throw std::runtime_error("listen() failed");
    }
    if (actual_port) {
        sockaddr_in bound{};
        socklen_t l = sizeof(bound);
        ::getsockname(fd, (sockaddr*)&bound, &l);
        *actual_port = ntohs(bound.sin_port);
    }
    return fd;
}

TcpServer::TcpServer(EventLoop* loop, uint16_t listen_port, std::string name,
                     int server_id, int32_t snd_buff, int32_t rcv_buff,
                     int32_t keep_alive, int32_t backlog, int32_t linger_enabled)
    : m_loop(loop), m_listen_port(listen_port), m_name(std::move(name)),
      m_server_id(server_id), m_snd_buff(snd_buff), m_rcv_buff(rcv_buff),
      m_keep_alive(keep_alive), m_backlog(backlog), m_linger(linger_enabled != 0),
      m_pool_size(std::thread::hardware_concurrency())
{
    assert(loop);
}

TcpServer::~TcpServer() {
    for (auto& wl : m_worker_loops)
        wl->quit();
    for (auto& t : m_worker_threads)
        if (t.joinable()) t.join();
}

void TcpServer::set_pool_size(uint32_t n) { m_pool_size = n ? n : 1; }
uint32_t TcpServer::pool_size() const     { return m_pool_size; }

int TcpServer::listen_port() { return m_listen_port; }

std::shared_ptr<TcpConnection> TcpServer::conn(long id) {
    m_loop->assertInLoopThread();
    auto it = m_connections.find(id);
    return it != m_connections.end() ? it->second : nullptr;
}

void TcpServer::start() {
    if (m_started) return;
    m_started = true;

    uint32_t n = m_pool_size ? m_pool_size : std::thread::hardware_concurrency();
    if (n == 0) n = 1;

    for (uint32_t i = 0; i < n; ++i) {
        // Each worker gets its own listening socket (SO_REUSEPORT)
        uint16_t actual_port = 0;
        int sfd = make_server_socket(m_listen_port, m_snd_buff, m_rcv_buff,
                                     m_keep_alive, m_backlog, m_linger,
                                     i == 0 ? &actual_port : nullptr);
        if (i == 0 && m_listen_port == 0) m_listen_port = actual_port;

        auto worker = std::make_unique<EventLoop>();
        EventLoop* raw = worker.get();

        raw->start_accept(sfd, [this](int fd, const char* ip, int16_t port, int family) {
            on_new_connection(fd, ip, port, family);
        });

        m_worker_loops.push_back(std::move(worker));
        m_worker_threads.emplace_back([raw]() { raw->loop(); });
    }

    DEBUG_I("TcpServer %s id=%d started on port %d (%u workers)",
            m_name.c_str(), m_server_id, m_listen_port, n);
}

void TcpServer::on_new_connection(int sock_fd, const char* ip, int16_t port, int family) {
    // Pick a worker loop (round-robin among workers; the accept already ran on one of them,
    // so we just use that loop for IO too — this is the thread-per-core model)
    // We use m_loop (main loop) for bookkeeping.
    uint32_t idx = (m_next_worker++) % (uint32_t)m_worker_loops.size();
    EventLoop* worker = m_worker_loops[idx].get();

    long conn_id = m_next_conn_id++;
    auto conn = std::make_shared<TcpConnection>(worker, sock_fd, ip ? ip : "", port, family, conn_id);

    conn->set_on_connection_state_change(m_connection_state_change_cb);
    conn->set_on_data_received(m_data_received_cb);
    conn->set_on_write_complete(m_write_complete_cb);
    conn->set_on_connection_closed([this](auto c) { remove_connection(c); });

    // Register with main loop bookkeeping
    m_loop->run([this, conn_id, conn]() {
        m_connections[conn_id] = conn;
    });

    // Register with worker loop and establish
    worker->register_connection(conn);
    worker->run([conn]() { conn->connection_established(); });

    DEBUG_D("TcpServer new conn %ld %s:%d fd=%d", conn_id, ip ? ip : "", port, sock_fd);
}

void TcpServer::remove_connection(std::shared_ptr<TcpConnection> const& conn) {
    m_loop->run([this, conn]() { remove_connection_internal(conn); });
}

void TcpServer::remove_connection_internal(std::shared_ptr<TcpConnection> const& conn) {
    m_loop->assertInLoopThread();
    size_t n = m_connections.erase(conn->conn_id());
    (void)n;
    EventLoop* worker = conn->event_loop();
    worker->queue([conn]() { conn->connection_destroyed(); });
}
