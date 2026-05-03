#pragma once
#include "fastlog/not_copyable.hpp"
#include "TcpConnContext.hpp"
#include <memory>
#include <string>
#include <functional>

class ProtoBuffer;
class EventLoop;

class TcpConnection : notcopyable, public std::enable_shared_from_this<TcpConnection> {
public:
    TcpConnection(EventLoop* loop, int sock_fd, std::string ip, int16_t port, int family, long conn_id);
    ~TcpConnection();

    void write_buffer(ProtoBuffer* buffer);
    void write_buffer_internal(ProtoBuffer* buffer);

    void connection_established();
    void connection_destroyed();
    void shutdown();
    void brute_close();

    long conn_id() const             { return m_conn_id; }
    EventLoop* event_loop()          { return m_loop; }
    std::string ip_addr() const      { return m_ip; }
    int16_t port() const             { return m_port; }
    bool is_connected() const;
    int fd() const                   { return m_fd; }

    void set_timeout(time_t timeout);

    void set_context(TcpConnContext* ctx) {
        m_context = std::unique_ptr<TcpConnContext>(ctx);
    }
    bool has_context() { return m_context != nullptr; }
    TcpConnContext* get_mutable_context() {
        return m_context ? m_context.get() : nullptr;
    }

    void set_on_connection_state_change(
        std::function<void(std::shared_ptr<TcpConnection> const&)> const& cb)
    { m_connection_state_change_cb = cb; }

    void set_on_write_complete(
        std::function<void(std::shared_ptr<TcpConnection> const&)> const& cb)
    { m_write_completed_cb = cb; }

    void set_on_connection_closed(
        std::function<void(std::shared_ptr<TcpConnection> const&)> const& cb)
    { m_connection_close_cb = cb; }

    void set_on_data_received(
        std::function<void(std::shared_ptr<TcpConnection> const&, ProtoBuffer*, int64_t)> const& cb)
    { m_data_received_cb = cb; }

    std::string state_str() const;

    // internal — called by EventLoop
    void on_recv(const uint8_t* data, size_t len, int64_t ts);
    void on_send_complete();
    void on_closed();
    void on_error(int err);
    void check_timeout(int64_t now);

private:
    enum StateE { kConnecting, kConnected, kDisconnecting, kDisconnected };

    EventLoop*   m_loop;
    int          m_fd;
    std::string  m_ip;
    int16_t      m_port;
    int          m_family;
    long         m_conn_id;
    StateE       m_state{kConnecting};

    time_t  m_timeout{15};
    int64_t m_last_event_time{0};

    std::unique_ptr<TcpConnContext> m_context;

    // pending outgoing bytes (append-only, drained by io_uring SEND CQEs)
    std::vector<uint8_t> m_send_buf;
    size_t               m_send_offset{0};
    bool                 m_send_pending{false};

    std::function<void(std::shared_ptr<TcpConnection> const&)> m_connection_state_change_cb;
    std::function<void(std::shared_ptr<TcpConnection> const&)> m_write_completed_cb;
    std::function<void(std::shared_ptr<TcpConnection> const&)> m_connection_close_cb;
    std::function<void(std::shared_ptr<TcpConnection> const&, ProtoBuffer*, int64_t)> m_data_received_cb;

    void do_shutdown();
};
