#include "tcpserver/TcpConnection.hpp"
#include "tcpserver/EventLoop.hpp"
#include "buffer/ProtoBuffer.h"
#include "timeutils/TimeUtils.hpp"
#include "fastlog/FastLog.h"

#include <unistd.h>
#include <utility>
#include <cassert>

TcpConnection::TcpConnection(EventLoop* loop, int sock_fd, std::string ip,
                             int16_t port, int family, long conn_id)
    : m_loop(loop), m_fd(sock_fd), m_ip(std::move(ip)), m_port(port),
      m_family(family), m_conn_id(conn_id), m_state(kConnecting)
{
    m_last_event_time = TimeUtils::current_time_in_millis();
}

TcpConnection::~TcpConnection() {
    DEBUG_D("TcpConnection::dtor[%ld] fd=%d", m_conn_id, m_fd);
    // fd is closed by EventLoop via IORING_OP_CLOSE
}

std::string TcpConnection::state_str() const {
    switch (m_state) {
        case kConnecting:    return "Connecting";
        case kConnected:     return "Connected";
        case kDisconnecting: return "Disconnecting";
        case kDisconnected:  return "Disconnected";
    }
    return "Unknown";
}

bool TcpConnection::is_connected() const { return m_state == kConnected; }

// Called by EventLoop on accept thread after connection_established()
void TcpConnection::connection_established() {
    assert(m_state == kConnecting);
    m_state = kConnected;
    m_last_event_time = TimeUtils::current_time_in_millis();
    if (m_connection_state_change_cb) m_connection_state_change_cb(shared_from_this());
    set_timeout(15);
}

void TcpConnection::connection_destroyed() {
    assert(m_state == kConnected || m_state == kDisconnecting);
    m_state = kDisconnected;
    if (m_connection_state_change_cb) m_connection_state_change_cb(shared_from_this());
}

// Called by EventLoop when recv data arrives
void TcpConnection::on_recv(const uint8_t* data, size_t len, int64_t ts) {
    m_last_event_time = TimeUtils::current_time_in_millis();
    if (!m_data_received_cb) return;
    ProtoBuffer* buf = m_loop->network_buffer();
    // We write into the network buffer (matching original behavior)
    if (len > buf->capacity()) len = buf->capacity();
    memcpy(buf->bytes(), data, len);
    buf->limit((uint32_t)len);
    m_data_received_cb(shared_from_this(), buf, ts);
}

// Called by EventLoop when all pending send bytes have been sent
void TcpConnection::on_send_complete() {
    m_last_event_time = TimeUtils::current_time_in_millis();
    if (m_write_completed_cb)
        m_loop->queue([self = shared_from_this(), cb = m_write_completed_cb]() {
            cb(self);
        });
    if (m_state == kDisconnecting) do_shutdown();
}

// Called by EventLoop when peer closed or error
void TcpConnection::on_closed() {
    if (m_state == kDisconnected) return;
    m_state = kDisconnecting;
    if (m_connection_close_cb) m_connection_close_cb(shared_from_this());
}

void TcpConnection::on_error(int err) {
    DEBUG_W("TcpConnection::on_error fd=%d err=%d %s", m_fd, err, strerror(err));
    on_closed();
}

// ── Send API ──────────────────────────────────────────────────────────────────

void TcpConnection::write_buffer(ProtoBuffer* buffer) {
    if (m_state != kConnected) { DEBUG_E("write_buffer: not connected, state=%s", state_str().c_str()); return; }
    if (m_loop->isInLoopThread()) {
        write_buffer_internal(buffer);
    } else {
        // Copy bytes out so we can safely pass across threads
        std::vector<uint8_t> copy(buffer->bytes(), buffer->bytes() + buffer->remaining());
        m_loop->queue([this, c = std::move(copy)]() {
            m_loop->send_conn(this, c.data(), c.size());
        });
    }
}

void TcpConnection::write_buffer_internal(ProtoBuffer* buffer) {
    m_loop->assertInLoopThread();
    m_loop->send_conn(this, buffer->bytes(), buffer->remaining());
}

// ── Shutdown / close ──────────────────────────────────────────────────────────

void TcpConnection::shutdown() {
    DEBUG_D("TcpConnection::shutdown conn=%ld state=%s", m_conn_id, state_str().c_str());
    if (m_state == kConnected) {
        m_state = kDisconnecting;
        m_loop->run([this]() { do_shutdown(); });
    }
}

void TcpConnection::do_shutdown() {
    m_loop->assertInLoopThread();
    m_loop->close_conn(this);
}

void TcpConnection::brute_close() {
    DEBUG_F("TcpConnection::brute_close conn=%ld", m_conn_id);
    m_loop->run([this]() { m_loop->close_conn(this); });
}

void TcpConnection::set_timeout(time_t timeout) {
    m_timeout = timeout;
    m_last_event_time = TimeUtils::current_time_in_millis();
}

void TcpConnection::check_timeout(int64_t now) {
    if (m_timeout == 0) return;
    int64_t diff = now - m_last_event_time;
    if (diff > (int64_t)m_timeout * 1000) {
        DEBUG_W("TcpConnection timeout conn=%ld diff=%lld", m_conn_id, (long long)diff);
        if (diff > (int64_t)m_timeout * 1000 + 10000)
            brute_close();
        else
            shutdown();
    }
}
