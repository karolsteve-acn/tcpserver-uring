#pragma once
#include "fastlog/not_copyable.hpp"
#include <string>
#include <memory>
#include <map>
#include <functional>
#include <thread>
#include <vector>

class EventLoop;
class TcpConnection;
class ProtoBuffer;

class TcpServer : notcopyable {
public:
    TcpServer(EventLoop* loop, uint16_t listen_port, std::string name, int server_id,
              int32_t snd_buff, int32_t rcv_buff, int32_t keep_alive, int32_t backlog,
              int32_t linger_enabled);
    ~TcpServer();

    void start();
    void set_pool_size(uint32_t num_threads);
    int  listen_port();
    uint32_t pool_size() const;
    EventLoop* get_loop() { return m_loop; }
    std::string name() const { return m_name; }
    int32_t server_id() const { return m_server_id; }

    std::shared_ptr<TcpConnection> conn(long id);

    void set_on_connection_state_change(
        std::function<void(std::shared_ptr<TcpConnection> const&)> const& cb)
    { m_connection_state_change_cb = cb; }

    void set_on_data_received(
        std::function<void(std::shared_ptr<TcpConnection> const&, ProtoBuffer*, int64_t)> const& cb)
    { m_data_received_cb = cb; }

    void set_on_write_complete(
        std::function<void(std::shared_ptr<TcpConnection> const&)> const& cb)
    { m_write_complete_cb = cb; }

private:
    void on_new_connection(int sock_fd, const char* ip, int16_t port, int family);
    void remove_connection(std::shared_ptr<TcpConnection> const& conn);
    void remove_connection_internal(std::shared_ptr<TcpConnection> const& conn);

    EventLoop*   m_loop;
    uint16_t     m_listen_port;
    std::string  m_name;
    int32_t      m_server_id;
    int32_t      m_snd_buff;
    int32_t      m_rcv_buff;
    int32_t      m_keep_alive;
    int32_t      m_backlog;
    bool         m_linger;
    bool         m_started{false};
    long         m_next_conn_id{1};
    uint32_t     m_pool_size{0};

    // Worker EventLoops (pool_size of them, round-robin for new conns)
    std::vector<std::unique_ptr<EventLoop>>   m_worker_loops;
    std::vector<std::thread>                  m_worker_threads;
    uint32_t                                  m_next_worker{0};

    std::map<long, std::shared_ptr<TcpConnection>> m_connections;

    std::function<void(std::shared_ptr<TcpConnection> const&)> m_connection_state_change_cb;
    std::function<void(std::shared_ptr<TcpConnection> const&, ProtoBuffer*, int64_t)> m_data_received_cb;
    std::function<void(std::shared_ptr<TcpConnection> const&)> m_write_complete_cb;
};
