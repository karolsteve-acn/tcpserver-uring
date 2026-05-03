#include <csignal>
#include <cstdio>
#include <thread>
#include "tcpserver/TcpServer.hpp"
#include "tcpserver/TcpConnection.hpp"
#include "tcpserver/EventLoop.hpp"
#include "buffer/ProtoBuffer.h"

int main(int argc, char** argv) {
    int port = argc > 1 ? std::atoi(argv[1]) : 9090;

    EventLoop loop;

    TcpServer server(&loop, (uint16_t)port, "echo", 1,
                     256*1024, 256*1024, 1, 65535, 0);

    server.set_on_connection_state_change([](std::shared_ptr<TcpConnection> const& c) {
        if (c->is_connected())
            std::printf("[connect] fd=%d %s:%d\n", c->fd(), c->ip_addr().c_str(), c->port());
        else
            std::printf("[disconnect] fd=%d\n", c->fd());
        std::fflush(stdout);
    });

    server.set_on_data_received([](std::shared_ptr<TcpConnection> const& c,
                                   ProtoBuffer* buf, int64_t) {
        c->write_buffer(buf);   // echo
    });

    server.start();

    std::printf("Listening on port %d (%u threads)\n", port, std::thread::hardware_concurrency());
    std::fflush(stdout);

    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    sigprocmask(SIG_BLOCK, &set, nullptr);
    int sig = 0;
    sigwait(&set, &sig);
    std::printf("\nSignal %d, stopping.\n", sig);
    loop.quit();
    return 0;
}
