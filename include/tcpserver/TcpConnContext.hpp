#pragma once

class TcpConnContext {
public:
    TcpConnContext(const TcpConnContext&) = delete;
    void operator=(const TcpConnContext&) = delete;
    virtual ~TcpConnContext() = default;
protected:
    TcpConnContext() = default;
};
