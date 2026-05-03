#pragma once
#include <cstdint>
#include <functional>

class EventLoop;

class Timer {
public:
    Timer(std::function<void()> cb, EventLoop* loop);
    ~Timer();
    void start();
    void stop();
    void set_timeout(uint32_t ms, bool repeat);
private:
    EventLoop*            m_loop;
    std::function<void()> m_callback;
    bool    m_started{false};
    bool    m_repeat{false};
    uint32_t m_timeout_ms{0};
    // timer id returned by loop's internal scheduler
    uint64_t m_id{0};
};
