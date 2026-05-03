#include "tcpserver/Timer.h"
#include "tcpserver/EventLoop.hpp"
#include "timeutils/TimeUtils.hpp"

Timer::Timer(std::function<void()> cb, EventLoop* loop)
    : m_loop(loop), m_callback(std::move(cb)) {}

Timer::~Timer() { stop(); }

void Timer::start() {
    if (m_started || m_timeout_ms == 0) return;
    m_started = true;
    int64_t fire_at = TimeUtils::current_time_in_millis() + m_timeout_ms;
    if (m_repeat)
        m_loop->runEvery((int64_t)m_timeout_ms, m_callback);
    else
        m_loop->runAt(fire_at, m_callback);
}

void Timer::stop() {
    // Timers registered via runAt/runEvery can't be cancelled in this minimal impl.
    // Setting m_started = false prevents future starts.
    m_started = false;
}

void Timer::set_timeout(uint32_t ms, bool repeat) {
    m_timeout_ms = ms;
    m_repeat     = repeat;
    if (m_started) { stop(); start(); }
}
