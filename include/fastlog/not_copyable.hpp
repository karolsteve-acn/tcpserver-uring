#pragma once
class notcopyable {
protected:
    notcopyable() = default;
    ~notcopyable() = default;
    notcopyable(const notcopyable&) = delete;
    notcopyable& operator=(const notcopyable&) = delete;
};
