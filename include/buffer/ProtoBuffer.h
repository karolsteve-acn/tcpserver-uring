#pragma once
#include <cstdint>
#include <cstring>
#include <vector>

class ProtoBuffer {
public:
    explicit ProtoBuffer(uint32_t capacity = 65536)
        : buf_(capacity), limit_(0), pos_(0) {}

    uint8_t* bytes()           { return buf_.data() + pos_; }
    const uint8_t* bytes() const { return buf_.data() + pos_; }
    uint32_t limit() const     { return limit_; }
    void limit(uint32_t l)     { limit_ = l; pos_ = 0; }
    uint32_t remaining() const { return limit_ > pos_ ? limit_ - pos_ : 0; }
    void rewind()              { pos_ = 0; limit_ = 0; }
    void flip()                { limit_ = pos_; pos_ = 0; }
    void clear()               { pos_ = 0; limit_ = 0; }
    uint32_t capacity() const  { return (uint32_t)buf_.size(); }

    void consume(uint32_t n) {
        pos_ += n;
        if (pos_ > limit_) pos_ = limit_;
    }

private:
    std::vector<uint8_t> buf_;
    uint32_t limit_{0};
    uint32_t pos_{0};
};
