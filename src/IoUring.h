#pragma once
#include <cstdint>
#include <cstddef>
#include <unordered_map>
#include <linux/io_uring.h>
#include <sys/syscall.h>
#include <netinet/in.h>

enum class OpType : uint32_t {
    ACCEPT  = 0,
    RECV    = 1,
    SEND    = 2,
    CLOSE   = 3,
    TIMEOUT = 4,
    WAKE    = 5,
};

inline uint64_t encode_ud(OpType op, int32_t fd) {
    return (uint64_t)(uint32_t)op << 32 | (uint32_t)fd;
}
inline OpType  decode_op(uint64_t ud) { return (OpType)(uint32_t)(ud >> 32); }
inline int32_t decode_fd(uint64_t ud) { return (int32_t)(uint32_t)(ud & 0xFFFFFFFF); }

class IoUring {
public:
    void setup(uint32_t entries);
    ~IoUring();

    bool prep_multishot_accept(int fd, sockaddr_in* addr, socklen_t* addrlen, uint64_t user_data);
    bool prep_recv(int fd, void* buf, size_t len, uint64_t user_data);
    bool prep_send(int fd, const void* buf, size_t len, uint64_t user_data);
    bool prep_close(int fd, uint64_t user_data);
    bool prep_timeout(uint64_t nanoseconds, uint64_t user_data);
    bool prep_cancel(uint64_t target_user_data, uint64_t user_data);
    bool prep_nop(uint64_t user_data);

    int  submit();
    int  submit_and_wait(unsigned wait_nr, int timeout_ms);
    int  peek_completions(io_uring_cqe** cqes, unsigned max);
    void advance_cq(unsigned count);

    uint32_t sq_capacity() const { return sq_entries_; }
    bool     is_setup() const    { return ring_fd_ >= 0; }

private:
    io_uring_sqe* get_sqe();

    int ring_fd_{-1};

    // SQ
    uint32_t* sq_head_{nullptr};
    uint32_t* sq_tail_{nullptr};
    uint32_t* sq_flags_{nullptr};
    uint32_t* sq_array_{nullptr};
    uint32_t  sq_entries_{0};
    uint32_t  sq_mask_{0};
    io_uring_sqe* sqes_{nullptr};
    size_t    sq_ring_sz_{0};
    size_t    sqe_ring_sz_{0};
    uint32_t  sq_pending_{0};

    // CQ
    uint32_t* cq_head_{nullptr};
    uint32_t* cq_tail_{nullptr};
    uint32_t  cq_entries_{0};
    uint32_t  cq_mask_{0};
    io_uring_cqe* cqes_{nullptr};
    size_t    cq_ring_sz_{0};

    // timeout allocations keyed by user_data
    std::unordered_map<uint64_t, __kernel_timespec> timeout_storage_;
};
