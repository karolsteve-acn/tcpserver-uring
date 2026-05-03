#include "IoUring.h"
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <cstring>
#include <cerrno>
#include <stdexcept>
#include <atomic>
#include <linux/io_uring.h>

static int io_uring_setup(uint32_t entries, io_uring_params* p) {
    return (int)syscall(__NR_io_uring_setup, entries, p);
}
static int io_uring_enter(int fd, uint32_t to_submit, uint32_t min_complete,
                           uint32_t flags, void* sig) {
    return (int)syscall(__NR_io_uring_enter, fd, to_submit, min_complete, flags, sig, 8);
}

void IoUring::setup(uint32_t entries) {
    io_uring_params p{};
    ring_fd_ = io_uring_setup(entries, &p);
    if (ring_fd_ < 0)
        throw std::runtime_error("io_uring_setup failed: " + std::string(strerror(errno)));

    // SQ ring
    sq_ring_sz_ = p.sq_off.array + p.sq_entries * sizeof(uint32_t);
    void* sq_ptr = mmap(nullptr, sq_ring_sz_, PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_POPULATE, ring_fd_, IORING_OFF_SQ_RING);
    if (sq_ptr == MAP_FAILED)
        throw std::runtime_error("mmap SQ ring failed");

    sq_head_    = (uint32_t*)((char*)sq_ptr + p.sq_off.head);
    sq_tail_    = (uint32_t*)((char*)sq_ptr + p.sq_off.tail);
    sq_flags_   = (uint32_t*)((char*)sq_ptr + p.sq_off.flags);
    sq_array_   = (uint32_t*)((char*)sq_ptr + p.sq_off.array);
    sq_entries_ = p.sq_entries;
    sq_mask_    = p.sq_entries - 1;

    // SQE array
    sqe_ring_sz_ = p.sq_entries * sizeof(io_uring_sqe);
    void* sqe_ptr = mmap(nullptr, sqe_ring_sz_, PROT_READ | PROT_WRITE,
                         MAP_SHARED | MAP_POPULATE, ring_fd_, IORING_OFF_SQES);
    if (sqe_ptr == MAP_FAILED)
        throw std::runtime_error("mmap SQEs failed");
    sqes_ = (io_uring_sqe*)sqe_ptr;

    // CQ ring
    cq_ring_sz_ = p.cq_off.cqes + p.cq_entries * sizeof(io_uring_cqe);
    void* cq_ptr = mmap(nullptr, cq_ring_sz_, PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_POPULATE, ring_fd_, IORING_OFF_CQ_RING);
    if (cq_ptr == MAP_FAILED)
        throw std::runtime_error("mmap CQ ring failed");

    cq_head_    = (uint32_t*)((char*)cq_ptr + p.cq_off.head);
    cq_tail_    = (uint32_t*)((char*)cq_ptr + p.cq_off.tail);
    cq_entries_ = p.cq_entries;
    cq_mask_    = p.cq_entries - 1;
    cqes_       = (io_uring_cqe*)((char*)cq_ptr + p.cq_off.cqes);
}

IoUring::~IoUring() {
    if (sqes_)    munmap(sqes_,   sqe_ring_sz_);
    if (sq_head_) munmap(sq_head_, sq_ring_sz_);
    if (cq_head_) munmap(cq_head_, cq_ring_sz_);
    if (ring_fd_ >= 0) ::close(ring_fd_);
}

io_uring_sqe* IoUring::get_sqe() {
    uint32_t head = __atomic_load_n(sq_head_, __ATOMIC_ACQUIRE);
    if ((sq_pending_ + (*sq_tail_ - head)) >= sq_entries_)
        return nullptr;
    uint32_t idx = (*sq_tail_ + sq_pending_) & sq_mask_;
    io_uring_sqe* sqe = &sqes_[idx];
    memset(sqe, 0, sizeof(*sqe));
    sq_pending_++;
    return sqe;
}

int IoUring::submit() {
    if (sq_pending_ == 0) return 0;
    uint32_t tail = *sq_tail_;
    for (uint32_t i = 0; i < sq_pending_; ++i)
        sq_array_[(tail + i) & sq_mask_] = (tail + i) & sq_mask_;
    __atomic_store_n(sq_tail_, tail + sq_pending_, __ATOMIC_RELEASE);
    int submitted = sq_pending_;
    sq_pending_ = 0;
    return io_uring_enter(ring_fd_, submitted, 0, 0, nullptr);
}

int IoUring::submit_and_wait(unsigned wait_nr, int /*timeout_ms*/) {
    uint32_t tail = *sq_tail_;
    for (uint32_t i = 0; i < sq_pending_; ++i)
        sq_array_[(tail + i) & sq_mask_] = (tail + i) & sq_mask_;
    __atomic_store_n(sq_tail_, tail + sq_pending_, __ATOMIC_RELEASE);
    int to_submit = sq_pending_;
    sq_pending_ = 0;
    return io_uring_enter(ring_fd_, to_submit, wait_nr,
                          wait_nr ? IORING_ENTER_GETEVENTS : 0, nullptr);
}

int IoUring::peek_completions(io_uring_cqe** cqes_out, unsigned max) {
    uint32_t head = __atomic_load_n(cq_head_, __ATOMIC_ACQUIRE);
    uint32_t tail = __atomic_load_n(cq_tail_, __ATOMIC_ACQUIRE);
    int count = 0;
    while (head != tail && (unsigned)count < max) {
        cqes_out[count++] = &cqes_[head++ & cq_mask_];
    }
    return count;
}

void IoUring::advance_cq(unsigned count) {
    __atomic_fetch_add(cq_head_, count, __ATOMIC_RELEASE);
}

bool IoUring::prep_multishot_accept(int fd, sockaddr_in* addr, socklen_t* addrlen, uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    sqe->opcode    = IORING_OP_ACCEPT;
    sqe->fd        = fd;
    sqe->addr      = (uint64_t)addr;
    sqe->addr2     = (uint64_t)addrlen;
    sqe->accept_flags = SOCK_NONBLOCK | SOCK_CLOEXEC;
    sqe->ioprio    = IORING_ACCEPT_MULTISHOT;
    sqe->user_data = ud;
    return true;
}

bool IoUring::prep_recv(int fd, void* buf, size_t len, uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    sqe->opcode    = IORING_OP_RECV;
    sqe->fd        = fd;
    sqe->addr      = (uint64_t)buf;
    sqe->len       = (uint32_t)len;
    sqe->user_data = ud;
    return true;
}

bool IoUring::prep_send(int fd, const void* buf, size_t len, uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    sqe->opcode    = IORING_OP_SEND;
    sqe->fd        = fd;
    sqe->addr      = (uint64_t)buf;
    sqe->len       = (uint32_t)len;
    sqe->msg_flags = MSG_NOSIGNAL;
    sqe->user_data = ud;
    return true;
}

bool IoUring::prep_close(int fd, uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    sqe->opcode    = IORING_OP_CLOSE;
    sqe->fd        = fd;
    sqe->user_data = ud;
    return true;
}

bool IoUring::prep_timeout(uint64_t ns, uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    auto& ts = timeout_storage_[ud];
    ts.tv_sec  = ns / 1'000'000'000ULL;
    ts.tv_nsec = ns % 1'000'000'000ULL;
    sqe->opcode    = IORING_OP_TIMEOUT;
    sqe->addr      = (uint64_t)&ts;
    sqe->len       = 1;
    sqe->user_data = ud;
    return true;
}

bool IoUring::prep_nop(uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    sqe->opcode    = IORING_OP_NOP;
    sqe->user_data = ud;
    return true;
}

bool IoUring::prep_cancel(uint64_t target_ud, uint64_t ud) {
    auto* sqe = get_sqe();
    if (!sqe) return false;
    sqe->opcode    = IORING_OP_ASYNC_CANCEL;
    sqe->addr      = target_ud;
    sqe->user_data = ud;
    return true;
}
