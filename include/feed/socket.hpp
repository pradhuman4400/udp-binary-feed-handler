#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace feed::net {

// Initializes platform sockets (WSAStartup on Windows; no-op on POSIX).
class SocketRuntime {
public:
    SocketRuntime() noexcept;
    ~SocketRuntime() noexcept;

    SocketRuntime(const SocketRuntime&) = delete;
    SocketRuntime& operator=(const SocketRuntime&) = delete;

    [[nodiscard]] bool ok() const noexcept { return ok_; }
    [[nodiscard]] int error_code() const noexcept { return error_; }

private:
    bool ok_{false};
    int error_{0};
};

enum class IoStatus : uint8_t {
    Ok = 0,
    WouldBlock,
    Timeout,
    Error,
};

struct IoResult {
    IoStatus status{IoStatus::Error};
    std::size_t bytes{0};
    int error_code{0};
};

struct BatchRecvResult {
    IoStatus status{IoStatus::Error};
    std::size_t count{0};
    int error_code{0};
};

inline constexpr std::uintptr_t kInvalidSocketHandle = ~std::uintptr_t{0};

// Thin RAII non-blocking UDP socket wrapper keeping OS headers out of callers.
// On Linux, Poller uses epoll; recvmmsg / SO_BUSY_POLL plug directly behind this seam.
class UdpSocket {
public:
    static constexpr std::uintptr_t kInvalidHandle = kInvalidSocketHandle;

    UdpSocket() noexcept = default;
    ~UdpSocket() noexcept;

    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;
    UdpSocket(UdpSocket&& other) noexcept;
    UdpSocket& operator=(UdpSocket&& other) noexcept;

    [[nodiscard]] bool open_receiver(std::string_view bind_ip,
                                     uint16_t port,
                                     bool reuse_addr = true,
                                     bool non_blocking = true,
                                     int rcvbuf_bytes = 4 * 1024 * 1024) noexcept;

    [[nodiscard]] bool open_sender(bool non_blocking = false,
                                   int sndbuf_bytes = 4 * 1024 * 1024) noexcept;

    [[nodiscard]] bool join_multicast(std::string_view group_ip,
                                      std::string_view iface_ip = "0.0.0.0") noexcept;
    [[nodiscard]] bool set_multicast_iface(std::string_view iface_ip) noexcept;
    [[nodiscard]] bool set_multicast_ttl(int ttl) noexcept;
    [[nodiscard]] bool set_multicast_loop(bool enabled) noexcept;

    [[nodiscard]] bool set_non_blocking(bool enabled) noexcept;
    // Linux SO_BUSY_POLL (microseconds). Returns false on platforms without support.
    [[nodiscard]] bool set_busy_poll(int usec) noexcept;
    [[nodiscard]] int actual_rcvbuf() const noexcept;
    [[nodiscard]] int actual_sndbuf() const noexcept;
    [[nodiscard]] uint16_t bound_port() const noexcept { return bound_port_; }
    [[nodiscard]] std::uintptr_t raw_handle() const noexcept { return handle_; }
    [[nodiscard]] bool valid() const noexcept { return handle_ != kInvalidHandle; }
    [[nodiscard]] int last_error() const noexcept { return last_error_; }

    [[nodiscard]] IoResult send_to(const std::byte* data,
                                   std::size_t len,
                                   std::string_view dest_ip,
                                   uint16_t dest_port) const noexcept;

    // Caches the destination sockaddr so hot replay/send loops avoid inet_pton per packet.
    [[nodiscard]] bool connect_peer(std::string_view dest_ip, uint16_t dest_port) noexcept;
    [[nodiscard]] IoResult send(const std::byte* data, std::size_t len) const noexcept;
    [[nodiscard]] IoResult recv(std::byte* buf, std::size_t cap) const noexcept;

    // Batch non-blocking receive into contiguous slab [slot * stride, slot * stride + stride).
    // Uses recvmmsg() on Linux and a bounded non-blocking recv() loop on Windows/other POSIX.
    static constexpr std::size_t kMaxBatchSize = 64;
    [[nodiscard]] BatchRecvResult recv_batch(std::byte* slab,
                                             std::size_t stride,
                                             std::size_t max_msgs,
                                             std::span<std::size_t> out_lens) const noexcept;
    [[nodiscard]] static const char* recv_batch_backend_name() noexcept;

    [[nodiscard]] IoStatus wait_readable(int timeout_ms) const noexcept;
    void close() noexcept;

private:
    std::uintptr_t handle_{kInvalidHandle};
    uint16_t bound_port_{0};
    int last_error_{0};
};

// Thin RAII non-blocking TCP socket wrapper for SoupBinTCP-style gap-fill recovery.
class TcpSocket {
public:
    static constexpr std::uintptr_t kInvalidHandle = kInvalidSocketHandle;

    TcpSocket() noexcept = default;
    ~TcpSocket() noexcept;

    TcpSocket(const TcpSocket&) = delete;
    TcpSocket& operator=(const TcpSocket&) = delete;
    TcpSocket(TcpSocket&& other) noexcept;
    TcpSocket& operator=(TcpSocket&& other) noexcept;

    [[nodiscard]] bool open_listener(std::string_view bind_ip,
                                     uint16_t port,
                                     int backlog = 8,
                                     bool reuse_addr = true,
                                     bool non_blocking = true) noexcept;

    [[nodiscard]] TcpSocket accept_client(bool non_blocking = true,
                                          bool nodelay = true) const noexcept;

    [[nodiscard]] IoStatus connect_nonblocking(std::string_view dest_ip,
                                               uint16_t dest_port,
                                               bool nodelay = true) noexcept;
    // Checks SO_ERROR after connect_nonblocking() signals Writable.
    [[nodiscard]] IoStatus finish_connect() noexcept;

    [[nodiscard]] bool set_non_blocking(bool enabled) noexcept;
    [[nodiscard]] bool set_nodelay(bool enabled) noexcept;
    [[nodiscard]] uint16_t bound_port() const noexcept { return bound_port_; }
    [[nodiscard]] std::uintptr_t raw_handle() const noexcept { return handle_; }
    [[nodiscard]] bool valid() const noexcept { return handle_ != kInvalidHandle; }
    [[nodiscard]] int last_error() const noexcept { return last_error_; }

    [[nodiscard]] IoResult send(const std::byte* data, std::size_t len) const noexcept;
    // Note: returns IoStatus::Ok with bytes == 0 on graceful peer close (EOF).
    [[nodiscard]] IoResult recv(std::byte* buf, std::size_t cap) const noexcept;

    void close() noexcept;

private:
    explicit TcpSocket(std::uintptr_t handle) noexcept : handle_(handle) {}

    std::uintptr_t handle_{kInvalidHandle};
    uint16_t bound_port_{0};
    int last_error_{0};
};

enum PollEvent : uint32_t {
    kPollReadable = 1u << 0,
    kPollWritable = 1u << 1,
    kPollError    = 1u << 2,
    kPollHangup   = 1u << 3,
};

struct ReadyEvent {
    uint64_t tag{0};
    uint32_t events{0};
};

// Fixed-capacity event multiplexer: real epoll on Linux, WSAPoll on Windows.
// Zero heap allocations during register/modify/wait.
class Poller {
public:
    static constexpr std::size_t kMaxFds = 16;

    Poller() noexcept;
    ~Poller() noexcept;

    Poller(const Poller&) = delete;
    Poller& operator=(const Poller&) = delete;

    [[nodiscard]] bool valid() const noexcept;
    [[nodiscard]] bool add(std::uintptr_t handle, uint32_t events, uint64_t tag) noexcept;
    [[nodiscard]] bool modify(std::uintptr_t handle, uint32_t events, uint64_t tag) noexcept;
    [[nodiscard]] bool remove(std::uintptr_t handle) noexcept;

    // Returns number of ready events written to `out`, 0 on timeout, or -1 on error.
    [[nodiscard]] int wait(std::span<ReadyEvent> out, int timeout_ms) const noexcept;

    [[nodiscard]] static const char* backend_name() noexcept;

private:
    int epoll_fd_{-1};
    std::size_t count_{0};
    std::uintptr_t handles_[kMaxFds]{};
    uint32_t events_[kMaxFds]{};
    uint64_t tags_[kMaxFds]{};
};

}  // namespace feed::net
