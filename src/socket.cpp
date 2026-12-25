#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif

#include "feed/socket.hpp"

#include <cstring>
#include <limits>
#include <string>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0601
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/epoll.h>
#endif
#endif

namespace feed::net {

namespace {

#if defined(_WIN32)
using NativeSocket = SOCKET;
using SockLen = int;
constexpr NativeSocket kNativeInvalid = INVALID_SOCKET;

inline int native_last_error() noexcept { return WSAGetLastError(); }
inline bool is_would_block(int err) noexcept {
    return err == WSAEWOULDBLOCK || err == WSAEINTR;
}
inline bool is_in_progress(int err) noexcept {
    return err == WSAEWOULDBLOCK || err == WSAEINPROGRESS || err == WSAEALREADY;
}
inline void close_native(NativeSocket s) noexcept { closesocket(s); }
inline NativeSocket to_native(std::uintptr_t h) noexcept {
    return static_cast<NativeSocket>(h);
}
inline std::uintptr_t from_native(NativeSocket s) noexcept {
    return static_cast<std::uintptr_t>(s);
}
#else
using NativeSocket = int;
using SockLen = socklen_t;
constexpr NativeSocket kNativeInvalid = -1;

inline int native_last_error() noexcept { return errno; }
inline bool is_would_block(int err) noexcept {
    return err == EAGAIN || err == EWOULDBLOCK || err == EINTR;
}
inline bool is_in_progress(int err) noexcept {
    return err == EINPROGRESS || err == EAGAIN || err == EWOULDBLOCK || err == EALREADY;
}
inline void close_native(NativeSocket s) noexcept { ::close(s); }
inline NativeSocket to_native(std::uintptr_t h) noexcept {
    return static_cast<NativeSocket>(h);
}
inline std::uintptr_t from_native(NativeSocket s) noexcept {
    return static_cast<std::uintptr_t>(s);
}
#endif

bool fill_ipv4_addr(std::string_view ip, uint16_t port, sockaddr_in& addr) noexcept {
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    std::string ip_z(ip);
    return ::inet_pton(AF_INET, ip_z.c_str(), &addr.sin_addr) == 1;
}

int query_sock_int_opt(std::uintptr_t handle, int level, int opt) noexcept {
    if (handle == kInvalidSocketHandle) {
        return -1;
    }
    int val = 0;
    SockLen len = static_cast<SockLen>(sizeof(val));
#if defined(_WIN32)
    if (::getsockopt(to_native(handle), level, opt,
                     reinterpret_cast<char*>(&val), &len) != 0) {
        return -1;
    }
#else
    if (::getsockopt(to_native(handle), level, opt, &val, &len) != 0) {
        return -1;
    }
#endif
    return val;
}

bool set_sock_int_opt(NativeSocket s, int level, int opt, int val) noexcept {
#if defined(_WIN32)
    return ::setsockopt(s, level, opt, reinterpret_cast<const char*>(&val),
                        static_cast<int>(sizeof(val))) == 0;
#else
    return ::setsockopt(s, level, opt, &val, static_cast<socklen_t>(sizeof(val))) == 0;
#endif
}

bool apply_non_blocking(NativeSocket s, bool enabled, int& err_out) noexcept {
#if defined(_WIN32)
    u_long mode = enabled ? 1UL : 0UL;
    if (::ioctlsocket(s, FIONBIO, &mode) != 0) {
        err_out = native_last_error();
        return false;
    }
    return true;
#else
    const int flags = ::fcntl(s, F_GETFL, 0);
    if (flags < 0) {
        err_out = native_last_error();
        return false;
    }
    const int next = enabled ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    if (::fcntl(s, F_SETFL, next) != 0) {
        err_out = native_last_error();
        return false;
    }
    return true;
#endif
}

uint16_t query_bound_port(NativeSocket s, uint16_t fallback) noexcept {
    sockaddr_in bound{};
    SockLen bound_len = static_cast<SockLen>(sizeof(bound));
    if (::getsockname(s, reinterpret_cast<sockaddr*>(&bound), &bound_len) == 0) {
        return ntohs(bound.sin_port);
    }
    return fallback;
}

IoResult do_send(std::uintptr_t handle, const std::byte* data, std::size_t len) noexcept {
    if (handle == kInvalidSocketHandle) {
        return {IoStatus::Error, 0, -1};
    }
#if defined(_WIN32)
    if (len > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return {IoStatus::Error, 0, WSAEMSGSIZE};
    }
    const int rc = ::send(to_native(handle), reinterpret_cast<const char*>(data),
                          static_cast<int>(len), 0);
    if (rc == SOCKET_ERROR) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#else
    int flags = 0;
#ifdef MSG_NOSIGNAL
    flags = MSG_NOSIGNAL;
#endif
    const ssize_t rc = ::send(to_native(handle), data, len, flags);
    if (rc < 0) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#endif
}

IoResult do_recv(std::uintptr_t handle, std::byte* buf, std::size_t cap) noexcept {
    if (handle == kInvalidSocketHandle) {
        return {IoStatus::Error, 0, -1};
    }
#if defined(_WIN32)
    if (cap > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return {IoStatus::Error, 0, WSAEMSGSIZE};
    }
    const int rc = ::recv(to_native(handle), reinterpret_cast<char*>(buf),
                          static_cast<int>(cap), 0);
    if (rc == SOCKET_ERROR) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#else
    const ssize_t rc = ::recv(to_native(handle), buf, cap, 0);
    if (rc < 0) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#endif
}

#if defined(__linux__)
uint32_t to_epoll_events(uint32_t ev) noexcept {
    uint32_t out = 0;
    if ((ev & kPollReadable) != 0) out |= EPOLLIN;
    if ((ev & kPollWritable) != 0) out |= EPOLLOUT;
    return out;
}

uint32_t from_epoll_events(uint32_t ev) noexcept {
    uint32_t out = 0;
    if ((ev & EPOLLIN) != 0) out |= kPollReadable;
    if ((ev & EPOLLOUT) != 0) out |= kPollWritable;
    if ((ev & EPOLLERR) != 0) out |= kPollError;
    if ((ev & (EPOLLHUP | EPOLLRDHUP)) != 0) out |= kPollHangup;
    return out;
}
#endif

}  // namespace

SocketRuntime::SocketRuntime() noexcept {
#if defined(_WIN32)
    WSADATA wsa{};
    const int rc = ::WSAStartup(MAKEWORD(2, 2), &wsa);
    ok_ = (rc == 0);
    error_ = rc;
#else
    ok_ = true;
    error_ = 0;
#endif
}

SocketRuntime::~SocketRuntime() noexcept {
#if defined(_WIN32)
    if (ok_) {
        ::WSACleanup();
    }
#endif
}

// --- UdpSocket ---

UdpSocket::~UdpSocket() noexcept { close(); }

UdpSocket::UdpSocket(UdpSocket&& other) noexcept
    : handle_(other.handle_), bound_port_(other.bound_port_), last_error_(other.last_error_) {
    other.handle_ = kInvalidHandle;
    other.bound_port_ = 0;
    other.last_error_ = 0;
}

UdpSocket& UdpSocket::operator=(UdpSocket&& other) noexcept {
    if (this != &other) {
        close();
        handle_ = other.handle_;
        bound_port_ = other.bound_port_;
        last_error_ = other.last_error_;
        other.handle_ = kInvalidHandle;
        other.bound_port_ = 0;
        other.last_error_ = 0;
    }
    return *this;
}

void UdpSocket::close() noexcept {
    if (handle_ != kInvalidHandle) {
        close_native(to_native(handle_));
        handle_ = kInvalidHandle;
        bound_port_ = 0;
    }
}

bool UdpSocket::set_non_blocking(bool enabled) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    return apply_non_blocking(to_native(handle_), enabled, last_error_);
}

bool UdpSocket::set_busy_poll(int usec) noexcept {
    if (handle_ == kInvalidHandle || usec < 0) {
        return false;
    }
#if defined(__linux__) && defined(SO_BUSY_POLL)
    if (!set_sock_int_opt(to_native(handle_), SOL_SOCKET, SO_BUSY_POLL, usec)) {
        last_error_ = native_last_error();
        return false;
    }
    last_error_ = 0;
    return true;
#else
    (void)usec;
    return false;
#endif
}

const char* UdpSocket::recv_batch_backend_name() noexcept {
#if defined(__linux__)
    return "recvmmsg";
#else
    return "recv-loop";
#endif
}

bool UdpSocket::open_receiver(std::string_view bind_ip,
                              uint16_t port,
                              bool reuse_addr,
                              bool non_blocking,
                              int rcvbuf_bytes) noexcept {
    close();
    const NativeSocket s = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (s == kNativeInvalid) {
        last_error_ = native_last_error();
        return false;
    }
    handle_ = from_native(s);

    if (reuse_addr) {
        (void)set_sock_int_opt(s, SOL_SOCKET, SO_REUSEADDR, 1);
    }
    if (rcvbuf_bytes > 0) {
        (void)set_sock_int_opt(s, SOL_SOCKET, SO_RCVBUF, rcvbuf_bytes);
    }

    sockaddr_in addr{};
    if (!fill_ipv4_addr(bind_ip, port, addr)) {
        last_error_ = -1;
        close();
        return false;
    }

    if (::bind(s, reinterpret_cast<const sockaddr*>(&addr),
               static_cast<SockLen>(sizeof(addr))) != 0) {
        last_error_ = native_last_error();
        close();
        return false;
    }

    bound_port_ = query_bound_port(s, port);
    if (!set_non_blocking(non_blocking)) {
        close();
        return false;
    }
    last_error_ = 0;
    return true;
}

bool UdpSocket::open_sender(bool non_blocking, int sndbuf_bytes) noexcept {
    close();
    const NativeSocket s = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (s == kNativeInvalid) {
        last_error_ = native_last_error();
        return false;
    }
    handle_ = from_native(s);

    if (sndbuf_bytes > 0) {
        (void)set_sock_int_opt(s, SOL_SOCKET, SO_SNDBUF, sndbuf_bytes);
    }
    if (!set_non_blocking(non_blocking)) {
        close();
        return false;
    }
    last_error_ = 0;
    return true;
}

bool UdpSocket::join_multicast(std::string_view group_ip,
                               std::string_view iface_ip) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    ip_mreq mreq{};
    std::string group_z(group_ip);
    std::string iface_z(iface_ip);
    if (::inet_pton(AF_INET, group_z.c_str(), &mreq.imr_multiaddr) != 1 ||
        ::inet_pton(AF_INET, iface_z.c_str(), &mreq.imr_interface) != 1) {
        last_error_ = -1;
        return false;
    }
#if defined(_WIN32)
    const int rc = ::setsockopt(to_native(handle_), IPPROTO_IP, IP_ADD_MEMBERSHIP,
                                reinterpret_cast<const char*>(&mreq),
                                static_cast<int>(sizeof(mreq)));
#else
    const int rc = ::setsockopt(to_native(handle_), IPPROTO_IP, IP_ADD_MEMBERSHIP,
                                &mreq, static_cast<socklen_t>(sizeof(mreq)));
#endif
    if (rc != 0) {
        last_error_ = native_last_error();
        return false;
    }
    return true;
}

bool UdpSocket::set_multicast_iface(std::string_view iface_ip) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    in_addr iface{};
    std::string iface_z(iface_ip);
    if (::inet_pton(AF_INET, iface_z.c_str(), &iface) != 1) {
        last_error_ = -1;
        return false;
    }
#if defined(_WIN32)
    const int rc = ::setsockopt(to_native(handle_), IPPROTO_IP, IP_MULTICAST_IF,
                                reinterpret_cast<const char*>(&iface),
                                static_cast<int>(sizeof(iface)));
#else
    const int rc = ::setsockopt(to_native(handle_), IPPROTO_IP, IP_MULTICAST_IF,
                                &iface, static_cast<socklen_t>(sizeof(iface)));
#endif
    if (rc != 0) {
        last_error_ = native_last_error();
        return false;
    }
    return true;
}

bool UdpSocket::set_multicast_ttl(int ttl) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    if (!set_sock_int_opt(to_native(handle_), IPPROTO_IP, IP_MULTICAST_TTL, ttl)) {
        last_error_ = native_last_error();
        return false;
    }
    return true;
}

bool UdpSocket::set_multicast_loop(bool enabled) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    if (!set_sock_int_opt(to_native(handle_), IPPROTO_IP, IP_MULTICAST_LOOP, enabled ? 1 : 0)) {
        last_error_ = native_last_error();
        return false;
    }
    return true;
}

int UdpSocket::actual_rcvbuf() const noexcept {
    return query_sock_int_opt(handle_, SOL_SOCKET, SO_RCVBUF);
}

int UdpSocket::actual_sndbuf() const noexcept {
    return query_sock_int_opt(handle_, SOL_SOCKET, SO_SNDBUF);
}

bool UdpSocket::connect_peer(std::string_view dest_ip, uint16_t dest_port) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    sockaddr_in addr{};
    if (!fill_ipv4_addr(dest_ip, dest_port, addr)) {
        last_error_ = -1;
        return false;
    }
    if (::connect(to_native(handle_), reinterpret_cast<const sockaddr*>(&addr),
                  static_cast<SockLen>(sizeof(addr))) != 0) {
        last_error_ = native_last_error();
        return false;
    }
    return true;
}

IoResult UdpSocket::send_to(const std::byte* data,
                            std::size_t len,
                            std::string_view dest_ip,
                            uint16_t dest_port) const noexcept {
    if (handle_ == kInvalidHandle) {
        return {IoStatus::Error, 0, -1};
    }
    sockaddr_in addr{};
    if (!fill_ipv4_addr(dest_ip, dest_port, addr)) {
        return {IoStatus::Error, 0, -1};
    }
#if defined(_WIN32)
    if (len > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return {IoStatus::Error, 0, WSAEMSGSIZE};
    }
    const int rc = ::sendto(to_native(handle_),
                            reinterpret_cast<const char*>(data),
                            static_cast<int>(len), 0,
                            reinterpret_cast<const sockaddr*>(&addr),
                            static_cast<int>(sizeof(addr)));
    if (rc == SOCKET_ERROR) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#else
    const ssize_t rc = ::sendto(to_native(handle_), data, len, 0,
                                reinterpret_cast<const sockaddr*>(&addr),
                                static_cast<socklen_t>(sizeof(addr)));
    if (rc < 0) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#endif
}

IoResult UdpSocket::send(const std::byte* data, std::size_t len) const noexcept {
    return do_send(handle_, data, len);
}

IoResult UdpSocket::recv(std::byte* buf, std::size_t cap) const noexcept {
    return do_recv(handle_, buf, cap);
}

BatchRecvResult UdpSocket::recv_batch(std::byte* slab,
                                      std::size_t stride,
                                      std::size_t max_msgs,
                                      std::span<std::size_t> out_lens) const noexcept {
    if (handle_ == kInvalidHandle || slab == nullptr || stride == 0 ||
        max_msgs == 0 || out_lens.empty()) {
        return {IoStatus::Error, 0, -1};
    }

    std::size_t batch = max_msgs;
    if (batch > kMaxBatchSize) batch = kMaxBatchSize;
    if (batch > out_lens.size()) batch = out_lens.size();

#if defined(__linux__)
    struct iovec iovs[kMaxBatchSize]{};
    struct mmsghdr msgs[kMaxBatchSize]{};
    for (std::size_t i = 0; i < batch; ++i) {
        iovs[i].iov_base = slab + i * stride;
        iovs[i].iov_len = stride;
        msgs[i].msg_hdr.msg_iov = &iovs[i];
        msgs[i].msg_hdr.msg_iovlen = 1;
    }
    const int rc = ::recvmmsg(to_native(handle_), msgs,
                              static_cast<unsigned int>(batch),
                              MSG_DONTWAIT, nullptr);
    if (rc < 0) {
        const int err = native_last_error();
        return {is_would_block(err) ? IoStatus::WouldBlock : IoStatus::Error, 0, err};
    }
    if (rc == 0) {
        return {IoStatus::WouldBlock, 0, 0};
    }
    for (int i = 0; i < rc; ++i) {
        out_lens[static_cast<std::size_t>(i)] = static_cast<std::size_t>(msgs[i].msg_len);
    }
    return {IoStatus::Ok, static_cast<std::size_t>(rc), 0};
#else
    std::size_t got = 0;
    while (got < batch) {
        const IoResult r = do_recv(handle_, slab + got * stride, stride);
        if (r.status == IoStatus::Ok) {
            out_lens[got++] = r.bytes;
            continue;
        }
        if (r.status == IoStatus::WouldBlock) {
            return (got > 0) ? BatchRecvResult{IoStatus::Ok, got, 0}
                             : BatchRecvResult{IoStatus::WouldBlock, 0, r.error_code};
        }
        return (got > 0) ? BatchRecvResult{IoStatus::Ok, got, 0}
                         : BatchRecvResult{IoStatus::Error, 0, r.error_code};
    }
    return {IoStatus::Ok, got, 0};
#endif
}

IoStatus UdpSocket::wait_readable(int timeout_ms) const noexcept {
    if (handle_ == kInvalidHandle) {
        return IoStatus::Error;
    }
#if defined(_WIN32)
    WSAPOLLFD pfd{};
    pfd.fd = to_native(handle_);
    pfd.events = POLLRDNORM;
    const int rc = ::WSAPoll(&pfd, 1, timeout_ms);
    if (rc == 0) {
        return IoStatus::Timeout;
    }
    if (rc == SOCKET_ERROR || (pfd.revents & (POLLERR | POLLNVAL)) != 0) {
        return IoStatus::Error;
    }
    return IoStatus::Ok;
#else
    struct pollfd pfd{};
    pfd.fd = to_native(handle_);
    pfd.events = POLLIN;
    const int rc = ::poll(&pfd, 1, timeout_ms);
    if (rc == 0) {
        return IoStatus::Timeout;
    }
    if (rc < 0) {
        return is_would_block(native_last_error()) ? IoStatus::Timeout : IoStatus::Error;
    }
    if ((pfd.revents & (POLLERR | POLLNVAL)) != 0) {
        return IoStatus::Error;
    }
    return IoStatus::Ok;
#endif
}

// --- TcpSocket ---

TcpSocket::~TcpSocket() noexcept { close(); }

TcpSocket::TcpSocket(TcpSocket&& other) noexcept
    : handle_(other.handle_), bound_port_(other.bound_port_), last_error_(other.last_error_) {
    other.handle_ = kInvalidHandle;
    other.bound_port_ = 0;
    other.last_error_ = 0;
}

TcpSocket& TcpSocket::operator=(TcpSocket&& other) noexcept {
    if (this != &other) {
        close();
        handle_ = other.handle_;
        bound_port_ = other.bound_port_;
        last_error_ = other.last_error_;
        other.handle_ = kInvalidHandle;
        other.bound_port_ = 0;
        other.last_error_ = 0;
    }
    return *this;
}

void TcpSocket::close() noexcept {
    if (handle_ != kInvalidHandle) {
        close_native(to_native(handle_));
        handle_ = kInvalidHandle;
        bound_port_ = 0;
    }
}

bool TcpSocket::set_non_blocking(bool enabled) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    return apply_non_blocking(to_native(handle_), enabled, last_error_);
}

bool TcpSocket::set_nodelay(bool enabled) noexcept {
    if (handle_ == kInvalidHandle) {
        return false;
    }
    if (!set_sock_int_opt(to_native(handle_), IPPROTO_TCP, TCP_NODELAY, enabled ? 1 : 0)) {
        last_error_ = native_last_error();
        return false;
    }
    return true;
}

bool TcpSocket::open_listener(std::string_view bind_ip,
                              uint16_t port,
                              int backlog,
                              bool reuse_addr,
                              bool non_blocking) noexcept {
    close();
    const NativeSocket s = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == kNativeInvalid) {
        last_error_ = native_last_error();
        return false;
    }
    handle_ = from_native(s);

    if (reuse_addr) {
        (void)set_sock_int_opt(s, SOL_SOCKET, SO_REUSEADDR, 1);
    }

    sockaddr_in addr{};
    if (!fill_ipv4_addr(bind_ip, port, addr)) {
        last_error_ = -1;
        close();
        return false;
    }

    if (::bind(s, reinterpret_cast<const sockaddr*>(&addr),
               static_cast<SockLen>(sizeof(addr))) != 0) {
        last_error_ = native_last_error();
        close();
        return false;
    }

    if (::listen(s, backlog) != 0) {
        last_error_ = native_last_error();
        close();
        return false;
    }

    bound_port_ = query_bound_port(s, port);
    if (!set_non_blocking(non_blocking)) {
        close();
        return false;
    }
    last_error_ = 0;
    return true;
}

TcpSocket TcpSocket::accept_client(bool non_blocking, bool nodelay) const noexcept {
    if (handle_ == kInvalidHandle) {
        return {};
    }
    const NativeSocket c = ::accept(to_native(handle_), nullptr, nullptr);
    if (c == kNativeInvalid) {
        return {};
    }
    TcpSocket sock(from_native(c));
    (void)sock.set_non_blocking(non_blocking);
    if (nodelay) {
        (void)sock.set_nodelay(true);
    }
    return sock;
}

IoStatus TcpSocket::connect_nonblocking(std::string_view dest_ip,
                                        uint16_t dest_port,
                                        bool nodelay) noexcept {
    close();
    const NativeSocket s = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == kNativeInvalid) {
        last_error_ = native_last_error();
        return IoStatus::Error;
    }
    handle_ = from_native(s);

    if (!set_non_blocking(true)) {
        close();
        return IoStatus::Error;
    }
    if (nodelay) {
        (void)set_nodelay(true);
    }

    sockaddr_in addr{};
    if (!fill_ipv4_addr(dest_ip, dest_port, addr)) {
        last_error_ = -1;
        close();
        return IoStatus::Error;
    }

    if (::connect(s, reinterpret_cast<const sockaddr*>(&addr),
                  static_cast<SockLen>(sizeof(addr))) == 0) {
        last_error_ = 0;
        return IoStatus::Ok;
    }

    const int err = native_last_error();
    if (is_in_progress(err)) {
        last_error_ = 0;
        return IoStatus::WouldBlock;
    }
    last_error_ = err;
    close();
    return IoStatus::Error;
}

IoStatus TcpSocket::finish_connect() noexcept {
    if (handle_ == kInvalidHandle) {
        return IoStatus::Error;
    }
    const int err = query_sock_int_opt(handle_, SOL_SOCKET, SO_ERROR);
    if (err == 0) {
        last_error_ = 0;
        return IoStatus::Ok;
    }
    last_error_ = err;
    return IoStatus::Error;
}

IoResult TcpSocket::send(const std::byte* data, std::size_t len) const noexcept {
    return do_send(handle_, data, len);
}

IoResult TcpSocket::recv(std::byte* buf, std::size_t cap) const noexcept {
    return do_recv(handle_, buf, cap);
}

// --- Poller (epoll on Linux, WSAPoll on Windows, poll on other POSIX) ---

Poller::Poller() noexcept {
#if defined(__linux__)
    epoll_fd_ = ::epoll_create1(0);
#else
    epoll_fd_ = 0;
#endif
}

Poller::~Poller() noexcept {
#if defined(__linux__)
    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
        epoll_fd_ = -1;
    }
#endif
}

bool Poller::valid() const noexcept {
#if defined(__linux__)
    return epoll_fd_ >= 0;
#else
    return true;
#endif
}

const char* Poller::backend_name() noexcept {
#if defined(__linux__)
    return "epoll";
#elif defined(_WIN32)
    return "WSAPoll";
#else
    return "poll";
#endif
}

bool Poller::add(std::uintptr_t handle, uint32_t events, uint64_t tag) noexcept {
    if (!valid() || handle == kInvalidSocketHandle || count_ >= kMaxFds) {
        return false;
    }
    for (std::size_t i = 0; i < count_; ++i) {
        if (handles_[i] == handle) {
            return modify(handle, events, tag);
        }
    }
#if defined(__linux__)
    epoll_event ev{};
    ev.events = to_epoll_events(events);
    ev.data.u64 = tag;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, to_native(handle), &ev) != 0) {
        return false;
    }
#endif
    handles_[count_] = handle;
    events_[count_] = events;
    tags_[count_] = tag;
    ++count_;
    return true;
}

bool Poller::modify(std::uintptr_t handle, uint32_t events, uint64_t tag) noexcept {
    if (!valid() || handle == kInvalidSocketHandle) {
        return false;
    }
    for (std::size_t i = 0; i < count_; ++i) {
        if (handles_[i] == handle) {
#if defined(__linux__)
            epoll_event ev{};
            ev.events = to_epoll_events(events);
            ev.data.u64 = tag;
            if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, to_native(handle), &ev) != 0) {
                return false;
            }
#endif
            events_[i] = events;
            tags_[i] = tag;
            return true;
        }
    }
    return false;
}

bool Poller::remove(std::uintptr_t handle) noexcept {
    if (!valid() || handle == kInvalidSocketHandle) {
        return false;
    }
    for (std::size_t i = 0; i < count_; ++i) {
        if (handles_[i] == handle) {
#if defined(__linux__)
            if (::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, to_native(handle), nullptr) != 0) {
                const int err = native_last_error();
                // Closing an fd auto-removes it from epoll; still drop our stale slot
                // so a subsequently reused fd number is re-added with EPOLL_CTL_ADD.
                if (err != EBADF && err != ENOENT) {
                    return false;
                }
            }
#endif
            const std::size_t last = count_ - 1;
            handles_[i] = handles_[last];
            events_[i] = events_[last];
            tags_[i] = tags_[last];
            --count_;
            return true;
        }
    }
    return false;
}

int Poller::wait(std::span<ReadyEvent> out, int timeout_ms) const noexcept {
    if (!valid() || out.empty() || count_ == 0) {
        return 0;
    }
#if defined(__linux__)
    epoll_event evs[kMaxFds]{};
    const int max_evs = static_cast<int>(out.size() < kMaxFds ? out.size() : kMaxFds);
    const int rc = ::epoll_wait(epoll_fd_, evs, max_evs, timeout_ms);
    if (rc < 0) {
        return is_would_block(native_last_error()) ? 0 : -1;
    }
    for (int i = 0; i < rc; ++i) {
        out[static_cast<std::size_t>(i)] = ReadyEvent{
            evs[i].data.u64,
            from_epoll_events(evs[i].events),
        };
    }
    return rc;
#elif defined(_WIN32)
    WSAPOLLFD pfds[kMaxFds]{};
    for (std::size_t i = 0; i < count_; ++i) {
        pfds[i].fd = to_native(handles_[i]);
        short mask = 0;
        if ((events_[i] & kPollReadable) != 0) mask |= POLLRDNORM;
        if ((events_[i] & kPollWritable) != 0) mask |= POLLWRNORM;
        pfds[i].events = mask;
    }
    const int rc = ::WSAPoll(pfds, static_cast<ULONG>(count_), timeout_ms);
    if (rc == 0) {
        return 0;
    }
    if (rc == SOCKET_ERROR) {
        return -1;
    }
    int ready = 0;
    for (std::size_t i = 0; i < count_ && static_cast<std::size_t>(ready) < out.size(); ++i) {
        if (pfds[i].revents == 0) {
            continue;
        }
        uint32_t ev = 0;
        if ((pfds[i].revents & (POLLRDNORM | POLLIN)) != 0) ev |= kPollReadable;
        if ((pfds[i].revents & (POLLWRNORM | POLLOUT)) != 0) ev |= kPollWritable;
        if ((pfds[i].revents & (POLLERR | POLLNVAL)) != 0) ev |= kPollError;
        if ((pfds[i].revents & POLLHUP) != 0) ev |= kPollHangup;
        out[static_cast<std::size_t>(ready++)] = ReadyEvent{tags_[i], ev};
    }
    return ready;
#else
    struct pollfd pfds[kMaxFds]{};
    for (std::size_t i = 0; i < count_; ++i) {
        pfds[i].fd = to_native(handles_[i]);
        short mask = 0;
        if ((events_[i] & kPollReadable) != 0) mask |= POLLIN;
        if ((events_[i] & kPollWritable) != 0) mask |= POLLOUT;
        pfds[i].events = mask;
    }
    const int rc = ::poll(pfds, static_cast<nfds_t>(count_), timeout_ms);
    if (rc == 0) {
        return 0;
    }
    if (rc < 0) {
        return is_would_block(native_last_error()) ? 0 : -1;
    }
    int ready = 0;
    for (std::size_t i = 0; i < count_ && static_cast<std::size_t>(ready) < out.size(); ++i) {
        if (pfds[i].revents == 0) {
            continue;
        }
        uint32_t ev = 0;
        if ((pfds[i].revents & POLLIN) != 0) ev |= kPollReadable;
        if ((pfds[i].revents & POLLOUT) != 0) ev |= kPollWritable;
        if ((pfds[i].revents & (POLLERR | POLLNVAL)) != 0) ev |= kPollError;
        if ((pfds[i].revents & POLLHUP) != 0) ev |= kPollHangup;
        out[static_cast<std::size_t>(ready++)] = ReadyEvent{tags_[i], ev};
    }
    return ready;
#endif
}

}  // namespace feed::net
