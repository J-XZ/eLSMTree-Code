#include "xz_sock_wrapper.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <utility>
#include <cstring>
#include <mutex>
#include <set>
#include <stdexcept>

namespace xz_rdma {
namespace {

std::mutex g_unreachable_mu;
std::set<std::string> g_unreachable_servers;
using PeerBoot = std::pair<std::string, uint64_t>;
std::set<PeerBoot> draining;
std::set<PeerBoot> drained;
std::atomic<int> g_unreachable_count{0};
using Clock = std::chrono::steady_clock;

template <typename Transfer>
bool TransferExact(int fd, short events, size_t size, int timeout_ms,
                   Transfer transfer) {
  const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
  for (size_t done = 0; done < size;) {
    const auto left =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now())
            .count();
    if (left <= 0) return false;
    pollfd pending{fd, events, 0};
    const int ready = poll(&pending, 1, left);
    if (ready < 0 && errno == EINTR) continue;
    if (ready <= 0 || (pending.revents & POLLNVAL)) return false;

    const ssize_t n = transfer(done, size - done);
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
      continue;
    }
    if (n <= 0) return false;
    done += n;
  }
  return true;
}

}  // namespace

void XzSockWrapper::MarkServerUnreachable(const std::string& server_address) {
  if (server_address.empty()) {
    return;
  }
  std::lock_guard<std::mutex> g(g_unreachable_mu);
  const auto inserted = g_unreachable_servers.insert(server_address).second;
  if (inserted) {
    g_unreachable_count.fetch_add(1, std::memory_order_relaxed);
  }
}

void XzSockWrapper::ClearServerUnreachable(const std::string& server_address) {
  std::lock_guard lock(g_unreachable_mu);
  if (g_unreachable_servers.erase(server_address)) {
    g_unreachable_count.fetch_sub(1, std::memory_order_relaxed);
  }
}

void XzSockWrapper::BeginComputeDrain(const std::string& ip, uint64_t boot) {
  std::lock_guard lock(g_unreachable_mu);
  if (draining.emplace(ip, boot).second) {
    g_unreachable_count.fetch_add(1, std::memory_order_relaxed);
  }
}

void XzSockWrapper::FinishComputeDrain(const std::string& ip, uint64_t boot) {
  std::lock_guard lock(g_unreachable_mu);
  if (draining.erase({ip, boot})) {
    drained.emplace(ip, boot);
    g_unreachable_count.fetch_sub(1, std::memory_order_relaxed);
  }
}

bool XzSockWrapper::ComputeBootDrained(const std::string& ip, uint64_t boot) {
  std::lock_guard lock(g_unreachable_mu);
  return drained.contains({ip, boot});
}

bool XzSockWrapper::AdmitPeer(const std::string& ip, uint64_t boot) {
  std::lock_guard lock(g_unreachable_mu);
  const auto it = draining.lower_bound({ip, 0});
  return (it == draining.end() || it->first != ip) &&
         !g_unreachable_servers.contains(ip) && !drained.contains({ip, boot});
}

bool XzSockWrapper::AnyServerUnreachable() {
  return g_unreachable_count.load(std::memory_order_relaxed) != 0;
}

bool XzSockWrapper::ServerUnreachable(const std::string& server_address) {
  if (g_unreachable_count.load(std::memory_order_relaxed) == 0) {
    return false;
  }
  return !AdmitPeer(server_address, 0);
}

XzSockWrapper::XzSockWrapper(bool is_server, int port,
                             std::string server_address)
    : is_server_(is_server),
      server_address_(std::move(server_address)),
      local_sock_fd_(socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)) {
  server_address_sockaddr_.sin_family = AF_INET;
  server_address_sockaddr_.sin_port = htons(port);
  if (inet_pton(AF_INET, server_address_.c_str(),
                &server_address_sockaddr_.sin_addr) != 1) {
    if (local_sock_fd_ >= 0) close(std::exchange(local_sock_fd_, -1));
    if (is_server_) throw std::runtime_error("Invalid listener IPv4 address");
    return;
  }
  if (!is_server_) return;

  int opt = 1;
  if (local_sock_fd_ < 0 ||
      setsockopt(local_sock_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) !=
          0 ||
      bind(local_sock_fd_,
           reinterpret_cast<sockaddr*>(&server_address_sockaddr_),
           sizeof(server_address_sockaddr_)) != 0 ||
      listen(local_sock_fd_, 128) != 0) {
    const int error = errno;
    if (local_sock_fd_ >= 0) close(std::exchange(local_sock_fd_, -1));
    throw std::runtime_error(std::string("Failed to start XzDK listener: ") +
                             strerror(error));
  }
}

XzSockWrapper::~XzSockWrapper() {
  if (local_sock_fd_ >= 0) close(local_sock_fd_);
}

std::optional<XzSockWrapper::SockWrapper> XzSockWrapper::accept(
    std::string& peer_address) const {
  if (!is_server_) {
    throw std::runtime_error("Cannot accept on a client socket");
  }

  sockaddr_in client_address{};
  socklen_t client_address_len = sizeof(client_address);
  int client_fd;
  do {
    client_fd =
        accept4(local_sock_fd_, reinterpret_cast<sockaddr*>(&client_address),
                &client_address_len, SOCK_CLOEXEC);
  } while (client_fd < 0 && errno == EINTR);
  if (client_fd < 0) return std::nullopt;

  SockWrapper result(client_fd);
  char ip[INET_ADDRSTRLEN];
  if (!inet_ntop(AF_INET, &client_address.sin_addr, ip, sizeof(ip))) {
    return std::nullopt;
  }
  peer_address = ip;
  return result;
}

std::optional<XzSockWrapper::SockWrapper> XzSockWrapper::TryConnect(
    int timeout_ms) {
  if (is_server_ || local_sock_fd_ < 0) return std::nullopt;

  const auto fail = [this]() -> std::optional<SockWrapper> {
    close(std::exchange(local_sock_fd_, -1));
    return std::nullopt;
  };
  if (ServerUnreachable(server_address_)) return fail();
  const int flags = fcntl(local_sock_fd_, F_GETFL);
  if (flags < 0 || fcntl(local_sock_fd_, F_SETFL, flags | O_NONBLOCK) != 0) {
    return fail();
  }

  const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
  if (::connect(local_sock_fd_,
                reinterpret_cast<sockaddr*>(&server_address_sockaddr_),
                sizeof(server_address_sockaddr_)) != 0) {
    if (errno != EINPROGRESS && errno != EINTR) return fail();
    for (;;) {
      const auto left =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now())
              .count();
      if (left <= 0 || ServerUnreachable(server_address_)) return fail();
      pollfd pending{local_sock_fd_, POLLOUT, 0};
      const int result = poll(&pending, 1, std::min<int64_t>(25, left));
      if (result < 0 && errno != EINTR) return fail();
      if (result <= 0) continue;
      int error = 0;
      socklen_t len = sizeof(error);
      if (getsockopt(local_sock_fd_, SOL_SOCKET, SO_ERROR, &error, &len) != 0 ||
          error != 0 || !(pending.revents & POLLOUT)) {
        return fail();
      }
      break;
    }
  }
  if (ServerUnreachable(server_address_) ||
      fcntl(local_sock_fd_, F_SETFL, flags) != 0) {
    return fail();
  }
  return SockWrapper(std::exchange(local_sock_fd_, -1));
}

XzSockWrapper::SockWrapper::SockWrapper(int client_fd)
    : client_fd_(client_fd) {}

XzSockWrapper::SockWrapper::SockWrapper(SockWrapper&& other) noexcept
    : client_fd_(std::exchange(other.client_fd_, -1)) {}

XzSockWrapper::SockWrapper::~SockWrapper() {
  if (client_fd_ >= 0) close(client_fd_);
}

bool XzSockWrapper::SockWrapper::ReadExact(char* buffer, size_t size,
                                           int timeout_ms) const {
  return TransferExact(
      client_fd_, POLLIN, size, timeout_ms, [&](size_t offset, size_t left) {
        return recv(client_fd_, buffer + offset, left, MSG_DONTWAIT);
      });
}

bool XzSockWrapper::SockWrapper::WriteExact(const char* buffer, size_t size,
                                            int timeout_ms) const {
  return TransferExact(
      client_fd_, POLLOUT, size, timeout_ms, [&](size_t offset, size_t left) {
        iovec chunk{const_cast<char*>(buffer + offset), left};
        msghdr message{};
        message.msg_iov = &chunk;
        message.msg_iovlen = 1;
        return sendmsg(client_fd_, &message, MSG_DONTWAIT | MSG_NOSIGNAL);
      });
}

}  // namespace xz_rdma
