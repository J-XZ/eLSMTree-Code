#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <unistd.h>

#include <cstring>
#include <optional>
#include <string>

namespace xz_rdma {

class XzSockWrapper {
 public:
  class SockWrapper {
   public:
    explicit SockWrapper(int client_fd);

    ~SockWrapper();

    SockWrapper(SockWrapper&& other) noexcept;
    SockWrapper(const SockWrapper&) = delete;
    SockWrapper& operator=(const SockWrapper&) = delete;

    bool ReadExact(char* buffer, size_t size, int timeout_ms) const;
    bool WriteExact(const char* buffer, size_t size, int timeout_ms) const;

   private:
    int client_fd_;
  };

  XzSockWrapper(bool is_server, int port, std::string server_address);
  ~XzSockWrapper();
  XzSockWrapper(const XzSockWrapper&) = delete;
  XzSockWrapper& operator=(const XzSockWrapper&) = delete;
  void StopAccepting() { shutdown(local_sock_fd_, SHUT_RDWR); }

  [[nodiscard]] std::optional<SockWrapper> accept(
      std::string& peer_address) const;
  std::optional<SockWrapper> TryConnect(int timeout_ms);

  static void MarkServerUnreachable(const std::string& server_address);
  static void BeginComputeDrain(const std::string& ip, uint64_t boot);
  static void FinishComputeDrain(const std::string& ip, uint64_t boot);
  static bool ComputeBootDrained(const std::string& ip, uint64_t boot);
  static bool AdmitPeer(const std::string& ip, uint64_t boot);
  static void ClearServerUnreachable(const std::string& server_address);
  static bool AnyServerUnreachable();
  static bool ServerUnreachable(const std::string& server_address);

 private:
  bool is_server_;
  std::string server_address_;
  int local_sock_fd_;
  sockaddr_in server_address_sockaddr_{};
};

}  // namespace xz_rdma
