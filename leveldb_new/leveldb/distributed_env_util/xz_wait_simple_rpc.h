#pragma once

#include <arpa/inet.h>
#include <chrono>
#include <cstdint>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

namespace xz_wait_simple_rpc {

class Server {
 public:
  Server(const std::string& bind_ip, int port);

  ~Server();

  [[nodiscard]] std::string WaitForMessage() const;

 private:
  int server_fd_{};
};

class Client {
 public:
  Client(std::string server_ip, int port);

  void SendMessage(const std::string& message, bool retry_connect = true);
  bool SendMessageUntil(const std::string& message,
                        std::chrono::system_clock::time_point deadline,
                        bool retry_connect = true);

 private:
  std::string server_ip_;
  int port_;
};
}  // namespace xz_wait_simple_rpc
