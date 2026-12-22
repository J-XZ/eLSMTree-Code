#include "distributed_env_util/xz_wait_simple_rpc.h"
#include "iostream"
#include "thread"
#include <algorithm>
#include <chrono>

namespace xz_wait_simple_rpc {
Server::~Server() { close(server_fd_); }
std::string Server::WaitForMessage() const {
  int new_socket = 0;
  struct sockaddr_in address{};
  int addrlen = sizeof(address);
  char buffer[1024] = {0};  // NOLINT

  std::cout << "Waiting for other to init first ...\n" << std::flush;
  if ((new_socket = accept(server_fd_, (struct sockaddr*)&address,  // NOLINT
                           (socklen_t*)&addrlen)) < 0) {            // NOLINT
    perror("accept");
    exit(EXIT_FAILURE);  // NOLINT
  }

  read(new_socket, buffer, 1024);  // NOLINT
  close(new_socket);
  return std::string(buffer);  // NOLINT
}
Server::Server(const std::string& bind_ip, int port) {
  struct sockaddr_in address{};
  int opt = 1;

  if ((server_fd_ = socket(AF_INET, SOCK_STREAM, 0)) == 0) {  // NOLINT
    perror("socket failed");
    exit(EXIT_FAILURE);  // NOLINT
  }

  if (setsockopt(server_fd_, SOL_SOCKET, SO_REUSEADDR | SO_REUSEPORT, &opt,
                 sizeof(opt)) != 0) {
    perror("setsockopt");
    exit(EXIT_FAILURE);  // NOLINT
  }

  address.sin_family = AF_INET;
  if (inet_pton(AF_INET, bind_ip.c_str(), &address.sin_addr) <= 0 ||
      address.sin_addr.s_addr == INADDR_ANY) {
    std::cerr << "Invalid wait RPC bind address: " << bind_ip << '\n';
    exit(EXIT_FAILURE);
  }
  address.sin_port = htons(port);

  if (bind(server_fd_, reinterpret_cast<struct sockaddr*>(&address),
           sizeof(address)) < 0) {
    perror("bind failed");
    exit(EXIT_FAILURE);  // NOLINT
  }

  if (listen(server_fd_, 3) < 0) {
    perror("listen");
    exit(EXIT_FAILURE);  // NOLINT
  }
}
Client::Client(std::string server_ip, int port)
    : server_ip_(std::move(server_ip)), port_(port) {}
void Client::SendMessage(const std::string& message, bool retry_connect) {
  SendMessageUntil(message, std::chrono::system_clock::time_point::max(),
                   retry_connect);
}

bool Client::SendMessageUntil(const std::string& message,
                              std::chrono::system_clock::time_point deadline,
                              bool retry_connect) {
  int sock = 0;
  struct sockaddr_in serv_addr{};

  while (true) {
    if (std::chrono::system_clock::now() >= deadline) {
      return false;
    }
    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {  // NOLINT
      std::cout << "Socket creation error\n" << std::flush;
      return false;
    }

    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(port_);

    if (inet_pton(AF_INET, server_ip_.c_str(), &serv_addr.sin_addr) <= 0) {
      std::cout << "Invalid address/Address not supported\n" << std::flush;
      close(sock);
      return false;
    }
    std::cout << "trying to connect to " + server_ip_ + '\n' << std::flush;
    if (connect(sock, reinterpret_cast<struct sockaddr*>(&serv_addr),
                sizeof(serv_addr)) < 0) {
      close(sock);
      if (!retry_connect) {
        std::cout << "Connection Failed.\n" << std::flush;
        return false;
      }
      std::cout << "Connection Failed. Retrying in 1 second...\n" << std::flush;
      const auto now = std::chrono::system_clock::now();
      if (now >= deadline) {
        return false;
      }
      std::this_thread::sleep_until(
          std::min(deadline, now + std::chrono::seconds(1)));
    } else {
      break;
    }
  }

  std::cout << "connected to " + server_ip_ + '\n' << std::flush;

  const auto sent = send(sock, message.data(), message.size(), MSG_NOSIGNAL);
  close(sock);
  return sent >= 0 && static_cast<size_t>(sent) == message.size();
}
}  // namespace xz_wait_simple_rpc
