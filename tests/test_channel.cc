#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <thread>

#include "user.pb.h"
#include "xrpc/common/application.h"
#include "xrpc/rpc/channel.h"
#include "xrpc/rpc/controller.h"

namespace {

class CountingClosure : public google::protobuf::Closure {
 public:
  void Run() override { runs.fetch_add(1); }
  std::atomic<int> runs{0};
};

int CreateStallingServer() {
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) return -1;
  int one = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  if (bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    close(listen_fd);
    return -1;
  }
  if (listen(listen_fd, 8) < 0) {
    close(listen_fd);
    return -1;
  }
  socklen_t len = sizeof(addr);
  getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &len);
  return listen_fd;  // port via getsockname on caller? store in static below
}

int GetPort(int fd) {
  sockaddr_in addr;
  socklen_t len = sizeof(addr);
  getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
  return ntohs(addr.sin_port);
}

}  // namespace

int main() {
  int listen_fd = CreateStallingServer();
  if (listen_fd < 0) return 1;
  int port = GetPort(listen_fd);

  std::atomic<bool> stop{false};
  std::thread accept_thread([&] {
    int client = accept(listen_fd, nullptr, nullptr);
    if (client < 0) return;
    char buf[4096];
    // Drain one request, then deliberately do not respond until the client deadline.
    while (!stop.load()) {
      ssize_t n = recv(client, buf, sizeof(buf), 0);
      if (n <= 0) break;
      // For this test a single request is enough; stall afterwards.
      std::this_thread::sleep_for(std::chrono::milliseconds(600));
      break;
    }
    close(client);
  });

  Application::GetConfig().Write("rpc_timeout_ms", "100");
  RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);
  Kuser::UserServiceRpc_Stub stub(&channel);
  Kuser::LoginRequest request;
  request.set_name("u");
  request.set_pwd("p");
  Kuser::LoginResponse response;
  CountingClosure done;

  auto start = std::chrono::steady_clock::now();
  stub.Login(nullptr, &request, &response, &done);
  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - start)
                     .count();

  stop.store(true);
  shutdown(listen_fd, SHUT_RDWR);
  close(listen_fd);
  accept_thread.join();

  if (done.runs.load() != 1) {
    std::cerr << "done callback count=" << done.runs.load() << std::endl;
    return 1;
  }
  if (elapsed < 50 || elapsed > 900) {
    std::cerr << "unexpected timeout elapsed=" << elapsed << "ms" << std::endl;
    return 1;
  }
  std::cout << "test_channel passed elapsed=" << elapsed << "ms" << std::endl;
  return 0;
}
