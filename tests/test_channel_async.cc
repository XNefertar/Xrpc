#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "user.pb.h"
#include "xrpc/codec/codec_factory.h"
#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/rpc/channel.h"
#include "xrpc/rpc/controller.h"

namespace {

void Check(bool condition, const char* message) {
  if (!condition) {
    std::cerr << "CHECK FAILED: " << message << std::endl;
    std::abort();
  }
}

int CreateListenSocket() {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    close(fd);
    return -1;
  }
  if (listen(fd, 8) < 0) {
    close(fd);
    return -1;
  }
  return fd;
}

int GetListenPort(int fd) {
  sockaddr_in addr;
  socklen_t len = sizeof(addr);
  getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
  return ntohs(addr.sin_port);
}

bool WaitFd(int fd, short events, int timeout_ms) {
  pollfd pfd{fd, events, 0};
  int ret = poll(&pfd, 1, timeout_ms);
  return ret > 0 && (pfd.revents & events);
}

int AcceptWithTimeout(int listen_fd, int timeout_ms) {
  if (!WaitFd(listen_fd, POLLIN, timeout_ms)) return -1;
  return accept(listen_fd, nullptr, nullptr);
}

bool SendAll(int fd, const std::string& data) {
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n = send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
    if (n <= 0) return false;
    sent += static_cast<size_t>(n);
  }
  return true;
}

class MockConnection {
 public:
  MockConnection(int fd, int listen_fd, bool use_xrpc)
      : fd_(fd), listen_fd_(listen_fd), use_xrpc_(use_xrpc),
        codec_(CodecFactory::CreateServerCodec(use_xrpc)) {}

  ~MockConnection() {
    if (fd_ >= 0) close(fd_);
  }

  bool ReadRequest(ProtocolMessage* out) {
    while (true) {
      std::any metadata;
      int frame_size = codec_->CheckAndPick(nullptr, in_, metadata);
      if (frame_size < 0) return false;
      if (frame_size > 0) {
        return codec_->ZeroCopyDecode(nullptr, in_, *out) == xrpc::kCodecOk;
      }
      if (!WaitFd(fd_, POLLIN, 3000)) return false;
      char buf[8192];
      ssize_t n = recv(fd_, buf, sizeof(buf), 0);
      if (n <= 0) return false;
      in_.Append(buf, static_cast<size_t>(n));
    }
  }

  bool SendResponse(const ProtocolMessage& request, const std::string& body,
                    bool override_id = false, uint64_t forced_id = 0) {
    ProtocolMessage resp;
    resp.version = use_xrpc_ ? ProtocolVersion::kXRpc
                             : ProtocolVersion::kLegacy;
    resp.request_id = override_id ? forced_id : request.request_id;
    resp.stream_id = request.stream_id;
    resp.trans_info = request.trans_info;
    resp.body = body;
    resp.message_type = MessageType::kResponse;
    NoncontiguousBuffer out;
    if (codec_->ZeroCopyEncode(nullptr, resp, out) != xrpc::kCodecOk) {
      return false;
    }
    return SendAll(fd_, out.ToString());
  }

  void Close() {
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
  }

 private:
  int fd_;
  int listen_fd_;
  bool use_xrpc_;
  std::unique_ptr<ServerCodec> codec_;
  NoncontiguousBuffer in_;
};

std::string MakeLoginResponse(const std::string& tag) {
  Kuser::LoginResponse resp;
  resp.set_success(true);
  resp.mutable_result()->set_errcode(0);
  resp.mutable_result()->set_errmsg(tag);
  return resp.SerializeAsString();
}

std::string RequestName(const ProtocolMessage& request) {
  Kuser::LoginRequest req;
  if (!req.ParseFromString(request.body)) return "";
  return req.name();
}

Kuser::LoginRequest MakeRequest(const std::string& name) {
  Kuser::LoginRequest req;
  req.set_name(name);
  req.set_pwd("pwd");
  return req;
}

const google::protobuf::MethodDescriptor* LoginMethod() {
  const auto* service = Kuser::UserServiceRpc::descriptor();
  return service->FindMethodByName("Login");
}

void TestXrpcOutOfOrderAndDuplicates() {
  int listen_fd = CreateListenSocket();
  Check(listen_fd >= 0, "listen socket");
  int port = GetListenPort(listen_fd);

  std::atomic<bool> server_ok{true};
  std::thread server([&] {
    int fd = AcceptWithTimeout(listen_fd, 3000);
    if (fd < 0) {
      server_ok.store(false);
      return;
    }
    MockConnection conn(fd, listen_fd, true);
    std::vector<ProtocolMessage> reqs;
    for (int i = 0; i < 3; ++i) {
      ProtocolMessage req;
      if (!conn.ReadRequest(&req)) {
        server_ok.store(false);
        return;
      }
      reqs.push_back(req);
    }
    // Respond in reverse order for reqs[1], then duplicate it, then an unknown id,
    // then reqs[0], then reqs[2].
    if (!conn.SendResponse(reqs[1], MakeLoginResponse(RequestName(reqs[1])))) {
      server_ok.store(false);
      return;
    }
    if (!conn.SendResponse(reqs[1], MakeLoginResponse(RequestName(reqs[1])))) {
      server_ok.store(false);
      return;
    }
    if (!conn.SendResponse(reqs[1], MakeLoginResponse("unknown"), true, 999999)) {
      server_ok.store(false);
      return;
    }
    if (!conn.SendResponse(reqs[0], MakeLoginResponse(RequestName(reqs[0])))) {
      server_ok.store(false);
      return;
    }
    if (!conn.SendResponse(reqs[2], MakeLoginResponse(RequestName(reqs[2])))) {
      server_ok.store(false);
      return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  });

  RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);
  const auto* method = LoginMethod();
  Kuser::LoginRequest req1 = MakeRequest("one");
  Kuser::LoginRequest req2 = MakeRequest("two");
  Kuser::LoginRequest req3 = MakeRequest("three");

  auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
      method, &req1, std::chrono::milliseconds(1000));
  auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
      method, &req2, std::chrono::milliseconds(1000));
  auto future3 = channel.CallMethodAsync<Kuser::LoginResponse>(
      method, &req3, std::chrono::milliseconds(1000));

  std::atomic<bool> sync_on_io_failed{false};
  future1.Then([&](const RpcStatus&, const Kuser::LoginResponse&) {
    Kuser::LoginRequest req = MakeRequest("io");
    Kuser::LoginResponse sync_resp;
    Controller ctrl;
    channel.CallMethod(method, &ctrl, &req, &sync_resp, nullptr);
    sync_on_io_failed.store(ctrl.Failed());
  });

  Check(channel.IsOnIoThread() == false, "caller not io thread");
  RpcStatus status;
  Kuser::LoginResponse resp1 = future1.Get(&status);
  Check(status.ok(), "future1 ok");
  Check(resp1.result().errmsg() == "one", "future1 matched");
  Kuser::LoginResponse resp2 = future2.Get(&status);
  Check(status.ok(), "future2 ok");
  Check(resp2.result().errmsg() == "two", "future2 matched");
  Kuser::LoginResponse resp3 = future3.Get(&status);
  Check(status.ok(), "future3 ok");
  Check(resp3.result().errmsg() == "three", "future3 matched");
  Check(sync_on_io_failed.load(), "sync call rejected on io thread");

  server.join();
  close(listen_fd);
  Check(server_ok.load(), "out-of-order server completed");
}

void TestTimeoutAndLateResponse() {
  int listen_fd = CreateListenSocket();
  Check(listen_fd >= 0, "timeout listen socket");
  int port = GetListenPort(listen_fd);

  std::thread server([&] {
    int fd = AcceptWithTimeout(listen_fd, 3000);
    if (fd < 0) return;
    MockConnection conn(fd, listen_fd, true);
    ProtocolMessage req;
    if (!conn.ReadRequest(&req)) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    conn.SendResponse(req, MakeLoginResponse(RequestName(req)));
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
  });

  RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);
  Kuser::LoginRequest req = MakeRequest("timeout");
  auto start = std::chrono::steady_clock::now();
  auto future = channel.CallMethodAsync<Kuser::LoginResponse>(
      LoginMethod(), &req, std::chrono::milliseconds(80));
  RpcStatus status;
  Kuser::LoginResponse resp = future.Get(&status);
  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - start)
                     .count();
  Check(!status.ok(), "timeout status failed");
  Check(status.code == RpcErrorCode::kDeadlineExceeded, "deadline exceeded");
  Check(elapsed >= 40 && elapsed < 1000, "timeout timing");
  (void)resp;
  // Allow the late response to arrive and be dropped safely.
  std::this_thread::sleep_for(std::chrono::milliseconds(250));
  server.join();
  close(listen_fd);
}

void TestConnectionCloseAndReconnect() {
  int listen_fd = CreateListenSocket();
  Check(listen_fd >= 0, "connect listen socket");
  int port = GetListenPort(listen_fd);

  std::thread server([&] {
    // First connection: read one request and close without responding.
    int fd1 = AcceptWithTimeout(listen_fd, 3000);
    if (fd1 < 0) return;
    MockConnection conn1(fd1, listen_fd, true);
    ProtocolMessage req1;
    if (!conn1.ReadRequest(&req1)) return;
    conn1.Close();

    // Second connection: respond normally.
    int fd2 = AcceptWithTimeout(listen_fd, 3000);
    if (fd2 < 0) return;
    MockConnection conn2(fd2, listen_fd, true);
    ProtocolMessage req2;
    if (!conn2.ReadRequest(&req2)) return;
    conn2.SendResponse(req2, MakeLoginResponse(RequestName(req2)));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  });

  RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);
  Kuser::LoginRequest req1 = MakeRequest("closed");
  auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
      LoginMethod(), &req1, std::chrono::milliseconds(1000));
  RpcStatus status;
  future1.Get(&status);
  Check(!status.ok(), "connection closed request failed");
  Check(status.code == RpcErrorCode::kConnectionClosed,
        "connection closed status");

  Kuser::LoginRequest req2 = MakeRequest("reconnected");
  auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
      LoginMethod(), &req2, std::chrono::milliseconds(1000));
  Kuser::LoginResponse resp2 = future2.Get(&status);
  Check(status.ok(), "reconnected call ok");
  Check(resp2.result().errmsg() == "reconnected", "reconnected matched");

  server.join();
  close(listen_fd);
}

void TestLegacyAsyncFifo() {
  int listen_fd = CreateListenSocket();
  Check(listen_fd >= 0, "legacy listen socket");
  int port = GetListenPort(listen_fd);

  std::atomic<bool> server_ok{true};
  std::thread server([&] {
    int fd = AcceptWithTimeout(listen_fd, 3000);
    if (fd < 0) {
      server_ok.store(false);
      return;
    }
    MockConnection conn(fd, listen_fd, false);
    std::vector<ProtocolMessage> reqs;
    for (int i = 0; i < 2; ++i) {
      ProtocolMessage req;
      if (!conn.ReadRequest(&req)) {
        server_ok.store(false);
        return;
      }
      reqs.push_back(req);
    }
    for (const auto& req : reqs) {
      if (!conn.SendResponse(req, MakeLoginResponse(RequestName(req)))) {
        server_ok.store(false);
        return;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  });

  RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), false);
  Kuser::LoginRequest req1 = MakeRequest("legacy-one");
  Kuser::LoginRequest req2 = MakeRequest("legacy-two");
  auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
      LoginMethod(), &req1, std::chrono::milliseconds(1000));
  auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
      LoginMethod(), &req2, std::chrono::milliseconds(1000));
  RpcStatus status;
  Kuser::LoginResponse resp1 = future1.Get(&status);
  Check(status.ok(), "legacy future1 ok");
  Check(resp1.result().errmsg() == "legacy-one", "legacy future1 matched");
  Kuser::LoginResponse resp2 = future2.Get(&status);
  Check(status.ok(), "legacy future2 ok");
  Check(resp2.result().errmsg() == "legacy-two", "legacy future2 matched");

  server.join();
  close(listen_fd);
  Check(server_ok.load(), "legacy server completed");
}

void TestCancelFuture() {
  int listen_fd = CreateListenSocket();
  Check(listen_fd >= 0, "cancel listen socket");
  int port = GetListenPort(listen_fd);

  std::thread server([&] {
    int fd = AcceptWithTimeout(listen_fd, 3000);
    if (fd < 0) return;
    MockConnection conn(fd, listen_fd, true);
    ProtocolMessage req;
    conn.ReadRequest(&req);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
  });

  RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);
  Kuser::LoginRequest req = MakeRequest("cancel");
  auto future = channel.CallMethodAsync<Kuser::LoginResponse>(
      LoginMethod(), &req, std::chrono::milliseconds(1000));
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  future.Cancel();
  RpcStatus status;
  future.Get(&status);
  if (!status.ok() && status.code != RpcErrorCode::kCancelled) {
    std::cerr << "cancel status code=" << static_cast<int>(status.code)
              << " name=" << RpcErrorCodeName(status.code)
              << " msg=" << status.message << std::endl;
  }
  Check(!status.ok(), "cancelled future failed");
  Check(status.code == RpcErrorCode::kCancelled, "cancelled status");
  server.join();
  close(listen_fd);
}

}  // namespace

int main() {
  TestXrpcOutOfOrderAndDuplicates();
  TestTimeoutAndLateResponse();
  TestConnectionCloseAndReconnect();
  TestLegacyAsyncFifo();
  TestCancelFuture();
  std::cout << "test_channel_async passed" << std::endl;
  return 0;
}
