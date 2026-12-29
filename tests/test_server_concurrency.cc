#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

#include "user.pb.h"
#include "xrpc/rpc/channel.h"
#include "xrpc/rpc/controller.h"
#include "xrpc/rpc/error_code.h"
#include "xrpc/rpc/server.h"

namespace {

void Check(bool condition, const char* message) {
  if (!condition) {
    std::cerr << "CHECK FAILED: " << message << std::endl;
    std::abort();
  }
}

bool WaitUntil(const std::function<bool()>& predicate, int timeout_ms) {
  auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return predicate();
}

int FindFreePort() {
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
  socklen_t len = sizeof(addr);
  if (getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) < 0) {
    close(fd);
    return -1;
  }
  int port = ntohs(addr.sin_port);
  close(fd);
  return port;
}

const google::protobuf::MethodDescriptor* LoginMethod() {
  const auto* service = Kuser::UserServiceRpc::descriptor();
  return service->FindMethodByName("Login");
}

Kuser::LoginRequest MakeRequest(const std::string& name) {
  Kuser::LoginRequest request;
  request.set_name(name);
  request.set_pwd("pwd");
  return request;
}

class TestService : public Kuser::UserServiceRpc {
 public:
  using LoginHandler = std::function<void(const Kuser::LoginRequest*,
                                          Kuser::LoginResponse*,
                                          google::protobuf::Closure*)>;

  LoginHandler login_handler;

  void Login(google::protobuf::RpcController* /*controller*/,
             const Kuser::LoginRequest* request,
             Kuser::LoginResponse* response,
             google::protobuf::Closure* done) override {
    if (login_handler) {
      login_handler(request, response, done);
      return;
    }
    response->set_success(true);
    response->mutable_result()->set_errcode(0);
    response->mutable_result()->set_errmsg(request->name());
    done->Run();
  }

  void Register(google::protobuf::RpcController* /*controller*/,
                const Kuser::RegisterRequest* /*request*/,
                Kuser::RegisterResponse* response,
                google::protobuf::Closure* done) override {
    response->set_success(true);
    done->Run();
  }
};

void FillOkResponse(const Kuser::LoginRequest* request,
                    Kuser::LoginResponse* response) {
  response->set_success(true);
  response->mutable_result()->set_errcode(0);
  response->mutable_result()->set_errmsg(request->name());
}

// Muduo requires EventLoop::loop() to run in the thread that constructed the
// loop, so the test main thread owns Wait() while a client thread drives calls.
template <typename Body>
void RunServer(const RpcServerOptions& options, TestService* service,
               Body&& body,
               std::function<void(RpcServer&)> configure = {}) {
  RpcServer server(options);
  server.NotifyService(service);
  if (configure) configure(server);
  int port = FindFreePort();
  Check(port > 0, "find free port");
  Check(server.Start("127.0.0.1", port, false), "start server");
  std::thread client([&]() {
    body(port, server);
    server.Stop();
  });
  server.Wait();
  client.join();
}

void TestConcurrentBusinessOnOneConnection() {
  TestService service;
  std::mutex mutex;
  std::condition_variable cv;
  int active = 0;
  int max_active = 0;
  int arrived = 0;
  std::atomic<bool> simple_mode{false};

  service.login_handler = [&](const Kuser::LoginRequest* request,
                              Kuser::LoginResponse* response,
                              google::protobuf::Closure* done) {
    if (simple_mode.load()) {
      FillOkResponse(request, response);
      done->Run();
      return;
    }
    {
      std::unique_lock<std::mutex> lock(mutex);
      ++active;
      ++arrived;
      max_active = std::max(max_active, active);
      cv.notify_all();
      cv.wait_for(lock, std::chrono::milliseconds(1000),
                  [&]() { return arrived >= 2; });
      --active;
    }
    FillOkResponse(request, response);
    done->Run();
  };

  RpcServerOptions options;
  options.worker_threads = 2;
  options.max_queue_size = 8;
  RunServer(options, &service, [&](int port, RpcServer& server) {
    RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);

    Kuser::LoginRequest req1 = MakeRequest("one");
    Kuser::LoginRequest req2 = MakeRequest("two");
    auto start = std::chrono::steady_clock::now();
    auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req1, std::chrono::milliseconds(2000));
    auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req2, std::chrono::milliseconds(2000));

    RpcStatus status;
    Kuser::LoginResponse resp1 = future1.Get(&status);
    Check(status.ok(), "concurrent call 1 ok");
    Check(resp1.result().errmsg() == "one", "concurrent call 1 response");
    Kuser::LoginResponse resp2 = future2.Get(&status);
    Check(status.ok(), "concurrent call 2 ok");
    Check(resp2.result().errmsg() == "two", "concurrent call 2 response");
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count();
    Check(elapsed < 900, "two calls on one connection ran concurrently");
    Check(max_active == 2, "business executed concurrently on workers");

    Check(WaitUntil([&]() { return server.GetMetrics().inflight_requests == 0; },
                    1000),
          "inflight returns to zero");
    auto metrics = server.GetMetrics();
    Check(metrics.worker_threads == 2, "worker threads metric");
    Check(metrics.submitted_requests == 2, "submitted metric");
    Check(metrics.completed_requests == 2, "completed metric");
    Check(metrics.rejected_overloaded == 0, "no overloaded rejection");
    Check(metrics.avg_execution_ms > 0.0, "execution metric recorded");

    // Legacy protocol still works through the worker dispatcher.
    simple_mode.store(true);
    RpcChannel legacy_channel("127.0.0.1", static_cast<uint16_t>(port), false);
    Kuser::LoginRequest legacy_req = MakeRequest("legacy");
    auto legacy_future = legacy_channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &legacy_req, std::chrono::milliseconds(1000));
    RpcStatus legacy_status;
    Kuser::LoginResponse legacy_resp = legacy_future.Get(&legacy_status);
    Check(legacy_status.ok(), "legacy call ok");
    Check(legacy_resp.result().errmsg() == "legacy", "legacy response");
  });
}

void TestQueueFullReturnsOverloaded() {
  TestService service;
  std::mutex mutex;
  std::condition_variable cv;
  bool started = false;
  bool release = false;

  service.login_handler = [&](const Kuser::LoginRequest* request,
                              Kuser::LoginResponse* response,
                              google::protobuf::Closure* done) {
    {
      std::unique_lock<std::mutex> lock(mutex);
      started = true;
      cv.notify_all();
      cv.wait(lock, [&]() { return release; });
    }
    FillOkResponse(request, response);
    done->Run();
  };

  RpcServerOptions options;
  options.worker_threads = 1;
  options.max_queue_size = 0;
  RunServer(options, &service, [&](int port, RpcServer& server) {
    RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);

    Kuser::LoginRequest req1 = MakeRequest("blocking");
    auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req1, std::chrono::milliseconds(2000));
    {
      std::unique_lock<std::mutex> lock(mutex);
      Check(cv.wait_for(lock, std::chrono::seconds(1),
                        [&]() { return started; }),
            "blocking handler started");
    }

    Kuser::LoginRequest req2 = MakeRequest("overloaded");
    auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req2, std::chrono::milliseconds(1000));
    RpcStatus status2;
    future2.Get(&status2);
    Check(!status2.ok(), "queue full call failed");
    Check(status2.code == RpcErrorCode::kServerOverloaded,
          "queue full error is SERVER_OVERLOADED");

    {
      std::lock_guard<std::mutex> lock(mutex);
      release = true;
    }
    cv.notify_all();
    RpcStatus status1;
    Kuser::LoginResponse resp1 = future1.Get(&status1);
    Check(status1.ok(), "blocking call completed");
    Check(resp1.result().errmsg() == "blocking", "blocking response matched");

    Check(WaitUntil([&]() { return server.GetMetrics().inflight_requests == 0; },
                    1000),
          "inflight zero after overload test");
    auto metrics = server.GetMetrics();
    Check(metrics.rejected_overloaded >= 1, "rejection recorded");
    Check(metrics.submitted_requests == 2, "both requests admitted");
    Check(metrics.completed_requests == 2, "both requests terminal");
  });
}

void TestPerMethodConcurrencyLimit() {
  TestService service;
  std::mutex mutex;
  std::condition_variable cv;
  bool started = false;
  bool release = false;
  int calls = 0;

  service.login_handler = [&](const Kuser::LoginRequest* request,
                              Kuser::LoginResponse* response,
                              google::protobuf::Closure* done) {
    bool should_block = false;
    {
      std::unique_lock<std::mutex> lock(mutex);
      should_block = (++calls == 1);
      if (should_block) {
        started = true;
        cv.notify_all();
        cv.wait(lock, [&]() { return release; });
      }
    }
    FillOkResponse(request, response);
    done->Run();
  };

  RpcServerOptions options;
  options.worker_threads = 4;
  options.max_queue_size = 16;
  RunServer(
      options, &service,
      [&](int port, RpcServer& server) {
        RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);

        Kuser::LoginRequest req1 = MakeRequest("first");
        auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
            LoginMethod(), &req1, std::chrono::milliseconds(2000));
        {
          std::unique_lock<std::mutex> lock(mutex);
          Check(cv.wait_for(lock, std::chrono::seconds(1),
                            [&]() { return started; }),
                "limited blocking handler started");
        }

        Kuser::LoginRequest req2 = MakeRequest("limited");
        auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
            LoginMethod(), &req2, std::chrono::milliseconds(1000));
        RpcStatus status2;
        future2.Get(&status2);
        Check(!status2.ok(), "per-method limited call failed");
        Check(status2.code == RpcErrorCode::kServerOverloaded,
              "per-method limit returns SERVER_OVERLOADED");

        {
          std::lock_guard<std::mutex> lock(mutex);
          release = true;
        }
        cv.notify_all();
        RpcStatus status1;
        Kuser::LoginResponse resp1 = future1.Get(&status1);
        Check(status1.ok(), "first limited call succeeded");
        Check(resp1.result().errmsg() == "first", "first response matched");

        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        Kuser::LoginRequest req3 = MakeRequest("after-release");
        auto future3 = channel.CallMethodAsync<Kuser::LoginResponse>(
            LoginMethod(), &req3, std::chrono::milliseconds(1000));
        RpcStatus status3;
        Kuser::LoginResponse resp3 = future3.Get(&status3);
        Check(status3.ok(), "call after release succeeded");
        Check(resp3.result().errmsg() == "after-release",
              "third response matched");
        Check(WaitUntil(
                  [&]() { return server.GetMetrics().inflight_requests == 0; },
                  1000),
              "limited server inflight zero");
        Check(server.GetMetrics().rejected_overloaded >= 1,
              "per-method rejection recorded");
      },
      [](RpcServer& s) {
        s.SetMethodMaxConcurrency("UserServiceRpc", "Login", 1);
      });
}

void TestTimeoutIsolationAndRecovery() {
  TestService service;
  std::atomic<int> sleep_ms{150};
  service.login_handler = [&](const Kuser::LoginRequest* request,
                              Kuser::LoginResponse* response,
                              google::protobuf::Closure* done) {
    int delay = sleep_ms.load();
    if (delay > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(delay));
    }
    FillOkResponse(request, response);
    done->Run();
  };

  RpcServerOptions options;
  options.worker_threads = 1;
  options.max_queue_size = 4;
  RunServer(options, &service, [&](int port, RpcServer& server) {
    RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);

    Kuser::LoginRequest req1 = MakeRequest("slow");
    auto start = std::chrono::steady_clock::now();
    auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req1, std::chrono::milliseconds(30));
    RpcStatus status1;
    future1.Get(&status1);
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count();
    Check(!status1.ok(), "timed out call failed");
    Check(status1.code == RpcErrorCode::kDeadlineExceeded,
          "server timeout maps to DEADLINE_EXCEEDED");
    Check(elapsed < 300, "deadline response arrived before slow business");

    // Let the slow worker finish and call done after timeout.
    std::this_thread::sleep_for(std::chrono::milliseconds(220));
    sleep_ms.store(0);
    Kuser::LoginRequest req2 = MakeRequest("fast");
    auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req2, std::chrono::milliseconds(1000));
    RpcStatus status2;
    Kuser::LoginResponse resp2 = future2.Get(&status2);
    Check(status2.ok(), "worker recovered after timeout");
    Check(resp2.result().errmsg() == "fast", "recovered response matched");
    Check(WaitUntil([&]() { return server.GetMetrics().inflight_requests == 0; },
                    1000),
          "inflight zero after timeout test");
    Check(server.GetMetrics().timed_out_requests == 1,
          "timeout metric recorded");
  });
}

void TestBusinessExceptionIsolation() {
  TestService service;
  std::atomic<bool> should_throw{true};
  service.login_handler = [&](const Kuser::LoginRequest* request,
                              Kuser::LoginResponse* response,
                              google::protobuf::Closure* done) {
    if (should_throw.load()) {
      throw std::runtime_error("boom");
    }
    FillOkResponse(request, response);
    done->Run();
  };

  RpcServerOptions options;
  options.worker_threads = 1;
  options.max_queue_size = 4;
  RunServer(options, &service, [&](int port, RpcServer& /*server*/) {
    RpcChannel channel("127.0.0.1", static_cast<uint16_t>(port), true);

    Kuser::LoginRequest req1 = MakeRequest("throw");
    auto future1 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req1, std::chrono::milliseconds(1000));
    RpcStatus status1;
    future1.Get(&status1);
    Check(!status1.ok(), "business exception returned error");
    Check(status1.code == RpcErrorCode::kInternalError,
          "business exception maps to INTERNAL_ERROR");

    should_throw.store(false);
    Kuser::LoginRequest req2 = MakeRequest("ok");
    auto future2 = channel.CallMethodAsync<Kuser::LoginResponse>(
        LoginMethod(), &req2, std::chrono::milliseconds(1000));
    RpcStatus status2;
    Kuser::LoginResponse resp2 = future2.Get(&status2);
    Check(status2.ok(), "worker survived business exception");
    Check(resp2.result().errmsg() == "ok", "post-exception response matched");
  });
}

}  // namespace

int main() {
  TestConcurrentBusinessOnOneConnection();
  TestQueueFullReturnsOverloaded();
  TestPerMethodConcurrencyLimit();
  TestTimeoutIsolationAndRecovery();
  TestBusinessExceptionIsolation();
  std::cout << "test_server_concurrency passed" << std::endl;
  return 0;
}
