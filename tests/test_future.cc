#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

#include "xrpc/rpc/future.h"

namespace {

void Check(bool condition, const char* message) {
  if (!condition) {
    std::cerr << "CHECK FAILED: " << message << std::endl;
    std::abort();
  }
}

}  // namespace

int main() {
  {
    Promise<int> promise;
    Future<int> future = promise.GetFuture();
    Check(future.Valid(), "future valid");
    Check(!future.IsReady(), "future not ready");
    Check(!future.WaitFor(std::chrono::milliseconds(10)), "waitFor timeout");

    std::atomic<int> then_calls{0};
    std::atomic<int> then_value{0};
    future.Then([&](const RpcStatus& status, const int& value) {
      if (status.ok()) then_value.store(value);
      then_calls.fetch_add(1);
    });
    promise.SetValue(42);
    Check(future.IsReady(), "future ready");
    RpcStatus status;
    int value = future.Get(&status);
    Check(status.ok(), "future status ok");
    Check(value == 42, "future value");
    Check(then_calls.load() == 1, "then called once");
    Check(then_value.load() == 42, "then value");

    promise.SetValue(99);
    Check(future.Get(&status) == 42, "second set ignored");
  }

  {
    Promise<int> promise;
    Future<int> future = promise.GetFuture();
    promise.SetError(RpcStatus::Error(RpcErrorCode::kDeadlineExceeded, "late"));
    RpcStatus status;
    int value = future.Get(&status);
    Check(!status.ok(), "error status");
    Check(status.code == RpcErrorCode::kDeadlineExceeded, "error code");
    Check(value == 0, "default value on error");
  }

  {
    Promise<int> promise;
    Future<int> future = promise.GetFuture();
    std::atomic<int> cancel_calls{0};
    future.SetCancelCallback([&] { cancel_calls.fetch_add(1); });
    future.Cancel();
    future.Cancel();
    Check(cancel_calls.load() == 1, "cancel callback once");
  }

  {
    Promise<int> promise;
    Future<int> future = promise.GetFuture();
    std::thread worker([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      promise.SetValue(7);
    });
    Check(future.WaitFor(std::chrono::milliseconds(1000)), "async completion");
    RpcStatus status;
    Check(future.Get(&status) == 7, "async value");
    Check(status.ok(), "async status");
    worker.join();
  }

  std::cout << "test_future passed" << std::endl;
  return 0;
}
