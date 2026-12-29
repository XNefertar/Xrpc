#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <mutex>
#include <thread>

#include "xrpc/rpc/worker_pool.h"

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

void TestBoundedRejectionAndDrain() {
  BoundedThreadPool pool(1, 1);

  std::mutex mutex;
  std::condition_variable cv;
  bool first_started = false;
  bool release_first = false;
  std::atomic<int> ran{0};

  bool first_ok = pool.TrySubmit([&]() {
    {
      std::unique_lock<std::mutex> lock(mutex);
      first_started = true;
      cv.notify_all();
      cv.wait(lock, [&]() { return release_first; });
    }
    ran.fetch_add(1);
  });
  Check(first_ok, "first task accepted");
  {
    std::unique_lock<std::mutex> lock(mutex);
    Check(cv.wait_for(lock, std::chrono::seconds(1),
                      [&]() { return first_started; }),
          "first task started");
  }

  bool second_ok = pool.TrySubmit([&]() { ran.fetch_add(1); });
  Check(second_ok, "second task queued");
  bool third_ok = pool.TrySubmit([&]() { ran.fetch_add(1); });
  Check(!third_ok, "third task rejected when queue full");

  auto stats = pool.GetStats();
  Check(stats.worker_threads == 1, "worker threads");
  Check(stats.queue_capacity == 1, "queue capacity");
  Check(stats.rejected == 1, "rejected metric");
  Check(stats.accepted == 2, "accepted metric");

  {
    std::lock_guard<std::mutex> lock(mutex);
    release_first = true;
  }
  cv.notify_all();

  Check(WaitUntil([&]() { return ran.load() == 2; }, 2000),
        "both tasks completed");
  stats = pool.GetStats();
  Check(stats.completed == 2, "completed metric");
  Check(stats.queue_length == 0, "queue empty");
  Check(stats.active_workers == 0, "no active worker");
}

void TestZeroQueueAllowsWorkerCapacity() {
  BoundedThreadPool pool(2, 0);
  std::mutex mutex;
  std::condition_variable cv;
  bool release = false;
  std::atomic<int> started{0};

  auto task = [&]() {
    {
      std::unique_lock<std::mutex> lock(mutex);
      started.fetch_add(1);
      cv.notify_all();
      cv.wait(lock, [&]() { return release; });
    }
  };
  Check(pool.TrySubmit(task), "task 1 accepted");
  Check(pool.TrySubmit(task), "task 2 accepted");
  Check(WaitUntil([&]() { return started.load() == 2; }, 2000),
        "two workers started");
  Check(!pool.TrySubmit(task), "third task rejected with zero queue");
  {
    std::lock_guard<std::mutex> lock(mutex);
    release = true;
  }
  cv.notify_all();
  Check(WaitUntil([&]() { return pool.GetStats().completed == 2; }, 2000),
        "workers completed");
}

void TestStopRejectsNewTasks() {
  BoundedThreadPool pool(2, 4);
  pool.Stop();
  Check(!pool.TrySubmit([]() {}), "submit after stop rejected");
  auto stats = pool.GetStats();
  Check(stats.rejected == 1, "stop rejection metric");
  pool.Stop();  // idempotent
}

}  // namespace

int main() {
  TestBoundedRejectionAndDrain();
  TestZeroQueueAllowsWorkerCapacity();
  TestStopRejectsNewTasks();
  std::cout << "test_worker_pool passed" << std::endl;
  return 0;
}
