#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

// Bounded worker thread pool used by the server request dispatcher.
// At most worker_threads tasks execute concurrently and at most
// max_queue_size additional tasks wait in the queue. TrySubmit never blocks;
// when the capacity is exhausted it returns false so the caller can fail fast
// (SERVER_OVERLOADED) instead of growing memory without bound.
class BoundedThreadPool {
 public:
  using Task = std::function<void()>;

  struct Stats {
    size_t worker_threads = 0;
    size_t queue_capacity = 0;
    size_t queue_length = 0;
    size_t active_workers = 0;
    uint64_t accepted = 0;
    uint64_t completed = 0;
    uint64_t rejected = 0;
  };

  BoundedThreadPool(size_t worker_threads, size_t max_queue_size);
  ~BoundedThreadPool();

  BoundedThreadPool(const BoundedThreadPool&) = delete;
  BoundedThreadPool& operator=(const BoundedThreadPool&) = delete;

  bool TrySubmit(Task task);
  void Stop();
  Stats GetStats() const;

 private:
  void WorkerLoop();

  const size_t worker_threads_;
  const size_t max_queue_size_;
  const size_t max_outstanding_;

  mutable std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<Task> queue_;
  std::vector<std::thread> workers_;
  size_t running_tasks_ = 0;
  bool stopping_ = false;

  std::atomic<uint64_t> accepted_{0};
  std::atomic<uint64_t> completed_{0};
  std::atomic<uint64_t> rejected_{0};
};
