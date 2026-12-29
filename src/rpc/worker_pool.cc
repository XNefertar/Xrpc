#include "xrpc/rpc/worker_pool.h"

#include <algorithm>
#include <exception>
#include <limits>
#include <utility>

#include "xrpc/common/logger.h"

BoundedThreadPool::BoundedThreadPool(size_t worker_threads,
                                     size_t max_queue_size)
    : worker_threads_(std::max<size_t>(worker_threads, 1)),
      max_queue_size_(max_queue_size),
      max_outstanding_(
          max_queue_size_ > std::numeric_limits<size_t>::max() - worker_threads_
              ? std::numeric_limits<size_t>::max()
              : worker_threads_ + max_queue_size_) {
  workers_.reserve(worker_threads_);
  for (size_t i = 0; i < worker_threads_; ++i) {
    workers_.emplace_back([this]() { WorkerLoop(); });
  }
}

BoundedThreadPool::~BoundedThreadPool() { Stop(); }

bool BoundedThreadPool::TrySubmit(Task task) {
  if (!task) return false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (stopping_) {
      rejected_.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    if (queue_.size() + running_tasks_ >= max_outstanding_) {
      rejected_.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    queue_.push_back(std::move(task));
    accepted_.fetch_add(1, std::memory_order_relaxed);
  }
  cv_.notify_one();
  return true;
}

void BoundedThreadPool::Stop() {
  std::deque<Task> dropped;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (stopping_) return;
    stopping_ = true;
    dropped.swap(queue_);
  }
  cv_.notify_all();
  for (auto& worker : workers_) {
    if (worker.joinable()) worker.join();
  }
  workers_.clear();
  // Tasks dropped here release their captured request contexts after the
  // pool mutex is released.
  dropped.clear();
}

BoundedThreadPool::Stats BoundedThreadPool::GetStats() const {
  Stats stats;
  stats.worker_threads = worker_threads_;
  stats.queue_capacity = max_queue_size_;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stats.queue_length = queue_.size();
    stats.active_workers = running_tasks_;
  }
  stats.accepted = accepted_.load(std::memory_order_relaxed);
  stats.completed = completed_.load(std::memory_order_relaxed);
  stats.rejected = rejected_.load(std::memory_order_relaxed);
  return stats;
}

void BoundedThreadPool::WorkerLoop() {
  while (true) {
    Task task;
    {
      std::unique_lock<std::mutex> lock(mutex_);
      cv_.wait(lock, [this]() { return stopping_ || !queue_.empty(); });
      if (stopping_ && queue_.empty()) return;
      task = std::move(queue_.front());
      queue_.pop_front();
      ++running_tasks_;
    }
    try {
      task();
    } catch (const std::exception& e) {
      LOG(ERROR) << "worker task exception: " << e.what();
    } catch (...) {
      LOG(ERROR) << "worker task unknown exception";
    }
    task = nullptr;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      --running_tasks_;
    }
    completed_.fetch_add(1, std::memory_order_relaxed);
  }
}
