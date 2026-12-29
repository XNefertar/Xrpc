#include "xrpc/rpc/controller.h"

Controller::Controller() = default;

void Controller::Reset() {
  m_failed.store(false, std::memory_order_release);
  m_canceled.store(false, std::memory_order_release);
  std::lock_guard<std::mutex> lock(m_mutex);
  m_errText.clear();
  m_hasDeadline = false;
  m_deadline = TimePoint{};
  m_cancel_callback = nullptr;
  m_cancel_callback_called = false;
  m_cancel_handler = nullptr;
  m_cancel_handler_called = false;
}

bool Controller::Failed() const {
  return m_failed.load(std::memory_order_acquire);
}

std::string Controller::ErrorText() const {
  std::lock_guard<std::mutex> lock(m_mutex);
  return m_errText;
}

void Controller::SetFailed(const std::string& reason) {
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_errText = reason;
  }
  m_failed.store(true, std::memory_order_release);
}

void Controller::StartCancel() {
  m_canceled.store(true, std::memory_order_release);
  google::protobuf::Closure* callback = nullptr;
  std::function<void()> handler;
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (!m_cancel_callback_called && m_cancel_callback != nullptr) {
      callback = m_cancel_callback;
      m_cancel_callback_called = true;
    }
    if (!m_cancel_handler_called && m_cancel_handler) {
      handler = m_cancel_handler;
      m_cancel_handler_called = true;
    }
  }
  if (handler) handler();
  if (callback != nullptr) callback->Run();
}

bool Controller::IsCanceled() const {
  return m_canceled.load(std::memory_order_acquire);
}

void Controller::NotifyOnCancel(google::protobuf::Closure* callback) {
  if (callback == nullptr) return;
  bool run_now = false;
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_canceled.load(std::memory_order_acquire) ||
        m_cancel_callback_called) {
      run_now = true;
    } else {
      m_cancel_callback = callback;
    }
  }
  if (run_now) callback->Run();
}

void Controller::SetDeadline(TimePoint deadline) {
  std::lock_guard<std::mutex> lock(m_mutex);
  m_deadline = deadline;
  m_hasDeadline = true;
}

bool Controller::HasDeadline() const {
  std::lock_guard<std::mutex> lock(m_mutex);
  return m_hasDeadline;
}

Controller::TimePoint Controller::Deadline() const {
  std::lock_guard<std::mutex> lock(m_mutex);
  return m_deadline;
}

int64_t Controller::RemainingMs() const {
  std::lock_guard<std::mutex> lock(m_mutex);
  if (!m_hasDeadline) return -1;
  auto now = std::chrono::steady_clock::now();
  if (now >= m_deadline) return 0;
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             m_deadline - now)
      .count();
}

void Controller::SetCancelHandler(std::function<void()> handler) {
  bool invoke_now = false;
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_canceled.load(std::memory_order_acquire)) {
      if (handler) invoke_now = true;
    } else {
      m_cancel_handler = std::move(handler);
      m_cancel_handler_called = false;
    }
  }
  if (invoke_now) handler();
}
