#include "xrpc/rpc/controller.h"

Controller::Controller() = default;

void Controller::Reset() {
  m_failed.store(false, std::memory_order_release);
  m_canceled.store(false, std::memory_order_release);
  std::lock_guard<std::mutex> lock(m_mutex);
  m_errText.clear();
  m_cancel_callback = nullptr;
  m_cancel_callback_called = false;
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
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (!m_cancel_callback_called && m_cancel_callback != nullptr) {
      callback = m_cancel_callback;
      m_cancel_callback_called = true;
    }
  }
  if (callback != nullptr) {
    callback->Run();
  }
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
  if (run_now) {
    callback->Run();
  }
}
