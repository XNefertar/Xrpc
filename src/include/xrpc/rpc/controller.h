#ifndef XRPC_RPC_CONTROLLER_H_
#define XRPC_RPC_CONTROLLER_H_

#include <google/protobuf/service.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

// RPC 调用控制器：跟踪 RPC 方法调用状态、错误信息、Deadline 和协作式取消。
class Controller : public google::protobuf::RpcController {
 public:
  using TimePoint = std::chrono::steady_clock::time_point;

  Controller();
  ~Controller() override = default;
  void Reset() override;
  bool Failed() const override;
  std::string ErrorText() const override;
  void SetFailed(const std::string& reason) override;

  void StartCancel() override;
  bool IsCanceled() const override;
  void NotifyOnCancel(google::protobuf::Closure* callback) override;

  // Framework-facing deadline/cancellation helpers.
  void SetDeadline(TimePoint deadline);
  bool HasDeadline() const;
  TimePoint Deadline() const;
  int64_t RemainingMs() const;
  void SetCancelHandler(std::function<void()> handler);

 private:
  std::atomic<bool> m_failed{false};
  std::atomic<bool> m_canceled{false};
  mutable std::mutex m_mutex;
  std::string m_errText;
  bool m_hasDeadline = false;
  TimePoint m_deadline{};
  google::protobuf::Closure* m_cancel_callback = nullptr;
  bool m_cancel_callback_called = false;
  std::function<void()> m_cancel_handler;
  bool m_cancel_handler_called = false;
};

#endif  // XRPC_RPC_CONTROLLER_H_
