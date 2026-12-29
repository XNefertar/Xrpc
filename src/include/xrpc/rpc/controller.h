#ifndef XRPC_RPC_CONTROLLER_H_
#define XRPC_RPC_CONTROLLER_H_

#include <google/protobuf/service.h>

#include <atomic>
#include <mutex>
#include <string>

// RPC 调用控制器：跟踪 RPC 方法调用状态、错误信息和协作式取消。
class Controller : public google::protobuf::RpcController {
 public:
  Controller();
  ~Controller() override = default;
  void Reset() override;
  bool Failed() const override;
  std::string ErrorText() const override;
  void SetFailed(const std::string& reason) override;

  void StartCancel() override;
  bool IsCanceled() const override;
  void NotifyOnCancel(google::protobuf::Closure* callback) override;

 private:
  std::atomic<bool> m_failed{false};
  std::atomic<bool> m_canceled{false};
  mutable std::mutex m_mutex;
  std::string m_errText;
  google::protobuf::Closure* m_cancel_callback = nullptr;
  bool m_cancel_callback_called = false;
};

#endif  // XRPC_RPC_CONTROLLER_H_
