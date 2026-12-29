#ifndef XRPC_RPC_CHANNEL_H_
#define XRPC_RPC_CHANNEL_H_

#include <unistd.h>
#include <google/protobuf/service.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>

#include "xrpc/codec/codec.h"
#include "xrpc/rpc/future.h"
#include "xrpc/rpc/pending_request.h"
#include "xrpc/rpc/status.h"

class RpcChannel;

// Handle for cancelling one in-flight async call.
class RpcCallHandle {
 public:
  RpcCallHandle(uint64_t request_id, std::function<void()> cancel)
      : request_id_(request_id), cancel_(std::move(cancel)) {}

  uint64_t request_id() const { return request_id_; }

  void Cancel() {
    bool expected = false;
    if (cancelled_.compare_exchange_strong(expected, true,
                                           std::memory_order_acq_rel)) {
      if (cancel_) cancel_();
    }
  }

 private:
  uint64_t request_id_;
  std::function<void()> cancel_;
  std::atomic<bool> cancelled_{false};
};

// 客户端 RPC 通道，继承 google::protobuf::RpcChannel。
// 内部使用独立 I/O 线程和非阻塞 socket，支持同一连接多请求并发与
// request_id 匹配；Protobuf 同步 CallMethod 基于异步调用封装。
class RpcChannel : public google::protobuf::RpcChannel {
 public:
  using Clock = std::chrono::steady_clock;

  explicit RpcChannel(bool connectNow, bool useXrpc = false);
  RpcChannel(const std::string& ip, uint16_t port, bool useXrpc = false);
  ~RpcChannel() override;

  void CallMethod(const ::google::protobuf::MethodDescriptor* method,
                  ::google::protobuf::RpcController* controller,
                  const ::google::protobuf::Message* request,
                  ::google::protobuf::Message* response,
                  ::google::protobuf::Closure* done) override;

  // Async RPC call. timeout <= 0 uses rpc_timeout_ms configuration (default 1000ms).
  // controller is optional; if non-null, framework errors are written to it.
  template <typename Response>
  Future<Response> CallMethodAsync(
      const google::protobuf::MethodDescriptor* method,
      const google::protobuf::Message* request,
      std::chrono::milliseconds timeout = std::chrono::milliseconds(0),
      google::protobuf::RpcController* controller = nullptr) {
    static_assert(
        std::is_base_of<google::protobuf::Message, Response>::value,
        "Response must derive from google::protobuf::Message");
    auto promise = std::make_shared<Promise<Response>>();
    Future<Response> future = promise->GetFuture();
    auto callback = [promise](const RpcReply& reply) {
      if (!reply.status.ok()) {
        promise->SetError(reply.status);
        return;
      }
      Response response;
      if (!response.ParseFromString(reply.body)) {
        promise->SetError(RpcStatus::Error(
            RpcErrorCode::kDeserializeFailed, "parse response failed"));
        return;
      }
      promise->SetValue(std::move(response));
    };

    auto handle = StartAsyncCallRaw(method, request, timeout, controller,
                                    std::move(callback));
    if (handle) {
      future.SetRequestId(handle->request_id());
      future.SetCancelCallback([handle]() { handle->Cancel(); });
    }
    return future;
  }

  void CancelRequest(uint64_t request_id);
  bool IsOnIoThread() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;

  std::shared_ptr<RpcCallHandle> StartAsyncCallRaw(
      const google::protobuf::MethodDescriptor* method,
      const google::protobuf::Message* request,
      std::chrono::milliseconds timeout,
      google::protobuf::RpcController* controller,
      RpcReplyCallback callback);
};

#endif  // XRPC_RPC_CHANNEL_H_
