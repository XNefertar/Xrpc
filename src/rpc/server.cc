#include "xrpc/rpc/server.h"

#include <boost/any.hpp>
#include <google/protobuf/message.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <deque>
#include <exception>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "xrpc/codec/codec_factory.h"
#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/codec/xrpc_codec.h"
#include "xrpc/common/application.h"
#include "xrpc/common/logger.h"
#include "xrpc/registry/zookeeper_client.h"
#include "xrpc/rpc/controller.h"
#include "xrpc/rpc/error_code.h"

namespace {

enum class ProtocolState { kUnknown, kLegacy, kXRpc, kClosed };

struct ConnectionContext {
  ProtocolState state = ProtocolState::kUnknown;
  std::unique_ptr<ServerCodec> codec;
  std::string conn_name;
  bool closed = false;
};

struct MuduoConnection : public Connection {
  muduo::net::TcpConnectionPtr muduo_conn;
  explicit MuduoConnection(muduo::net::TcpConnectionPtr c)
      : muduo_conn(std::move(c)) {}
};

std::shared_ptr<ConnectionContext> GetConnectionContext(
    const muduo::net::TcpConnectionPtr& conn) {
  auto* ptr = boost::any_cast<std::shared_ptr<ConnectionContext>>(
      &conn->getContext());
  if (ptr == nullptr) return nullptr;
  return *ptr;
}

class ServerCallContext;
class CompletionClosure;

class PendingRegistry {
 public:
  uint64_t Add(const std::shared_ptr<ServerCallContext>& ctx,
               const std::shared_ptr<CompletionClosure>& closure);
  void OnCompleted(uint64_t key);
  void CancelConnection(const std::string& conn_name);
  void Shutdown();

 private:
  struct Entry {
    std::shared_ptr<ServerCallContext> ctx;
    std::shared_ptr<CompletionClosure> closure;
  };
  void RetireLocked(const std::shared_ptr<CompletionClosure>& closure);

  std::mutex mutex_;
  uint64_t next_key_ = 1;
  std::unordered_map<uint64_t, Entry> pending_;
  std::deque<std::shared_ptr<CompletionClosure>> retired_;
  static constexpr size_t kRetiredLimit = 2048;
};

class CompletionClosure : public google::protobuf::Closure {
 public:
  explicit CompletionClosure(std::weak_ptr<ServerCallContext> ctx)
      : ctx_(std::move(ctx)) {}
  void Run() override;

 private:
  std::weak_ptr<ServerCallContext> ctx_;
};

class ServerCallContext : public std::enable_shared_from_this<ServerCallContext> {
 public:
  ServerCallContext(std::unique_ptr<google::protobuf::Message> request,
                    std::unique_ptr<google::protobuf::Message> response,
                    const ProtocolMessage& request_meta,
                    const muduo::net::TcpConnectionPtr& conn,
                    std::shared_ptr<PendingRegistry> registry, bool oneway)
      : request_(std::move(request)),
        response_(std::move(response)),
        request_meta_(request_meta),
        conn_weak_(conn),
        conn_name_(conn ? conn->name() : std::string()),
        registry_(std::move(registry)),
        oneway_(oneway) {
    if (request_meta_.timeout > 0) {
      auto deadline = std::chrono::steady_clock::now() +
                      std::chrono::milliseconds(request_meta_.timeout);
      controller_.SetDeadline(deadline);
    }
  }

  google::protobuf::Message* request() { return request_.get(); }
  google::protobuf::Message* response() { return response_.get(); }
  Controller* controller() { return &controller_; }
  const std::string& conn_name() const { return conn_name_; }

  void SetPending(uint64_t key) { key_ = key; }

  void Complete();
  void CompleteWithError(RpcErrorCode code, const std::string& message);
  void OnConnectionClosed();
  void OnDeadlineExceeded();

 private:
  void PostFinish();
  void FinishOnLoop();

  std::unique_ptr<google::protobuf::Message> request_;
  std::unique_ptr<google::protobuf::Message> response_;
  ProtocolMessage request_meta_;
  std::weak_ptr<muduo::net::TcpConnection> conn_weak_;
  std::string conn_name_;
  std::shared_ptr<PendingRegistry> registry_;
  uint64_t key_ = 0;
  bool oneway_ = false;
  std::atomic<bool> completed_{false};
  std::atomic<bool> business_finished_{false};
  std::atomic<bool> connection_closed_{false};
  std::atomic<int32_t> error_code_{0};
  std::mutex error_mutex_;
  std::string error_message_;
  Controller controller_;
};

void CompletionClosure::Run() {
  auto ctx = ctx_.lock();
  if (!ctx) return;
  ctx->Complete();
}

uint64_t PendingRegistry::Add(
    const std::shared_ptr<ServerCallContext>& ctx,
    const std::shared_ptr<CompletionClosure>& closure) {
  std::lock_guard<std::mutex> lock(mutex_);
  uint64_t key = next_key_++;
  if (key == 0) key = next_key_++;  // avoid 0 as a valid key
  pending_.emplace(key, Entry{ctx, closure});
  return key;
}

void PendingRegistry::RetireLocked(
    const std::shared_ptr<CompletionClosure>& closure) {
  if (!closure) return;
  retired_.push_back(closure);
  while (retired_.size() > kRetiredLimit) {
    retired_.pop_front();
  }
}

void PendingRegistry::OnCompleted(uint64_t key) {
  std::shared_ptr<CompletionClosure> closure;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pending_.find(key);
    if (it == pending_.end()) return;
    closure = std::move(it->second.closure);
    pending_.erase(it);
    RetireLocked(closure);
  }
}

void PendingRegistry::CancelConnection(const std::string& conn_name) {
  std::vector<std::shared_ptr<ServerCallContext>> closed;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& item : pending_) {
      if (item.second.ctx && item.second.ctx->conn_name() == conn_name) {
        closed.push_back(item.second.ctx);
      }
    }
  }
  // Keep the context alive until the business completion callback runs:
  // an asynchronous business method may still hold request/response pointers.
  // The callback will observe connection_closed and retire the context safely.
  for (auto& ctx : closed) {
    ctx->OnConnectionClosed();
  }
}

void PendingRegistry::Shutdown() {
  std::vector<std::shared_ptr<ServerCallContext>> cancelled;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& item : pending_) {
      cancelled.push_back(item.second.ctx);
      RetireLocked(item.second.closure);
    }
    pending_.clear();
  }
  for (auto& ctx : cancelled) {
    ctx->OnConnectionClosed();
  }
}

void ServerCallContext::Complete() {
  business_finished_.store(true, std::memory_order_release);
  if (completed_.exchange(true, std::memory_order_acq_rel)) {
    if (registry_) registry_->OnCompleted(key_);
    return;
  }
  PostFinish();
}

void ServerCallContext::CompleteWithError(RpcErrorCode code,
                                          const std::string& message) {
  business_finished_.store(true, std::memory_order_release);
  if (completed_.exchange(true, std::memory_order_acq_rel)) {
    if (registry_) registry_->OnCompleted(key_);
    return;
  }
  error_code_.store(static_cast<int32_t>(code), std::memory_order_release);
  {
    std::lock_guard<std::mutex> lock(error_mutex_);
    error_message_ = message;
  }
  PostFinish();
}

void ServerCallContext::OnConnectionClosed() {
  connection_closed_.store(true, std::memory_order_release);
}

void ServerCallContext::OnDeadlineExceeded() {
  if (completed_.exchange(true, std::memory_order_acq_rel)) return;
  // Timeout may fire while asynchronous business code still owns request/
  // response pointers. Send the deadline response but keep the context alive
  // until business calls done (or server shutdown) to avoid use-after-free.
  controller_.StartCancel();
  error_code_.store(static_cast<int32_t>(RpcErrorCode::kDeadlineExceeded),
                    std::memory_order_release);
  {
    std::lock_guard<std::mutex> lock(error_mutex_);
    error_message_ = "server execution deadline exceeded";
  }
  PostFinish();
}

void ServerCallContext::PostFinish() {
  if (connection_closed_.load(std::memory_order_acquire)) {
    if (business_finished_.load(std::memory_order_acquire) && registry_) {
      registry_->OnCompleted(key_);
    }
    return;
  }
  auto conn = conn_weak_.lock();
  if (!conn || !conn->connected()) {
    if (business_finished_.load(std::memory_order_acquire) && registry_) {
      registry_->OnCompleted(key_);
    }
    return;
  }
  auto self = shared_from_this();
  conn->getLoop()->runInLoop([self]() { self->FinishOnLoop(); });
}

void ServerCallContext::FinishOnLoop() {
  auto finish = [&]() {
    if (business_finished_.load(std::memory_order_acquire) && registry_) {
      registry_->OnCompleted(key_);
    }
  };

  auto conn = conn_weak_.lock();
  if (!conn || !conn->connected() ||
      connection_closed_.load(std::memory_order_acquire)) {
    finish();
    return;
  }
  auto conn_ctx = GetConnectionContext(conn);
  if (!conn_ctx || !conn_ctx->codec || conn_ctx->state == ProtocolState::kClosed) {
    finish();
    return;
  }

  if (oneway_) {
    finish();
    return;
  }

  int32_t ret_code = error_code_.load(std::memory_order_acquire);
  std::string error_message;
  {
    std::lock_guard<std::mutex> lock(error_mutex_);
    error_message = error_message_;
  }
  if (ret_code == 0 && controller_.Failed()) {
    ret_code = static_cast<int32_t>(RpcErrorCode::kInternalError);
    error_message = controller_.ErrorText();
  }

  ProtocolMessage resp;
  resp.version = request_meta_.version;
  resp.request_id = request_meta_.request_id;
  resp.stream_id = request_meta_.stream_id;
  resp.trans_info = request_meta_.trans_info;
  resp.content_type = request_meta_.content_type;
  resp.content_encoding = request_meta_.content_encoding;
  resp.message_type = MessageType::kResponse;
  resp.ret_code = ret_code;
  resp.error_msg = error_message;

  if (ret_code == 0) {
    if (!response_ || !response_->SerializeToString(&resp.body)) {
      ret_code = static_cast<int32_t>(RpcErrorCode::kSerializeFailed);
      resp.ret_code = ret_code;
      resp.error_msg = "serialize response failed";
      resp.body.clear();
    }
  }

  if (request_meta_.version == ProtocolVersion::kLegacy && ret_code != 0) {
    // Legacy 响应没有框架错误字段，关闭连接使客户端明确感知失败。
    LOG(ERROR) << "Legacy request failed, closing connection: "
               << error_message;
    conn->shutdown();
    finish();
    return;
  }

  NoncontiguousBuffer out;
  auto adapter = std::make_shared<MuduoConnection>(conn);
  int ret = conn_ctx->codec->ZeroCopyEncode(adapter, resp, out);
  if (ret != xrpc::kCodecOk) {
    LOG(ERROR) << "encode response error: " << ret;
    conn->shutdown();
    finish();
    return;
  }
  std::string wire = out.ToString();
  if (!wire.empty()) conn->send(wire);
  finish();
}

void SendFrameworkError(const muduo::net::TcpConnectionPtr& conn,
                        const std::shared_ptr<ConnectionContext>& conn_ctx,
                        const ProtocolMessage& request_meta, RpcErrorCode code,
                        const std::string& error_message) {
  if (!conn || !conn->connected() || !conn_ctx || !conn_ctx->codec) return;
  if (request_meta.IsOneway()) {
    LOG(ERROR) << "Oneway request error " << RpcErrorCodeName(code) << ": "
               << error_message;
    return;
  }
  if (request_meta.version == ProtocolVersion::kLegacy) {
    LOG(ERROR) << "Legacy request error " << RpcErrorCodeName(code) << ": "
               << error_message << ", closing connection";
    conn->shutdown();
    return;
  }
  ProtocolMessage resp;
  resp.version = request_meta.version;
  resp.request_id = request_meta.request_id;
  resp.stream_id = request_meta.stream_id;
  resp.trans_info = request_meta.trans_info;
  resp.content_type = request_meta.content_type;
  resp.content_encoding = request_meta.content_encoding;
  resp.message_type = MessageType::kResponse;
  resp.ret_code = static_cast<int32_t>(code);
  resp.error_msg = error_message;
  NoncontiguousBuffer out;
  auto adapter = std::make_shared<MuduoConnection>(conn);
  int ret = conn_ctx->codec->ZeroCopyEncode(adapter, resp, out);
  if (ret != xrpc::kCodecOk) {
    LOG(ERROR) << "encode error response failed: " << ret;
    conn->shutdown();
    return;
  }
  conn->send(out.ToString());
}

}  // namespace

struct RpcServer::Impl {
  std::shared_ptr<PendingRegistry> registry = std::make_shared<PendingRegistry>();
};

RpcServer::RpcServer() : impl_(std::make_unique<Impl>()) {}

void RpcServer::NotifyService(google::protobuf::Service* service) {
  if (service == nullptr) return;
  ServiceInfo service_info;
  const google::protobuf::ServiceDescriptor* psd = service->GetDescriptor();
  std::string service_name = psd->name();
  int method_count = psd->method_count();

  std::cout << "service_name=" << service_name << std::endl;
  for (int i = 0; i < method_count; ++i) {
    const google::protobuf::MethodDescriptor* pmd = psd->method(i);
    std::string method_name = pmd->name();
    std::cout << "method_name=" << method_name << std::endl;
    service_info.method_map.emplace(method_name, pmd);
  }
  service_info.service = service;
  service_map.emplace(service_name, service_info);
}

void RpcServer::Run() {
  std::string ip =
      Application::GetInstance().GetConfig().Load("rpcserverip");
  int port = atoi(
      Application::GetInstance().GetConfig().Load("rpcserverport").c_str());

  muduo::net::InetAddress address(ip, port);
  auto server = std::make_shared<muduo::net::TcpServer>(
      &event_loop, address, "RpcServer");

  server->setConnectionCallback(
      std::bind(&RpcServer::OnConnection, this, std::placeholders::_1));
  server->setMessageCallback(
      std::bind(&RpcServer::OnMessage, this, std::placeholders::_1,
                std::placeholders::_2, std::placeholders::_3));
  server->setThreadNum(4);

  // 先监听端口，再注册到 ZK，避免注册瞬间流量指向尚未监听的进程。
  server->start();

  ZookeeperClient zkclient;
  if (zkclient.Start()) {
    for (auto& sp : service_map) {
      std::string service_path = "/" + sp.first;
      if (!zkclient.Create(service_path.c_str(), nullptr, 0)) {
        LOG(ERROR) << "register service failed: " << service_path;
        continue;
      }
      for (auto& mp : sp.second.method_map) {
        std::string method_path = service_path + "/" + mp.first;
        char method_path_data[128] = {0};
        snprintf(method_path_data, sizeof(method_path_data), "%s:%d",
                 ip.c_str(), port);
        if (!zkclient.Create(method_path.c_str(), nullptr, 0)) {
          LOG(ERROR) << "register method failed: " << method_path;
          continue;
        }
        std::string route_path = method_path + "/" + method_path_data;
        if (!zkclient.Create(route_path.c_str(), method_path_data,
                             static_cast<int>(strlen(method_path_data)),
                             ZOO_EPHEMERAL)) {
          LOG(ERROR) << "register route failed: " << route_path;
        }
      }
    }
  } else {
    LOG(ERROR) << "ZooKeeper unavailable, RpcServer continues without registration";
  }

  std::cout << "RpcServer start service at ip:" << ip << " port:" << port
            << std::endl;
  event_loop.loop();
}

void RpcServer::OnConnection(const muduo::net::TcpConnectionPtr& conn) {
  if (conn->connected()) {
    auto ctx = GetConnectionContext(conn);
    if (!ctx) {
      ctx = std::make_shared<ConnectionContext>();
      ctx->conn_name = conn->name();
      conn->setContext(ctx);
    }
    conn->setTcpNoDelay(true);
    return;
  }

  if (impl_ && impl_->registry) {
    impl_->registry->CancelConnection(conn->name());
  }
  auto ctx = GetConnectionContext(conn);
  if (ctx) {
    ctx->closed = true;
    ctx->state = ProtocolState::kClosed;
    ctx->codec.reset();
  }
  conn->setContext(std::shared_ptr<ConnectionContext>());
  conn->shutdown();
}

void RpcServer::OnMessage(const muduo::net::TcpConnectionPtr& conn,
                          muduo::net::Buffer* buffer,
                          muduo::Timestamp /*receive_time*/) {
  if (!conn || !conn->connected() || buffer == nullptr) return;
  if (buffer->readableBytes() == 0) return;

  auto conn_ctx = GetConnectionContext(conn);
  if (!conn_ctx) {
    conn_ctx = std::make_shared<ConnectionContext>();
    conn_ctx->conn_name = conn->name();
    conn->setContext(conn_ctx);
  }
  if (conn_ctx->closed) return;

  NoncontiguousBuffer nbuf(buffer->peek(), buffer->readableBytes());

  if (conn_ctx->state == ProtocolState::kUnknown) {
    ProtocolDetection detection = CodecFactory::DetectProtocol(nbuf);
    if (detection == ProtocolDetection::kNeedMore) {
      return;  // 首包不足以判断协议，等待更多数据，不错误回退 Legacy
    }
    if (detection == ProtocolDetection::kInvalid) {
      LOG(ERROR) << "Invalid protocol magic, closing connection";
      conn->shutdown();
      return;
    }
    if (detection == ProtocolDetection::kXRpc) {
      conn_ctx->state = ProtocolState::kXRpc;
      conn_ctx->codec = CodecFactory::CreateServerCodec(true);
    } else {
      conn_ctx->state = ProtocolState::kLegacy;
      conn_ctx->codec = CodecFactory::CreateServerCodec(false);
    }
    if (!conn_ctx->codec) {
      conn->shutdown();
      return;
    }
  }

  auto conn_adapter = std::make_shared<MuduoConnection>(conn);
  while (nbuf.ReadableBytes() > 0) {
    std::any metadata;
    int frame_size =
        conn_ctx->codec->CheckAndPick(conn_adapter, nbuf, metadata);
    if (frame_size == 0) {
      break;  // 半包，等待更多数据
    }
    if (frame_size < 0) {
      LOG(ERROR) << "Invalid frame detected, code=" << frame_size
                 << ", closing connection";
      conn->shutdown();
      return;
    }

    ProtocolMessage msg;
    int decode_ret =
        conn_ctx->codec->ZeroCopyDecode(conn_adapter, nbuf, msg);
    if (decode_ret != xrpc::kCodecOk) {
      LOG(ERROR) << "Decode failed: " << decode_ret;
      conn->shutdown();
      return;
    }
    if (static_cast<size_t>(frame_size) > buffer->readableBytes()) {
      LOG(ERROR) << "Invalid frame size larger than input buffer";
      conn->shutdown();
      return;
    }
    buffer->retrieve(static_cast<size_t>(frame_size));

    const std::string& service_name = msg.service_name;
    const std::string& method_name = msg.method_name;

    auto it = service_map.find(service_name);
    if (it == service_map.end()) {
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kServiceNotFound,
                         "service not found: " + service_name);
      continue;
    }
    auto mit = it->second.method_map.find(method_name);
    if (mit == it->second.method_map.end()) {
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kMethodNotFound,
                         "method not found: " + method_name);
      continue;
    }

    google::protobuf::Service* service = it->second.service;
    const google::protobuf::MethodDescriptor* method = mit->second;

    std::unique_ptr<google::protobuf::Message> request(
        service->GetRequestPrototype(method).New());
    if (!request || !request->ParseFromString(msg.body)) {
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kDeserializeFailed,
                         "request deserialize failed");
      continue;
    }

    std::unique_ptr<google::protobuf::Message> response(
        service->GetResponsePrototype(method).New());
    if (!response) {
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kInternalError,
                         "response prototype is null");
      continue;
    }

    auto call_ctx = std::make_shared<ServerCallContext>(
        std::move(request), std::move(response), msg, conn, impl_->registry,
        msg.IsOneway());
    auto closure = std::make_shared<CompletionClosure>(call_ctx);
    uint64_t key = impl_->registry->Add(call_ctx, closure);
    call_ctx->SetPending(key);

    if (msg.timeout > 0) {
      std::weak_ptr<ServerCallContext> weak_ctx = call_ctx;
      conn->getLoop()->runAfter(msg.timeout / 1000.0, [weak_ctx]() {
        if (auto ctx = weak_ctx.lock()) ctx->OnDeadlineExceeded();
      });
    }

    try {
      service->CallMethod(method, call_ctx->controller(), call_ctx->request(),
                          call_ctx->response(), closure.get());
    } catch (const std::exception& e) {
      call_ctx->CompleteWithError(RpcErrorCode::kInternalError, e.what());
    } catch (...) {
      call_ctx->CompleteWithError(RpcErrorCode::kInternalError,
                                  "unknown business exception");
    }
  }
}

RpcServer::~RpcServer() {
  std::cout << "~RpcServer()" << std::endl;
  event_loop.quit();
  if (impl_ && impl_->registry) {
    impl_->registry->Shutdown();
  }
}
