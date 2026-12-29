#include "xrpc/rpc/server.h"

#include <boost/any.hpp>
#include <google/protobuf/message.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <deque>
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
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
#include "xrpc/rpc/worker_pool.h"

namespace {

enum class ProtocolState { kUnknown, kLegacy, kXRpc, kClosed };

struct MethodLimit {
  explicit MethodLimit(size_t limit) : max_inflight(limit) {}
  const size_t max_inflight;
  std::atomic<size_t> inflight{0};
};

struct ServerMetricsState {
  std::atomic<uint64_t> submitted{0};
  std::atomic<uint64_t> completed{0};
  std::atomic<uint64_t> inflight{0};
  std::atomic<uint64_t> rejected_overloaded{0};
  std::atomic<uint64_t> timed_out{0};
  std::atomic<uint64_t> queue_wait_ns{0};
  std::atomic<uint64_t> queue_wait_count{0};
  std::atomic<uint64_t> execution_ns{0};
  std::atomic<uint64_t> execution_count{0};
};

struct AdmissionToken {
  std::shared_ptr<ServerMetricsState> stats;
  std::shared_ptr<MethodLimit> method_limit;
  std::atomic<bool> released{false};

  void Release() {
    bool expected = false;
    if (!released.compare_exchange_strong(expected, true,
                                           std::memory_order_acq_rel)) {
      return;
    }
    if (method_limit) {
      method_limit->inflight.fetch_sub(1, std::memory_order_relaxed);
    }
    if (stats) {
      stats->inflight.fetch_sub(1, std::memory_order_relaxed);
      stats->completed.fetch_add(1, std::memory_order_relaxed);
    }
  }

  void RecordTimeout() {
    if (stats) stats->timed_out.fetch_add(1, std::memory_order_relaxed);
  }

  ~AdmissionToken() { Release(); }
};

template <typename AtomicT, typename LimitT>
bool TryIncrementWithLimit(AtomicT& value, LimitT limit) {
  auto current = value.load(std::memory_order_acquire);
  while (static_cast<LimitT>(current) < limit) {
    if (value.compare_exchange_weak(current, current + 1,
                                    std::memory_order_acq_rel,
                                    std::memory_order_acquire)) {
      return true;
    }
  }
  return false;
}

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
                    ProtocolMessage request_meta,
                    const muduo::net::TcpConnectionPtr& conn,
                    std::shared_ptr<PendingRegistry> registry, bool oneway,
                    std::shared_ptr<AdmissionToken> admission,
                    std::chrono::steady_clock::time_point queued_at)
      : request_(std::move(request)),
        response_(std::move(response)),
        request_meta_(std::move(request_meta)),
        conn_weak_(conn),
        conn_name_(conn ? conn->name() : std::string()),
        registry_(std::move(registry)),
        oneway_(oneway),
        admission_(std::move(admission)),
        queued_at_(queued_at) {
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
  std::chrono::steady_clock::time_point queued_at() const { return queued_at_; }

  bool ParseRequest() {
    bool ok = request_ &&
              request_->ParseFromString(request_meta_.body);
    request_meta_.body.clear();
    return ok;
  }

  bool IsConnectionClosed() const {
    return connection_closed_.load(std::memory_order_acquire);
  }

  bool IsCompleted() const {
    return completed_.load(std::memory_order_acquire);
  }

  void SetPending(uint64_t key) { key_ = key; }

  void Complete();
  void CompleteWithError(RpcErrorCode code, const std::string& message);
  void OnConnectionClosed();
  void OnDeadlineExceeded();

 private:
  void PostFinish();
  void PostCleanup();
  void FinishOnLoop(bool allow_send);
  void ReleaseAdmission();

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
  std::atomic<bool> response_sent_{false};
  std::atomic<int32_t> error_code_{0};
  std::mutex error_mutex_;
  std::string error_message_;
  Controller controller_;
  std::shared_ptr<AdmissionToken> admission_;
  std::chrono::steady_clock::time_point queued_at_;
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

void ServerCallContext::ReleaseAdmission() {
  if (admission_) admission_->Release();
}

void ServerCallContext::Complete() {
  business_finished_.store(true, std::memory_order_release);
  ReleaseAdmission();
  if (completed_.exchange(true, std::memory_order_acq_rel)) {
    PostCleanup();
    return;
  }
  PostFinish();
}

void ServerCallContext::CompleteWithError(RpcErrorCode code,
                                          const std::string& message) {
  business_finished_.store(true, std::memory_order_release);
  if (completed_.exchange(true, std::memory_order_acq_rel)) {
    ReleaseAdmission();
    PostCleanup();
    return;
  }
  error_code_.store(static_cast<int32_t>(code), std::memory_order_release);
  {
    std::lock_guard<std::mutex> lock(error_mutex_);
    error_message_ = message;
  }
  ReleaseAdmission();
  PostFinish();
}

void ServerCallContext::OnConnectionClosed() {
  connection_closed_.store(true, std::memory_order_release);
}

void ServerCallContext::OnDeadlineExceeded() {
  if (completed_.exchange(true, std::memory_order_acq_rel)) return;
  if (admission_) admission_->RecordTimeout();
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
  ReleaseAdmission();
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
  conn->getLoop()->runInLoop([self]() { self->FinishOnLoop(true); });
}

void ServerCallContext::PostCleanup() {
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
  conn->getLoop()->runInLoop([self]() { self->FinishOnLoop(false); });
}

void ServerCallContext::FinishOnLoop(bool allow_send) {
  auto finish = [&]() {
    if (business_finished_.load(std::memory_order_acquire) && registry_) {
      registry_->OnCompleted(key_);
    }
  };
  if (!allow_send) {
    finish();
    return;
  }
  if (response_sent_.exchange(true, std::memory_order_acq_rel)) {
    finish();
    return;
  }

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
  explicit Impl(const RpcServerOptions& opts)
      : options(opts),
        stats(std::make_shared<ServerMetricsState>()),
        registry(std::make_shared<PendingRegistry>()) {}

  RpcServerOptions options;
  mutable std::mutex options_mutex;
  std::shared_ptr<ServerMetricsState> stats;
  std::shared_ptr<PendingRegistry> registry;
  std::shared_ptr<BoundedThreadPool> pool;
  std::shared_ptr<muduo::net::TcpServer> tcp_server;
  std::unique_ptr<ZookeeperClient> zkclient;
  std::atomic<bool> started{false};

  mutable std::mutex limits_mutex;
  std::unordered_map<std::string, std::shared_ptr<MethodLimit>> method_limits;

  void BuildMethodLimits() {
    std::unordered_map<std::string, size_t> configured;
    {
      std::lock_guard<std::mutex> lock(options_mutex);
      configured = options.method_max_concurrency;
    }
    std::unordered_map<std::string, std::shared_ptr<MethodLimit>> limits;
    for (const auto& item : configured) {
      if (item.second > 0) {
        limits.emplace(item.first, std::make_shared<MethodLimit>(item.second));
      }
    }
    {
      std::lock_guard<std::mutex> lock(limits_mutex);
      method_limits.swap(limits);
    }
  }

  std::shared_ptr<AdmissionToken> TryAdmit(const std::string& service_name,
                                           const std::string& method_name) {
    size_t global_limit = 0;
    {
      std::lock_guard<std::mutex> lock(options_mutex);
      global_limit = options.max_inflight_requests;
    }
    if (global_limit > 0) {
      if (!TryIncrementWithLimit(stats->inflight,
                                 static_cast<uint64_t>(global_limit))) {
        return nullptr;
      }
    } else {
      stats->inflight.fetch_add(1, std::memory_order_relaxed);
    }

    std::shared_ptr<MethodLimit> method_limit;
    {
      std::lock_guard<std::mutex> lock(limits_mutex);
      auto it = method_limits.find(service_name + "/" + method_name);
      if (it != method_limits.end()) method_limit = it->second;
    }
    if (method_limit &&
        !TryIncrementWithLimit(method_limit->inflight,
                               method_limit->max_inflight)) {
      stats->inflight.fetch_sub(1, std::memory_order_relaxed);
      return nullptr;
    }

    stats->submitted.fetch_add(1, std::memory_order_relaxed);
    auto token = std::make_shared<AdmissionToken>();
    token->stats = stats;
    token->method_limit = method_limit;
    return token;
  }
};

RpcServer::RpcServer() : RpcServer(RpcServerOptions()) {}

RpcServer::RpcServer(const RpcServerOptions& options)
    : impl_(std::make_unique<Impl>(options)) {}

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

void RpcServer::SetWorkerOptions(size_t worker_threads,
                                 size_t max_queue_size) {
  if (!impl_) return;
  std::lock_guard<std::mutex> lock(impl_->options_mutex);
  impl_->options.worker_threads = worker_threads;
  impl_->options.max_queue_size = max_queue_size;
}

void RpcServer::SetMaxInflightRequests(size_t max_inflight_requests) {
  if (!impl_) return;
  std::lock_guard<std::mutex> lock(impl_->options_mutex);
  impl_->options.max_inflight_requests = max_inflight_requests;
}

void RpcServer::SetMethodMaxConcurrency(const std::string& service_name,
                                        const std::string& method_name,
                                        size_t max_inflight) {
  if (!impl_) return;
  std::string key = service_name + "/" + method_name;
  {
    std::lock_guard<std::mutex> lock(impl_->options_mutex);
    if (max_inflight == 0) {
      impl_->options.method_max_concurrency.erase(key);
    } else {
      impl_->options.method_max_concurrency[key] = max_inflight;
    }
  }
  if (impl_->started.load(std::memory_order_acquire)) {
    std::lock_guard<std::mutex> lock(impl_->limits_mutex);
    if (max_inflight == 0) {
      impl_->method_limits.erase(key);
    } else {
      impl_->method_limits[key] = std::make_shared<MethodLimit>(max_inflight);
    }
  }
}

RpcServerMetrics RpcServer::GetMetrics() const {
  RpcServerMetrics metrics;
  if (!impl_) return metrics;

  {
    std::lock_guard<std::mutex> lock(impl_->options_mutex);
    metrics.worker_threads = impl_->options.worker_threads;
    metrics.max_queue_size = impl_->options.max_queue_size;
  }
  if (impl_->pool) {
    auto stats = impl_->pool->GetStats();
    metrics.worker_threads = stats.worker_threads;
    metrics.max_queue_size = stats.queue_capacity;
    metrics.queue_length = stats.queue_length;
    metrics.active_workers = stats.active_workers;
  }
  if (impl_->stats) {
    metrics.submitted_requests =
        impl_->stats->submitted.load(std::memory_order_relaxed);
    metrics.completed_requests =
        impl_->stats->completed.load(std::memory_order_relaxed);
    metrics.inflight_requests =
        impl_->stats->inflight.load(std::memory_order_relaxed);
    metrics.rejected_overloaded =
        impl_->stats->rejected_overloaded.load(std::memory_order_relaxed);
    metrics.timed_out_requests =
        impl_->stats->timed_out.load(std::memory_order_relaxed);
    uint64_t queue_count =
        impl_->stats->queue_wait_count.load(std::memory_order_relaxed);
    if (queue_count > 0) {
      metrics.avg_queue_wait_ms =
          static_cast<double>(
              impl_->stats->queue_wait_ns.load(std::memory_order_relaxed)) /
          static_cast<double>(queue_count) / 1.0e6;
    }
    uint64_t exec_count =
        impl_->stats->execution_count.load(std::memory_order_relaxed);
    if (exec_count > 0) {
      metrics.avg_execution_ms =
          static_cast<double>(
              impl_->stats->execution_ns.load(std::memory_order_relaxed)) /
          static_cast<double>(exec_count) / 1.0e6;
    }
  }
  return metrics;
}

bool RpcServer::Start(const std::string& ip, int port,
                      bool register_zookeeper) {
  if (!impl_) return false;
  bool expected = false;
  if (!impl_->started.compare_exchange_strong(expected, true,
                                               std::memory_order_acq_rel)) {
    return false;
  }

  size_t worker_threads = 8;
  size_t max_queue_size = 1024;
  {
    std::lock_guard<std::mutex> lock(impl_->options_mutex);
    worker_threads = impl_->options.worker_threads;
    max_queue_size = impl_->options.max_queue_size;
  }
  impl_->pool =
      std::make_shared<BoundedThreadPool>(worker_threads, max_queue_size);
  impl_->BuildMethodLimits();

  muduo::net::InetAddress address(ip, port);
  auto server = std::make_shared<muduo::net::TcpServer>(
      &event_loop, address, "RpcServer");
  server->setConnectionCallback(
      std::bind(&RpcServer::OnConnection, this, std::placeholders::_1));
  server->setMessageCallback(
      std::bind(&RpcServer::OnMessage, this, std::placeholders::_1,
                std::placeholders::_2, std::placeholders::_3));
  server->setThreadNum(4);
  impl_->tcp_server = server;

  // 先监听端口，再注册到 ZK，避免注册瞬间流量指向尚未监听的进程。
  server->start();
  if (register_zookeeper) {
    RegisterToZooKeeper(ip, port);
  }
  return true;
}

void RpcServer::RegisterToZooKeeper(const std::string& ip, int port) {
  auto zkclient = std::make_unique<ZookeeperClient>();
  if (!zkclient->Start()) {
    LOG(ERROR) << "ZooKeeper unavailable, RpcServer continues without registration";
    return;
  }
  for (auto& sp : service_map) {
    std::string service_path = "/" + sp.first;
    if (!zkclient->Create(service_path.c_str(), nullptr, 0)) {
      LOG(ERROR) << "register service failed: " << service_path;
      continue;
    }
    for (auto& mp : sp.second.method_map) {
      std::string method_path = service_path + "/" + mp.first;
      char method_path_data[128] = {0};
      snprintf(method_path_data, sizeof(method_path_data), "%s:%d", ip.c_str(),
               port);
      if (!zkclient->Create(method_path.c_str(), nullptr, 0)) {
        LOG(ERROR) << "register method failed: " << method_path;
        continue;
      }
      std::string route_path = method_path + "/" + method_path_data;
      if (!zkclient->Create(route_path.c_str(), method_path_data,
                            static_cast<int>(strlen(method_path_data)),
                            ZOO_EPHEMERAL)) {
        LOG(ERROR) << "register route failed: " << route_path;
      }
    }
  }
  if (impl_) impl_->zkclient = std::move(zkclient);
}

void RpcServer::Run() {
  std::string ip =
      Application::GetInstance().GetConfig().Load("rpcserverip");
  int port = atoi(
      Application::GetInstance().GetConfig().Load("rpcserverport").c_str());

  if (!Start(ip, port, true)) {
    LOG(ERROR) << "RpcServer already started";
    return;
  }
  std::cout << "RpcServer start service at ip:" << ip << " port:" << port
            << std::endl;
  Wait();
}

void RpcServer::Wait() { event_loop.loop(); }

void RpcServer::Stop() { event_loop.quit(); }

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
    std::unique_ptr<google::protobuf::Message> response(
        service->GetResponsePrototype(method).New());
    if (!request || !response) {
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kInternalError,
                         "request/response prototype is null");
      continue;
    }

    if (!impl_ || !impl_->pool || !impl_->registry) {
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kInternalError,
                         "server dispatcher is not running");
      continue;
    }

    auto admission = impl_->TryAdmit(service_name, method_name);
    if (!admission) {
      impl_->stats->rejected_overloaded.fetch_add(1,
                                                  std::memory_order_relaxed);
      SendFrameworkError(conn, conn_ctx, msg, RpcErrorCode::kServerOverloaded,
                         "server overloaded: admission limit reached");
      continue;
    }

    const int32_t timeout_ms = msg.timeout;
    const bool oneway = msg.IsOneway();
    const auto queued_at = std::chrono::steady_clock::now();
    auto call_ctx = std::make_shared<ServerCallContext>(
        std::move(request), std::move(response), std::move(msg), conn,
        impl_->registry, oneway, std::move(admission), queued_at);
    auto closure = std::make_shared<CompletionClosure>(call_ctx);
    uint64_t key = impl_->registry->Add(call_ctx, closure);
    call_ctx->SetPending(key);

    if (timeout_ms > 0) {
      std::weak_ptr<ServerCallContext> weak_ctx = call_ctx;
      conn->getLoop()->runAfter(timeout_ms / 1000.0, [weak_ctx]() {
        if (auto ctx = weak_ctx.lock()) ctx->OnDeadlineExceeded();
      });
    }

    auto stats = impl_->stats;
    auto pool = impl_->pool;
    auto task = [call_ctx, closure, service, method, stats, queued_at]() {
      const auto start = std::chrono::steady_clock::now();
      if (stats) {
        auto wait_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                start - queued_at)
                .count();
        if (wait_ns > 0) {
          stats->queue_wait_ns.fetch_add(static_cast<uint64_t>(wait_ns),
                                         std::memory_order_relaxed);
        }
        stats->queue_wait_count.fetch_add(1, std::memory_order_relaxed);
      }

      try {
        if (call_ctx->IsConnectionClosed()) {
          call_ctx->CompleteWithError(RpcErrorCode::kConnectionClosed,
                                      "connection closed before dispatch");
        } else if (call_ctx->IsCompleted()) {
          // Deadline already fired before a worker picked up the task.
          call_ctx->Complete();
        } else if (!call_ctx->ParseRequest()) {
          call_ctx->CompleteWithError(RpcErrorCode::kDeserializeFailed,
                                      "request deserialize failed");
        } else {
          service->CallMethod(method, call_ctx->controller(),
                              call_ctx->request(), call_ctx->response(),
                              closure.get());
        }
      } catch (const std::exception& e) {
        call_ctx->CompleteWithError(RpcErrorCode::kInternalError, e.what());
      } catch (...) {
        call_ctx->CompleteWithError(RpcErrorCode::kInternalError,
                                    "unknown business exception");
      }

      const auto end = std::chrono::steady_clock::now();
      if (stats) {
        auto exec_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
                .count();
        if (exec_ns > 0) {
          stats->execution_ns.fetch_add(static_cast<uint64_t>(exec_ns),
                                        std::memory_order_relaxed);
        }
        stats->execution_count.fetch_add(1, std::memory_order_relaxed);
      }
    };

    if (!pool->TrySubmit(std::move(task))) {
      stats->rejected_overloaded.fetch_add(1, std::memory_order_relaxed);
      call_ctx->CompleteWithError(RpcErrorCode::kServerOverloaded,
                                  "server worker queue is full");
    }
  }
}

RpcServer::~RpcServer() {
  std::cout << "~RpcServer()" << std::endl;
  event_loop.quit();
  if (impl_) {
    if (impl_->zkclient) impl_->zkclient.reset();
    if (impl_->pool) impl_->pool->Stop();
    if (impl_->registry) impl_->registry->Shutdown();
    impl_->tcp_server.reset();
  }
}
