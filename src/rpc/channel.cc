#include "xrpc/rpc/channel.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "xrpc/codec/codec_factory.h"
#include "xrpc/codec/codec_validation.h"
#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/codec/xrpc_codec.h"
#include "xrpc/common/application.h"
#include "xrpc/common/logger.h"
#include "xrpc/monitor/runtime_stats.h"
#include "xrpc/registry/load_balancer.h"
#include "xrpc/registry/route_manager.h"
#include "xrpc/registry/zookeeper_client.h"
#include "xrpc/rpc/controller.h"
#include "xrpc/rpc/error_code.h"

using xrpc::ClientFrameSize;
using xrpc::kFixedHeaderSize;

namespace {

using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;

int RemainingMs(TimePoint deadline) {
  auto now = Clock::now();
  if (now >= deadline) return 0;
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - now)
                .count();
  if (ms <= 0) return 1;
  if (ms > INT_MAX) return INT_MAX;
  return static_cast<int>(ms);
}

uint32_t LoadTimeoutMs() {
  std::string value = Application::GetConfig().Load("rpc_timeout_ms");
  if (value.empty()) return 1000;
  char* end = nullptr;
  long parsed = std::strtol(value.c_str(), &end, 10);
  if (end == value.c_str() || *end != '\0' || parsed <= 0 ||
      parsed > 600000) {
    return 1000;
  }
  return static_cast<uint32_t>(parsed);
}

bool SetNonBlocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) return false;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

bool CreateWakePipe(int fds[2]) {
  if (pipe(fds) != 0) return false;
  for (int i = 0; i < 2; ++i) {
    SetNonBlocking(fds[i]);
    int flags = fcntl(fds[i], F_GETFD, 0);
    if (flags >= 0) fcntl(fds[i], F_SETFD, flags | FD_CLOEXEC);
  }
  return true;
}

RpcErrorCode FromCodecError(int code) {
  switch (code) {
    case xrpc::kCodecInvalidMagic:
    case xrpc::kCodecOversized:
    case xrpc::kCodecParseError:
      return RpcErrorCode::kInvalidFrame;
    default:
      return RpcErrorCode::kProtocolError;
  }
}

RpcErrorCode FromServerRetCode(int32_t ret_code, const std::string& error_msg,
                               std::string* out_message) {
  if (ret_code == 0) {
    *out_message = error_msg;
    return RpcErrorCode::kOk;
  }
  RpcErrorCode code = RpcErrorCode::kInternalError;
  if (ret_code >= static_cast<int32_t>(RpcErrorCode::kInvalidFrame) &&
      ret_code <= static_cast<int32_t>(RpcErrorCode::kProtocolError)) {
    code = static_cast<RpcErrorCode>(ret_code);
  }
  if (!error_msg.empty()) {
    *out_message = error_msg;
  } else if (code != RpcErrorCode::kInternalError) {
    *out_message = RpcErrorCodeName(code);
  } else {
    *out_message = "server returned error code " + std::to_string(ret_code);
  }
  return code;
}

struct SyncWaiter {
  std::mutex mutex;
  std::condition_variable cv;
  bool complete = false;
  std::atomic<bool> done_called{false};
};

struct AsyncTask {
  enum class Type { kSubmit, kCancel } type = Type::kSubmit;
  std::shared_ptr<PendingRequest> pending;
  std::string target_ip;
  uint16_t target_port = 0;
  uint64_t cancel_id = 0;
};

// One I/O thread per RpcChannel. Handles nonblocking connect, multiplexed
// requests, response matching, deadline timers and connection-close cleanup.
class AsyncRuntime {
 public:
  AsyncRuntime(bool use_xrpc, ClientCodec* codec,
               std::function<void()> invalidate_endpoint)
      : use_xrpc_(use_xrpc),
        codec_(codec),
        invalidate_endpoint_(std::move(invalidate_endpoint)),
        decode_context_(std::make_shared<ClientContext>()) {
    decode_context_->request_id = 0;
    if (!CreateWakePipe(wake_fds_)) {
      LOG(ERROR) << "failed to create wake pipe for RpcChannel";
      wake_fds_[0] = wake_fds_[1] = -1;
    }
    io_thread_ = std::thread([this]() { Run(); });
  }

  ~AsyncRuntime() { Stop(); }

  AsyncRuntime(const AsyncRuntime&) = delete;
  AsyncRuntime& operator=(const AsyncRuntime&) = delete;

  void Submit(const std::shared_ptr<PendingRequest>& pending,
              const std::string& ip, uint16_t port) {
    if (!pending) return;
    if (stopping_.load(std::memory_order_acquire)) {
      RpcReply reply;
      reply.request_id = pending->request_id();
      reply.status = RpcStatus::Error(RpcErrorCode::kCancelled,
                                      "channel is stopping");
      pending->Complete(RequestState::kCancelled, std::move(reply));
      return;
    }
    AsyncTask task;
    task.type = AsyncTask::Type::kSubmit;
    task.pending = pending;
    task.target_ip = ip;
    task.target_port = port;
    {
      std::lock_guard<std::mutex> lock(task_mutex_);
      tasks_.push_back(std::move(task));
    }
    Wake();
  }

  void Cancel(uint64_t request_id) {
    if (stopping_.load(std::memory_order_acquire)) return;
    AsyncTask task;
    task.type = AsyncTask::Type::kCancel;
    task.cancel_id = request_id;
    {
      std::lock_guard<std::mutex> lock(task_mutex_);
      tasks_.push_back(std::move(task));
    }
    Wake();
  }

  bool IsOnIoThread() const {
    return io_thread_.joinable() &&
           io_thread_.get_id() == std::this_thread::get_id();
  }

  void Stop() {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) return;
    stopping_.store(true, std::memory_order_release);
    Wake();
    if (io_thread_.joinable()) {
      if (io_thread_.get_id() == std::this_thread::get_id()) {
        io_thread_.detach();
      } else {
        io_thread_.join();
      }
    }
    if (wake_fds_[0] >= 0) {
      close(wake_fds_[0]);
      wake_fds_[0] = -1;
    }
    if (wake_fds_[1] >= 0) {
      close(wake_fds_[1]);
      wake_fds_[1] = -1;
    }
  }

 private:
  enum class ConnState { kDisconnected, kConnecting, kConnected };

  void Wake() {
    int fd = wake_fds_[1];
    if (fd < 0) return;
    char byte = 1;
    ssize_t n = write(fd, &byte, 1);
    (void)n;  // EAGAIN means a wake byte is already pending.
  }

  void DrainWake() {
    int fd = wake_fds_[0];
    if (fd < 0) return;
    char buf[256];
    while (true) {
      ssize_t n = read(fd, buf, sizeof(buf));
      if (n > 0) continue;
      if (n < 0 && errno == EINTR) continue;
      break;
    }
  }

  void CompleteRequest(const std::shared_ptr<PendingRequest>& req,
                       RequestState terminal, const RpcStatus& status,
                       int32_t ret_code, std::string body) {
    if (!req) return;
    pending_.erase(req->request_id());
    RpcReply reply;
    reply.status = status;
    reply.request_id = req->request_id();
    reply.ret_code = ret_code;
    reply.body = std::move(body);
    req->Complete(terminal, std::move(reply));
  }

  void FailAllPending(RequestState terminal, const RpcStatus& status) {
    auto all = std::move(pending_);
    pending_.clear();
    legacy_order_.clear();
    for (auto& kv : all) {
      if (!kv.second) continue;
      RpcReply reply;
      reply.status = status;
      reply.request_id = kv.second->request_id();
      kv.second->Complete(terminal, std::move(reply));
    }
  }

  bool ProcessFrames() {
    while (in_buf_.ReadableBytes() > 0) {
      int frame_size = ClientFrameSize(use_xrpc_, in_buf_);
      if (frame_size == 0) return true;
      if (frame_size < 0) {
        CloseConnection(RpcStatus::Error(FromCodecError(frame_size),
                                         "invalid response frame"),
                        RequestState::kFailed);
        return false;
      }
      ProtocolMessage msg;
      int decode_ret =
          codec_->ZeroCopyDecode(decode_context_, in_buf_, msg);
      if (decode_ret != xrpc::kCodecOk) {
        CloseConnection(RpcStatus::Error(FromCodecError(decode_ret),
                                         "decode response failed"),
                        RequestState::kFailed);
        return false;
      }
      HandleResponse(msg);
    }
    return true;
  }

  void HandleResponse(const ProtocolMessage& msg) {
    std::shared_ptr<PendingRequest> req;
    if (use_xrpc_) {
      auto it = pending_.find(msg.request_id);
      if (it == pending_.end()) {
        // Duplicate, unknown or late response after timeout/cancel.
        LOG(INFO) << "drop unmatched XRpc response request_id="
                  << msg.request_id;
        return;
      }
      req = it->second;
    } else {
      // Legacy has no request_id; preserve FIFO matching semantics.
      while (!legacy_order_.empty()) {
        uint64_t id = legacy_order_.front();
        legacy_order_.pop_front();
        auto it = pending_.find(id);
        if (it != pending_.end()) {
          req = it->second;
          break;
        }
      }
      if (!req) {
        LOG(INFO) << "drop unmatched Legacy response";
        return;
      }
    }

    std::string error_message;
    RpcErrorCode code =
        FromServerRetCode(msg.ret_code, msg.error_msg, &error_message);
    RpcStatus status = code == RpcErrorCode::kOk
                           ? RpcStatus::Ok()
                           : RpcStatus::Error(code, error_message);
    RequestState terminal =
        code == RpcErrorCode::kOk ? RequestState::kCompleted
                                  : RequestState::kFailed;
    CompleteRequest(req, terminal, status, msg.ret_code, msg.body);
  }

  void HandleRead() {
    if (fd_ < 0 || conn_state_ != ConnState::kConnected) return;
    char buf[65536];
    while (true) {
      ssize_t n = recv(fd_, buf, sizeof(buf), 0);
      if (n > 0) {
        in_buf_.Append(buf, static_cast<size_t>(n));
        if (!ProcessFrames()) return;
        continue;
      }
      if (n == 0) {
        CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                         "connection closed by peer"),
                        RequestState::kFailed);
        return;
      }
      if (errno == EINTR) continue;
      if (errno == EAGAIN || errno == EWOULDBLOCK) return;
      CloseConnection(
          RpcStatus::Error(RpcErrorCode::kConnectionClosed, strerror(errno)),
          RequestState::kFailed);
      return;
    }
  }

  void FlushOutput() {
    if (fd_ < 0 || conn_state_ != ConnState::kConnected) return;
    while (out_offset_ < out_buf_.size()) {
      ssize_t n = send(fd_, out_buf_.data() + out_offset_,
                       out_buf_.size() - out_offset_, MSG_NOSIGNAL);
      if (n > 0) {
        out_offset_ += static_cast<size_t>(n);
        continue;
      }
      if (n < 0 && errno == EINTR) continue;
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
      CloseConnection(
          RpcStatus::Error(RpcErrorCode::kConnectionClosed, "send failed"),
          RequestState::kFailed);
      return;
    }
    if (out_offset_ == out_buf_.size()) {
      out_buf_.clear();
      out_offset_ = 0;
    }
  }

  void HandleConnectWritable() {
    if (fd_ < 0) return;
    if (conn_state_ == ConnState::kConnecting) {
      int so_error = 0;
      socklen_t len = sizeof(so_error);
      if (getsockopt(fd_, SOL_SOCKET, SO_ERROR, &so_error, &len) != 0) {
        so_error = errno;
      }
      if (so_error != 0) {
        CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                         std::string("connect failed: ") +
                                             strerror(so_error)),
                        RequestState::kFailed);
        return;
      }
      conn_state_ = ConnState::kConnected;
    }
    FlushOutput();
  }

  void StartConnect(const std::string& ip, uint16_t port) {
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
    in_buf_.Skip(in_buf_.ReadableBytes());
    current_ip_ = ip;
    current_port_ = port;
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
      CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                       std::string("socket failed: ") +
                                           strerror(errno)),
                      RequestState::kFailed);
      return;
    }
    if (!SetNonBlocking(fd)) {
      close(fd);
      CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                       "fcntl failed"),
                      RequestState::kFailed);
      return;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
      close(fd);
      CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                       "invalid server ip: " + ip),
                      RequestState::kFailed);
      return;
    }
    int ret = connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (ret < 0 && errno != EINPROGRESS) {
      std::string message = std::string("connect failed: ") + strerror(errno);
      close(fd);
      CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed, message),
                      RequestState::kFailed);
      return;
    }
    fd_ = fd;
    conn_state_ = (ret == 0) ? ConnState::kConnected : ConnState::kConnecting;
    if (conn_state_ == ConnState::kConnected) FlushOutput();
  }

  void CloseConnection(const RpcStatus& status, RequestState terminal_state) {
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
    conn_state_ = ConnState::kDisconnected;
    current_ip_.clear();
    current_port_ = 0;
    in_buf_.Skip(in_buf_.ReadableBytes());
    out_buf_.clear();
    out_offset_ = 0;
    FailAllPending(terminal_state, status);
    if (invalidate_endpoint_) invalidate_endpoint_();
  }

  void CancelPending(uint64_t request_id) {
    auto it = pending_.find(request_id);
    if (it == pending_.end()) return;
    auto req = it->second;
    CompleteRequest(req, RequestState::kCancelled,
                    RpcStatus::Error(RpcErrorCode::kCancelled,
                                     "request cancelled"),
                    0, "");
  }

  void ProcessTasks() {
    std::vector<AsyncTask> local;
    {
      std::lock_guard<std::mutex> lock(task_mutex_);
      local.swap(tasks_);
    }
    for (auto& task : local) {
      if (task.type == AsyncTask::Type::kCancel) {
        if (!stopping_.load(std::memory_order_acquire)) {
          CancelPending(task.cancel_id);
        }
        continue;
      }
      if (!task.pending) continue;
      if (stopping_.load(std::memory_order_acquire)) {
        RpcReply reply;
        reply.request_id = task.pending->request_id();
        reply.status = RpcStatus::Error(RpcErrorCode::kCancelled,
                                        "channel is stopping");
        task.pending->Complete(RequestState::kCancelled, std::move(reply));
        continue;
      }
      if (task.pending->state() != RequestState::kCreated) continue;
      if (task.pending->deadline() <= Clock::now()) {
        task.pending->Complete(
            RequestState::kTimedOut,
            RpcReply{RpcStatus::Error(RpcErrorCode::kDeadlineExceeded,
                                      "client deadline exceeded"),
                     task.pending->request_id(), 0, ""});
        continue;
      }
      if (task.target_ip.empty() || task.target_port == 0) {
        task.pending->Complete(
            RequestState::kFailed,
            RpcReply{RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                      "invalid endpoint"),
                     task.pending->request_id(), 0, ""});
        continue;
      }

      if (conn_state_ != ConnState::kDisconnected &&
          (current_ip_ != task.target_ip ||
           current_port_ != task.target_port)) {
        CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                         "target endpoint changed"),
                        RequestState::kFailed);
      }

      NoncontiguousBuffer encoded;
      int encode_ret = codec_->ZeroCopyEncode(task.pending->context,
                                              task.pending->request_message,
                                              encoded);
      if (encode_ret != xrpc::kCodecOk) {
        task.pending->Complete(
            RequestState::kFailed,
            RpcReply{RpcStatus::Error(RpcErrorCode::kSerializeFailed,
                                      "encode request failed"),
                     task.pending->request_id(), 0, ""});
        continue;
      }
      if (!task.pending->TryDispatch()) continue;

      pending_[task.pending->request_id()] = task.pending;
      if (!use_xrpc_) {
        legacy_order_.push_back(task.pending->request_id());
      }
      out_buf_.append(encoded.ToString());
      if (conn_state_ == ConnState::kDisconnected) {
        StartConnect(task.target_ip, task.target_port);
      } else if (conn_state_ == ConnState::kConnected) {
        FlushOutput();
      }
    }
  }

  void ProcessDeadlines() {
    if (pending_.empty()) return;
    TimePoint now = Clock::now();
    std::vector<std::shared_ptr<PendingRequest>> expired;
    for (auto& kv : pending_) {
      if (kv.second && kv.second->deadline() <= now) {
        expired.push_back(kv.second);
      }
    }
    for (auto& req : expired) {
      CompleteRequest(req, RequestState::kTimedOut,
                      RpcStatus::Error(RpcErrorCode::kDeadlineExceeded,
                                       "client deadline exceeded"),
                      0, "");
    }
  }

  int ComputePollTimeoutMs() const {
    if (pending_.empty()) return 100;
    TimePoint earliest = Clock::now() +
                         std::chrono::hours(24);
    for (const auto& kv : pending_) {
      if (kv.second && kv.second->deadline() < earliest) {
        earliest = kv.second->deadline();
      }
    }
    auto now = Clock::now();
    if (earliest <= now) return 0;
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  earliest - now)
                  .count();
    if (ms <= 0) return 0;
    if (ms > 1000) return 1000;
    return static_cast<int>(ms);
  }

  void DrainRemainingTasksAsCancelled() {
    std::vector<AsyncTask> local;
    {
      std::lock_guard<std::mutex> lock(task_mutex_);
      local.swap(tasks_);
    }
    for (auto& task : local) {
      if (task.pending) {
        task.pending->Complete(
            RequestState::kCancelled,
            RpcReply{RpcStatus::Error(RpcErrorCode::kCancelled,
                                      "channel is stopping"),
                     task.pending->request_id(), 0, ""});
      }
    }
  }

  void Run() {
    while (true) {
      ProcessTasks();
      if (stopping_.load(std::memory_order_acquire)) break;
      ProcessDeadlines();
      if (stopping_.load(std::memory_order_acquire)) break;

      pollfd fds[2];
      std::memset(fds, 0, sizeof(fds));
      int nfds = 0;
      if (wake_fds_[0] >= 0) {
        fds[nfds].fd = wake_fds_[0];
        fds[nfds].events = POLLIN;
        ++nfds;
      }
      int socket_index = -1;
      if (fd_ >= 0) {
        socket_index = nfds;
        fds[nfds].fd = fd_;
        fds[nfds].events = 0;
        if (conn_state_ == ConnState::kConnecting) {
          fds[nfds].events |= POLLOUT;
        } else if (conn_state_ == ConnState::kConnected) {
          fds[nfds].events |= POLLIN;
          if (out_offset_ < out_buf_.size()) fds[nfds].events |= POLLOUT;
        }
        ++nfds;
      }

      int timeout = ComputePollTimeoutMs();
      int ret = poll(fds, nfds, timeout);
      if (ret < 0) {
        if (errno == EINTR) continue;
        CloseConnection(RpcStatus::Error(RpcErrorCode::kInternalError,
                                         std::string("poll failed: ") +
                                             strerror(errno)),
                        RequestState::kFailed);
        break;
      }
      if (ret == 0) continue;

      if (wake_fds_[0] >= 0 && (fds[0].revents & POLLIN)) {
        DrainWake();
      }
      if (socket_index >= 0 && (fds[socket_index].revents & (POLLERR | POLLNVAL))) {
        CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                         "socket error"),
                        RequestState::kFailed);
        continue;
      }
      if (socket_index >= 0 &&
          (fds[socket_index].revents & POLLOUT)) {
        HandleConnectWritable();
      }
      if (socket_index >= 0 && fd_ >= 0 &&
          (fds[socket_index].revents & POLLIN)) {
        HandleRead();
      }
      if (socket_index >= 0 &&
          (fds[socket_index].revents & POLLHUP) &&
          conn_state_ == ConnState::kConnected &&
          !(fds[socket_index].revents & POLLIN)) {
        CloseConnection(RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                         "connection hang up"),
                        RequestState::kFailed);
      }
    }
    DrainRemainingTasksAsCancelled();
    FailAllPending(RequestState::kCancelled,
                   RpcStatus::Error(RpcErrorCode::kCancelled,
                                    "channel is stopping"));
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
  }

  bool use_xrpc_;
  ClientCodec* codec_;
  std::function<void()> invalidate_endpoint_;
  std::shared_ptr<ClientContext> decode_context_;

  int wake_fds_[2] = {-1, -1};
  std::thread io_thread_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> stopped_{false};
  std::mutex task_mutex_;
  std::vector<AsyncTask> tasks_;

  // I/O-thread-only state.
  int fd_ = -1;
  ConnState conn_state_ = ConnState::kDisconnected;
  std::string current_ip_;
  uint16_t current_port_ = 0;
  std::string out_buf_;
  size_t out_offset_ = 0;
  NoncontiguousBuffer in_buf_;
  std::unordered_map<uint64_t, std::shared_ptr<PendingRequest>> pending_;
  std::deque<uint64_t> legacy_order_;
};

}  // namespace

struct RpcChannel::Impl {
  bool use_xrpc = false;
  bool direct_mode = false;
  std::string direct_ip;
  uint16_t direct_port = 0;

  std::unique_ptr<ClientCodec> client_codec;
  std::shared_ptr<ZookeeperClient> zk_client;
  std::unique_ptr<LoadBalancer> load_balancer;
  std::mutex endpoint_mutex;
  std::string resolved_ip;
  uint16_t resolved_port = 0;
  std::atomic<bool> endpoint_stale{false};

  std::atomic<uint64_t> next_request_id{1};
  std::mutex runtime_mutex;
  std::shared_ptr<AsyncRuntime> runtime;

  bool ResolveEndpoint(const std::string& service, const std::string& method,
                       TimePoint deadline, std::string* ip, uint16_t* port,
                       RpcStatus* status) {
    if (direct_mode) {
      if (direct_ip.empty() || direct_port == 0) {
        *status = RpcStatus::Error(RpcErrorCode::kInvalidFrame,
                                   "invalid direct server address");
        return false;
      }
      *ip = direct_ip;
      *port = direct_port;
      return true;
    }

    std::lock_guard<std::mutex> lock(endpoint_mutex);
    if (!endpoint_stale.load(std::memory_order_acquire) &&
        !resolved_ip.empty() && resolved_port != 0) {
      *ip = resolved_ip;
      *port = resolved_port;
      return true;
    }

    if (!zk_client) zk_client = std::make_shared<ZookeeperClient>();
    int remaining = RemainingMs(deadline);
    if (remaining <= 0) {
      *status = RpcStatus::Error(RpcErrorCode::kDeadlineExceeded,
                                 "deadline exceeded before service discovery");
      return false;
    }
    {
      ScopedTimer zk(RuntimeStats::ZK_QUERY);
      if (!zk_client->Start(remaining)) {
        *status = RpcStatus::Error(RpcErrorCode::kConnectionClosed,
                                   "ZooKeeper connect failed");
        return false;
      }
    }

    std::string method_path = "/" + service + "/" + method;
    std::vector<std::string> nodes =
        RouteManager::GetInstance()->GetRouteNodes(method_path);
    if (nodes.empty()) {
      {
        ScopedTimer zk(RuntimeStats::ZK_QUERY);
        RouteManager::GetInstance()->UpdateRouteTable(method_path,
                                                       zk_client.get(), true);
      }
      nodes = RouteManager::GetInstance()->GetRouteNodes(method_path);
    }
    if (nodes.empty()) {
      *status = RpcStatus::Error(RpcErrorCode::kServiceNotFound,
                                 method_path + " has no available node");
      return false;
    }

    if (!load_balancer) {
      std::string lb_type = Application::GetConfig().Load("loadbalancer");
      if (lb_type == "roundrobin") {
        load_balancer = std::make_unique<RoundRobinLoadBalancer>();
      } else {
        load_balancer = std::make_unique<RandomLoadBalancer>();
      }
    }

    std::string host_data;
    {
      ScopedTimer lb(RuntimeStats::LOAD_BALANCE);
      host_data = load_balancer->Select(nodes);
    }
    size_t colon = host_data.rfind(':');
    if (colon == std::string::npos || colon == 0 ||
        colon + 1 >= host_data.size()) {
      *status = RpcStatus::Error(RpcErrorCode::kInternalError,
                                 "load balancer returned invalid address");
      return false;
    }
    std::string port_str = host_data.substr(colon + 1);
    char* end = nullptr;
    long parsed = std::strtol(port_str.c_str(), &end, 10);
    if (end == port_str.c_str() || *end != '\0' || parsed <= 0 ||
        parsed > 65535) {
      *status = RpcStatus::Error(RpcErrorCode::kInternalError,
                                 "load balancer returned invalid port");
      return false;
    }
    resolved_ip = host_data.substr(0, colon);
    resolved_port = static_cast<uint16_t>(parsed);
    endpoint_stale.store(false, std::memory_order_release);
    *ip = resolved_ip;
    *port = resolved_port;
    return true;
  }
};

RpcChannel::RpcChannel(bool connectNow, bool useXrpc)
    : impl_(std::make_unique<Impl>()) {
  impl_->use_xrpc = useXrpc;
  impl_->client_codec = CodecFactory::CreateClientCodec(useXrpc);
  (void)connectNow;  // endpoint is resolved lazily on first call
}

RpcChannel::RpcChannel(const std::string& ip, uint16_t port, bool useXrpc)
    : impl_(std::make_unique<Impl>()) {
  impl_->use_xrpc = useXrpc;
  impl_->direct_mode = true;
  impl_->direct_ip = ip;
  impl_->direct_port = port;
  impl_->client_codec = CodecFactory::CreateClientCodec(useXrpc);
}

RpcChannel::~RpcChannel() {
  if (!impl_) return;
  std::shared_ptr<AsyncRuntime> runtime;
  {
    std::lock_guard<std::mutex> lock(impl_->runtime_mutex);
    runtime.swap(impl_->runtime);
  }
  if (runtime) runtime->Stop();
  impl_->client_codec.reset();
  impl_->zk_client.reset();
  impl_->load_balancer.reset();
}

bool RpcChannel::IsOnIoThread() const {
  if (!impl_) return false;
  std::lock_guard<std::mutex> lock(impl_->runtime_mutex);
  return impl_->runtime && impl_->runtime->IsOnIoThread();
}

void RpcChannel::CancelRequest(uint64_t request_id) {
  if (!impl_ || request_id == 0) return;
  std::shared_ptr<AsyncRuntime> runtime;
  {
    std::lock_guard<std::mutex> lock(impl_->runtime_mutex);
    runtime = impl_->runtime;
  }
  if (runtime) runtime->Cancel(request_id);
}

std::shared_ptr<RpcCallHandle> RpcChannel::StartAsyncCallRaw(
    const google::protobuf::MethodDescriptor* method,
    const google::protobuf::Message* request,
    std::chrono::milliseconds timeout,
    google::protobuf::RpcController* controller, RpcReplyCallback callback) {
  auto fail_now = [&](RpcErrorCode code, const std::string& message) {
    if (callback) {
      RpcReply reply;
      reply.status = RpcStatus::Error(code, message);
      callback(reply);
    }
    return nullptr;
  };

  if (!impl_ || method == nullptr || method->service() == nullptr ||
      request == nullptr || !callback) {
    return fail_now(RpcErrorCode::kInvalidFrame, "invalid rpc arguments");
  }
  if (controller != nullptr && controller->IsCanceled()) {
    return fail_now(RpcErrorCode::kCancelled, "request cancelled");
  }

  uint32_t timeout_ms = 0;
  if (timeout.count() > 0) {
    long long clamped = std::min<long long>(timeout.count(), 600000);
    timeout_ms = static_cast<uint32_t>(std::max<long long>(clamped, 1));
  } else {
    timeout_ms = LoadTimeoutMs();
  }
  TimePoint deadline =
      Clock::now() + std::chrono::milliseconds(timeout_ms);

  std::string service = method->service()->name();
  std::string method_name = method->name();

  std::string ip;
  uint16_t port = 0;
  RpcStatus endpoint_status;
  if (!impl_->ResolveEndpoint(service, method_name, deadline, &ip, &port,
                              &endpoint_status)) {
    return fail_now(endpoint_status.code,
                    endpoint_status.message.empty()
                        ? "service discovery failed"
                        : endpoint_status.message);
  }

  std::string body;
  {
    ScopedTimer ser(RuntimeStats::SERIALIZE_REQ);
    if (!request->SerializeToString(&body)) {
      return fail_now(RpcErrorCode::kSerializeFailed,
                      "serialize request failed");
    }
  }

  uint64_t request_id =
      impl_->next_request_id.fetch_add(1, std::memory_order_relaxed);
  if (request_id == 0) {
    request_id =
        impl_->next_request_id.fetch_add(1, std::memory_order_relaxed);
  }

  std::shared_ptr<AsyncRuntime> runtime;
  {
    std::lock_guard<std::mutex> lock(impl_->runtime_mutex);
    if (!impl_->runtime) {
      Impl* impl_ptr = impl_.get();
      impl_->runtime = std::make_shared<AsyncRuntime>(
          impl_->use_xrpc, impl_->client_codec.get(),
          [impl_ptr]() {
            if (impl_ptr) {
              impl_ptr->endpoint_stale.store(true, std::memory_order_release);
            }
          });
    }
    runtime = impl_->runtime;
  }
  if (!runtime) {
    return fail_now(RpcErrorCode::kInternalError, "async runtime unavailable");
  }

  if (auto* our_controller = dynamic_cast<Controller*>(controller)) {
    std::weak_ptr<AsyncRuntime> weak_runtime = runtime;
    our_controller->SetCancelHandler([weak_runtime, request_id]() {
      if (auto rt = weak_runtime.lock()) rt->Cancel(request_id);
    });
  }

  auto pending = std::make_shared<PendingRequest>(request_id, deadline,
                                                  std::move(callback));
  pending->request_message.version =
      impl_->use_xrpc ? ProtocolVersion::kXRpc : ProtocolVersion::kLegacy;
  pending->request_message.request_id = request_id;
  pending->request_message.service_name = service;
  pending->request_message.method_name = method_name;
  pending->request_message.body = std::move(body);
  pending->request_message.content_type = ContentType::kProtobuf;
  pending->request_message.content_encoding = ContentEncoding::kNone;
  pending->request_message.message_type = MessageType::kRequest;
  pending->request_message.stream_type = StreamType::kUnary;
  pending->request_message.stream_id = 0;
  pending->request_message.timeout = timeout_ms;

  pending->context.service_name = service;
  pending->context.method_name = method_name;
  pending->context.timeout_ms = timeout_ms;
  pending->context.request_id = request_id;

  runtime->Submit(pending, ip, port);
  std::weak_ptr<AsyncRuntime> weak_runtime = runtime;
  auto handle = std::make_shared<RpcCallHandle>(
      request_id, [weak_runtime, request_id]() {
        if (auto rt = weak_runtime.lock()) rt->Cancel(request_id);
      });
  return handle;
}

void RpcChannel::CallMethod(
    const ::google::protobuf::MethodDescriptor* method,
    ::google::protobuf::RpcController* controller,
    const ::google::protobuf::Message* request,
    ::google::protobuf::Message* response,
    ::google::protobuf::Closure* done) {
  ScopedTimer total(RuntimeStats::TOTAL);

  if (IsOnIoThread()) {
    if (controller) {
      controller->SetFailed(
          "synchronous CallMethod must not block RpcChannel I/O thread");
    }
    if (done) done->Run();
    return;
  }

  auto waiter = std::make_shared<SyncWaiter>();
  auto callback = [response, controller, done, waiter](const RpcReply& reply) {
    if (!reply.status.ok()) {
      if (controller) {
        std::string message = reply.status.message;
        if (message.empty()) {
          message = RpcErrorCodeName(reply.status.code);
        }
        controller->SetFailed(message);
      }
    } else if (response != nullptr &&
               !response->ParseFromString(reply.body)) {
      if (controller) controller->SetFailed("parse response error");
    }
    if (done != nullptr &&
        !waiter->done_called.exchange(true, std::memory_order_acq_rel)) {
      done->Run();
    }
    {
      std::lock_guard<std::mutex> lock(waiter->mutex);
      waiter->complete = true;
    }
    waiter->cv.notify_all();
  };

  StartAsyncCallRaw(method, request, std::chrono::milliseconds(0), controller,
                    std::move(callback));

  std::unique_lock<std::mutex> lock(waiter->mutex);
  waiter->cv.wait(lock, [&] { return waiter->complete; });
}
