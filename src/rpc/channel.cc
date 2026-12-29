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
#include <chrono>
#include <climits>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <limits>
#include <memory>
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

using xrpc::FixedHeader;
using xrpc::ValidateFixedHeader;
using xrpc::kFixedHeaderSize;
using xrpc::kMaxFrameSize;

namespace {

int RemainingMs(std::chrono::steady_clock::time_point deadline) {
  auto now = std::chrono::steady_clock::now();
  if (now >= deadline) return 0;
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - now)
                .count();
  if (ms <= 0) return 1;
  if (ms > INT_MAX) return INT_MAX;
  return static_cast<int>(ms);
}

bool WaitFd(int fd, short events, std::chrono::steady_clock::time_point deadline,
            std::string& error) {
  while (true) {
    int timeout = RemainingMs(deadline);
    if (timeout <= 0) {
      error = "deadline exceeded";
      return false;
    }
    pollfd pfd;
    pfd.fd = fd;
    pfd.events = events;
    pfd.revents = 0;
    int ret = poll(&pfd, 1, timeout);
    if (ret > 0) {
      if (pfd.revents & POLLNVAL) {
        error = "invalid socket";
        return false;
      }
      return true;
    }
    if (ret == 0) {
      error = "deadline exceeded";
      return false;
    }
    if (errno == EINTR) continue;
    error = std::string("poll error: ") + strerror(errno);
    return false;
  }
}

bool SetNonBlocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) return false;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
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

struct DoneGuard {
  google::protobuf::Closure* done;
  explicit DoneGuard(google::protobuf::Closure* d) : done(d) {}
  ~DoneGuard() {
    if (done != nullptr) {
      done->Run();
    }
  }
  DoneGuard(const DoneGuard&) = delete;
  DoneGuard& operator=(const DoneGuard&) = delete;
};

}  // namespace

RpcChannel::RpcChannel(bool connectNow, bool useXrpc)
    : m_clientfd(-1),
      m_idx(0),
      _useXrpcProtocol(useXrpc) {
  _clientCodec = CodecFactory::CreateClientCodec(useXrpc);
  (void)connectNow;  // 地址尚未确定；实际连接在首次 CallMethod 或直连构造中完成
}

RpcChannel::RpcChannel(const std::string& ip, uint16_t port, bool useXrpc)
    : m_clientfd(-1),
      m_ip(ip),
      m_port(port),
      m_idx(0),
      _useXrpcProtocol(useXrpc),
      _directMode(true) {
  _clientCodec = CodecFactory::CreateClientCodec(useXrpc);
  std::string error;
  TimePoint deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(LoadTimeoutMs());
  if (!newConnect(m_ip.c_str(), m_port, deadline, error)) {
    LOG(ERROR) << "Direct connect to " << ip << ":" << port
               << " failed: " << error;
  }
}

RpcChannel::~RpcChannel() {
  std::lock_guard<std::mutex> lock(_callMutex);
  if (m_clientfd >= 0) {
    close(m_clientfd);
    m_clientfd = -1;
  }
  _zkClient.reset();
  _loadBalancer.reset();
  _clientCodec.reset();
}

void RpcChannel::closeConnection(bool reset_discovery) {
  if (m_clientfd >= 0) {
    close(m_clientfd);
    m_clientfd = -1;
  }
  if (reset_discovery && !_directMode) {
    m_ip.clear();
    m_port = 0;
    m_idx = 0;
  }
}

bool RpcChannel::RecvExact(int fd, char* buf, size_t size, TimePoint deadline,
                           std::string& error) {
  size_t total_read = 0;
  while (total_read < size) {
    ssize_t ret = recv(fd, buf + total_read, size - total_read, 0);
    if (ret > 0) {
      total_read += static_cast<size_t>(ret);
      continue;
    }
    if (ret == 0) {
      error = "connection closed";
      return false;
    }
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (!WaitFd(fd, POLLIN, deadline, error)) return false;
      continue;
    }
    error = std::string("recv error: ") + strerror(errno);
    return false;
  }
  return true;
}

bool RpcChannel::SendAll(int fd, const char* data, size_t len,
                         TimePoint deadline, std::string& error) {
  size_t sent = 0;
  while (sent < len) {
    ssize_t ret = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
    if (ret > 0) {
      sent += static_cast<size_t>(ret);
      continue;
    }
    if (ret == 0) {
      error = "send returned zero";
      return false;
    }
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (!WaitFd(fd, POLLOUT, deadline, error)) return false;
      continue;
    }
    error = std::string("send error: ") + strerror(errno);
    return false;
  }
  return true;
}

bool RpcChannel::newConnect(const char* ip, uint16_t port, TimePoint deadline,
                            std::string& error) {
  if (ip == nullptr || port == 0) {
    error = "invalid server address";
    return false;
  }
  int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    error = std::string("socket error: ") + strerror(errno);
    return false;
  }
  if (!SetNonBlocking(fd)) {
    error = std::string("fcntl error: ") + strerror(errno);
    close(fd);
    return false;
  }
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

  sockaddr_in server_addr;
  std::memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(port);
  if (inet_pton(AF_INET, ip, &server_addr.sin_addr) != 1) {
    error = "invalid ip address";
    close(fd);
    return false;
  }

  int ret = connect(fd, reinterpret_cast<sockaddr*>(&server_addr),
                    sizeof(server_addr));
  if (ret < 0 && errno != EINPROGRESS) {
    error = std::string("connect error: ") + strerror(errno);
    close(fd);
    return false;
  }
  if (ret < 0) {
    std::string wait_error;
    if (!WaitFd(fd, POLLOUT, deadline, wait_error)) {
      error = wait_error;
      close(fd);
      return false;
    }
    int so_error = 0;
    socklen_t len = sizeof(so_error);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &len) != 0 ||
        so_error != 0) {
      error = std::string("connect failed: ") +
              strerror(so_error == 0 ? errno : so_error);
      close(fd);
      return false;
    }
  }
  m_clientfd = fd;
  return true;
}

std::string RpcChannel::QueryServiceHost(ZookeeperClient* zkclient,
                                         const std::string& service,
                                         const std::string& method, int& idx) {
  std::string method_path = "/" + service + "/" + method;
  std::vector<std::string> routeNodes =
      RouteManager::GetInstance()->GetRouteNodes(method_path);
  if (routeNodes.empty()) {
    RouteManager::GetInstance()->UpdateRouteTable(method_path, zkclient, true);
    routeNodes = RouteManager::GetInstance()->GetRouteNodes(method_path);
  }
  if (routeNodes.empty()) {
    LOG(ERROR) << method_path + " is not exist!";
    return "";
  }

  if (!_loadBalancer) {
    std::string lb_type = Application::GetConfig().Load("loadbalancer");
    if (lb_type == "roundrobin") {
      _loadBalancer = std::make_unique<RoundRobinLoadBalancer>();
    } else {
      _loadBalancer = std::make_unique<RandomLoadBalancer>();
    }
  }

  std::string host_data;
  {
    ScopedTimer lb(RuntimeStats::LOAD_BALANCE);
    host_data = _loadBalancer->Select(routeNodes);
  }
  if (host_data.empty()) {
    LOG(ERROR) << method_path + " load balancer returned empty";
    return "";
  }
  size_t colon = host_data.rfind(':');
  if (colon == std::string::npos || colon == 0 ||
      colon + 1 >= host_data.size()) {
    LOG(ERROR) << method_path + " address is invalid!";
    return "";
  }
  std::string port_str = host_data.substr(colon + 1);
  char* end = nullptr;
  long parsed_port = std::strtol(port_str.c_str(), &end, 10);
  if (end == port_str.c_str() || *end != '\0' || parsed_port <= 0 ||
      parsed_port > 65535) {
    LOG(ERROR) << method_path + " port is invalid!";
    return "";
  }
  idx = static_cast<int>(colon);
  return host_data;
}

bool RpcChannel::ensureConnected(const std::string& service,
                                 const std::string& method, TimePoint deadline,
                                 std::string& error) {
  if (m_clientfd >= 0) return true;

  if (_directMode) {
    if (!newConnect(m_ip.c_str(), m_port, deadline, error)) {
      return false;
    }
    return true;
  }

  if (!_zkClient) {
    _zkClient = std::make_shared<ZookeeperClient>();
  }
  {
    ScopedTimer zk(RuntimeStats::ZK_QUERY);
    int remaining = RemainingMs(deadline);
    if (remaining <= 0) {
      error = "deadline exceeded before service discovery";
      return false;
    }
    if (!_zkClient->Start(remaining)) {
      error = "ZooKeeper connect failed";
      return false;
    }
  }
  std::string host_data;
  {
    ScopedTimer zk(RuntimeStats::ZK_QUERY);
    host_data = QueryServiceHost(_zkClient.get(), service, method, m_idx);
  }
  if (host_data.empty()) {
    error = "service discovery returned no available node";
    return false;
  }
  std::string ip = host_data.substr(0, m_idx);
  uint16_t port =
      static_cast<uint16_t>(std::atoi(host_data.substr(m_idx + 1).c_str()));
  m_ip = ip;
  m_port = port;
  if (!newConnect(m_ip.c_str(), m_port, deadline, error)) {
    closeConnection(true);
    return false;
  }
  return true;
}

void RpcChannel::CallMethod(
    const ::google::protobuf::MethodDescriptor* method,
    ::google::protobuf::RpcController* controller,
    const ::google::protobuf::Message* request,
    ::google::protobuf::Message* response,
    ::google::protobuf::Closure* done) {
  ScopedTimer total(RuntimeStats::TOTAL);
  DoneGuard done_guard(done);
  Controller local_controller;
  google::protobuf::RpcController* ctrl =
      controller != nullptr ? controller : &local_controller;

  if (method == nullptr || request == nullptr || response == nullptr ||
      method->service() == nullptr) {
    ctrl->SetFailed("invalid rpc arguments");
    return;
  }

  std::lock_guard<std::mutex> call_lock(_callMutex);
  std::string service = method->service()->name();
  std::string method_name_local = method->name();
  service_name = service;
  method_name = method_name_local;

  uint32_t timeout_ms = LoadTimeoutMs();
  auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

  std::string error;
  if (!ensureConnected(service, method_name_local, deadline, error)) {
    ctrl->SetFailed(error.empty() ? "connect server error" : error);
    return;
  }

  std::string args_str;
  {
    ScopedTimer ser(RuntimeStats::SERIALIZE_REQ);
    if (!request->SerializeToString(&args_str)) {
      ctrl->SetFailed("serialize request fail");
      return;
    }
  }

  uint64_t request_id =
      _nextRequestId.fetch_add(1, std::memory_order_relaxed);
  if (request_id == 0) {
    request_id = _nextRequestId.fetch_add(1, std::memory_order_relaxed);
  }

  ProtocolMessage req_msg;
  req_msg.version = _useXrpcProtocol ? ProtocolVersion::kXRpc
                                     : ProtocolVersion::kLegacy;
  req_msg.request_id = request_id;
  req_msg.service_name = service;
  req_msg.method_name = method_name_local;
  req_msg.body = std::move(args_str);
  req_msg.content_type = ContentType::kProtobuf;
  req_msg.content_encoding = ContentEncoding::kNone;
  req_msg.message_type = MessageType::kRequest;
  req_msg.stream_type = StreamType::kUnary;
  req_msg.stream_id = 0;
  req_msg.timeout = timeout_ms;

  ClientContext ctx;
  ctx.service_name = service;
  ctx.method_name = method_name_local;
  ctx.timeout_ms = timeout_ms;
  ctx.request_id = request_id;

  std::string wire_data;
  {
    ScopedTimer enc(RuntimeStats::ENCODE_REQ);
    NoncontiguousBuffer encoded;
    int enc_ret = _clientCodec->ZeroCopyEncode(ctx, req_msg, encoded);
    if (enc_ret != xrpc::kCodecOk) {
      ctrl->SetFailed("encode request error, code=" +
                      std::to_string(enc_ret));
      return;
    }
    wire_data = encoded.ToString();
  }

  std::vector<char> frame_buf;
  {
    ScopedTimer io(RuntimeStats::NET_IO);
    if (m_clientfd < 0) {
      ctrl->SetFailed("connection closed");
      return;
    }
    if (!SendAll(m_clientfd, wire_data.data(), wire_data.size(), deadline,
                 error)) {
      closeConnection(true);
      ctrl->SetFailed(error.empty() ? "send error" : error);
      return;
    }

    if (_useXrpcProtocol) {
      char raw_header[kFixedHeaderSize];
      if (!RecvExact(m_clientfd, raw_header, kFixedHeaderSize, deadline,
                     error)) {
        closeConnection(true);
        ctrl->SetFailed(error.empty() ? "recv response header error" : error);
        return;
      }
      FixedHeader fh;
      std::memcpy(&fh, raw_header, kFixedHeaderSize);
      fh.NToH();
      auto validation = ValidateFixedHeader(fh, false);
      if (!validation.ok) {
        closeConnection(true);
        ctrl->SetFailed("invalid response frame header");
        return;
      }
      frame_buf.resize(fh.total_size);
      std::memcpy(frame_buf.data(), raw_header, kFixedHeaderSize);
      size_t remaining = fh.total_size - kFixedHeaderSize;
      if (remaining > 0) {
        if (!RecvExact(m_clientfd, frame_buf.data() + kFixedHeaderSize,
                       remaining, deadline, error)) {
          closeConnection(true);
          ctrl->SetFailed(error.empty() ? "recv response body error" : error);
          return;
        }
      }
    } else {
      uint32_t total_len_be = 0;
      if (!RecvExact(m_clientfd, reinterpret_cast<char*>(&total_len_be), 4,
                     deadline, error)) {
        closeConnection(true);
        ctrl->SetFailed(error.empty() ? "recv response length error" : error);
        return;
      }
      uint32_t total_len = ntohl(total_len_be);
      if (total_len > kMaxFrameSize) {
        closeConnection(true);
        ctrl->SetFailed("response too large");
        return;
      }
      frame_buf.resize(4 + static_cast<size_t>(total_len));
      std::memcpy(frame_buf.data(), &total_len_be, 4);
      if (total_len > 0 &&
          !RecvExact(m_clientfd, frame_buf.data() + 4, total_len, deadline,
                     error)) {
        closeConnection(true);
        ctrl->SetFailed(error.empty() ? "recv response body error" : error);
        return;
      }
    }
  }

  ProtocolMessage resp_msg;
  {
    ScopedTimer dec(RuntimeStats::DECODE_RES);
    NoncontiguousBuffer resp_buf(frame_buf.data(), frame_buf.size());
    ClientContextPtr ctx_ptr = std::make_shared<ClientContext>(ctx);
    int dec_ret = _clientCodec->ZeroCopyDecode(ctx_ptr, resp_buf, resp_msg);
    if (dec_ret != xrpc::kCodecOk) {
      closeConnection(true);
      ctrl->SetFailed("decode response error, code=" +
                      std::to_string(dec_ret));
      return;
    }
  }

  if (_useXrpcProtocol && resp_msg.request_id != request_id) {
    closeConnection(true);
    ctrl->SetFailed("response request_id mismatch");
    return;
  }
  if (resp_msg.ret_code != 0) {
    std::string message = "rpc error code=" + std::to_string(resp_msg.ret_code);
    if (!resp_msg.error_msg.empty()) {
      message += ": " + resp_msg.error_msg;
    }
    ctrl->SetFailed(message);
    return;
  }

  {
    ScopedTimer des(RuntimeStats::DESERIALIZE_RES);
    if (!response->ParseFromString(resp_msg.body)) {
      closeConnection(true);
      ctrl->SetFailed("parse response error");
      return;
    }
  }
}
