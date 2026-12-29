#ifndef XRPC_RPC_CHANNEL_H_
#define XRPC_RPC_CHANNEL_H_

#include <unistd.h>
#include <google/protobuf/service.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>

#include "xrpc/codec/codec.h"

class ZookeeperClient;
class LoadBalancer;

// 客户端 RPC 通道，继承 google::protobuf::RpcChannel。
// 当前同步实现通过互斥锁保证同一 Channel 的并发调用串行安全；
// 所有网络阶段共享入口创建的 absolute deadline。
class RpcChannel : public google::protobuf::RpcChannel {
 public:
  explicit RpcChannel(bool connectNow, bool useXrpc = false);
  RpcChannel(const std::string& ip, uint16_t port, bool useXrpc = false);
  ~RpcChannel() override;

  void CallMethod(const ::google::protobuf::MethodDescriptor* method,
                  ::google::protobuf::RpcController* controller,
                  const ::google::protobuf::Message* request,
                  ::google::protobuf::Message* response,
                  ::google::protobuf::Closure* done) override;

 private:
  using Clock = std::chrono::steady_clock;
  using TimePoint = Clock::time_point;

  int m_clientfd;
  std::string service_name;
  std::string m_ip;
  uint16_t m_port = 0;
  std::string method_name;
  int m_idx;

  bool _useXrpcProtocol;
  bool _directMode = false;
  std::unique_ptr<ClientCodec> _clientCodec;

  std::mutex _callMutex;
  std::shared_ptr<ZookeeperClient> _zkClient;
  std::unique_ptr<LoadBalancer> _loadBalancer;
  std::atomic<uint64_t> _nextRequestId{1};

  bool ensureConnected(const std::string& service, const std::string& method,
                       TimePoint deadline, std::string& error);
  bool newConnect(const char* ip, uint16_t port, TimePoint deadline,
                  std::string& error);
  void closeConnection(bool reset_discovery);
  std::string QueryServiceHost(ZookeeperClient* zkclient,
                               const std::string& service,
                               const std::string& method, int& idx);

  bool SendAll(int fd, const char* data, size_t len, TimePoint deadline,
               std::string& error);
  bool RecvExact(int fd, char* buf, size_t size, TimePoint deadline,
                 std::string& error);
};

#endif  // XRPC_RPC_CHANNEL_H_
