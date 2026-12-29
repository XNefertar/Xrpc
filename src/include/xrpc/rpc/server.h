#ifndef XRPC_RPC_SERVER_H_
#define XRPC_RPC_SERVER_H_

#include <google/protobuf/descriptor.h>
#include <google/protobuf/service.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>

struct RpcServerOptions {
  // Number of worker threads executing business methods off the IO threads.
  size_t worker_threads = 8;
  // Maximum number of tasks waiting for a worker in addition to the tasks
  // currently executing. 0 only allows immediate worker capacity.
  size_t max_queue_size = 1024;
  // Maximum number of admitted in-flight requests; 0 means no global limit.
  size_t max_inflight_requests = 0;
  // Per-method concurrency limits keyed by "ServiceName/MethodName".
  // A missing entry or 0 means no per-method limit.
  std::unordered_map<std::string, size_t> method_max_concurrency;
};

struct RpcServerMetrics {
  size_t worker_threads = 0;
  size_t max_queue_size = 0;
  size_t queue_length = 0;
  size_t active_workers = 0;
  uint64_t submitted_requests = 0;
  uint64_t completed_requests = 0;
  uint64_t inflight_requests = 0;
  uint64_t rejected_overloaded = 0;
  uint64_t timed_out_requests = 0;
  double avg_queue_wait_ms = 0.0;
  double avg_execution_ms = 0.0;
};

class RpcServer {
 public:
  RpcServer();
  explicit RpcServer(const RpcServerOptions& options);
  void NotifyService(google::protobuf::Service* service);
  ~RpcServer();

  // Configure before Start/Run. Worker settings are read when the server starts.
  void SetWorkerOptions(size_t worker_threads, size_t max_queue_size);
  void SetMaxInflightRequests(size_t max_inflight_requests);
  void SetMethodMaxConcurrency(const std::string& service_name,
                               const std::string& method_name,
                               size_t max_inflight);

  RpcServerMetrics GetMetrics() const;

  // Starts listening without blocking; call Wait() to run the event loop.
  // register_zookeeper controls whether methods are published to ZooKeeper.
  bool Start(const std::string& ip, int port, bool register_zookeeper = true);
  // Blocking API kept for the existing example: loads ip/port from config,
  // registers to ZooKeeper when available, then runs the event loop.
  void Run();
  void Wait();
  void Stop();

 private:
  struct Impl;

  muduo::net::EventLoop event_loop;

  struct ServiceInfo {
    google::protobuf::Service* service;
    std::unordered_map<std::string, const google::protobuf::MethodDescriptor*>
        method_map;
  };

  std::unordered_map<std::string, ServiceInfo> service_map;
  std::unique_ptr<Impl> impl_;

  void RegisterToZooKeeper(const std::string& ip, int port);
  void OnConnection(const muduo::net::TcpConnectionPtr& conn);
  void OnMessage(const muduo::net::TcpConnectionPtr& conn,
                 muduo::net::Buffer* buffer, muduo::Timestamp receive_time);
};

#endif  // XRPC_RPC_SERVER_H_
