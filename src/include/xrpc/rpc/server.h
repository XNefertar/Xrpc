#ifndef XRPC_RPC_SERVER_H_
#define XRPC_RPC_SERVER_H_

#include <google/protobuf/descriptor.h>
#include <google/protobuf/service.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>

class RpcServer {
 public:
  RpcServer();
  void NotifyService(google::protobuf::Service* service);
  ~RpcServer();

  // 启动 RPC 服务节点，开始提供远程网络调用服务
  void Run();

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

  void OnConnection(const muduo::net::TcpConnectionPtr& conn);
  void OnMessage(const muduo::net::TcpConnectionPtr& conn,
                 muduo::net::Buffer* buffer, muduo::Timestamp receive_time);
};

#endif  // XRPC_RPC_SERVER_H_
