#ifndef XRPC_REGISTRY_ROUTE_MANAGER_H_
#define XRPC_REGISTRY_ROUTE_MANAGER_H_

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

// 前向声明
class ZookeeperClient;

// 本地路由表管理器（单例模式）
// 使用 RCU（Read-Copy-Update）模式实现无锁读取
class RouteManager {
  using RouteTable =
      std::unordered_map<std::string, std::vector<std::string>>;

 private:
  RouteManager() : _curRouteTable(std::make_shared<RouteTable>()) {}
  std::shared_ptr<const RouteTable> _curRouteTable;
  // 仅保存由调用方保证生命周期的 ZK 句柄；当前实现不缓存裸指针。
  std::mutex _writeMutex;

 public:
  std::vector<std::string> GetRouteNodes(const std::string& path) const;
  void UpdateRouteTable(const std::string& path, ZookeeperClient* client,
                        bool watch = false);
  static RouteManager* GetInstance();
};

#endif  // XRPC_REGISTRY_ROUTE_MANAGER_H_
