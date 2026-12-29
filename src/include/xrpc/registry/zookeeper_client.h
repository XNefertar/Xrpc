#ifndef XRPC_REGISTRY_ZOOKEEPER_CLIENT_H_
#define XRPC_REGISTRY_ZOOKEEPER_CLIENT_H_

#include <zookeeper/zookeeper.h>

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

struct ZookeeperClientState;

// ZooKeeper 客户端封装，负责连接 ZK 服务器、创建/查询节点。
// 对象必须保持存活直到所有 Watch 使用结束；析构会先阻止新回调并等待
// 在途回调退出，再关闭 zhandle，避免回调访问已销毁对象。
class ZookeeperClient {
 public:
  ZookeeperClient();
  ~ZookeeperClient();

  ZookeeperClient(const ZookeeperClient&) = delete;
  ZookeeperClient& operator=(const ZookeeperClient&) = delete;

  // 连接 ZK，最多等待 timeout_ms；失败返回 false，不退出进程、不永久阻塞。
  bool Start(int timeout_ms = 5000);

  // 主动停止并关闭连接，可重复调用。
  void Stop();

  bool IsConnected() const;

  // 在 ZK 中创建节点（已存在视为成功）；失败返回 false，不退出进程。
  bool Create(const char* path, const char* data, int datalen, int state = 0);

  // 获取指定 znode 节点的值；失败返回空字符串。
  std::string GetData(const char* path);
  bool GetData(const char* path, std::string& out);

  // 获取子节点；失败返回空列表。使用带 out 的重载可区分空列表与查询失败。
  std::vector<std::string> GetChildren(const char* path, bool watch = false);
  bool GetChildren(const char* path, std::vector<std::string>& out,
                   bool watch = false);

  // 兼容旧代码的公开状态字段（新实现内部状态由 ZookeeperClientState 维护）。
  std::mutex cv_mutex;
  std::condition_variable cv;
  bool is_connected = false;

 private:
  std::shared_ptr<ZookeeperClientState> state_;
};

#endif  // XRPC_REGISTRY_ZOOKEEPER_CLIENT_H_
