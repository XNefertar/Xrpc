#include "xrpc/registry/zookeeper_client.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <mutex>
#include <vector>

#include "xrpc/common/application.h"
#include "xrpc/common/logger.h"
#include "xrpc/registry/route_manager.h"

struct ZookeeperClientState {
  std::mutex mutex;
  std::condition_variable cv;
  zhandle_t* handle = nullptr;
  bool connected = false;
  bool closing = false;
  int inflight = 0;
  ZookeeperClient* owner = nullptr;
};

namespace {

void global_watcher(zhandle_t* /*zh*/, int type, int status, const char* path,
                    void* watcherCtx) {
  auto* state = static_cast<ZookeeperClientState*>(watcherCtx);
  if (state == nullptr) return;

  ZookeeperClient* owner = nullptr;
  {
    std::lock_guard<std::mutex> lock(state->mutex);
    if (state->closing || state->owner == nullptr) {
      return;
    }
    owner = state->owner;
    ++state->inflight;
  }

  struct InflightGuard {
    ZookeeperClientState* state;
    ~InflightGuard() {
      std::lock_guard<std::mutex> lock(state->mutex);
      --state->inflight;
      if (state->inflight == 0) state->cv.notify_all();
    }
  } guard{state};

  if (type == ZOO_SESSION_EVENT) {
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      state->connected = (status == ZOO_CONNECTED_STATE);
      state->cv.notify_all();
    }
    {
      std::lock_guard<std::mutex> lock(owner->cv_mutex);
      owner->is_connected = (status == ZOO_CONNECTED_STATE);
    }
    owner->cv.notify_all();
    if (status == ZOO_EXPIRED_SESSION_STATE) {
      LOG(ERROR) << "ZK session expired; route refresh requires recovery";
    }
    return;
  }

  if (type == ZOO_CHILD_EVENT && path != nullptr) {
    LOG(INFO) << "ZOO_CHILD_EVENT triggered for path: " << path;
    RouteManager::GetInstance()->UpdateRouteTable(std::string(path), owner,
                                                   true);
  }
}

}  // namespace

ZookeeperClient::ZookeeperClient() = default;

ZookeeperClient::~ZookeeperClient() {
  Stop();
}

bool ZookeeperClient::Start(int timeout_ms) {
  if (state_ != nullptr) {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->connected && !state_->closing) return true;
  }
  Stop();

  std::string host =
      Application::GetInstance().GetConfig().Load("zookeeperip");
  std::string port =
      Application::GetInstance().GetConfig().Load("zookeeperport");
  if (host.empty() || port.empty()) {
    LOG(ERROR) << "zookeeperip/zookeeperport is not configured";
    return false;
  }
  std::string connstr = host + ":" + port;

  auto state = std::make_shared<ZookeeperClientState>();
  state->owner = this;
  state_ = state;

  zoo_set_debug_level(ZOO_LOG_LEVEL_WARN);
  zhandle_t* zh =
      zookeeper_init(connstr.c_str(), global_watcher, 6000, nullptr,
                     state.get(), 0);
  if (zh == nullptr) {
    LOG(ERROR) << "zookeeper_init error";
    std::lock_guard<std::mutex> lock(state->mutex);
    state->owner = nullptr;
    state_.reset();
    return false;
  }
  {
    std::lock_guard<std::mutex> lock(state->mutex);
    state->handle = zh;
  }

  std::unique_lock<std::mutex> lock(state->mutex);
  bool ready = state->cv.wait_for(
      lock, std::chrono::milliseconds(timeout_ms),
      [&] { return state->connected || state->closing; });
  bool connected = ready && state->connected;
  if (!connected) {
    LOG(ERROR) << "connect to ZooKeeper timed out after " << timeout_ms
               << "ms";
  }
  lock.unlock();
  if (!connected) {
    Stop();
    return false;
  }
  {
    std::lock_guard<std::mutex> lock(cv_mutex);
    is_connected = true;
  }
  cv.notify_all();
  return true;
}

void ZookeeperClient::Stop() {
  auto state = state_;
  if (!state) return;
  zhandle_t* zh = nullptr;
  {
    std::unique_lock<std::mutex> lock(state->mutex);
    state->closing = true;
    state->connected = false;
    state->cv.wait(lock, [&] { return state->inflight == 0; });
    state->owner = nullptr;
    zh = state->handle;
    state->handle = nullptr;
  }
  {
    std::lock_guard<std::mutex> lock(cv_mutex);
    is_connected = false;
  }
  cv.notify_all();
  if (zh != nullptr) {
    zookeeper_close(zh);
  }
  if (state_ == state) state_.reset();
}

bool ZookeeperClient::IsConnected() const {
  auto state = state_;
  if (!state) return false;
  std::lock_guard<std::mutex> lock(state->mutex);
  return state->connected && !state->closing;
}

bool ZookeeperClient::Create(const char* path, const char* data, int datalen,
                             int state) {
  if (path == nullptr) return false;
  auto s = state_;
  if (!s) return false;
  zhandle_t* zh = nullptr;
  {
    std::lock_guard<std::mutex> lock(s->mutex);
    if (s->closing || s->handle == nullptr) return false;
    zh = s->handle;
  }
  int flag = zoo_exists(zh, path, 0, nullptr);
  if (flag == ZOK) return true;
  if (flag != ZNONODE) {
    LOG(ERROR) << "zoo_exists failed for path [" << path << "], code=" << flag;
    return false;
  }
  char path_buffer[512] = {0};
  int bufferlen = static_cast<int>(sizeof(path_buffer));
  flag = zoo_create(zh, path, data, datalen, &ZOO_OPEN_ACL_UNSAFE, state,
                    path_buffer, bufferlen);
  if (flag == ZOK || flag == ZNODEEXISTS) {
    LOG(INFO) << "znode create success... path:" << path;
    return true;
  }
  LOG(ERROR) << "znode create failed... path:" << path << ", code=" << flag;
  return false;
}

bool ZookeeperClient::GetData(const char* path, std::string& out) {
  out.clear();
  if (path == nullptr) return false;
  auto s = state_;
  if (!s) return false;
  zhandle_t* zh = nullptr;
  {
    std::lock_guard<std::mutex> lock(s->mutex);
    if (s->closing || s->handle == nullptr) return false;
    zh = s->handle;
  }
  char buf[65536];
  int bufferlen = static_cast<int>(sizeof(buf));
  int flag = zoo_get(zh, path, 0, buf, &bufferlen, nullptr);
  if (flag != ZOK) {
    LOG(ERROR) << "zoo_get error for path [" << path << "], code=" << flag;
    return false;
  }
  if (bufferlen < 0) return false;
  size_t len = std::min(static_cast<size_t>(bufferlen), sizeof(buf));
  out.assign(buf, len);
  return true;
}

std::string ZookeeperClient::GetData(const char* path) {
  std::string out;
  GetData(path, out);
  return out;
}

bool ZookeeperClient::GetChildren(const char* path,
                                  std::vector<std::string>& out, bool watch) {
  out.clear();
  if (path == nullptr) return false;
  auto s = state_;
  if (!s) return false;
  zhandle_t* zh = nullptr;
  {
    std::lock_guard<std::mutex> lock(s->mutex);
    if (s->closing || s->handle == nullptr) return false;
    zh = s->handle;
  }
  String_vector children;
  std::memset(&children, 0, sizeof(children));
  int flag = zoo_get_children(zh, path, watch, &children);
  if (flag != ZOK) {
    LOG(ERROR) << "zoo_get_children for path [" << path
               << "] error! code=" << flag;
    return false;
  }
  if (children.count > 0) {
    out.reserve(static_cast<size_t>(children.count));
    for (int i = 0; i < children.count; ++i) {
      out.emplace_back(children.data[i]);
    }
  }
  deallocate_String_vector(&children);
  return true;
}

std::vector<std::string> ZookeeperClient::GetChildren(const char* path,
                                                       bool watch) {
  std::vector<std::string> nodes;
  GetChildren(path, nodes, watch);
  return nodes;
}
