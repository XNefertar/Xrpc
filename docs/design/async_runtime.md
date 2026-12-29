# Xrpc 异步 RPC Runtime 设计（Phase 3）

> 状态：已实现 / 已验证（基于 2026-12-29 当前仓库与 CTest 结果）
> 适用范围：`RpcChannel::CallMethodAsync`、`Future/Promise`、`PendingRequest`、客户端 Deadline

## 1. 为什么需要这个设计

P0 阶段的客户端虽然保证了正确性，但 `CallMethod` 仍是“一个 Channel 一个阻塞调用”的模型：

- `done` 回调只能在同步返回前调用，无法真正异步完成；
- 调用方线程阻塞在 `recv` 上，无法在等待期间处理其他请求或超时取消；
- 同一 Channel 的并发调用只能靠互斥串行化，吞吐受限；
- 服务端返回未知/延迟响应或连接断开时，缺少统一的 PendingRequest 生命周期管理。

异步 Runtime 的目标是在不破坏 Protobuf `Service/Stub` 兼容接口的前提下，提供：

- `Future<Response> CallMethodAsync(...)` 异步调用接口；
- 同一连接多请求并发（XRpc 通过 `request_id` 匹配，Legacy 保持 FIFO 兼容语义）；
- 每个请求完整的状态机与一次性完成保证；
- 入口创建、全链路共享的绝对 Deadline；
- 超时、取消、连接关闭和重复/迟到响应的安全清理。

## 2. 解决了什么问题

1. **同步阻塞**：调用线程不再等待网络响应，可继续提交其他异步请求。
2. **多路复用**：`RpcChannel` 内部使用独立 I/O 线程 + 非阻塞 socket + `poll`，一条连接可同时承载多个在途请求；XRpc 响应按 `request_id` 校验匹配，乱序响应也能正确归位。
3. **生命周期**：`PendingRequest` 使用原子状态机，响应、超时、取消、连接关闭竞争时只能完成一次。
4. **Deadline**：入口创建 `steady_clock::time_point`，服务发现、TCP connect、发送、接收以及请求超时扫描都使用剩余时间，不在各阶段重置超时。
5. **取消**：`Future::Cancel()` / `RpcChannel::CancelRequest(request_id)` / `Controller::StartCancel()` 通过 I/O 线程任务队列协作式取消，不直接跨线程访问 PendingRequest 表。
6. **服务端超时**：请求携带的 `timeout` 被服务端转换为绝对 Deadline 并传入 `Controller`；异步业务超时后服务端返回 `DEADLINE_EXCEEDED` 并触发协作式取消。

## 3. 可选方案

| 方案 | 优点 | 缺点 | 结论 |
|---|---|---|---|
| 继续同步阻塞 | 简单、兼容现有代码 | 无法真正异步、超时/取消受限、单连接串行 | 不满足目标 |
| 每请求开线程做阻塞调用 | 实现快 | 线程爆炸、不可控、不是真正的异步网络模型 | 拒绝 |
| 引入独立事件循环库/框架 | 功能强 | 增加新依赖、与 Muduo 服务端模型重复 | 暂不引入 |
| 每 Channel 独立 I/O 线程 + 非阻塞 `poll` | 不增加外部依赖、库内部自洽、支持多路复用与定时器 | 每 Channel 一个线程（后续可演进共享 EventLoop/连接池） | **采用** |
| 共享全局 EventLoop | 线程数少 | 需处理连接归属、跨线程回调与更多共享状态；Phase 3 复杂度更高 | 后续演进 |

当前选择“每 Channel 独立 I/O 线程 + 非阻塞 socket + poll + 任务队列”，优先保证正确性和可验证性，不一次性引入复杂连接池或 Muduo 客户端依赖。

## 4. 具体实现

### 4.1 核心组件

- `Future<T>` / `Promise<T>`（`src/include/xrpc/rpc/future.h`）
  - `Wait` / `WaitFor` / `Get(status)` / `Then` / `Cancel` / 请求 ID 元信息；
  - 状态受 mutex + condition_variable 保护，只完成一次。
- `RpcStatus`（`src/include/xrpc/rpc/status.h`）
  - 复用统一 `RpcErrorCode`，区分框架错误与业务响应。
- `PendingRequest`（`src/include/xrpc/rpc/pending_request.h`）
  - 状态：`CREATED -> DISPATCHED -> {COMPLETED, TIMED_OUT, CANCELLED, FAILED}`；
  - 保存 `request_id`、绝对 `deadline`、请求元信息和一次性回调；
  - `Complete` 使用原子 CAS，保证超时/响应/取消竞争只触发一次回调。
- `AsyncRuntime`（`src/rpc/channel.cc` 内部）
  - 每 Channel 延迟启动一个 I/O 线程；
  - 使用 wake pipe 唤醒 `poll`，任务队列跨线程提交请求/取消；
  - PendingRequest map 仅由 I/O 线程访问；Legacy 使用 FIFO 队列；
  - 连接断开时将全部 PendingRequest 标记为 `CONNECTION_CLOSED`；
  - 未知、重复或超时后的迟到响应直接丢弃并记录日志；
  - 到期扫描与响应处理在同一个 I/O 线程串行执行。

### 4.2 接口

```cpp
template <typename Response>
Future<Response> RpcChannel::CallMethodAsync(
    const google::protobuf::MethodDescriptor* method,
    const google::protobuf::Message* request,
    std::chrono::milliseconds timeout = std::chrono::milliseconds(0),
    google::protobuf::RpcController* controller = nullptr);
```

- `timeout <= 0` 时使用配置 `rpc_timeout_ms`（默认 1000ms）；
- `Response` 需继承 `google::protobuf::Message`；
- 原有 `RpcChannel::CallMethod(...)` 保留，内部基于异步调用封装；
- 同步 `CallMethod` 若在 Channel 自身 I/O 线程中调用，会立即返回失败而不阻塞等待；
- 同步路径的 `done` 在成功/失败/超时路径恰好调用一次。

### 4.3 请求状态转换

```
CREATED ──TryDispatch──▶ DISPATCHED
   │                         │
   ├──timeout/cancel/conn──▶ TIMED_OUT / CANCELLED / FAILED
   └──────────┐              ├──response──▶ COMPLETED / FAILED
              ▼              ▼
         终态：COMPLETED / TIMED_OUT / CANCELLED / FAILED（不可再转换）
```

### 4.4 Deadline 语义

- 客户端入口创建绝对 `steady_clock` Deadline；
- 服务发现等待、非阻塞 `connect`、`poll` 等待、发送/接收全部使用同一 Deadline 计算剩余时间；
- 请求超时后标记 `TIMED_OUT` 并返回 `DEADLINE_EXCEEDED`；
- 服务端收到 `timeout` 后记录服务端 Deadline，并设置 EventLoop 定时器；超时触发 `Controller::StartCancel()` 与 `DEADLINE_EXCEEDED` 响应；
- 客户端超时后不会复用该请求的上下文；服务端迟到响应会被客户端作为未知/迟到响应丢弃。

### 4.5 取消语义

- `Future::Cancel()` 通过 `RpcCallHandle` 向 I/O 线程提交取消任务；
- 取消是协作式的：若请求已完成、已超时或响应已到达，取消无效；
- `Controller::StartCancel()` 可通知已注册的取消回调/handler；
- 服务端业务可通过 `Controller::IsCanceled()` / `HasDeadline()` / `RemainingMs()` 检查协作状态。

## 5. 限制

1. 每个 `RpcChannel` 当前持有一个独立 I/O 线程；高连接数场景需要连接池或共享 EventLoop，尚未实现。
2. ZK 模式首次异步调用在调用方线程执行服务发现（`ZookeeperClient::Start` / `GetChildren`），会阻塞调用方直到发现完成或 Deadline 超时；不是完全非阻塞的服务发现。
3. 客户端超时目前不会发送显式 Cancel 协议帧，服务端只能通过请求携带的 `timeout` 自行判断 Deadline。
4. Legacy 协议没有 `request_id`，响应仍按 FIFO 匹配；如果 Legacy 服务端乱序回包，无法像 XRpc 一样精确关联。
5. 服务端业务仍在 IO 线程同步执行；Phase 4 的 Worker 线程池完成前，同步慢业务会阻塞服务端 IO 线程及超时定时器。
6. 服务端若异步业务在超时后永远不调用 `done`，请求上下文会保留到服务关闭，以避免业务继续访问已释放的 request/response。
7. `Future::Then` 回调在完成线程（通常是 I/O 线程）执行；回调内不得执行同步阻塞 RPC 或销毁 Channel。

## 6. 如何验证设计正确性

已落地测试：

- `tests/test_future.cc`：Future/Promise 正常值、错误、Then、Cancel、跨线程完成、重复完成忽略；
- `tests/test_pending_request.cc`：状态转换、重复完成拒绝、超时后迟到完成忽略；
- `tests/test_channel_async.cc`：
  - XRpc 多请求乱序响应 + 重复响应 + 未知 request_id 丢弃；
  - 客户端 Deadline 超时 + 迟到响应安全丢弃；
  - 连接断开失败清理 + 自动重连；
  - Legacy 异步 FIFO 匹配；
  - `Future::Cancel()` 返回 `CANCELLED`；
  - 在 I/O 线程中调用同步 `CallMethod` 被拒绝而不阻塞。
- `tests/test_channel.cc`：同步调用 Deadline 与 `done` 恰好一次；
- `tests/test_controller.cc`：失败状态、取消回调一次性、取消 handler、Deadline 查询。

执行方式：

```bash
cmake -S . -B build -DXRPC_BUILD_TESTS=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

验证状态：

- Debug CTest：6/6 通过；
- ASan + UBSan CTest：6/6 通过；
- TSan CTest：6/6 通过；
- 手工端到端验证：真实 `RpcServer` 上 Legacy/XRpc 同步与异步调用各 5/5 成功。

## 7. 如何证明优化有效

Phase 3 的正确性验证不等于性能结论。当前不宣称吞吐或延迟提升；后续 Benchmark 必须：

- 对比优化前后、同步/异步、不同线程/连接数；
- 记录编译选项、运行环境、测试参数、原始 QPS/P50/P95/P99/RSS/CPU；
- 单独测量每 Channel I/O 线程的线程开销，评估共享 EventLoop/连接池收益；
- 不编造未执行实验的性能数据。

## 8. 下一步

- Phase 4 已实现服务端有界 Worker 线程池、超时/过载保护与 Completion 回到连接 EventLoop，详见 [server_concurrency.md](./server_concurrency.md)；
- Phase 5 服务治理：长生命周期 RegistryClient 会话恢复、LB 健康过滤、幂等重试与熔断；
- 客户端连接池、共享 EventLoop 与 ZK 异步发现；
- 统一指标：PendingRequest 数量、超时/取消/重连/迟到响应计数。
