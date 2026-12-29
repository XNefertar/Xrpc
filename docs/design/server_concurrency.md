# Xrpc 服务端并发模型设计（Phase 4）

## 1. 目标

Phase 4 解决 P1-01：服务端 IO 线程直接执行同步业务方法，慢业务会阻塞同一 IO 线程上的其他连接及超时定时器。目标链路：

```
Reactor
  -> Protocol Decoder（连接所属 IO 线程）
  -> Request Dispatcher（协议识别、路由、准入控制）
  -> Bounded Worker Thread Pool
  -> Business Service
  -> Completion Queue（EventLoop::runInLoop）
  -> Original EventLoop（响应编码与发送）
  -> Client
```

不修改 Protobuf 接口与 XRpc 协议帧格式。

## 2. 组件与实现

### 2.1 BoundedThreadPool

位置：`src/include/xrpc/rpc/worker_pool.h`、`src/rpc/worker_pool.cc`

- 固定数量 Worker 线程（默认 8）。
- 有界排队容量：在途任务总数上限为 `worker_threads + max_queue_size`，即额外等待队列最多 `max_queue_size` 个任务。
- `TrySubmit` 不阻塞；容量满或已停止时返回 `false`，由分发器快速返回 `SERVER_OVERLOADED`。
- Worker 边界捕获所有业务异常，异常不会逃逸到 IO 线程。
- `Stop` 幂等：停止接收新任务、丢弃尚未开始的任务、等待正在执行的任务结束。

### 2.2 请求分发与准入控制

位置：`src/rpc/server.cc`

1. IO 线程完成协议解码、服务/方法查找、请求/响应 Prototype 创建。
2. 准入控制（`RpcServer::Impl::TryAdmit`）：
   - 全局在途请求上限（`max_inflight_requests`，0 表示不限制）；
   - 按服务/方法并发上限（`ServiceName/MethodName`，0 或缺省表示不限制）。
   - 超过上限立即返回 `SERVER_OVERLOADED`，不进入队列。
3. 创建 `ServerCallContext`，登记到 `PendingRegistry` 并设置服务端 Deadline 定时器。
4. 通过 `BoundedThreadPool::TrySubmit` 提交业务任务；队列满同样返回 `SERVER_OVERLOADED`。
5. Worker 内反序列化请求并调用 `Service::CallMethod`：
   - 连接已关闭则跳过业务并返回 `CONNECTION_CLOSED`；
   - Deadline 已先到则跳过业务并完成清理；
   - 反序列化失败返回 `DESERIALIZE_FAILED`；
   - 业务异常返回 `INTERNAL_ERROR`；
   - 正常完成由 Protobuf `Closure` 触发一次完成。
6. 完成回调通过连接所属 `EventLoop::runInLoop` 回到 IO 线程，仅在目标线程访问连接上下文、Codec 和响应发送逻辑。
7. 超时路径在 IO 线程触发 `Controller::StartCancel` 并发送 `DEADLINE_EXCEEDED`；迟到完成的业务只做上下文清理，不重复发送响应。

### 2.3 生命周期与线程归属

- `ServerCallContext` 在业务完成前由 `PendingRegistry` 持有，避免异步业务继续访问已释放的 request/response。
- 超时先完成、业务后完成时，通过 `PostCleanup` 将清理投递回连接所属 EventLoop，避免跨线程释放与响应读取竞争。
- 连接断开时标记上下文关闭并取消连接上的在途登记；Worker 在执行业务前检查关闭标记。
- 准入令牌 `AdmissionToken` 使用原子状态保证每请求恰好释放一次，并同步更新在途指标与每方法并发计数。

## 3. 配置接口

```cpp
RpcServerOptions options;
options.worker_threads = 8;          // Worker 线程数
options.max_queue_size = 1024;       // 等待队列容量
options.max_inflight_requests = 0;   // 全局在途上限，0 不限
options.method_max_concurrency["UserServiceRpc/Login"] = 16;

RpcServer server(options);
// 或在 Start/Run 之前调用：
server.SetWorkerOptions(8, 1024);
server.SetMaxInflightRequests(4096);
server.SetMethodMaxConcurrency("UserServiceRpc", "Login", 16);

server.NotifyService(&service);
server.Start("127.0.0.1", 8000, false);  // 不注册 ZooKeeper
server.Wait();                           // 运行 EventLoop
server.Stop();                           // 请求退出 EventLoop
```

- Worker 配置在 `Start/Run` 时读取，启动后不再调整线程数与队列容量。
- 方法并发限制可在启动前配置；启动后更新时，新请求使用新限制，已准入请求按旧配额释放。
- 兼容原有 `RpcServer provider; provider.Run();` 用法。

## 4. 指标

`RpcServer::GetMetrics()` 返回 `RpcServerMetrics` 快照：

| 字段 | 含义 |
|---|---|
| `worker_threads` | Worker 线程数 |
| `max_queue_size` | 配置的等待队列容量 |
| `queue_length` | 当前排队任务数 |
| `active_workers` | 当前正在执行任务的 Worker 数 |
| `submitted_requests` | 已通过准入并进入分发流程的请求数 |
| `completed_requests` | 已到达终态（完成/失败/超时）的请求数 |
| `inflight_requests` | 当前在途请求数 |
| `rejected_overloaded` | 因全局/方法并发上限或队列满被拒绝的请求数 |
| `timed_out_requests` | 服务端 Deadline 率先触发的请求数 |
| `avg_queue_wait_ms` | 任务从入队到被 Worker 取出的平均排队时间 |
| `avg_execution_ms` | Worker 执行业务调用（含异常/跳过路径）的平均时间 |

## 5. 测试与验证

新增测试：

- `tests/test_worker_pool.cc`：有界拒绝、队列排空、零队列容量、Stop 后拒绝。
- `tests/test_server_concurrency.cc`：
  - 同一连接两个并发请求在 2 个 Worker 上并行执行；
  - 队列满返回 `SERVER_OVERLOADED`；
  - 按方法并发上限返回 `SERVER_OVERLOADED`，释放后可继续调用；
  - 服务端超时响应、Worker 后续迟到完成与恢复；
  - 业务异常隔离，Worker 与连接继续可用；
  - Legacy 协议经 Worker 分发调用成功；
  - 指标计数与在途请求归零。

验证结果：

- Debug CTest：8/8 通过。
- ASan + UBSan CTest：8/8 通过。
- TSan CTest：8/8 通过。

## 6. 限制与后续

- 未执行性能 Benchmark；不宣称吞吐或延迟提升。
- 业务服务实现需要保证自身线程安全（同一服务对象会被多个 Worker 并发调用）。
- Legacy 协议无 request_id；单连接上多个并发的 Legacy 请求可能乱序完成，需要精确并发关联时应使用 XRpc。
- 异步业务方法若永不调用 `done`，上下文仍保留到服务关闭；后续可结合显式 Cancel 协议进一步清理。
- 每个 Channel 独立 IO 线程、连接池/共享 EventLoop、ZK 异步发现仍属于后续客户端演进。
- 服务治理（长生命周期 RegistryClient、会话恢复、健康过滤、重试、熔断）、可观测性统一与 Fuzz/Benchmark 分别属于后续阶段。
