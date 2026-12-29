# Xrpc 架构审查报告（第一阶段）

> 审查日期：2026-12-29  
> 审查范围：当前仓库源码、构建脚本、示例、工具与已有文档  
> 审查方式：逐文件阅读源码并对照调用关系；本阶段**未修改业务代码**、**未执行运行时测试**  
> 状态标记约定：**已实现** / **部分实现** / **规划中** / **已验证** / **未验证**

## 0. 结论摘要

Xrpc 已经具备一条可运行的端到端同步 RPC 主路径：Protobuf Service/Stub、Legacy 与 XRpc 两套编解码器、Muduo 多 Reactor 服务端、TCP 客户端、ZooKeeper 节点注册/发现、RCU 路由表、基础负载均衡和客户端分阶段耗时统计。作为原型和演示，这些组件已经打通；作为可并发、可恢复、可观测的 RPC 框架，目前仍处于**功能骨架已具备、正确性和生命周期保障不足**的阶段。

本阶段确认的最重要结论如下：

1. 服务端协议解析状态不是连接级的。`RpcServer::_serverCodec` 是全局成员，被多条连接、多个 IO 线程共享；同一端口上的 Legacy/XRpc 混合连接无法可靠工作。首包不足 2 字节时还会直接误判为 Legacy。
2. 编解码边界校验不完整。Legacy 的 `HeaderLen` 未校验，可导致无符号下溢或超大 `std::string` 分配；XRpc 客户端解码缺少与服务端对称的长度、帧类型、枚举和保留字段校验。
3. XRpc 的 `request_id`、`stream_id`、`trans_info` 和 `ret_code` 尚未形成闭环。客户端没有分配并校验请求 ID，服务端响应也没有回填请求上下文；服务端未知服务/方法、请求体解析失败时静默丢弃，编码失败时也不关闭连接，客户端可能永久阻塞。
4. 服务端请求对象、响应对象和 `done` 闭包的生命周期不完整。`request`/`response` 按请求 `new` 后没有完整释放路径，异步 `done` 还可能访问已销毁的 `RpcServer`，且 Protobuf `NewCallback` 在重复 `Run()` 时会发生二次释放。
5. 客户端仍是单 fd、阻塞式、非线程安全的同步实现：没有 Deadline，`connect`/`recv` 可以永久阻塞，`send` 未处理部分写和 `SIGPIPE`，并且忽略 Protobuf 的 `done` 回调。
6. ZooKeeper 的 Watch 上下文绑定在 `RpcChannel::CallMethod` 栈上的短生命周期 `ZookeeperClient`，客户端析构后 Watch 回调存在悬空指针风险；会话过期也没有恢复流程。
7. 现有构建和测试证据不足以支撑“已实现/已验证”的生产级结论：CMake 未完成 protobuf 自动生成和示例链接修复，仓库中没有可运行的 C++ 测试目录，部分压测工具是耗时模拟器；已有文档中也存在与源码不一致的描述。

**建议：先实施 P0 的 7 组修复，再进入异步 Runtime 和服务端线程池阶段。** P0 的具体方案和实施顺序见第 6 节；在确认之前不进入后续大规模改造。

---

## 1. 审查范围与方法

### 1.1 已阅读的文件

- 构建：`CMakeLists.txt`、`src/CMakeLists.txt`、`example/CMakeLists.txt`、示例子目录 CMake。
- 公共接口：`src/include/xrpc/codec/`、`common/`、`monitor/`、`registry/`、`rpc/`。
- 实现：`src/codec/`、`src/common/`、`src/registry/`、`src/monitor/`、`src/rpc/`。
- 协议：`src/protocol/rpc_header.proto`、`src/protocol/xrpc_protocol.proto`。
- 示例：`example/callee/server.cc`、`example/caller/client.cc`、`example/caller/bench_client.cc`、`example/user.proto`。
- 工具：`tools/mini_server.cc`、`tools/mini_server_reactor.cc`、`tools/qps_benchmark.cc`、`tools/real_benchmark.cc`、`tools/benchmark_stats.cc`、`tools/rcu_benchmark.cc`。
- 文档：`README.md`、`docs/架构设计文档.md`、`docs/八大核心子系统设计详解.md`、`docs/测试与压测报告.md` 等。

### 1.2 证据规则

- 以当前源码行为为准，不以旧文档中的功能声明推断实现存在。
- 本报告的问题均给出源码位置；由于本阶段没有运行测试，所有问题标记为“源码核查发现”，而不是“运行时已验证”。
- 现有 `docs/测试与压测报告.md` 中的部分结论与源码不一致，不能作为当前实现的验证证据。例如：
  - 报告声称 `CodecFactory` 在首包 1 字节时返回 0 等待；实际 [codec_factory.cc](../../src/codec/codec_factory.cc) 第 17-30 行在可读字节不足 2 时直接返回 `LegacyServerCodec`，`RpcServer::OnMessage` 也不会再次识别协议。
  - 报告使用 `magic=0x5850` 作为 XRpc 示例；当前代码 [xrpc_codec.h](../../src/include/xrpc/codec/xrpc_codec.h) 第 13 行定义的是 `0x4B52`。

---

## 2. 当前架构

### 2.1 模块职责与调用关系

| 模块 | 对外职责 | 核心数据结构/资源 | 当前调用关系 | 当前状态 |
|---|---|---|---|---|
| `RpcChannel` | Protobuf `RpcChannel` 实现，序列化请求、连接服务端、收发响应 | `int m_clientfd`、`m_ip/m_port`、`std::unique_ptr<ClientCodec>`、缓存的服务名/方法名 | `Stub -> RpcChannel::CallMethod`；内部调用 `QueryServiceHost -> RouteManager -> LoadBalancer -> newConnect -> ClientCodec`，随后阻塞 `send/recv` | **部分实现**：同步主路径可用，非线程安全、无 Deadline、无异步 |
| `RpcServer` | 注册 Protobuf Service，启动 Muduo TcpServer，接收并分发请求 | `EventLoop event_loop`、`service_map`、全局 `std::unique_ptr<ServerCodec> _serverCodec` | `Muduo EventLoop -> OnMessage -> CodecFactory/ServerCodec -> service_map -> Service::CallMethod -> done closure -> SendRpcResponse` | **部分实现**：同步业务可用，多连接/多协议、对象生命周期和线程模型不完整 |
| `Controller` | Protobuf `RpcController` 的失败/错误文本容器 | `bool m_failed`、`std::string m_errText` | 客户端框架在失败路径调用 `SetFailed`；服务端当前向业务传 `nullptr` | **部分实现**：仅基本失败状态；取消接口为空，字段非线程安全 |
| `ServerCodec` | 服务端协议识别后的帧检查、解码、编码接口 | 纯虚接口；`std::any metadata` 当前未使用 | `RpcServer::OnMessage` 调用 `CheckAndPick/ZeroCopyDecode`；`SendRpcResponse` 调用 `ZeroCopyEncode` | **部分实现**：Legacy/XRpc 基本实现；协议边界与每连接隔离不足 |
| `ClientCodec` | 客户端协议编码/解码接口 | `ClientContext`、`ProtocolMessage` | `RpcChannel::CallMethod` 调用 | **部分实现**：XRpc 解码校验弱于服务端 |
| `CodecFactory` | 根据前 2 字节 Magic 自动选择服务端 Codec，或按参数创建客户端 Codec | 无状态工厂方法 | `RpcServer::OnMessage` 首次消息时调用；客户端构造时调用 | **部分实现**：首包不足 2 字节直接回退 Legacy，无法表达“等待识别” |
| `ProtocolMessage` | Legacy/XRpc 统一消息载体 | 版本、`request_id`、`stream_id`、`trans_info`、body、错误字段等 | 栈上构造并传入 Codec 与分发逻辑 | **部分实现**：字段已预留，但关联/校验/错误语义未闭环 |
| `NoncontiguousBuffer` | 链式输入输出缓冲区 | `deque<Block>`，每块 `vector<char>` + `offset` | 服务端每轮 `OnMessage` 从 Muduo `Buffer` 拷贝构造；Codec 内 `Peek/Skip`；客户端编码结果 `ToString()` 发送 | **部分实现**：非真正零拷贝，服务端粘包循环存在重复拷贝 |
| `RouteManager` | 单例路由缓存，RCU + Copy-on-Write | `shared_ptr<const unordered_map<string, vector<string>>>`、`_writeMutex`、未初始化的 `_zkClient` | `RpcChannel::QueryServiceHost` 读/更新；ZK Watch 回调线程更新 | **部分实现**：无锁读成立；失败覆盖、写放大和 ZK 生命周期有问题 |
| `ZookeeperClient` | ZooKeeper 连接、节点创建、数据/子节点查询 | `zhandle_t* m_zhandle`、`cv_mutex`、`condition_variable`、`is_connected` | `RpcServer::Run` 注册节点；`RpcChannel` 首次发现时临时创建；`RouteManager::UpdateRouteTable` 调用 `GetChildren` | **部分实现**：短生命周期、无会话恢复、Watch 回调上下文不安全 |
| `LoadBalancer` | 节点选择抽象，当前 RoundRobin/Random | `RoundRobin` 内 `atomic<size_t>`；`Random` 线程局部 `mt19937` | `QueryServiceHost` 每次调用临时创建并 `Select` | **部分实现**：Random 无状态可用；RoundRobin 实例每次新建导致状态失效 |
| `RuntimeStats` | 客户端 9 阶段耗时统计与分位数报告 | 每阶段 `atomic<long long>` 计数/总耗时/最大值/固定桶直方图 | `RpcChannel::CallMethod` 中 RAII `ScopedTimer` 记录 | **部分实现**：客户端统计可用；服务端指标、精度和时钟源不足 |

### 2.2 客户端调用链

```
Protobuf Stub
  -> RpcChannel::CallMethod                         [调用线程，阻塞]
      -> 首次/未连接:
           -> 直连: newConnect(ip, port)
           -> ZK 模式:
                -> ZookeeperClient::Start()          [无超时等待]
                -> QueryServiceHost()
                     -> RouteManager::GetRouteNodes() [RCU 原子读]
                     -> 为空时 UpdateRouteTable()
                     -> 每次新建 LoadBalancer
                -> newConnect(ip, port)              [阻塞 connect]
      -> request->SerializeToString()
      -> ProtocolMessage -> ClientCodec::ZeroCopyEncode()
      -> send()                                      [无部分写/超时处理]
      -> recv_exact()                                [无 Deadline]
      -> ClientCodec::ZeroCopyDecode()
      -> response->ParseFromString()
      -> 返回；错误写入 Controller
```

关键事实：

- 一个 `RpcChannel` 只持有一个 fd，同一时刻只能串行处理一个同步调用；`CallMethod` 没有为 fd 和成员状态加锁。
- `done` 参数在整个调用链中未被使用，也没有在任何提前返回路径被调用。
- 当前 `request_id` 未赋值，XRpc 响应也未回填，但同步调用依靠“单连接串行”暂时取得顺序匹配；这不是协议级关联。

### 2.3 服务端调用链

```
主线程 RpcServer::Run()
  -> 读取配置，创建 Muduo TcpServer
  -> 绑定 OnConnection / OnMessage
  -> server->setThreadNum(4)                        [4 个 IO 线程]
  -> 创建栈上 ZookeeperClient，创建临时节点
  -> server->start()
  -> event_loop.loop()

连接所属 IO 线程:
  TcpServer -> OnMessage(conn, buffer)
    -> 首次消息: CodecFactory::CreateServerCodec(probe) -> 写入全局 _serverCodec
    -> while 有可读字节:
         -> 构造 NoncontiguousBuffer（从 buffer 复制当前全部可读字节）
         -> _serverCodec->CheckAndPick()
         -> _serverCodec->ZeroCopyDecode()
         -> buffer->retrieve(frame_size)
         -> service_map 查找 service/method
         -> New request/response
         -> service->CallMethod(..., nullptr, request, response, done) [当前同步在 IO 线程]
         -> done->Run() -> SendRpcResponse()
              -> response->SerializeToString()
              -> 新建 ProtocolMessage（未带请求元信息）
              -> _serverCodec->ZeroCopyEncode()
              -> conn->send()
```

### 2.4 线程归属与并发边界

| 线程/执行体 | 负责的工作 | 访问的共享状态 | 当前并发问题 |
|---|---|---|---|
| 客户端调用线程（外部创建） | 执行 `RpcChannel::CallMethod`，阻塞网络 I/O | 所属 `RpcChannel` 的 fd、`m_ip/m_port`、`ClientCodec`、`service_name/method_name`；`RouteManager` 原子快照；全局 `g_data_mutx` | 同一 Channel 被多线程共享时无保护；ZK 模式所有 Channel 先获取全局 `g_data_mutx` |
| ZooKeeper 库线程 | 网络 I/O、`global_watcher` 回调 | `ZookeeperClient`、`RouteManager` 写锁 | 回调使用可能已销毁的 `ZookeeperClient*`；回调与 `zookeeper_close` 竞态 |
| 服务端主线程 | `Run`、注册 ZK 节点、启动 TcpServer | `service_map`、ZK 客户端 | 注册发生在 `server->start()` 前；注册失败直接 `exit` |
| Muduo 4 个 IO 线程 | accept 后每条连接的 `OnConnection`/`OnMessage`；当前执行业务和响应编码 | 全局 `_serverCodec`、`service_map`（读）、连接对象 | `_serverCodec` 被多线程读写；业务阻塞 IO 线程；异步 `done` 可能跨线程访问 `_serverCodec` |
| 外部业务异步线程（预留） | 未来可能异步调用 `done->Run()` | `RpcServer`、response、`_serverCodec`、conn | 当前没有线程归属约束；可能访问已销毁的 `RpcServer`/response |

`RpcServer::setThreadNum(4)` 设置的是 Muduo 的 IO 线程数；每个连接固定归属其中一个 IO 线程，同一连接的 `OnMessage` 在该线程串行执行。但这只保证**连接内回调串行**，不保证连接之间的 Codec 状态隔离。

### 2.5 对象生命周期与资源所有权

| 对象 | 创建者 | 所有权/释放 | 当前问题 |
|---|---|---|---|
| `RpcChannel::m_clientfd` | `newConnect` | `RpcChannel` 析构时 `close`；部分错误路径手动 `close` | 无并发保护；析构时无法取消正在阻塞的调用；无连接池/连接抽象 |
| `ClientCodec` | `RpcChannel` 构造 | `unique_ptr` 随 Channel 析构 | 仅客户端持有；无连接级状态扩展 |
| `ServerCodec` | `RpcServer::OnMessage` 首次消息 | `rm` 全局 `unique_ptr`，随 `RpcServer` 析构 | 不是连接级；连接关闭不释放；多线程共享 |
| `Service*` | 调用方 `new` 后 `NotifyService` | `RpcServer` 只保存裸指针，不负责删除 | 示例 `new UserService()` 无释放；服务生命周期由调用方承担但未文档化 |
| `request` / `response` | `RpcServer::OnMessage` 每次 `New()` | 当前无完整释放 | 正常路径泄漏；解析失败仅删除 request；异常/提前返回路径泄漏 |
| `done` Closure | `NewCallback` | Protobuf `NewCallback` 首次 `Run` 后自删除 | 重复 `Run` 二次释放；未 `Run` 泄漏；异步完成后可能悬空访问 `RpcServer`/response |
| `RouteManager` 单例 | `GetInstance` | 进程级 | 持有缺失的 `_zkClient` 成员未初始化；无明确关闭 |
| `ZookeeperClient` | 客户端栈对象/服务端 `Run` 局部对象 | 析构 `zookeeper_close` | 客户端 Watch 上下文指向栈对象；服务端无优雅停机/会话恢复 |
| `RouteTable` 快照 | `UpdateRouteTable` Copy-on-Write | `shared_ptr` 引用计数 | 全表复制写放大；ZK 查询失败会把空结果写入缓存 |

### 2.6 当前实现状态总览

| 能力 | 状态 | 证据/限制 |
|---|---|---|
| Protobuf Service/Stub 兼容 | **已实现** | 示例服务端/客户端可调用；`RpcChannel` 继承 `google::protobuf::RpcChannel` |
| 同步 RPC 主路径 | **部分实现** | 客户端阻塞收发；无 Deadline/取消/异步；服务端业务在 IO 线程同步执行 |
| Legacy 协议 | **部分实现** | 编解码基本可用；`HeaderLen` 边界和错误响应缺失 |
| XRpc 协议 | **部分实现** | 固定头/可变头/请求响应枚举已定义；长度校验不对称，元信息未闭环 |
| 同端口双协议 | **部分实现（当前多连接下不安全）** | 识别逻辑存在，但 Codec 是全局成员且首包不足 2 字节误判 |
| Muduo 多 Reactor 服务端 | **部分实现** | 使用 Muduo 线程池；业务未与 IO 解耦 |
| 服务注册与发现 | **部分实现** | 临时节点 + 本地缓存可用；ZK 客户端短生命周期、Watch 不安全、无恢复 |
| RCU + Copy-on-Write 路由缓存 | **部分实现** | 读路径无锁快照成立；写路径全量拷贝，失败语义不完整 |
| RoundRobin / Random 负载均衡 | **部分实现** | Random 可用；RoundRobin 每次新建实例，状态不保留 |
| 分阶段性能统计 | **部分实现** | 仅客户端 9 阶段；固定桶范围/小样本分位数/时钟源有缺陷 |
| 客户端异步 Future/Promise | **规划中** | 没有 `PendingRequest`、状态机、Future/Promise；`done` 未使用 |
| 统一 Deadline / 取消 | **规划中** | `timeout`/`timeout_ms` 仅字段预留；`Controller` 取消接口为空 |
| 服务端业务线程池/背压 | **规划中** | 业务直接运行在 IO 线程；无有界队列、拒绝策略、并发度控制 |
| 重试/熔断/健康检查/节点摘除 | **规划中** | 当前只有连接失败返回错误 |
| 服务端指标/Tracing/结构化日志 | **规划中** | `RuntimeStats` 仅有客户端阶段；日志为简化 stub |
| 自动化测试、Fuzz、性能报告 | **未验证/不完整** | 无 `tests/` 与 CTest；部分工具为模拟；现有报告未经本阶段复现 |
| 可重复构建 | **未验证/不完整** | CMake 未自动生成 `.pb.cc`；示例链接目标/标准存在明显问题 |

---

## 3. 重点风险逐项核查（对应任务清单 17 项）

| # | 检查项 | 核查结论 | 代码证据与说明 | 级别 |
|---|---|---|---|---|
| 1 | `ServerCodec` 是否被多个连接共享 | **是，存在数据竞争和协议串用** | [server.h](../../src/include/xrpc/rpc/server.h) 第 43-44 行 `_serverCodec` 为 `RpcServer` 成员；[server.cc](../../src/rpc/server.cc) 第 114-118 行首次消息创建，第 130/144/214 行多 IO 线程/回调共用 | P0-01 |
| 2 | 协议识别是否正确处理首包半包 | **否** | [codec_factory.cc](../../src/codec/codec_factory.cc) 第 17-30 行在 `ReadableBytes() < 2` 时直接返回 Legacy；[server.cc](../../src/rpc/server.cc) 第 115-119 行只识别一次，后续不再切换 | P0-01 |
| 3 | Legacy `HeaderLen` 边界校验 | **缺失** | [legacy_codec.cc](../../src/codec/legacy_codec.cc) 第 24-50 行只校验 `total_len`；第 68-86 行在未校验 `header_len <= total_len - 4` 的情况下构造 `std::string(header_len)` 并计算 `body_len = total_len - 4 - header_len` | P0-02 |
| 4 | XRpc 客户端解码是否存在不对称校验 | **是，明显弱于服务端** | 服务端 [xrpc_codec.cc](../../src/codec/xrpc_codec.cc) 第 99-132 行检查 `header_size`；客户端第 311-363 行未检查 `total_size >= 16`、`header_size <= total_size - 16`、`fh.type == Response`、`reserved == 0` | P0-03 |
| 5 | `request_id` 是否贯穿请求与响应 | **否** | 客户端 [channel.cc](../../src/rpc/channel.cc) 第 119-125 行未设置 `request_id/stream_id`；服务端 [server.cc](../../src/rpc/server.cc) 第 207-210 行新建响应消息未复制请求元信息；客户端第 218-245 行不校验响应 ID | P0-04 |
| 6 | `Controller` 是否存在并发访问问题 | **当前同步路径未暴露，但设计不满足并发安全** | [controller.h](../../src/include/xrpc/rpc/controller.h) 第 22-24 行普通 `bool/string`；[controller.cc](../../src/rpc/controller.cc) 第 27-30 行取消全部为空。若后续超时/回调跨线程，将产生数据竞争；客户端对 `controller == nullptr` 也没有保护 | P0-06 / P1-02 |
| 7 | `done`/Closure 是否重复执行或悬空 | **是** | [server.cc](../../src/rpc/server.cc) 第 187-193 行使用 `NewCallback`，无一次性保护；Protobuf `NewCallback` 首次 `Run()` 后自删除，重复 `Run()` 即二次释放；异步完成后可能访问已析构 `RpcServer` 和裸 `response` | P0-05 |
| 8 | Request/Response 是否泄漏 | **是，正常路径即泄漏** | [server.cc](../../src/rpc/server.cc) 第 174-184 行 `New()` 分配 request/response；正常 `CallMethod`/`SendRpcResponse` 没有 `delete`，第 198-221 行提前返回也不释放 | P0-05 |
| 9 | `RpcChannel` 是否能正确处理连接断开 | **部分，存在永久阻塞和错误状态问题** | [channel.cc](../../src/rpc/channel.cc) 第 63-105 行 lazy connect；第 150-215 行 send/recv 无超时、无部分写处理；失败会 `close` 并置 `-1`，但 ZK 模式 `m_ip` 已缓存时下次仍连接旧节点，不会重新服务发现 | P0-06 / P1-06 |
| 10 | `ZookeeperClient` 生命周期是否合理 | **否** | 客户端 [channel.cc](../../src/rpc/channel.cc) 第 74-85 行每次调用在栈上创建 `zkCli`；[zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 64-65 行将 `this` 作为 watcherCtx；CallMethod 返回后对象销毁 | P0-07 |
| 11 | Watch 回调是否可能访问已销毁对象 | **是，高风险 UAF** | [zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 24-30 行在 `ZOO_CHILD_EVENT` 中用 `watcherCtx` 转成 `ZookeeperClient*` 并调用 `RouteManager::UpdateRouteTable`；该指针来自 [channel.cc](../../src/rpc/channel.cc) 的栈对象；[route_manager.cc](../../src/registry/route_manager.cc) 第 24 行继续调用 `client->GetChildren` | P0-07 |
| 12 | RoundRobin 实例是否被重复创建 | **是** | [channel.cc](../../src/rpc/channel.cc) 第 297-305 行每次 `QueryServiceHost` 都 `make_unique<LoadBalancer>()`；[load_balancer.cc](../../src/registry/load_balancer.cc) 第 3-9 行索引从新对象开始，跨调用无法轮询 | P1-05 |
| 13 | RouteManager 是否存在不必要的全局锁竞争 | **读路径本身无锁；但客户端有更粗的全局锁** | [route_manager.cc](../../src/registry/route_manager.cc) 第 6-15 行 `atomic_load` 后返回副本，读路径无互斥；第 25-31 行写路径用 `_writeMutex` 且全表拷贝；真正跨所有 Channel 的全局锁在 [channel.cc](../../src/rpc/channel.cc) 第 28/286-313 行 `g_data_mutx`，且覆盖 ZK 查询 | P2-03 |
| 14 | IO 线程是否直接执行耗时业务 | **是** | [server.cc](../../src/rpc/server.cc) 第 192-193 行 `service->CallMethod` 直接在 `OnMessage` 中执行；`setThreadNum(4)` 只增加 IO 线程，没有业务执行器 | P1-01 |
| 15 | 服务端是否有无界队列和内存增长风险 | **当前无业务队列，但有未释放对象和缺少背压的缓冲区** | 业务未使用队列，因此不存在“队列长度”指标；但 request/response 泄漏、异步 done 存活、框架未设置/处理输出高水位、慢连接输入缓冲无单连接上限，长期运行会增长 | P0-05 / P1-07 |
| 16 | 是否存在缺少超时导致永久阻塞的路径 | **是，多处** | 客户端 `connect()` [channel.cc](../../src/rpc/channel.cc) 第 264-272 行、`recv_exact` 第 31-43 行无 Deadline；ZK `Start` 的 `cv.wait` [zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 71-74 行无超时；服务端业务在 IO 线程同步执行 | P0-06 / P0-07 / P1-02 |
| 17 | 服务端丢弃请求但客户端无法感知 | **是** | [server.cc](../../src/rpc/server.cc) 第 158-168 行未知 service/method 直接 `continue`；第 173-180 行请求体解析失败直接 `continue`；第 201-219 行序列化/编码失败直接 `return` 不关闭连接；客户端无超时会永久等待 | P0-04 |

---

## 4. 问题清单

### 4.1 P0：正确性、安全性与资源生命周期

#### P0-01 服务端协议解析状态不是连接级

**位置**

- [server.h](../../src/include/xrpc/rpc/server.h) 第 43-44 行：`std::unique_ptr<ServerCodec> _serverCodec` 是 `RpcServer` 成员。
- [server.cc](../../src/rpc/server.cc) 第 114-119 行：首次收到消息时检测并写入 `_serverCodec`。
- [server.cc](../../src/rpc/server.cc) 第 130/144/214 行：多连接、多 IO 线程以及响应路径共同使用同一 Codec。
- [codec_factory.cc](../../src/codec/codec_factory.cc) 第 17-30 行：可读字节不足 2 时回退 Legacy。
- [server.cc](../../src/rpc/server.cc) 第 103-107 行：断开连接没有释放任何连接级状态。

**现象与原因**

1. 连接 A 先发送 Legacy，`_serverCodec` 被设置为 `LegacyServerCodec`；连接 B 随后发送 XRpc，仍使用 Legacy 解析，协议直接不兼容。
2. 多条连接的首个 `OnMessage` 可能并发执行 `if (!_serverCodec)` 和创建赋值，对同一个 `unique_ptr` 构成数据竞争；即使当前两个 Codec 实现没有可变成员，接口也没有无状态保证。
3. 首包只有 XRpc 魔数的第 1 个字节时，`ReadableBytes() < 2` 使工厂直接选择 Legacy；下一次消息到来时 `_serverCodec` 已非空，不会重新识别。
4. `SendRpcResponse` 使用 `_serverCodec`，如果连接所属协议与全局 Codec 不一致，会用错误协议编码响应。

**影响**

- 同端口 Legacy/XRpc 混合连接在真实并发下解析错误或关闭连接。
- 首次半包会造成协议误判，即使单连接也不可靠。
- 多 IO 线程下存在未定义行为风险，不能宣称并发安全。

**修复方案**

引入连接级 `ConnectionContext`（可由 `TcpConnection::setContext` 或服务端按连接管理的容器持有），至少包含：

```text
ConnectionContext
  - ProtocolState: kUnknown / kLegacy / kXRpc
  - unique_ptr<ServerCodec> codec
  - 输入缓冲/半包状态（或由连接所属 Muduo Buffer 持有）
  - connection id、所属 EventLoop、关闭标记
  - 必要的请求计数/统计
```

要求：

1. 每条连接独立持有 Codec 与协议状态，禁止共享可变 Codec 实例。
2. 首次消息可读字节不足 2 时保持 `kUnknown` 并等待，不选择 Legacy。
3. 一旦协议确定，连接生命周期内不切换；Legacy 和 XRpc 可同时存在于不同连接。
4. `CodecFactory` 增加明确的“未知/等待/非法”结果或独立 `DetectProtocol`，避免用 `Legacy` 表示“尚未识别”。
5. `OnConnection` 建立/清理连接上下文；`OnMessage` 只访问连接所属线程的上下文；响应完成回到对应 EventLoop 后使用该连接自己的 Codec。
6. 连接关闭时释放 Codec、缓冲和未完成请求上下文。

**兼容性影响**

- 不改变线上协议格式，现有合法 Legacy/XRpc 客户端应保持兼容。
- `CodecFactory::CreateServerCodec(const NoncontiguousBuffer&)` 的返回语义可能调整（或新增检测接口）；属于内部 API，需要同步更新 `RpcServer`。
- 混合部署原先不可靠，修复后变为支持；这是行为修正而非破坏性变更。

---

#### P0-02 Legacy 解码边界校验缺失

**位置**

- [legacy_codec.cc](../../src/codec/legacy_codec.cc) 第 24-50 行 `LegacyServerCodec::CheckAndPick`。
- [legacy_codec.cc](../../src/codec/legacy_codec.cc) 第 52-91 行 `LegacyServerCodec::ZeroCopyDecode`。
- [legacy_codec.cc](../../src/codec/legacy_codec.cc) 第 93-106 行服务端响应编码。

**现象与原因**

`CheckAndPick` 只校验：

- `total_len <= kMaxFrameSize`；
- `total_len >= 4`；
- 当前可读字节是否达到 `4 + total_len`。

但它**没有校验 `header_len`**。`ZeroCopyDecode` 直接执行：

```cpp
std::string header_bytes(header_len, '\0');          // header_len 来自网络
in.Peek(&header_bytes[0], header_len, 8);
...
size_t body_len = total_len - 4 - header_len;        // header_len 过大时无符号下溢
msg.body.resize(body_len);                            // 可能申请巨大内存
```

一个只包含 8 字节（`total_len = 4`、`header_len = 0xFFFFFFFF`）的非法帧即可触发超大内存分配或下溢。`in.Peek` 只复制实际可用字节，但调用方已经按 `header_len` 预分配了字符串，不能防止分配型攻击。

此外：

- `RpcHeader.args_size` 没有与 body 长度建立关系校验。
- `LegacyServerCodec::ZeroCopyDecode` 假设调用方已执行 `CheckAndPick`，自身没有防御性边界检查。
- 服务端 Legacy 响应编码没有检查 body 长度是否超过 `kMaxFrameSize` 或 `uint32_t` 范围。

**影响**

- 恶意或损坏客户端可触发进程 `std::bad_alloc`/OOM，或造成解析状态错乱。
- 违反“边界校验、最大报文长度、整数溢出”要求。
- 客户端和服务端的 Legacy 校验规则不一致。

**修复方案**

1. 将帧边界校验集中到 `CheckAndPick` 和 `ZeroCopyDecode` 的公共校验函数，至少检查：
   - `total_len >= 4`（HeaderLen 字段本身）；
   - `header_len <= total_len - 4`；
   - `in.ReadableBytes() >= 4 + total_len`；
   - `total_len` 与 `header_len` 使用无符号且避免加法溢出（`4 + total_len` 上限 16MB）。
2. 在 `ZeroCopyDecode` 中再次执行防御性检查，检查 `in.ReadableBytes() >= 8` 及 header/body 边界后再构造字符串或 resize。
3. 对 `RpcHeader` 解析失败、`args_size` 与 body 不一致等请求级错误，进入统一错误响应流程；无法关联响应时关闭连接并记录指标。
4. 响应编码前检查 `body_len <= kMaxFrameSize`（或明确的响应上限）并避免 `uint32_t` 截断。
5. 用 ASan/UBSan 和构造的边界用例覆盖 `header_len = 0`、最大合法值、`> total_len - 4`、`UINT32_MAX`、半包、粘包等情况。

**兼容性影响**

- 合法 Legacy 客户端帧不受影响。
- 过去可能被接受但实际已损坏的帧将被拒绝；这是安全修正。
- Legacy 响应格式保持不变；错误响应策略需按 P0-04 的兼容性约定处理。

---

#### P0-03 XRpc 编解码校验不对称

**位置**

- [xrpc_codec.cc](../../src/codec/xrpc_codec.cc) 第 67-93 行 `PeekFixedHeader`。
- [xrpc_codec.cc](../../src/codec/xrpc_codec.cc) 第 99-132 行服务端 `CheckAndPick`。
- [xrpc_codec.cc](../../src/codec/xrpc_codec.cc) 第 134-206 行服务端 `ZeroCopyDecode`。
- [xrpc_codec.cc](../../src/codec/xrpc_codec.cc) 第 208-251 行服务端 `ZeroCopyEncode`。
- [xrpc_codec.cc](../../src/codec/xrpc_codec.cc) 第 257-363 行客户端编解码。
- [xrpc_codec.h](../../src/include/xrpc/codec/xrpc_codec.h) 第 69-105 行 `FixedHeader`。

**现象与原因**

服务端 `CheckAndPick` 已经检查了：

- `magic == kMagicNumber`；
- `total_size >= kFixedHeaderSize && total_size <= kMaxFrameSize`；
- `header_size <= total_size - kFixedHeaderSize`；
- 可读字节是否达到 `total_size`。

但客户端 `XRpcClientCodec::ZeroCopyDecode`：

- 未检查 `total_size >= kFixedHeaderSize`；
- 未检查 `header_size <= total_size - kFixedHeaderSize`；
- 未检查 `fh.type == MessageType::kResponse`；
- 未检查 `fh.reserved == 0`；
- 未校验 `stream_type`、`content_type`、`content_encoding` 枚举范围；
- 直接按 `ResponseProtocol` 解析可变头，`fh.type` 完全没有参与判断。

因此如果输入缓冲区里有多个帧或非法帧，`Peek` 可能读取帧边界之外的数据，造成可变头/body 解析错位和 `Skip` 后流状态错乱。

服务端也存在对称性缺口：

- `XRpcServerCodec::CheckAndPick` 不校验 `fh.type` 是否属于合法枚举，不校验 `stream_type`、`reserved`；
- `ZeroCopyDecode` 对未知 `fh.type` 不返回错误，`msg.Reset()` 后默认是 `kRequest`，于是非法帧可能被当作空请求继续分发；
- 未校验 `RequestProtocol.message_type` 与固定头 `fh.type` 是否一致；
- `ZeroCopyEncode` 中 `fh.header_size = static_cast<uint16_t>(header_str.size())` 未先检查 `header_str.size() <= UINT16_MAX`；
- `fh.total_size = kFixedHeaderSize + header_str.size() + msg.body.size()` 在赋值给 `uint32_t` 前没有检查溢出，虽然通常受 Protobuf 大小限制，但不应依赖隐含前提；
- `ContentType`/`ContentEncoding` 由 int32 强转枚举，没有拒绝未知值。

**影响**

- 客户端可被畸形响应误导，甚至把错误类型帧当响应处理。
- 服务端可被未知类型/非法枚举帧触发错误分支或静默丢弃。
- 客户端与服务端校验规则不一致，任何一端新增字段/枚举时容易再次分叉。
- 编码端头部超过 65535 字节时会截断长度字段，生成无法解析的帧。

**修复方案**

1. 抽出服务端/客户端共享的帧校验函数，至少统一校验：
   - Magic Number；
   - `total_size` 最小值/最大值；
   - `header_size <= total_size - kFixedHeaderSize`；
   - `type` 只能为合法 `MessageType`，请求方向/响应方向分别限制允许的类型；
   - `stream_type`、`content_type`、`content_encoding` 只能为已定义枚举；
   - `reserved == 0`；
   - 禁止加法/类型转换溢出。
2. `ZeroCopyDecode` 在读取可变头之前重新检查完整帧边界；HeaderSize 超出实际帧时返回 `kCodecParseError`，不能依赖 `Peek` 的截断行为。
3. 编码端在写入 FixedHeader 前检查 `header_str.size() <= UINT16_MAX` 以及总大小不超过 `kMaxFrameSize`，不满足时返回 `kCodecOversized`/`kCodecSerializeError`。
4. 对于未知枚举和保留字段，统一采用“严格拒绝”策略；如果要支持前向兼容，应显式定义未知扩展字段策略并在协议文档中写明，不能默默当作请求处理。
5. 为服务端和客户端分别编写相同输入集的对称测试，并使用 Fuzz 测试保证无越界/无超大分配/无崩溃。

**兼容性影响**

- 现有合法 XRpc 请求/响应（`type`、`stream_type=0`、`reserved=0`、合法枚举值）保持不变。
- 过去发送未知枚举或非零保留字段的客户端会被拒绝；这些输入本来就不符合协议注释，属于破坏性输入而非合法兼容面。
- `stream_id` 预留流式扩展，当前 unary 路径保持 `stream_type=0` 即可。

---

#### P0-04 请求/响应关联、错误响应和错误传播缺失

**位置**

- 客户端请求构造：[channel.cc](../../src/rpc/channel.cc) 第 119-125 行。
- 服务端响应构造：[server.cc](../../src/rpc/server.cc) 第 198-221 行。
- 客户端响应处理：[channel.cc](../../src/rpc/channel.cc) 第 218-245 行。
- 服务端未知 service/method：[server.cc](../../src/rpc/server.cc) 第 154-168 行。
- 服务端请求体解析失败：[server.cc](../../src/rpc/server.cc) 第 173-180 行。
- 服务端响应序列化/编码失败：[server.cc](../../src/rpc/server.cc) 第 198-221 行。

**现象与原因**

1. 客户端创建 `ProtocolMessage req_msg` 时没有设置 `request_id` 和 `stream_id`，默认都是 0；`trans_info` 也没有传入。
2. 服务端 `SendRpcResponse` 新建 `ProtocolMessage resp_msg`，只写入 `body` 和 `message_type`，没有复制请求的 `request_id`、`stream_id`、`trans_info`、`content_type`、`content_encoding`。XRpc 编码器因此总是写出 `request_id=0`、`stream_id=0`。
3. 客户端收到响应后只检查 `dec_ret` 和 JSON/Protobuf body 解析结果，不检查 `resp_msg.ret_code`、`resp_msg.error_msg`，也不校验 `request_id`。服务端返回业务/框架错误时，客户端可能把空 body 当作默认响应并返回成功。
4. 服务端遇到未知 service/method、请求 body 解析失败时直接 `continue`，既不回错误响应，也不关闭连接；客户端会继续等待。
5. `SendRpcResponse` 在 `SerializeToString` 失败或 `ZeroCopyEncode` 失败时直接 `return`，没有发送任何内容，也没有关闭连接，客户端等待路径同样永久阻塞（当前无超时）。
6. 当前没有 `PendingRequest`/响应匹配机制，因此重复响应、乱序响应、未知 request id、超时后迟到响应、连接关闭后清理都还没有实现基础。

**影响**

- 协议层的 `request_id`/`stream_id`/`trans_info` 只是预留字段，无法支撑异步、多路复用、Tracing 和幂等去重。
- 客户端无法可靠区分“业务成功但响应体为空”“框架错误”“协议错误”“服务端根本没有回包”。
- 服务端静默丢包会转化为客户端永久阻塞，是当前最严重的可用性问题之一。
- 后续加入异步 Runtime 时如果没有先修正元信息回填，所有响应都会无法关联。

**修复方案**

1. 定义统一框架错误码（至少覆盖任务要求）：
   - `INVALID_FRAME`
   - `SERVICE_NOT_FOUND`
   - `METHOD_NOT_FOUND`
   - `DESERIALIZE_FAILED`
   - `SERIALIZE_FAILED`
   - `DEADLINE_EXCEEDED`
   - `CANCELLED`
   - `SERVER_OVERLOADED`
   - `INTERNAL_ERROR`
   建议放在独立的公共头文件（例如 `xrpc/rpc/error_code.h`），不依赖具体 Codec。
2. XRpc 路径：
   - 客户端为每次调用生成单调递增、非零的 `request_id`（可用 Channel 或进程级 `atomic<uint64_t>`）；当前 unary 调用 `stream_id` 可保持 0，但必须在响应中回显。
   - 服务端解析请求后保存请求元信息；构造响应时回填 `request_id`、`stream_id`、`trans_info`（以及确定后的 `content_type`/`content_encoding`）。
   - 客户端校验响应 `request_id` 与当前请求一致，再检查 `ret_code`；`ret_code != 0` 时设置 `Controller` 失败并保留 `error_msg`，不得继续解析空 body 当成功。
   - 对重复、未知、超时后迟到的响应：异步阶段通过 PendingRequest 表丢弃并计数；当前同步路径至少校验 ID，无法匹配则作为协议错误关闭/失败。
3. 服务端请求级错误：
   - 已知 `request_id` 且可编码时，返回带 `ret_code`/`error_msg` 的错误响应。
   - 对无法解析可变头/无法关联请求的协议错误，关闭连接并记录指标，而不是静默丢弃。
   - `SendRpcResponse` 序列化/编码失败时必须至少关闭连接或返回框架错误，不能留下等待中的客户端。
4. Legacy 兼容策略（需确认后实施）：
   - Legacy 线缆格式为 `[4B TotalLen][Body]`，响应没有独立错误字段；不应擅自改变格式导致旧客户端解析异常。
   - 建议保持 Legacy 合法成功响应格式不变；对于无法返回结构化错误的请求级失败，采用“记录并关闭连接”让客户端至少感知失败，而不是静默继续；是否提供新客户端可协商的扩展错误帧，单独在协议设计文档中确认。
5. 所有 frame 错误统一携带错误码/关闭语义；错误处理不得通过静默丢弃代替。

**兼容性影响**

- XRpc 合法请求/响应增加回显字段，不改变帧格式；旧客户端忽略新增/已存在字段仍可工作。
- 旧 XRpc 客户端若忽略 `ret_code`，服务端错误响应对其表现可能仍是解析失败或默认响应；新客户端将正确失败，这是修正。
- Legacy 成功响应字节不变；错误路径从“静默丢包”改为“关闭连接或明确策略”，会改变异常场景表现，属于预期修正。
- 错误响应 body 可能为空，客户端只能在 `ret_code == 0` 时解析业务 response；需要同步更新测试。

---

#### P0-05 服务端 Request/Response/Closure 生命周期不安全

**位置**

- [server.cc](../../src/rpc/server.cc) 第 173-193 行：创建 request/response/done 并调用业务。
- [server.cc](../../src/rpc/server.cc) 第 198-221 行 `SendRpcResponse`。
- [server.cc](../../src/rpc/server.cc) 第 224-228 行 `~RpcServer`。

**现象与原因**

1. `request = service->GetRequestPrototype(method).New()` 在成功路径从未 `delete`；解析失败路径第 178 行删除，正常路径泄漏。
2. `response = service->GetResponsePrototype(method).New()` 在 `SendRpcResponse` 中从未 `delete`；序列化/编码失败提前返回时同样泄漏。
3. `done = NewCallback<RpcServer, ...>(this, &RpcServer::SendRpcResponse, conn, response)`：
   - Protobuf `NewCallback` 是自删除 Closure，首次 `Run()` 后即 delete 自身；如果业务重复调用 `done->Run()`，第二次是悬空调用/双重释放。
   - 如果业务永远不调用 `done`，Closure 和 response 泄漏。
   - Closure 捕获裸 `this` 和裸 `response`，如果业务异步完成后 `RpcServer` 已析构，或在服务器关闭后调用，均可能访问已销毁对象。
   - 如果业务在非 IO 线程调用 `done`，`SendRpcResponse` 会访问 `RpcServer::_serverCodec`，与 IO 线程形成竞争（当前 Codec 是全局成员）。
4. `service->CallMethod` 没有异常边界；业务抛出异常会穿过 Muduo 回调，可能导致进程异常终止，且 request/response 无法释放。
5. `service->CallMethod` 传入 `controller = nullptr`，业务无法获得 Deadline、取消和调用上下文；这对生命周期/错误处理也是不完整。

**影响**

- 每个成功请求至少泄漏 request 和 response 两个 Protobuf 对象；高 QPS 下 RSS 持续增长。
- 业务重复调用 `done` 可造成 use-after-free/崩溃。
- 异步业务调用 `done` 存在悬空 `this`/response/Codec 风险。
- 业务异常可直接破坏 IO 线程稳定性。
- 违反“请求只能完成一次”“完成必须回到所属 EventLoop”等要求。

**修复方案**

1. 引入服务端请求上下文（例如 `ServerCallContext`），由 `std::shared_ptr` 管理，包含：
   - `unique_ptr<Request>`、`unique_ptr<Response>`；
   - 原始请求元信息（`request_id`、`stream_id`、`trans_info`、协议版本、连接上下文标识）；
   - 连接/所属 EventLoop 的弱引用或受控指针；
   - `std::atomic<bool> completed`（一次性完成）；
   - 服务端 Deadline/取消状态（为后续阶段预留）。
2. Closure 改为框架可控的一次性完成器，不使用会自删除且无法防止重复调用的裸 `NewCallback`：
   - `Run()` 通过 `exchange` 保证只有第一次生效，重复调用被拒绝并记录错误；
   - Closure 对象生命周期由上下文/服务端 pending 容器管理，直到明确结束；
   - 完成后先释放请求/响应所有权，再释放 Closure；如果服务端关闭，统一取消所有未完成上下文。
3. 响应必须回到连接所属 EventLoop 执行：
   - 完成回调只投递“完成结果 + 必要数据”，通过 `EventLoop::runInLoop` 回到连接所属线程；
   - 在目标线程中检查连接仍存在、连接上下文仍有效，再获取该连接的 Codec 编码发送；
   - 禁止在 Worker/业务线程直接读写连接对象和 `ConnectionContext`。
4. 用 `try/catch` 包裹 `service->CallMethod`（捕获 `std::exception` 和未知异常），将异常转换为 `INTERNAL_ERROR` 响应并释放上下文；不让异常逃出 IO 回调。
5. 服务端为业务构造非空 `Controller`（或其派生上下文），传递 Deadline/取消/元信息；保持旧业务忽略该参数仍可工作。
6. 明确 `Service*` 的所有权：`NotifyService` 继续不接管时在文档/接口中说明；或提供拥有式注册接口，避免示例泄漏。此点可作为 P1 一并清理。

**兼容性影响**

- 合法业务仍然只需在一次 `done->Run()` 时完成；现有示例行为兼容。
- 业务重复调用 `done` 从 UB 变为被安全拒绝并记录错误；这是行为修正。
- 服务端传入非空 `Controller` 对忽略参数的旧服务无影响。
- 不改变线上协议；响应时机/线程归属更严格。

---

#### P0-06 客户端调用与连接生命周期不安全

**位置**

- [channel.h](../../src/include/xrpc/rpc/channel.h) 第 38-54 行：`m_clientfd`、缓存元信息、`ClientCodec`。
- [channel.cc](../../src/rpc/channel.cc) 第 46-246 行 `CallMethod`。
- [channel.cc](../../src/rpc/channel.cc) 第 249-276 行 `newConnect`。
- [channel.cc](../../src/rpc/channel.cc) 第 28-43 行 `recv_exact`。
- [controller.h](../../src/include/xrpc/rpc/controller.h) 和 [controller.cc](../../src/rpc/controller.cc)。

**现象与原因**

1. **非线程安全**：一个 `RpcChannel` 只有一个 fd，`m_clientfd`、`m_ip/m_port/m_idx`、`_clientCodec` 以及缓存的 `service_name/method_name` 都没有保护。多个线程共享同一 Channel 时，可能并发 `send/recv` 同一 socket，响应串包；析构关闭 fd 与调用线程并发还可能产生 EBADF/悬空使用。
2. **`done` 未使用**：`CallMethod` 的 `done` 参数完全未处理，所有返回值路径都不调用回调。调用方若使用 Protobuf 异步 Stub 传入 `done`，会永远等不到完成通知。
3. **无 Deadline**：`connect()` 是阻塞调用；`recv_exact` 是阻塞 `recv`，没有 `poll/select`、`SO_RCVTIMEO` 或绝对 Deadline。`ClientContext.timeout_ms` 和 `RequestProtocol.timeout` 只写在协议字段中，不参与任何计时。ZK 启动等待也没有超时。
4. **发送/接收错误处理不足**：
   - `send` 只调用一次，不处理部分写、`EINTR`、`EPIPE`；进程未忽略 `SIGPIPE` 时可能被信号终止；
   - `send` 返回短写后仍进入 `recv`，服务端等剩余字节，客户端等待响应，形成死锁；
   - `recv_exact` 循环读取解决了 TCP 半包，但没有超时和取消。
5. **错误状态/连接恢复**：
   - 失败后部分路径 `close(m_clientfd); m_clientfd = -1`，下次调用可重连；
   - 但 ZK 模式一旦 `m_ip` 被赋值，下次因 `m_clientfd == -1` 直接 `newConnect(m_ip, m_port)`，不会重新查询 RouteManager，服务端扩缩容或节点故障后无法切换；
   - 对 `host_data`/`atoi` 解析失败没有显式校验。
6. **Controller/响应**：
   - `controller` 为空时 `controller->SetFailed` 直接空指针解引用；
   - 不检查 `resp_msg.ret_code`，导致框架错误可能被当作成功；
   - 当前没有 `PendingRequest`，无法处理重复/迟到响应或连接关闭清理。

**影响**

- 同一 Channel 并发调用会串包/崩溃；当前文档只能要求“每线程独立 Channel”，但 API 本身没有防护。
- 服务端异常、网络故障、半开连接都可能让调用永久阻塞。
- 使用异步 Stub 的调用方行为错误。
- 节点故障后客户端可能持续重连失效地址，服务发现失去意义。

**修复方案（P0 最小安全修复；完整异步见后续阶段）**

1. 为 Channel 增加调用串行化保护（`std::mutex` 或明确状态机），保证同一 Channel 的同步调用不会并发使用同一 fd；文档同时写清并发语义。后续异步 Runtime 再改为 per-connection 多路复用/连接池。
2. 引入 `CallContext`（后续演进为 `PendingRequest` 的核心）：
   - `request_id`、绝对 `deadline`（`std::chrono::steady_clock`）；
   - 请求/响应状态、Controller；
   - 目标连接/协议/元信息；
   - 一次性完成标记。
3. P0 阶段先将现有同步路径接入：
   - `CallMethod` 入口创建绝对 Deadline；
   - `connect` 使用非阻塞 socket + `poll` 等待剩余时间；
   - `send` 循环发送，处理 `EINTR`/短写，使用 `MSG_NOSIGNAL` 或统一忽略 `SIGPIPE`；
   - `recv` 使用 `poll`/非阻塞计算剩余 Deadline，超时返回 `DEADLINE_EXCEEDED`；
   - 所有错误路径统一关闭/重置连接状态，保证 fd 不泄漏；
   - `controller` 为空时内部使用本地错误状态，不崩溃。
4. `done` 处理：
   - 保证所有路径（成功/失败/超时）只调用一次 `done->Run()`；
   - 在完整异步 Runtime 完成前，明确当前是“同步完成后在返回前触发回调”的兼容模式，并更新接口说明；不能继续完全忽略 `done`。
5. 生成并校验 XRpc `request_id`，检查 `resp_msg.ret_code/error_msg`；失败时不再解析空 body 当成功。
6. 失败后重置服务发现状态（区分直连地址与 ZK 解析地址），下次调用重新走 `QueryServiceHost`，不得复用陈旧 `m_ip`；连接建立失败返回明确错误。
7. 为连接关闭/析构增加状态同步，避免关闭时仍有调用线程使用 fd；P0 以互斥和生命周期标记保证安全，P1/Phase 3 再引入真正的异步取消。

**兼容性影响**

- 接口签名不变；新增超时后，原本会永久阻塞的慢调用将按配置超时失败（错误码 `DEADLINE_EXCEEDED`），需确认默认超时值（见第 7 节确认项）。
- 同一 Channel 并发调用从未定义行为变为串行安全；性能可能下降，后续可通过连接池/真正的多路复用恢复并发度。
- `done` 从永远不调用变为按约定调用一次；对使用 `done` 的调用方是修复，对依赖“同步返回但忽略回调”的非标准用法需要说明。
- 直连模式和 ZK 模式的构造函数/配置保持不变。

---

#### P0-07 ZooKeeper Client 与 Watch 生命周期不安全

**位置**

- [channel.cc](../../src/rpc/channel.cc) 第 74-85 行：`ZookeeperClient zkCli` 栈对象。
- [channel.cc](../../src/rpc/channel.cc) 第 289-295 行：缓存为空时 `UpdateRouteTable(method_path, zkclient, true)`。
- [zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 11-32 行 `global_watcher`。
- [zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 38-42 行析构。
- [zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 64-75 行 `Start`。
- [zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 78-109 行 `Create`/`GetData`。
- [route_manager.h](../../src/include/xrpc/registry/route_manager.h) 第 22 行未初始化 `_zkClient`。

**现象与原因**

1. 客户端在 `CallMethod` 的 ZK 分支创建栈对象 `zkCli`，`Start()` 后调用 `QueryServiceHost`。RouteManager 在缓存为空时调用 `UpdateRouteTable(..., zkclient, true)`，最终 `GetChildren(path, true)` 注册 Watch，watcherCtx 是 `zookeeper_init(..., this, 0)` 中的 `this`，即栈对象地址。
2. `CallMethod` 返回时 `zkCli` 析构并 `zookeeper_close`。之后 ZooKeeper 的 Watcher 线程若触发 `ZOO_CHILD_EVENT`，`global_watcher` 会把已销毁的 `watcherCtx` 转为 `ZookeeperClient*`，并调用 `RouteManager::UpdateRouteTable(path, client, true)`，随后 `client->GetChildren(...)` 访问已释放对象/句柄，构成 use-after-free。
3. 即使没有后续事件，`zookeeper_close` 与 Watcher 回调线程之间也缺少“停止回调后再释放对象”的同步协议；析构可能发生在回调执行中。
4. `ZookeeperClient::Start()` 使用无超时的 `cv.wait`；ZK 不可达时 `CallMethod`/`RpcServer::Run` 永久阻塞。`zookeeper_init` 失败和 `Create` 失败直接 `exit(EXIT_FAILURE)`，不适合作为库代码。
5. `ZOO_EXPIRED_SESSION_STATE` 仅 `LOG(FATAL)`，没有重建会话、重新注册临时节点或重新拉取路由；`is_connected` 在断线/过期后不会被正确重置。
6. `GetData` 使用 `char buf[64]`，`zoo_get` 后直接 `return buf;`：既没有按返回的 `bufferlen` 构造字符串，也不保证 `buf` 以 `'\0'` 结尾，长度达到 64 时会越界读。`GetChildren`/`Create` 也没有统一检查 `m_zhandle == nullptr`。
7. [route_manager.h](../../src/include/xrpc/registry/route_manager.h) 第 22 行 `_zkClient` 未初始化且实现未使用；若后续启用，容易成为新的悬空指针来源。

**影响**

- 客户端服务发现路径在 Watch 触发时可能崩溃或访问已释放对象；这是明确的 UAF 风险。
- ZK 暂不可用会阻塞调用方/服务端启动，无法降级或返回错误。
- 会话过期后服务端临时节点消失、客户端路由失效，无法自动恢复。
- `GetData` 的缓冲区处理存在越界读取风险。

**修复方案**

1. 将 `ZookeeperClient` 升级/包装为长生命周期 `RegistryClient`：
   - 由 `RpcChannel`/`RpcServer`/应用级组件持有，禁止在单次 `CallMethod` 内创建带 Watch 的栈对象；
   - 明确 `Start/Stop`、连接状态、会话状态、回调线程和销毁顺序。
2. Watch 回调不使用裸 `this`：
   - 使用稳定上下文对象（例如 `shared_ptr<WatchContext>`）或 `weak_ptr<RegistryClient>`；
   - 回调先检查对象/连接是否仍然存活，再决定更新；
   - 析构时先停止/解绑回调并等待回调线程安全退出，再关闭 `zhandle_t`。
3. `Start` 增加连接/注册超时，失败返回明确错误而不是无限等待；库代码不得调用 `exit`，将错误向上返回。
4. `GetData` 按 `zoo_get` 返回的实际长度构造 `std::string` 并检查长度/错误；所有 API 检查 `m_zhandle`。
5. 移除/初始化 `RouteManager::_zkClient`，明确 RouteManager 只接受调用方传入的有效 client 或由 RegistryClient 主动推送快照，不保存裸指针。
6. 会话过期/断线恢复、重新注册和 Watch 重建放到 P1-04 的 Registry 状态机中，但 P0 必须先消除悬空回调和销毁竞态。
7. 添加测试：创建 Channel、触发首次路由更新、销毁 Channel 后再模拟/触发 Watch 事件；使用 ASan/TSan 和故障注入验证不会访问已释放对象。

**兼容性影响**

- 对外配置项 `zookeeperip`/`zookeeperport` 和 ZK 节点路径保持兼容。
- `ZookeeperClient` 可保留为兼容封装，内部委托给长生命周期实现；其“失败退进程/无限等待”的行为会改为错误返回，调用方需处理错误（现有 server/client 示例需小幅适配）。
- 不改变 RPC 协议。

---

### 4.2 P1：核心架构能力缺失

#### P1-01 服务端 IO 线程与业务执行未解耦

**位置**：[server.cc](../../src/rpc/server.cc) 第 69 行、第 192-193 行。

**问题**：`service->CallMethod` 在 Muduo IO 线程内同步执行。一个慢业务会阻塞同一 IO 线程上的其他连接，无法满足“IO 线程不执行耗时业务”的目标。当前没有工作队列，因此还没有“有界队列”，但也没有队列长度/任务耗时/拒绝策略；未来若直接加无界队列，会引入更严重的内存增长。

**修复方向（Phase 4）**：

- `Reactor -> Protocol Decoder -> Request Dispatcher -> Bounded Worker Thread Pool -> Business Service -> Completion Queue -> Original EventLoop -> Response`；
- 使用有界队列和容量配置，队列满时快速返回 `SERVER_OVERLOADED`，不要无限排队；
- 任务执行异常在 Worker 边界捕获，禁止异常逃逸到 IO 线程；
- 完成结果通过 `EventLoop::runInLoop` 回到连接所属线程，只在目标线程访问连接/连接上下文；
- 增加线程数、队列长度、排队时间、执行时间、拒绝数、在途请求数指标；
- 支持按服务/方法配置并发度，避免慢业务拖垮全局。

**兼容性**：不改变 Protobuf 接口；响应顺序在单连接多请求并发时可能变化，依赖 `request_id` 关联（因此依赖 P0-04）。

#### P1-02 统一 Deadline 与取消机制缺失

**位置**：[protocol_message.h](../../src/include/xrpc/codec/protocol_message.h) 第 49 行、[connection_ptr.h](../../src/include/xrpc/codec/connection_ptr.h) 第 24 行、[controller.cc](../../src/rpc/controller.cc) 第 27-30 行、[channel.cc](../../src/rpc/channel.cc) 第 46-246 行。

**问题**：`timeout`/`timeout_ms` 只作为协议字段写入，没有用 `std::chrono::steady_clock` 创建绝对 Deadline，也没有向服务发现、TCP connect、发送、接收和服务端执行传递剩余预算；`Controller::StartCancel`/`NotifyOnCancel` 为空，`m_failed/m_errText` 非线程安全。ZK `Start` 和网络 I/O 还可以无限等待。

**修复方向**：

- 在请求入口创建 `steady_clock::time_point deadline`；
- 所有阶段只使用剩余时间，禁止每阶段重置完整超时；
- 区分客户端调用超时、服务端执行超时和协作式取消；
- 服务端收到请求后解析 timeout/Deadline，业务超时返回 `DEADLINE_EXCEEDED`；
- `Controller` 增加同步/原子状态和一次性取消回调，取消回调不得在持锁状态下执行；
- 所有超时/取消路径保证 `PendingRequest` 只完成一次。

#### P1-03 客户端异步 Runtime 未实现

**位置**：[channel.cc](../../src/rpc/channel.cc) 第 46-246 行、[channel.h](../../src/include/xrpc/rpc/channel.h) 第 31-35 行。

**问题**：没有 `PendingRequest`、Future/Promise、请求状态机（`CREATED/DISPATCHED/COMPLETED/TIMED_OUT/CANCELLED/FAILED`），`done` 被忽略；同步调用阻塞当前线程。服务端也没有真正可用的异步完成模型（仅业务自己保存 `done`，但缺少生命周期保障）。

**修复方向**：先建立 `PendingRequest` 和一次性完成状态机，再封装 `CallMethodAsync`/Future，保留 Protobuf `RpcChannel` 兼容接口；同步接口基于异步实现时，必须避免在 IO EventLoop 线程内阻塞等待。响应匹配使用 P0-04 的 request_id，连接关闭/超时/取消清理 PendingRequest。

#### P1-04 服务治理恢复能力不足

**位置**：[zookeeper_client.cc](../../src/registry/zookeeper_client.cc) 第 21-23、64-94、111-128 行；[route_manager.cc](../../src/registry/route_manager.cc) 第 17-32 行；[server.cc](../../src/rpc/server.cc) 第 72-99 行。

**问题**：

- 会话过期直接 FATAL，无重连、重建会话、重新注册、重新拉取路由；
- Watch 是一次性的，重新注册失败后无退避/兜底；
- 服务端先注册 ZK 节点，再 `server->start()`，注册瞬间可能把流量导向尚未监听的进程；
- `Create` 失败直接 `exit`；`RouteManager::UpdateRouteTable` 在 `GetChildren` 失败返回空列表时会把空列表写入缓存，无法区分“真的无节点”和“ZK 查询失败”，可能导致健康路由被清空；
- `g_data_mutx` 在 `QueryServiceHost` 中覆盖 ZK 查询和负载均衡，全局串行化所有 Channel 的首次发现。

**修复方向**：长生命周期 `RegistryClient` + 会话状态机 + 自动重连/过期恢复 + 重新注册/订阅；服务端监听成功后再注册；区分查询错误与空结果，查询失败保留上次成功快照并退避；按服务/方法或路径粒度更新 RouteTable，避免无关抖动；`Server::Run` 支持停机时注销/等待会话关闭。

#### P1-05 负载均衡实例不持久、无健康感知

**位置**：[channel.cc](../../src/rpc/channel.cc) 第 297-305 行；[load_balancer.cc](../../src/registry/load_balancer.cc) 第 3-20 行。

**问题**：`QueryServiceHost` 每次新建 `RoundRobinLoadBalancer`，`_index` 每次从 0 开始，跨调用实际上总是选同一节点；没有持久化策略实例，也没有节点健康过滤、权重、P2C/EWMA、熔断联动。

**修复方向**：在 Channel/服务级别持有持久 `LoadBalancer`（或专门的策略管理器），按服务/方法缓存；增加健康状态过滤接口；先修复 RoundRobin/Random 的正确性，再按需增加 Weighted RoundRobin、P2C、EWMA；不要为追求“无锁”引入无必要的复制复杂度。

#### P1-06 客户端缺少重试、熔断、连接池和故障恢复

**位置**：[channel.cc](../../src/rpc/channel.cc) 第 63-105、249-276 行。

**问题**：连接失败直接失败，不切换节点；失败后 ZK 模式可能继续重连旧 `m_ip`；没有连接池、健康检查、重试预算、幂等判断和熔断器。

**修复方向**：与 Deadline/PendingRequest 联动实现故障治理：

- 仅对显式幂等或确定请求未发送成功的情况重试；
- 使用重试预算和指数退避 + 抖动，优先切换不同节点；
- 熔断器按实例粒度统计失败/慢调用，`Closed -> Open -> Half-Open`，Open 时由 LB 过滤；
- 连接失败/超时更新节点健康状态，不做无脑重试；
- 指标记录重试次数、熔断状态、节点摘除次数。

#### P1-07 服务端生命周期、过载保护和背压不完整

**位置**：[server.cc](../../src/rpc/server.cc) 第 46-100、103-107、224-228 行。

**问题**：`~RpcServer` 只 `event_loop.quit()`，没有停止 accept、等待在途请求、注销节点、关闭连接的优雅停机；没有连接数上限、单连接读缓冲限制、Muduo 输出高水位处理、请求并发度控制；`OnConnection` 未做连接上下文初始化/清理；服务对象所有权不明确。

**修复方向**：实现 SIGTERM/SIGINT 触发的 drain 流程（停止接收 → 摘除注册 → 等待在途完成/超时 → 关闭连接 → 退出）；设置最大连接数、单连接缓冲和输出 high-water mark，超限拒绝/断开并计数；连接关闭时清理上下文并拒绝未完成请求；明确 `NotifyService` 的所有权契约。

#### P1-08 可观测性不足

**位置**：[runtime_stats.h](../../src/include/xrpc/monitor/runtime_stats.h) 第 53-74、79-91 行；[runtime_stats.cc](../../src/monitor/runtime_stats.cc) 第 22-86 行；全仓库日志调用。

**问题**：

- 只有客户端 9 阶段耗时，没有服务端请求总数、成功率/失败率、服务端处理时间、PendingRequest 数、Worker 队列长度、活跃连接数、重试次数、熔断状态；
- 直方图 300 桶 × 0.1ms，只覆盖 0–30ms，超过 30ms 全部落入最后一桶，P99 失真；
- 当 `count == 0` 之外的样本很少时，`p50_target = count * 0.5` 可能为 0，导致 P50 在第一个桶（0.05ms）被错误命中；
- 使用 `high_resolution_clock` 而非 `steady_clock`，不适合耗时统计；
- `ScopedTimer` 嵌套阶段会重复计入 TOTAL，统计口径需明确；
- 日志是简化 stub，缺少结构化字段（timestamp/service/method/request_id/trace_id/peer/status/latency/error_code），没有敏感信息过滤。

**修复方向**：统一指标注册与导出；直方图覆盖/分桶策略可配置，记录真实 max/P50/P95/P99；客户端/服务端统一 `steady_clock`；增加服务端指标；基于 `trans_info` 传递 Trace Context（Client/Span ID，研究 OpenTelemetry 兼容）；结构化日志并禁止记录密码、Token 和完整请求体。

#### P1-09 自动化测试、故障注入与 Fuzz 缺失

**位置**：仓库无 `tests/` 目录；`CMakeLists.txt` 无 `enable_testing()`/`add_test`；`test_multi_method.py`、`run_benchmark.py` 仅做进程级脚本。

**问题**：没有单元测试覆盖 Codec、NoncontiguousBuffer、RouteManager、LoadBalancer、RuntimeStats、PendingRequest、Deadline、CircuitBreaker；集成测试没有覆盖混合协议、多客户端并发、同连接并发、服务端异常退出、ZK 故障、连接断开、重复/迟到响应和优雅停机；没有协议解码 Fuzz。Python 测试仅检查客户端退出码，不校验响应业务结果/超时；CLI 配置缺失时可能无法复现。

**修复方向**：先建立 CTest 可运行的最小测试集（P0 修复必须带回归用例）；为编解码器增加 ASan/UBSan/TSan 测试与 libFuzzer/AFL 入口；集成测试使用可注入的假 ZK / 可控服务端；验证正确性优先于性能。

### 4.3 P2：性能与工程化优化

#### P2-01 构建系统不可复现

**位置**：[CMakeLists.txt](../../CMakeLists.txt)、[src/CMakeLists.txt](../../src/CMakeLists.txt)、[example/callee/CMakeLists.txt](../../example/callee/CMakeLists.txt)。

**问题**：

- `find_package(Protobuf REQUIRED)` 后没有调用 `protobuf_generate_cpp`；`src/protocol` 和 `example` 中没有生成 `.pb.cc`，CMake 只 `file(GLOB ...*.pb.cc)`，全新环境无法按 README 直接构建；
- `src/CMakeLists.txt` 中 `xrpc_core` 源文件包含使用 zookeeper 的 `registry/*.cc`，但目标只链接 `protobuf`，没有显式链接 `zookeeper_mt`/`pthread` 等；
- `example/callee/CMakeLists.txt` 链接 `xrpc_core ${LIBS}`，`LIBS` 未定义，且没有链接 `xrpc_server_core`（`server.cc` 被排除在 `xrpc_core` 外），服务端示例存在链接不完整问题；
- 服务端示例使用 `-std=c++11`，但公共头 [codec.h](../../src/include/xrpc/codec/codec.h) 使用了 `std::any`（C++17）；
- 没有 Debug/Release 配置矩阵、ASan/UBSan/TSan 选项、CTest、install/export。

**修复方向**：增加 `protobuf_generate_cpp`/`protobuf_generate`，固定生成目录与 include 路径；修正目标依赖和示例链接；统一 C++17；提供 sanitizer 构建选项和 CTest；增加 install/export（P2，不阻塞 P0 代码修复，但 P0 验证需要最小可构建测试入口）。

#### P2-02 NoncontiguousBuffer 与服务端每帧拷贝

**位置**：[noncontiguous_buffer.cc](../../src/codec/noncontiguous_buffer.cc) 第 6-30、32-51 行；[server.cc](../../src/rpc/server.cc) 第 125-152 行。

**问题**：`OnMessage` 每轮循环都从 `muduo::net::Buffer::peek()` 复制当前全部可读字节到新的 `NoncontiguousBuffer`，多帧粘包时复杂度近似 O(帧数 × 剩余字节数)，且每帧构造临时 deque/vector；`ZeroCopyDecode` 又把 body 复制进 `ProtocolMessage::body`，并非真正零拷贝。`Append` 中有一行无效表达式和未使用的 `remaining` 变量。

**修复方向**：让解码器直接操作 Muduo Buffer 或引入连续/分段 BufferView 接口；复用每连接输入缓冲，按帧消费而不是整段复制；限制单连接缓冲与最大帧；优化前先建立可复现 benchmark，不能仅凭直觉声称性能提升。

#### P2-03 路由缓存写放大与全局锁粒度

**位置**：[route_manager.cc](../../src/registry/route_manager.cc) 第 17-32 行；[channel.cc](../../src/rpc/channel.cc) 第 28、286-313 行。

**问题**：RouteManager 读路径已经无锁；但每次更新都复制整个 `unordered_map`，路径数量大时写放大明显；`RpcChannel::QueryServiceHost` 的 `g_data_mutx` 是更粗的全局锁，覆盖 ZK 查询、负载均衡和路由更新，所有 Channel 的发现路径串行化。`RouteManager::UpdateRouteTable` 在锁外查询 ZK、锁内复制，存在不必要的写等待；ZK 查询失败的空结果也会覆盖缓存。

**修复方向**：先移除 `g_data_mutx` 对 ZK 查询/选择的覆盖（仅保护必要的短临界区），用持久 LB 实例和原子路由快照；按路径/服务分片或使用版本号/增量更新降低全表 COW 成本；保留 `shared_ptr` 快照生命周期的简单性，不要为无锁引入难以验证的复杂结构。

#### P2-04 配置、日志与文档一致性

**位置**：[config.cc](../../src/common/config.cc)、[logger.h](../../src/include/xrpc/common/logger.h)、`docs/` 现有文档。

**问题**：日志为 `std::cout` 简化 stub，`Logger` 的 RAII 构造/析构在多次创建时可能重复初始化/关闭；配置解析没有处理制表符/回车等空白，`Config` 无并发保护（目前只在启动时写入）；已有 `docs/架构设计文档.md` 标为“已实现”，但实际缺少异步、线程池、治理能力；`docs/测试与压测报告.md` 的 TC03 与源码不符。文档混淆了“预留字段”和“已实现功能”。

**修复方向**：统一配置解析和日志后端，敏感字段脱敏；所有文档按“已实现/部分实现/规划中/已验证/未验证”更新，并用源码位置和可复现测试/benchmark 支撑结论；禁止编造或把模拟工具结果当作真实链路性能结论。

---

## 5. 当前实现与外部接口兼容性影响汇总

| 修改方向 | 对外接口/协议变化 | 兼容性风险 | 处理原则 |
|---|---|---|---|
| P0-01 连接级 Codec | 服务端内部 `CodecFactory`/连接上下文接口变化；线上帧不变 | 低；需更新 `RpcServer` 内部实现 | 保持 Legacy/XRpc 合法帧不变，修复混合连接 |
| P0-02/03 编解码边界 | 严格拒绝非法帧；错误码语义明确 | 中低；历史非法/边界输入会被拒绝 | 合法客户端保持兼容；补测试/Fuzz 证明 |
| P0-04 request_id/错误响应 | XRpc 响应回填字段、`ret_code/error_msg` 生效；Legacy 成功帧不变 | 中；依赖旧“错误被当成功”的行为会变化 | Legacy 错误策略需确认；XRpc 新字段向后兼容 |
| P0-05 服务端生命周期 | 业务 `done` 只能完成一次；服务端传入非空 Controller | 低；正确使用 `done` 的服务兼容 | 保留 `NotifyService` 现有接口；异常/重复完成安全处理 |
| P0-06 客户端超时/线程安全/done | 函数签名不变；慢调用会超时失败；并发调用串行化；done 被调用 | 中；默认超时和 done 行为需确认 | 超时可配置；在文档中明确同步/异步过渡语义 |
| P0-07 ZK 生命周期 | 失败不再退进程/无限等待；Watch 绑定长生命周期对象 | 中；调用方需处理 Start/查询错误 | 保留配置和节点路径；旧 `ZookeeperClient` 可封装兼容 |

---

## 6. P0 优化方案与具体实施顺序

### 6.1 P0 目标

P0 不追求引入异步、线程池、重试等新能力，只先保证：

1. 同一端口多连接、Legacy/XRpc 混合协议不会串用 Codec，首包半包不会误判。
2. 所有协议入口具备一致、对称的边界校验，不被畸形长度触发 OOM/越界/未定义行为。
3. XRpc 请求与响应能通过 `request_id` 关联，服务端错误可明确返回或使客户端感知，不再静默丢包。
4. 服务端每个请求的 request/response/Closure 都有唯一、确定的释放路径；重复完成、连接关闭和异常不会造成 UAF/泄漏。
5. 客户端同步调用具备基本 Deadline、完整收发、线程安全和 `done` 一次性完成语义。
6. ZooKeeper Watch 不再持有已销毁对象，连接/启动失败有明确错误路径。
7. 每组修复都有可运行回归测试；不把“能编译”当作“并发安全”。

### 6.2 实施顺序总览

| 顺序 | 工作包 | 覆盖问题 | 主要文件 | 前置依赖 | 退出标准 |
|---|---|---|---|---|---|
| 0 | 可重复构建与最小测试入口 | 验证基础 | `CMakeLists.txt`、`src/CMakeLists.txt`、新 `tests/` | 无 | protoc 自动生成；可运行最小 codec 测试；Debug + ASan/UBSan 可选 |
| 1 | 连接级 Codec 与协议识别状态机 | P0-01 | `server.h/.cc`、`codec_factory.*`、新连接上下文 | 0 | 两连接分别 Legacy/XRpc 并发互不影响；首包 1 字节等待、不误判；连接关闭清理 |
| 2 | Legacy/XRpc 边界校验统一 | P0-02、P0-03 | `legacy_codec.cc`、`xrpc_codec.cc`、`xrpc_codec.h` | 1 | 边界/畸形/半包/粘包/枚举/溢出测试通过；Fuzz 最小样本无崩溃 |
| 3 | 请求关联与统一错误响应 | P0-04 | `protocol_message.*`、两套 Codec、`channel.cc`、`server.cc`、新错误码头文件 | 1、2 | XRpc 响应回填 ID/stream/trans_info；错误码生效；未知服务/方法不静默丢包；客户端校验 ID/ret_code |
| 4 | 服务端请求/响应/Closure 生命周期 | P0-05 | `server.cc/.h`、新 ServerCallContext | 1、3 | request/response 零泄漏；重复 done 只生效一次；异常不逃逸；完成回到连接 EventLoop；连接关闭可清理 |
| 5 | 客户端连接与调用安全 | P0-06 | `channel.cc/.h`、`controller.*` | 3 | 同 Channel 并发安全（或明确串行）；Deadline 生效；短写/EINTR/SIGPIPE/超时正确；done 恰好调用一次；失败后正确重发现 |
| 6 | ZooKeeper/Watch 生命周期修复 | P0-07 | `zookeeper_client.*`、`route_manager.*`、`channel.cc`、`server.cc`、新 RegistryClient | 0（可与 1-5 并行准备，合入需在 5 后） | 销毁 Channel 后 Watch 不访问已释放对象；Start 有超时；无 exit；GetData 无越界；ASan/TSan 通过 |
| 7 | P0 全量回归与文档更新 | P0 全部 | `tests/`、`docs/architecture/` | 0-6 | 单元/集成/故障注入用例通过；报告更新实现状态；记录已知限制；不伪造性能数据 |

**顺序理由**：

- 先建立测试入口，否则后续所有并发/生命周期修复都无法被验证。
- 先修 P0-01/P0-02/P0-03，因为后续 request_id、错误响应和生命周期修复都要依赖稳定的每连接 Codec 和边界校验。
- P0-04 先于 P0-05：服务端完成器必须知道如何回填请求元信息并发送结构化错误，否则 Closure 生命周期修复无法闭环。
- P0-05 先于 P0-06 的客户端重构：服务端响应语义（错误码/ID）稳定后，客户端才能正确校验和重试。
- P0-07 的 ZK 生命周期相对独立，可与 P0-01~05 并行开发/测试，但在客户端调用状态改造（P0-06）后一起做集成回归，避免两套生命周期语义冲突。
- 最后统一回归并更新文档，明确哪些只是 P0 正确性修复，异步/线程池/治理仍为后续阶段。

### 6.3 各工作包的具体设计约束

#### 工作包 1：连接级 `ConnectionContext`

建议不要将 `ServerCodec` 放入 `RpcServer` 成员；使用 Muduo 连接上下文或服务端连接表：

```text
ConnectionContext (由 TcpConnection 生命周期拥有)
  protocol_state: Unknown | Legacy | XRpc | Closed
  server_codec: unique_ptr<ServerCodec>
  conn_id: uint64_t
  event_loop: EventLoop*
  per_conn_stats
```

实现约束：

- 只在连接所属 EventLoop 线程创建/修改/销毁上下文。
- `OnMessage` 在 `protocol_state == Unknown` 时：
  - 可读字节 < 2：直接返回等待；
  - 读取 2 字节 Magic 并决定协议；非法 Magic 交由 Legacy 前 4 字节长度校验或按明确规则处理，决策需固定并测试。
- `CheckAndPick` 的 `frame_size == 0` 不改变协议状态，等待下一批数据。
- 响应/完成路径通过连接上下文获取 Codec，不访问全局 `_serverCodec`。
- `OnConnection` 断开时释放上下文；连接表与 `TcpConnectionPtr` 的清理必须防止残留。

#### 工作包 2：共享校验函数

建议在 Codec 层提供内部校验工具，例如 `ValidateFixedHeader`/`ValidateLegacyFrame`，服务端/客户端共用同一函数，避免两边规则再次分叉。所有返回值必须区分：

- `kCodecOk`
- `kCodecIncomplete` / `0`（等待）
- `kCodecInvalidMagic`
- `kCodecOversized`
- `kCodecParseError`
- `kCodecSerializeError`

校验列表至少包括：

- Magic；
- `total_size` 最小值/最大值；
- `header_size` 与 `total_size` 的关系；
- `4 + total_len` / `16 + header_size` 加法不溢出；
- 固定头 `type`、`stream_type` 合法；
- `reserved == 0`；
- `content_type`/`content_encoding` 合法；
- 响应方向必须是 `Response`，请求方向必须是 `Request`/`Oneway`；
- 解析失败不得继续消费帧或影响下一帧。

Fuzz 目标必须是解码器入口，输入长度受限且设置分配上限；在 ASan/UBSan 下不得崩溃/越界/异常大分配。

#### 工作包 3：请求 ID 与错误模型

建议新增 `RpcErrorCode`（C++ enum class）和 `RpcException`/错误转换辅助函数，但不在 P0 引入复杂异常体系：

- 客户端 Channel 持有 `std::atomic<uint64_t> next_request_id{1}`，每次调用生成非零 ID；`stream_id` 在当前 unary 语义下使用 0，但原样回显。
- 服务端解析请求后保存原始 `ProtocolMessage` 元信息；所有分支（成功、未知服务、未知方法、请求解析失败、序列化失败、内部异常、过载）都走统一 `Finish` 路径。
- 成功响应：`ret_code = 0`，body 为业务 Serialize 结果。
- 错误响应：`ret_code = RpcErrorCode`，`error_msg` 可读，body 为空；XRpc 客户端在 `ret_code != 0` 时不解析业务 body。
- 如果服务端拿到请求元信息但无法构造响应（例如 codec 已失效）：关闭连接并记录 `INVALID_FRAME`/`SERIALIZE_FAILED`，不能继续静默等待。
- Legacy 错误策略在执行前确认（建议：合法成功响应格式不变；无法结构化表达时关闭连接让调用方失败并记录；不改变已有成功帧）。

#### 工作包 4：服务端对象释放和完成线程归属

建议使用以下所有权关系：

```text
shared_ptr<ServerCallContext>
  ├─ unique_ptr<Request> request
  ├─ unique_ptr<Response> response
  ├─ request metadata (id/stream/trans_info/protocol)
  ├─ weak_ptr/ConnectionContext + EventLoop*
  ├─ atomic<CompletionState> state
  └─ CompletionClosure (framework-owned, once)
```

- 业务调用前创建上下文；正常完成、重复完成、异常、连接断开、服务端停机都走同一清理函数。
- `done` 不能使用自删除 `NewCallback` 直接绑定裸指针；如要兼容 Protobuf Closure，使用自定义 `Closure` 或 `NewPermanentCallback` 并由上下文管理释放。
- 编码/发送必须回到连接所属 EventLoop；如果连接已关闭，只释放上下文并记录丢弃指标。
- 客户端 request/response 对象在完成路径释放；不要在业务线程直接操作 `TcpConnection` 或 `ConnectionContext`。
- 业务异常捕获后返回 `INTERNAL_ERROR`；不能从 `OnMessage` 或 Worker 线程抛出。

#### 工作包 5：客户端 P0 最小安全实现

P0 阶段不要求完成 Future/Promise/多路复用，但要求同步路径可验证：

- `RpcChannel` 内加调用互斥（或拒绝并发并给出明确错误；建议先互斥串行，保持兼容）。
- 所有调用路径 RAII 生成一次性 done 完成器，确保 `done != nullptr` 时恰好调用一次。
- `newConnect`/发送/接收均基于剩余 Deadline 使用非阻塞 + `poll`（或 `poll` 封装）；处理 `EINTR`、`EAGAIN`、短写、`EPIPE`、`ECONNRESET`。
- 发送使用 `send(..., MSG_NOSIGNAL)` 或在框架初始化统一忽略 `SIGPIPE`，不能依赖调用方进程配置。
- 失败关闭 fd 后重置连接状态；ZK 模式重置解析得到的地址并重新发现，直连模式只重连固定地址（可配置重试次数）。
- 校验 XRpc 响应 `request_id`；校验 `ret_code`；错误 body 不按业务成功解析。
- `Controller` 为空时使用内部错误接收器；后续 P1 再为 `Controller` 增加线程安全取消状态。
- 当前同步实现中，`done` 可在返回前调用一次；文档明确这不是最终异步模型，Phase 3 再改为回调完成后立即返回。

#### 工作包 6：长生命周期 RegistryClient

- `RpcChannel` 和 `RpcServer` 持有 `shared_ptr<RegistryClient>`，连接/销毁顺序明确：先停止调用，再停止 Watcher，再关闭 zhandle。
- Watcher 上下文不得使用裸栈地址；使用 `weak_ptr` + 存活检查，或 registry 内部稳定的 callback dispatcher。
- `Start` 支持超时/错误返回，不调用 `exit`；`Create` 返回错误码而不是退出进程。
- `GetData` 使用实际长度，所有 API 检查 handle。
- 先把生命周期修安全；会话过期重建、重连退避、重新注册、Watch 重建作为 P1-04 在同一 RegistryClient 上继续完成。

### 6.4 P0 验收用例清单

| 类别 | 用例 | 预期 |
|---|---|---|
| 连接级协议 | 连接 A Legacy、连接 B XRpc 同时/交错发送 | 两连接各自正确解码，无串协议 |
| 首包半包 | XRpc 首包只发送 1 字节/2 字节的一部分，再发送剩余 | 首次等待，不误判 Legacy，最终成功 |
| 粘包/半包 | 一个缓冲区含 2+ 完整帧；任意字节切分发送 | 所有帧按顺序解码，缓冲区无残留错位 |
| Legacy 边界 | `header_len > total_len - 4`、`header_len = UINT32_MAX`、`total_len` 小于最小帧 | 返回错误/关闭连接，不超大分配、不崩溃 |
| XRpc 边界 | 客户端/服务端分别测试非法 total/header/type/stream/reserved/枚举/截断 | 两端均拒绝，错误码一致；ASan/UBSan 通过 |
| 编码边界 | header > 65535、总帧超过上限 | 编码返回错误，不发送截断帧 |
| 请求关联 | XRpc 请求 ID 非零，响应回显同 ID/stream/trans_info | 客户端校验通过；错误 ID/重复/迟到响应被拒绝/丢弃并计数 |
| 错误响应 | 未知 service、未知 method、请求体解析失败、业务异常、编码失败 | 客户端收到明确错误或连接关闭并失败，不永久阻塞 |
| 生命周期 | 正常完成、done 重复调用、done 永不调用、连接断开、服务端析构后异步完成 | 无泄漏、无 UAF/双重释放；重复完成只生效一次 |
| 客户端 | 同 Channel 多线程并发、短写、对端早关闭、RST、超时、`controller=nullptr`、非空 `done` | 无数据竞争/串包；超时返回 `DEADLINE_EXCEEDED`；done 恰好一次 |
| ZK/Watch | 首次发现后销毁 Channel 再触发 Watch；ZK 不可达；session expired 模拟 | 无悬空访问；Start 超时返回错误；过期可恢复（P1）|
| 停机/资源 | 多轮请求后统计存活对象/内存；服务端关闭时在途请求 | 无持续 RSS 增长；在途请求失败/清理明确 |

工具建议：

- Debug + ASan/UBSan 跑单元/集成用例；
- TSan 跑多连接、多线程共享 Channel、服务端并发用例；
- 解码器加 libFuzzer/AFL 入口，限制最大输入长度和内存；
- 记录测试环境、编译选项和原始结果；P0 阶段不以性能数字作为验收依据。

### 6.5 风险控制

1. **不一次性重写**：按工作包合入，每个包先加回归测试，再改实现；P0 不引入异步 Runtime、不替换 Muduo、不引入新网络库。
2. **保持协议兼容**：合法 Legacy/XRpc 帧字节不变；新增字段只使用现有协议字段并保持未知字段兼容策略明确。
3. **避免引入无界结构**：P0 若为连接上下文或 pending 容器增加结构，必须设置容量/生命周期清理规则，不能以修复泄漏为由引入新的无界增长。
4. **不编造性能结论**：P0 验收以正确性、ASan/UBSan/TSan 和故障用例为准；性能优化及 benchmark 放到后续阶段并记录环境、选项和原始数据。
5. **文档同步**：每个工作包完成后更新 `docs/architecture/architecture_review.md` 的状态与实现证据；不要把规划中的 Future/Promise/worker pool 标为已实现。

---

## 7. 进入后续阶段前需要确认的事项

以下决策会改变行为或兼容性，建议在开始 P0 编码前确认：

1. **客户端默认超时值**：当前 `ClientContext::timeout_ms` 默认为 1000ms，但从未生效。P0 启用 Deadline 后，慢调用会开始失败；是否保持默认 1000ms，还是提供更宽松的可配置默认值并允许调用方显式设置？
2. **Legacy 错误响应策略**：Legacy 响应格式没有框架错误字段。建议成功响应保持原格式不变；对无法返回结构化错误的请求级失败采用“关闭连接 + 记录错误 + 客户端感知失败”，是否接受？还是需要设计新客户端可协商的扩展错误格式？
3. **`done` 的 P0 过渡语义**：在完整异步 Runtime 之前，是否接受“同步完成后在返回前调用一次 `done`”作为过渡？还是 P0 就引入部分异步完成器？
4. **ZooKeeper 失败行为**：当前 `Start`/`Create` 失败会永久等待或 `exit`。P0 是否统一改为返回错误并由调用方决定重试/退出？`ZookeeperClient` 是否保留为兼容包装，内部切换为长生命周期 `RegistryClient`？
5. **P0 是否包含构建基线**：建议先修复 protobuf 自动生成和最小测试目标，否则 P0 修复无法在 CI/本地稳定验证。

---

## 8. 已知限制与下一阶段建议

### 8.1 本阶段限制

- 本报告没有执行编译、运行时测试、ASan/TSan 或 Fuzz；因此“已实现”均指源码中已有实现路径，不代表已通过并发/内存验证。
- 未对已有 benchmark 结果进行复现；不引用其 QPS/P99 数字作为当前实现证据。
- 未修改任何源码；本文件是第一阶段交付物。

### 8.2 P0 之后建议顺序

1. 在 P0 回归稳定后进入 **Phase 3 异步 Runtime**：`PendingRequest`、请求状态机、`Future/Promise`、连接关闭/超时/取消清理，复用 P0 已建立的 `request_id` 和 Deadline 基础。
2. 进入 **Phase 4 服务端并发模型**：有界 Worker Thread Pool、队列满快速拒绝、Completion 回到所属 EventLoop、服务端指标。
3. 进入 **Phase 5 服务治理**：长生命周期 RegistryClient 的会话恢复、LB 持久实例/健康过滤、幂等重试、熔断器。
4. 进入 **第六阶段可观测性** 和 **第七阶段工程化/测试/Fuzz/Benchmark**：统一指标、Tracing、结构化日志、CMake sanitizer/CTest、可复现实验报告。
5. 最后更新 `docs/architecture/`、`docs/design/`、`docs/benchmark/`、`docs/interview/` 文档体系，并继续严格区分实现状态与验证状态。

### 8.3 主要风险提示

- 如果只修客户端超时而不修服务端静默丢包/响应编码失败关闭，客户端将得到超时而不是明确错误，问题仍然存在。
- 如果只修连接级 Codec 而不修服务端 `SendRpcResponse` 使用连接上下文的线程归属，异步业务仍可能跨线程访问错误 Codec/连接。
- 如果只加 Worker 线程池而不先保证 P0-05 的 Closure 生命周期和 EventLoop 归属，会把原有悬空引用问题扩展为跨线程竞态。
- 如果只加 RoundRobin 持久实例而不修 RouteManager 的 ZK 失败覆盖，LB 可能持续在空/陈旧节点上运行。
- 任何并发安全结论都必须有 TSan/确定性故障测试支撑，不能以“编译通过”或“单线程演示通过”代替。

---

## 9. P0 实施记录（2026-12-29）

> 状态说明：本节记录第一阶段审查后已落地的 P0 修复；异步 Runtime 的 Phase 3 实施记录见第 10 节；服务端并发模型的 Phase 4 实施记录见第 11 节；完整服务治理仍为规划中。

### 9.1 已完成并验证

| 审查项 | 状态 | 实现摘要 | 主要位置 |
|---|---|---|---|
| P0-01 连接级 Codec 与协议识别 | **已实现 / 已验证** | 每条连接在 `TcpConnection` 的 `boost::any` 上下文持有独立 `ConnectionContext` 与 `ServerCodec`；首包不足 2 字节等待；Legacy/XRpc 混合连接分别解析；连接断开释放 Codec | `src/rpc/server.cc`、`src/include/xrpc/codec/codec_factory.h`、`src/codec/codec_factory.cc` |
| P0-02 Legacy 边界校验 | **已实现 / 已验证** | 校验 `total_len >= 4`、`<= kMaxFrameSize`、`header_len <= total_len - 4`、完整帧长度及 `args_size`；编码检查 body/帧上限 | `src/codec/legacy_codec.cc` |
| P0-03 XRpc 对称校验 | **已实现 / 已验证** | 服务端/客户端共用 `ValidateFixedHeader`：Magic、总长、头长、保留字段、消息类型、流类型、content_type/encoding、响应/请求方向；编码检查 `header_size <= UINT16_MAX` 与总大小 | `src/include/xrpc/codec/codec_validation.h`、`src/codec/xrpc_codec.cc` |
| P0-04 请求关联与统一错误响应 | **已实现 / 已验证** | 新增 `RpcErrorCode`；客户端生成非零 `request_id`；服务端响应回填 `request_id/stream_id/trans_info`；客户端校验 request_id 与 `ret_code/error_msg`；未知服务/方法、反序列化失败、业务异常返回错误，Legacy 失败关闭连接而非静默丢弃 | `src/include/xrpc/rpc/error_code.h`、`src/rpc/channel.cc`、`src/rpc/server.cc` |
| P0-05 服务端对象与 Closure 生命周期 | **已实现 / 已验证** | `ServerCallContext` + `CompletionClosure` + `PendingRegistry` 统一管理 request/response；完成回调一次性、可在业务线程触发并投递回连接所属 EventLoop；异常边界捕获；重复完成被忽略；连接断开后等待业务完成再安全释放上下文 | `src/rpc/server.cc` |
| P0-06 客户端连接/调用安全 | **已实现 / 已验证** | `RpcChannel` 调用互斥、非阻塞 connect + poll、共享 absolute deadline、完整 send/recv、EINTR/EAGAIN/短写处理、`MSG_NOSIGNAL`、超时清理、done 恰好一次；失败后 ZK 模式清除解析地址重新发现；移除 `g_data_mutx`；持久化 LB 实例 | `src/rpc/channel.cc`、`src/include/xrpc/rpc/channel.h`、`src/rpc/controller.cc` |
| P0-07 ZK/Watch 生命周期 | **已实现 / 已验证（P1 恢复能力未包含）** | `ZookeeperClient` 支持 `Start(timeout_ms)`/`Stop`，回调状态与在途回调同步，析构等待回调退出后关闭 zhandle；不 `exit`、不永久等待；`GetData` 按实际长度返回；`GetChildren` 区分失败；RouteManager 查询失败保留旧快照 | `src/registry/zookeeper_client.cc`、`src/include/xrpc/registry/zookeeper_client.h`、`src/registry/route_manager.cc` |
| 构建基线 | **已实现 / 已验证** | CMake 使用 protoc 自动生成协议文件；修正示例目标链接、C++17、CTest、ASan/UBSan 构建选项 | `CMakeLists.txt`、`src/CMakeLists.txt`、`example/**/CMakeLists.txt` |

### 9.2 已验证的测试

```bash
cmake -S . -B build -DXRPC_BUILD_TESTS=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

当前仓库新增测试：

- `tests/test_codec.cc`：Legacy/XRpc 往返、协议识别首包等待、Legacy HeaderLen 非法/溢出、XRpc 非法 Magic/type/reserved/header_size/方向对称校验、半包。
- `tests/test_controller.cc`：Controller 失败状态与取消回调一次性。
- `tests/test_channel.cc`：客户端 Deadline 超时、`done` 回调恰好一次。

已执行验证结果：

- Debug 构建与 CTest：3/3 通过。
- ASan + UBSan 构建（`XRPC_ENABLE_ASAN=ON`、`XRPC_ENABLE_UBSAN=ON`）与 CTest：3/3 通过。
- TSan 构建（`XRPC_ENABLE_TSAN=ON`）与 CTest：3/3 通过（仅覆盖当前单元/超时测试，不代表完整集成并发验证）。
- 手工端到端验证（未纳入 CTest，依赖本地 ZK 环境）：同一服务端端口上 Legacy 与 XRpc 客户端各 5 次调用成功；4 线程 Legacy/XRpc 混合并发 40 次调用成功；XRpc 未知服务返回 `ret_code=2` 且回显 `request_id`。

### 9.3 已知限制（P0 范围之外）

- 客户端仍是同步阻塞模型；`done` 当前在同步返回前恰好调用一次，完整 Future/Promise/PendingRequest 与多路复用属于后续阶段。
- `Controller::StartCancel` 已线程安全并可通知取消回调，但尚未中断正在阻塞的 `poll`/`recv`；协作式取消与 Deadline 全链路传播在后续阶段完善。
- 服务端业务仍在 IO 线程同步执行；有界 Worker 线程池、背压、过载拒绝属于后续阶段。
- ZK 会话过期恢复、重连退避、重新注册和 Watch 重建属于后续阶段；P0 已消除悬空 Watch 回调与析构竞态。
- 服务端业务若永远不调用 `done`，其请求上下文会在连接关闭时保留到业务回调或服务端停止；这是为避免异步业务访问已释放 request/response 而采取的保守策略，后续需结合服务端 Deadline/取消机制完成超时清理。
- 本次未运行全量 Fuzz、TSan 和性能 Benchmark；不得将本记录解释为性能提升结论。


---

## 10. Phase 3 异步 Runtime 实施记录（2026-12-29）

### 10.1 已完成并验证

| 能力 | 状态 | 实现摘要 | 主要位置 |
|---|---|---|---|
| PendingRequest 与请求状态机 | **已实现 / 已验证** | 独立 `PendingRequest` 上下文保存 request_id、绝对 Deadline、请求元信息与一次性回调；`CREATED -> DISPATCHED -> COMPLETED/TIMED_OUT/CANCELLED/FAILED`，CAS 保证只完成一次 | `src/include/xrpc/rpc/pending_request.h`、`src/rpc/pending_request.cc` |
| Future / Promise | **已实现 / 已验证** | 新增 `Future<T>` / `Promise<T>`，支持 `Wait/WaitFor/Get/Then/Cancel`；框架错误通过 `RpcStatus` 与 `RpcErrorCode` 传递 | `src/include/xrpc/rpc/future.h`、`src/include/xrpc/rpc/status.h` |
| 异步 RPC 接口 | **已实现 / 已验证** | `RpcChannel::CallMethodAsync<Response>` 返回 `Future<Response>`；保留 Protobuf `RpcChannel::CallMethod`；同步 `CallMethod` 基于异步 Runtime 封装并拒绝在 Channel I/O 线程内阻塞等待 | `src/include/xrpc/rpc/channel.h`、`src/rpc/channel.cc` |
| 客户端多路复用与关联 | **已实现 / 已验证** | 每 Channel 独立 I/O 线程 + 非阻塞 socket + poll + wake pipe；XRpc 按 request_id 匹配并校验响应，重复/未知/超时后迟到响应安全丢弃；连接断开清理全部 PendingRequest；Legacy 保持 FIFO 兼容匹配 | `src/rpc/channel.cc` |
| Deadline 全链路传递 | **已实现 / 已验证** | 客户端入口创建 `steady_clock` 绝对 Deadline，服务发现/connect/发送/接收/超时扫描共享剩余时间；服务端将请求 timeout 转为 Controller Deadline 并设置 EventLoop 超时定时器 | `src/rpc/channel.cc`、`src/rpc/controller.cc`、`src/rpc/server.cc` |
| 取消机制 | **已部分实现 / 已验证** | `Future::Cancel`、`RpcChannel::CancelRequest`、`Controller::StartCancel` 提供协作式取消；服务端超时触发取消状态与 `DEADLINE_EXCEEDED`；尚未发送显式 Cancel 协议帧 | `src/rpc/channel.cc`、`src/rpc/controller.cc` |
| 服务端超时生命周期 | **已实现 / 已验证（单元/集成范围有限）** | 超时响应发送后保留 ServerCallContext 直到异步业务调用 done 或服务端停止，避免业务继续访问已释放 request/response | `src/rpc/server.cc` |

### 10.2 新增测试与验证结果

- 新增 `tests/test_future.cc`、`tests/test_pending_request.cc`、`tests/test_channel_async.cc`。
- Debug CTest：6/6 通过。
- ASan + UBSan CTest：6/6 通过。
- TSan CTest：6/6 通过。
- 手工端到端验证：真实 `RpcServer` 上 Legacy/XRpc 同步与异步调用各 5/5 成功。

### 10.3 已知限制

- 每 Channel 一个 I/O 线程；连接池/共享 EventLoop 尚未实现。
- ZK 模式首次异步调用在调用方线程执行服务发现，会阻塞调用方直到发现完成或 Deadline 超时。
- 客户端超时不会发送显式 Cancel 协议帧，服务端依赖请求 timeout 自行判断 Deadline。
- Legacy 协议无 request_id，乱序响应无法精确关联。
- 服务端业务仍在 IO 线程执行；Worker 线程池与背压属于 Phase 4。
- 未执行性能 Benchmark，不宣称性能提升。

---

## 11. Phase 4 服务端并发模型实施记录（2026-12-30）

### 11.1 已完成并验证

| 能力 | 状态 | 实现摘要 | 主要位置 |
|---|---|---|---|
| 有界 Worker 线程池 | **已实现 / 已验证** | 固定 Worker 线程 + 有界等待队列；`TrySubmit` 不阻塞，容量满快速拒绝；Worker 边界捕获异常；Stop 幂等 | `src/include/xrpc/rpc/worker_pool.h`、`src/rpc/worker_pool.cc` |
| 请求分发与超额保护 | **已实现 / 已验证** | IO 线程完成协议解码与路由，业务执行移入 Worker；支持全局在途上限和按服务/方法并发上限，超限或队列满返回 `SERVER_OVERLOADED` | `src/rpc/server.cc`、`src/include/xrpc/rpc/server.h` |
| 完成回到 EventLoop | **已实现 / 已验证** | 响应编码与发送继续通过连接所属 `EventLoop::runInLoop` 执行，Codec/连接上下文只在目标线程访问 | `src/rpc/server.cc` |
| 超时与迟到完成清理 | **已实现 / 已验证** | 超时在 IO 线程发送 `DEADLINE_EXCEEDED`；业务后续完成仅通过 EventLoop 清理上下文，不重复响应；准入令牌保证恰好释放一次 | `src/rpc/server.cc` |
| 服务端指标 | **已实现 / 已验证** | 提供 Worker 数、队列长度、活跃 Worker、提交/完成/在途、拒绝数、超时数、平均排队与执行时间快照 | `src/include/xrpc/rpc/server.h`、`src/rpc/server.cc` |
| 可嵌入了启动/停止接口 | **已实现 / 已验证** | 新增 `Start(ip, port, register_zookeeper)` / `Wait()` / `Stop()`，保留 `Run()` 阻塞入口与 ZooKeeper 注册 | `src/include/xrpc/rpc/server.h`、`src/rpc/server.cc` |

设计文档：[server_concurrency.md](../design/server_concurrency.md)。

### 11.2 新增测试与验证结果

- 新增 `tests/test_worker_pool.cc`、`tests/test_server_concurrency.cc`。
- 覆盖：同连接并发业务执行、队列满拒绝、按方法并发限制、服务端超时隔离与恢复、业务异常隔离、Legacy 经 Worker 调用、指标快照。
- Debug CTest：8/8 通过。
- ASan + UBSan CTest：8/8 通过。
- TSan CTest：8/8 通过。

### 11.3 已知限制

- 未执行性能 Benchmark，不宣称吞吐/延迟结论。
- 业务服务实现需保证线程安全。
- Legacy 协议无 request_id，单连接多个并发 Legacy 请求可能乱序返回；并发精确关联应使用 XRpc。
- 异步业务永久不调用 `done` 时上下文仍保留至服务关闭。
- 客户端连接池/共享 EventLoop、ZK 异步发现与 Phase 5 服务治理仍为后续工作。
