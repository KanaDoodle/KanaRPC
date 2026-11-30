# 过载治理、分层字节预算与优雅关闭

KanaRPC 的核心差异化在于把**并发控制、内存边界、停机收尾**三条线做进了请求生命周期内部，而不是作为事后补丁挂在最外层。

---

## 一、过载治理与方法公平调度

代码位置：[governance.go](../governance.go)、[feedback.go](../feedback.go)

### 1. 四层服务端状态隔离

服务端将请求严格拆分为不同计数维度，避免相互掩盖：
- `InFlight`：已接纳的总在途数（排队 + 执行 + 终态回执等待）；
- `Queued`：当前在公共有界队列中等待执行槽的请求数（排队不为每个请求开额外 goroutine，而是用 Context 回调响应取消/超时）；
- `Executing`：正在占用业务执行槽的处理器数；
- 终态回执等待（等待客户端 `ACK`/QUIC `FIN`）**不占执行槽**，只占在途名额，防止慢回执拖慢业务吞吐。

### 2. 方法公平调度（`MethodFair`）

- 调度同时受全局 `MaxExecuting` 和单方法并发上限 `Limit` 双重约束。
- 有积压时，按服务端配置的方法权重（`1..16`）轮转出队，同一方法内部 FIFO；若队列已满但新到达的方法本身有空闲执行槽，直接执行不浪费算力。
- 出队拿到执行槽后、真正进入业务函数前会做**二次 Context / deadline 检查**，避免在调度间隙已过期的请求白白消耗业务资源。

### 3. 基于 P90 延迟窗口的 AIMD 与固定回退

参考 Netflix `concurrency-limits` 与 Envoy adaptive concurrency 思路：
- **采样口径**：只采样处理器真实驻留时间（含流信用等待，排除排队和终态 `ACK` 等待），避免把队列抖动误判成后端变慢。用户主动取消不污染采样。
- **AIMD 调参**：每满一个采样窗口（默认 16 次）：
  - 若窗口 P90 超过方法 `Target` 或出现过载/不可用错误：`Limit = max(Min, floor(Limit * 0.8))`（乘性降）；
  - 若窗口健康且存在真实并发需求：`Limit = min(Max, Limit + 1)`（加性增）。
- **固定限额回退（`fixed_fallback`）**：若方法的 `Target` 配置过低（低于业务固有耗时），单纯 AIMD 会把并发一路压到 `Min` 导致容量严重浪费。配置 `FallbackLimit` 与 `FallbackWindows` 后，连续多个成功窗口在 `Min` 处仍无法达标时自动锁定到运维指定的安全固定上限；支持通过 `Server.ResetAdaptive(path)` 人工复位，并用递增的 `generation` 编号隔离复位前正在执行的旧请求采样。

### 4. 客户端短效压力反馈（`Feedback`）

- 服务端在 `END` 帧中附带可选 `pressure` 元数据，包含 128-bit 随机 `epoch`、单调递增 `seq`、`ttl_ms`、方法名与建议并发（`max(1, floor(methodLimit / activeDemandConns))`，空闲连接不参与分摊）。
- 客户端校验版本、路径、`epoch`、防乱序 `seq` 与数值合法性，并**从 TTL 中保守扣除本次调用的本地已耗时**（避免跨机时钟假设，防止迟到响应被错误续命）。
- 反馈有效期内，超额请求在客户端**编码与写入 `OPEN` 之前**直接本地返回 `ResourceExhausted`，提前释放无效流量，同时不阻止空闲或回退后的恢复。

> 边界说明：压力反馈属于本地接纳建议（advisory），不是分布式强一致配额；多连接客户端各自至少保留 1 并发，连接数极大时可能小幅超发，最终仍由服务端接纳与队列兜底。

---

## 二、分层字节预算

代码位置：[resources.go](../resources.go)、[memory_pool.go](../memory_pool.go)

仅靠 `MaxInFlight` 限制请求数量无法防 OOM（例如 100 个 1 MiB 请求或大量消费缓慢的流式响应）。KanaRPC 为框架持有的记录与编码缓冲建立分层字节租约：

1. **五类独立账本**：`Receive`、`Send`、`ControlReceive`、`ControlSend`、`Encoding`。其中控制消息使用独立字节池，避免业务收发被打满后连 `CANCEL`、`CREDIT`、`END`、`ACK` 都发不出去。
2. **先预留再分配**：
   - 接收侧：`wire.ReadReserved` 校验 24 字节头后先向 `Receive` 预留字节，失败即拒绝，根本不执行 `make([]byte, n)`；`OPEN` 按正文的 2 倍保守计费。
   - 发送与编码侧：客户端在调用编码器之前先在 `Encoding` 预算上等待或申请租约（`waitLease`），编码完成后按实际大小 `shrink` 释放多余预留。
3. **连接级 + 连接池级原子记账**：
   - `routing.Client` 下的所有连接挂载到同一个 `MemoryPool`，共用池级锁进行两级（单连接配额 + 池分类配额 + 池数据总量）一次性原子检查与扣减。
   - 即使连接已因节点下线进入 `retiring` 状态，其上尚未被应用消费完的流式缓冲仍保留 `MemoryAccount` 租约计数，直到应用读完或 `Close` 才归零。
4. **类型化拒绝错误**：本机预算不足返回 `*BudgetError`（含 `Class`、`Scope`、`Requested`、`Used`、`Limit`），同时兼容 `errors.As(..., &Status)` 映射为 `ResourceExhausted`，便于业务区分“本机框架预算拒绝”与“远端业务返回的限流”。

> 边界说明：`MemoryStats` 统计的是框架管理的记录/编码租约字节数，不等价于进程 RSS 或 Go heap（业务解码后的结构体、TLS/QUIC 库内部缓冲和 Go runtime 分配器需结合进程监控单独观察）。

---

## 三、优雅关闭与交付语义

代码位置：[drain.go](../drain.go)、[server.go](../server.go)

很多 RPC 实现的关闭流程只有一个 `Stop()`，超时返回 `context.DeadlineExceeded` 后，运维根本不知道“连接关没关干净”以及“之前有没有请求丢失终态回执”。

KanaRPC 的 `Server.DrainWithReport(ctx)` 将**资源收敛**与**协议交付健康**彻底解耦：

```go
shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
defer cancel()

report, err := server.DrainWithReport(shutdown)
deliveryFailed := errors.Is(err, kanarpc.ErrDelivery)
deadlineReached := errors.Is(err, context.DeadlineExceeded)
```

执行流程与契约：
1. **封闭接纳**：在状态锁下将服务端切换为 `draining`，关闭 listener 停止接收新连接；新到达的 `OPEN` 直接返回拒绝（`DrainingRejected`）。
2. **等待存量**：允许已进入队列和正在执行的请求继续跑完，并等待它们的终态回执（`ACK` / QUIC `FIN`）。
3. **超时强制回收**：若 `ctx` 到期，调用 `s.Close()` 关闭底层 IO 并向未结束处理器传播取消（无法强杀忽略 `ctx` 的 Go 函数，统计如实保留未退出状态）。
4. **双轴报告（`DrainReport`）**：
   - `Quiescent`：是否已无监听、无活跃连接、无在途请求、无原生流；
   - `PriorFaults` / `AddedFaults` / `TotalFaults`：分别记录停机前历史累计、本次停机新增、以及总计的 `LostTerminals`（未收到 `ACK`）与 `IncompleteExchanges`（收到 `ACK` 但 QUIC 未见对端 `FIN`）。
   - 若同时发生超时和存在交付故障，通过 `errors.Join` 同时保留两个错误；累计交付故障不会因为后续成功请求或重复 `Drain` 被清零。
   - **责任边界**：`ACK` 仅确认对端协议层收到了终态标识，**不代表业务已落库提交**；业务幂等与持久化回执仍由上层应用负责（参考 CampusTrace 的 SQL 调用凭据设计）。
