# 架构设计与 KNR2 协议

KanaRPC 围绕 **Context 传播、统一请求状态机、显式资源所有权** 三个原则设计。普通调用（Unary）与服务端流式调用（Server Streaming）共享同一套协议生命周期与治理机制，传输层支持 TCP、TLS 1.3 和原生 QUIC。

---

## 一、模块职责划分

| 模块 / 路径 | 核心职责 |
| --- | --- |
| 根包 (`package kanarpc`) | 泛型与 Protobuf 方法注册、`Client`/`QUICClient`/`Server` 状态机、编解码与按需 gzip、过载治理、字节预算、回执结算与优雅关闭、`ClientPipeline` |
| `internal/wire` | KNR2 24 字节固定头编解码、帧合法性校验、分配前预算回调（`ReadReserved`）、TCP `writev` 写入与批量 `CREDIT` 编码 |
| `discovery` | 基于 etcd v3 的服务注册与租约归属校验、revision/cluster 新鲜度快照、watch 断线恢复与就绪发布器（`Publisher`） |
| `routing` | 消费发现快照、连接去重与上限控制、RR / 平滑 WRR / P2C 实例选择、Endpoint 级熔断与半开探测、连接池共享字节池（`MemoryPool`）及连接平滑退休 |
| `observability` | 对接 OpenTelemetry 的拦截器与指标适配（W3C `traceparent` 透传、结构化日志关联） |
| `cmd/protoc-gen-kanarpc` | Protobuf 代码生成插件，生成强类型客户端、流接收器与原子服务注册函数 |
| `cmd/showcase` / `cmd/production-demo` / `cmd/kanarpc` | 交互式治理演示控制台、完整调用链演示程序与 CLI 调试工具 |

---

## 二、完整调用链与请求状态机

### 1. 端到端调用路径

```mermaid
flowchart TD
    A["业务调用 / 生成 SDK"] --> B["ClientPipeline: 总 deadline / 拦截器 / 凭证"]
    B --> C["按次尝试获取 QPS 令牌桶额度"]
    C --> D["routing: 新鲜快照 / RR·WRR·P2C / 熔断检查"]
    D --> E["复用或去重拨号 / 能力协商 HELLO-WELCOME"]
    E --> F["客户端准入 / 压力反馈 / 编码前字节预留"]
    F --> G["编码 / 按需 gzip / 写 OPEN"]
    G --> H["TCP / TLS / 原生 QUIC 传输"]
    H --> I["校验帧头与长度 / 预留接收字节 / 队列与方法调度"]
    I --> J["服务端拦截器 / Authenticator 鉴权"]
    J --> K["预留解压预算 / 解压解码 / 执行业务 Handler"]
    K --> L["响应编码 / 信用窗口流控 / 写 DATA"]
    L --> M["客户端预留解压预算 / 按序 Recv / 合并返还 CREDIT"]
    M --> N["END + trailer / 客户端 ACK / QUIC FIN"]
    N --> O["协议终态结算 / 释放执行与在途名额"]
    O --> P["应用消费完或 Close 后释放未读缓冲与退休连接"]
    O --> T{"普通调用返回 Unavailable?"}
    T -. "显式幂等 + 剩余次数与总时间" .-> C
```

关键边界约定：
- **协议完成不等于应用消费完成**：服务端在收到 `ACK`（及 QUIC `FIN`）后释放协议在途名额，但客户端未读的流式缓冲及其关联的已退休连接，会持续持有引用和字节预算直到消费完或显式 `Close`。
- **重试边界明确**：`routing` 底层永不自动重放业务请求；仅 `ClientPipeline` 允许为显式声明幂等的普通方法重试 `Unavailable`（最多 5 次、指数退避+抖动、共享总 deadline，且每次重试消耗 QPS 额度）。流式调用永不自动重试。

### 2. 请求状态机

```mermaid
stateDiagram-v2
    [*] --> LocalAdmission
    LocalAdmission --> OpenWritten: 注册请求 ID 并写入 OPEN
    LocalAdmission --> LocalTerminal: 编码前被取消或预算/反馈拒绝
    OpenWritten --> Queued: 开启治理且无空闲执行槽
    Queued --> Executing: 获得方法与全局执行槽
    Queued --> RemoteTerminal: 排队超时
    Queued --> LocalTerminal: 客户端取消
    OpenWritten --> Executing: 直接获得执行槽
    OpenWritten --> RemoteTerminal: 容量/策略/未找到拒绝
    Executing --> Streaming: 消耗信用发送 DATA
    Streaming --> Streaming: 消费并批量返还 CREDIT
    Executing --> TerminalReceipt: Handler 返回
    Streaming --> TerminalReceipt: Handler 返回
    TerminalReceipt --> RemoteTerminal: 收到 ACK 或超期记入 LostTerminals
    OpenWritten --> LocalTerminal: 取消或传输故障
    Streaming --> LocalTerminal: 取消或传输故障
    TerminalReceipt --> LocalTerminal: 完成前取消胜出
    RemoteTerminal --> [*]
    LocalTerminal --> [*]
```

---

## 三、KNR2 二进制协议规范

### 1. 帧格式（24 字节大端固定头）

| 偏移 | 长度 | 字段 | 说明 |
| --- | --- | --- | --- |
| `0` | 4 B | Magic | 固定 ASCII `"KNR2"` |
| `4` | 1 B | Version | 协议版本 `2` |
| `5` | 1 B | Kind | 帧类型（1..13） |
| `6` | 2 B | Reserved | 必须为 `0` |
| `8` | 8 B | Request ID | 请求唯一标识，非零；TCP/TLS 按 OPEN 写入顺序严格递增 |
| `16` | 4 B | Payload Len | 正文字节数（默认上限 1 MiB，可配 1 KiB–16 MiB） |
| `20` | 4 B | Number | `DATA` 帧的 1-based 序号，或 `CREDIT` 的信用计数 |

读取端在 `wire.ReadReserved` 中**先校验魔数、版本、保留位、帧类型约束与长度上限，并执行预算预留回调，通过后才 `make([]byte, n)` 分配正文内存**，避免恶意或并发大包在校验前触发瞬时内存飙升。

### 2. 帧类型一览

| Kind | 名称 | 方向与载荷说明 |
| --- | --- | --- |
| 1 | `OPEN` | 客户端发起 JSON 调用，载荷为 `{method, budget_ns, window, stream, request}` |
| 2 | `DATA` | 服务端返回 JSON 业务块，`number` 从 1 递增，发送前消耗 1 份信用 |
| 3 | `END` | 服务端终态 `{code, message?, receipt?, pressure?}`；已接纳调用携带 128-bit `receipt` |
| 4 | `CANCEL` | 客户端主动取消，无 payload |
| 5 | `CREDIT` | 客户端消费后返还信用（`number=1`，无 payload）；支持一次合并写入最多 16 条以减少 syscall |
| 6 | `ACK` | 客户端确认收到终态 `receipt`（16 字节原始字节） |
| 7 | `SESSION_BARRIER` | 仅 QUIC 控制流使用，16 字节随机标识，用于等待父会话存量交换退出后关闭 |
| 8 / 9 | `OPEN_ENCODED` / `DATA_ENCODED` | Protobuf 二进制调用及响应（元数据保持 JSON，业务正文零 base64 原生二进制） |
| 10 / 11 | `HELLO` / `WELCOME` | 建连期能力与帧上限协商（32 字节：16 B nonce + 能力位 + 帧上限 + 版本 + 保留位） |
| 12 / 13 | `OPEN_OPTIONS` / `DATA_OPTIONS` | 协商启用后的扩展调用帧，支持有界 Metadata（≤64 项、≤4 KiB）、trailer 与按消息 gzip |

### 3. 相对时间预算与流控规则

- **相对预算（`budget_ns`）**：请求携带的是写入前的剩余相对时间而非绝对时间戳，避免依赖跨机时钟同步；服务端取 `min(budget_ns, 本地最大执行时间)`。
- **批量信用返还**：初始流信用窗口范围 `1..32`（普通调用固定 `1`）。客户端每消费 `max(1, window/2)` 个块后合并写入一批 `CREDIT=1`（上限 16 条）；窗口为 1 时立即返还，短流在初始窗口内无需额外往返。
- **END 尺寸保底**：编码 `END` 时若因 JSON 转义放大或附带 `pressure` 字段超出 4096 B 控制帧上限，按有效 UTF-8 边界截断可选 `message`，必要时丢弃可选 `pressure`，始终保证 `code` 与 `receipt` 完整送达。

---

## 四、传输层与服务发现 / 路由

### 1. TCP / TLS vs 原生 QUIC

- **TCP / TLS**：单连接多路复用有序记录流。优点是连接开销低、大帧（`*net.TCPConn` 且正文 ≥ 1024 B）可直接走 `net.Buffers.WriteTo`（`writev`）省去拼帧拷贝；缺点是连接级共享写入锁，且部分写入失败或协议坏帧会导致整条连接关闭。
- **原生 QUIC（基于 `quic-go`）**：每个业务请求独占一条 QUIC 原生流，避免应用层队头阻塞；父会话负责共享内存预算、能力协商与 `SESSION_BARRIER` 关闭屏障。

### 2. 服务发现与连接管理

- **租约归属与新鲜度（`discovery`）**：每个实例使用独立 etcd lease 注册，通过事务检查防止同名实例覆盖他人租约；`Resolver` 维护 `clusterID`、`revision` 与 `FreshnessTTL`（默认 3 s），快照过期后拒绝派发新请求而不是用过期地址兜底。
- **连接池与平滑摘除（`routing`）**：
  - 同一 endpoint 并发拨号自动合并（coalesce），失败后按 `DialBackoff` 退避；
  - 支持 **RR**、**平滑 WRR**（动态调权不触发重连）与 **P2C**（基于独立协议在途数择优，不含未读流引用）；
  - Endpoint 级熔断器采用有界样本窗口，半开态仅允许单次探测并用递增版本（`generation`）隔离迟到响应；
  - 节点下线或空闲超时后，连接进入 `retiring` 状态：不再承接新调用，但保持存活直到既有未读流消费完或关闭，随后自动回收并释放对应预算账户。
