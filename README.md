# KanaRPC

KanaRPC 是一个基于 Go 实现的 RPC 框架，核心聚焦于**过载时的请求治理、并发调用的有界内存控制、以及取消与优雅停机时的可观测交付**。支持普通调用（Unary）、服务端流式调用（Server Streaming）、JSON / Protobuf 编解码、以及 TCP / TLS / 原生 QUIC 传输。

[核心设计](#核心设计) · [快速体验](#快速体验) · [快速上手](#快速上手) · [压测与优化](#压测与优化) · [文档索引](#文档索引)

---

## 核心设计

KanaRPC 围绕实际服务端并发与故障场景，重点实现了三层核心机制：

| 模块 | 设计与实现 | 详细说明 |
| --- | --- | --- |
| **协议与流式传输** | 基于自定义二进制帧协议（KNR2）实现 TCP / TLS 1.3 单连接多路复用及原生 QUIC 双向流传输，配套 `protoc-gen-kanarpc` 生成 Protobuf 强类型代码；流式链路通过流控窗口（`CREDIT`）实现背压，结合批量窗口返还与 TCP `writev` 减少小包系统调用与帧拷贝。 | [架构与 KNR2 协议](docs/architecture.md) · [Protobuf 指南](docs/protobuf.md) |
| **过载保护与路由治理** | 服务端采用按接口权重公平调度（`MethodFair`）+ 有界队列，结合窗口 P90 处理耗时动态调整并发上限，并将过载状态反馈至客户端在编码发包前拦截超额请求；客户端基于 etcd 实现服务发现，支持轮询、加权轮询与 P2C 负载均衡、节点熔断及显式幂等重试。 | [过载治理与资源控制](docs/governance.md) |
| **内存保护与优雅停机** | 在连接级与连接池级维护双层原子字节预算（`byteBudget` / `MemoryPool`），读帧时先校验帧头并预扣缓冲额度再分配内存，控制帧使用独立配额；节点下线时平滑摘除旧连接，停机时停止接新并等待在途请求收齐 `ACK` / `FIN`，通过 `DrainWithReport` 区分资源退出与回执丢失。 | [优雅关闭与交付语义](docs/governance.md#优雅关闭与交付语义) |

### 完整调用链

```text
业务调用 / 生成 SDK
  → ClientPipeline（总 deadline / 拦截器 / 按尝试 QPS 限流 / 显式幂等重试）
  → routing 连接池（etcd 新鲜度快照 / RR·WRR·P2C / 节点熔断与平滑摘除）
  → 客户端准入（短效压力反馈 / 编码前字节预留 / 按需 gzip）
  → KNR2 协议层（TCP / TLS / 原生 QUIC 有界帧收发）
  → 服务端准入与调度（就绪检查 / 有界队列 / 方法公平 / AIMD 并发槽）
  → 中间件与鉴权 → 解压解码 → 业务执行 → 信用窗口流控
  → END + 协议回执 ACK / QUIC FIN → 资源释放
```

### 业务落地

KanaRPC 已作为独立 Go 模块接入 [CampusTrace](https://github.com/KanaDoodle/CampusTrace) 的 `Worker → Analysis` 岗位分析链路，负责 TCP 连接复用、etcd 实例发现与节点平滑摘除、有界执行并发控制与远端取消传播；业务侧结合 `routing.AdmissionError` 明确区分“发送前本地拒载（可安全重试）”与“已派发结果未知（不自动重放）”。

---

## 快速体验

环境要求 Go 1.26.10+（仓库工具链为 Go 1.27.3）。

### 1. 交互式治理控制台（推荐）

```sh
go run ./cmd/showcase
```

打开浏览器访问 `http://127.0.0.1:8080/`，内置本机 QUIC 服务与可调模拟负载（无需 etcd 或前端构建），可以直观演练：

1. **制造过载**：调高请求速率或慢请求比例，观察并发上限调整、排队积压与客户端提前拒载；
2. **取消流式请求**：接收部分片段后主动取消，沿时间线查看取消传播、处理器退出与预算释放；
3. **优雅关闭与故障注入**：注入一次终态未回执故障，观察 `Quiescent` 与 `DeliveryFaults` 的分离报告。

![治理控制台界面](docs/assets/showcase.png)

### 2. 完整生产链路与 Protobuf 示例

```sh
# 跑通鉴权、类型化 Protobuf、服务端流、按需 gzip、OTel 追踪与 Drain（支持 -transport tcp|tls|quic）
go run ./cmd/production-demo

# 跑通 Protobuf 生成 SDK 的普通调用、服务端流与远端取消
go run ./cmd/protobuf-demo
```

---

## 快速上手

```go
// 服务端：注册强类型方法并启动监听
server, err := kanarpc.NewServer(kanarpc.ServerConfig{})
if err != nil {
    log.Fatal(err)
}
err = kanarpc.RegisterUnary(server, "/math/add", func(ctx context.Context, in [2]int) (int, error) {
    return in[0] + in[1], ctx.Err()
})
// 创建 net.Listener 后调用 server.Serve(listener)

// 客户端：发起普通调用
client, err := kanarpc.Dial(ctx, address, kanarpc.ClientConfig{})
var sum int
err = client.Call(ctx, "/math/add", [2]int{1, 2}, &sum)
```

完整可运行示例见 [routing/example_test.go](routing/example_test.go)（服务发现与连接池）和 [drain_example_test.go](drain_example_test.go)（优雅关闭报告）。Protobuf 代码生成与 SDK 接入见 [Protobuf 使用指南](docs/protobuf.md)。

---

## 压测与优化

为了避免自说自话，KanaRPC 在同机双进程、同 `.proto`、单条复用连接、逐片校验数据的条件下与 `grpc-go v1.85.0` 做了对照压测，并基于 `pprof` 完成了针对性优化。**高并发下 KanaRPC 吞吐仍落后于 `grpc-go`，具体差距与权衡如实记录在 [性能基准与优化](docs/benchmarks.md) 中。**

| 场景（本机 loopback，Apple M5，GOMAXPROCS=4） | 优化前 / 基线 | 优化后 | 同条件 `grpc-go` | 说明 |
| --- | ---: | ---: | ---: | --- |
| **TCP 短流**（8 × 1 KiB，并发 16） | 18,226 RPC/s<br>P95 1.21 ms | **24,695 RPC/s (+35.7%)**<br>P95 **0.85 ms** | 74,306 RPC/s<br>P95 0.37 ms | 合并 `CREDIT` 返还 + 按需通知 + TCP `writev`，服务端分配从 27.9 → 18.7 kB/RPC |
| **TCP 长流**（64 × 1 KiB，并发 16） | 2,876 RPC/s<br>P95 6.26 ms | **3,608 RPC/s (+26.0%)**<br>P95 **4.82 ms** | 18,881 RPC/s<br>P95 1.22 ms | 覆盖多轮跨信用窗口（默认窗口 32）返还 |
| **TCP 普通调用**（64 B，并发 16） | 50,505 RPC/s | **51,557 RPC/s (+2.7%)** | 121,894 RPC/s | 逐帧同步写 + 显式 ACK 语义导致与 HTTP/2 `loopyWriter` 存在固有差距 |
| **过载容量切换实验**（服务端自适应 → 加入客户端反馈） | 6,070 按时完成 | **6,884 按时完成 (+13.4%)** | — | 总成功数 −3.6%（提前拒载 1,503 次慢请求以换取无超时排队） |

> 注：后续引入完整调用管线（Metadata / 拦截器 / 鉴权 / 压缩选项）后，在关闭可选功能的默认路径复测中，TCP 短流吞吐相对优化峰值回退了约 **−9.76%**。所有测试均在本机 loopback 完成，跨机 WAN 与长时压力需结合真实部署环境验证。

### 运行测试

```sh
GOWORK=off go build -mod=readonly ./...
GOWORK=off go test -count=1 ./...
GOWORK=off go test -race -count=1 ./...
```

etcd 集成测试（需要本机安装 `etcd`，脚本会自动起停独占临时实例）：

```sh
python3 scripts/verify-discovery.py --output /tmp/kanarpc-test
python3 scripts/verify-discovery.py --output /tmp/kanarpc-race --race
```

---

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与 KNR2 协议](docs/architecture.md) | 模块划分、24 字节帧格式、能力协商、状态机、传输层与服务发现/路由 |
| [过载治理与资源控制](docs/governance.md) | 方法公平调度、AIMD 与固定回退、客户端压力反馈、分层字节预算与优雅关闭 |
| [性能基准与调优记录](docs/benchmarks.md) | `grpc-go` 同条件对比、pprof 定位分析、三项核心优化、过载实验与负结果记录 |
| [Protobuf 与代码生成](docs/protobuf.md) | `.proto` 定义、`protoc-gen-kanarpc` 插件使用与类型化 SDK 接入 |
| [开发、测试与工程约束](docs/development.md) | 构建测试脚本、CLI 调试工具、安全配置与明确的边界说明 |

## 许可

项目采用 [AGPL-3.0](LICENSE) 许可协议，依赖与来源说明见 [ORIGINS.md](ORIGINS.md)。
