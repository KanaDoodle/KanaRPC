# 开发、测试与使用约束

## 一、本地构建与测试

环境要求 Go 1.26.10+（仓库工具链为 Go 1.27.3）：

```sh
GOWORK=off go build -mod=readonly ./...
GOWORK=off go vet ./...
GOWORK=off go test -count=1 ./...
GOWORK=off go test -race -count=1 ./...
```

普通 `go test` 在未配置 etcd 时会自动跳过依赖 etcd 的集成用例。需要运行完整集成验证（自动启动并回收本机临时单成员 etcd）：

```sh
python3 scripts/verify-discovery.py --output /tmp/kanarpc-test
python3 scripts/verify-discovery.py --output /tmp/kanarpc-race --race
```

---

## 二、业务接入与调试工具

### 1. 完整生产链路（`ClientPipeline` + 就绪发布 + 观测）

```go
// 服务端：控制就绪状态并由 Publisher 管理 etcd lease
server.SetServing(false)
// 注册业务方法、RegisterHealth / RegisterIntrospection 并启动 Serve
publisher, err := registry.Publish(ctx, server, service, endpoint, 5, 50*time.Millisecond)
server.SetServing(true)
// 停机顺序：SetServing(false) → publisher.Close(ctx) → server.DrainWithReport(ctx)

// 客户端：统一串联凭证、观测、QPS 限流与显式幂等重试
pipe, err := kanarpc.NewClientPipeline(rawCaller, kanarpc.PipelineConfig{
    Timeout:     5 * time.Second,
    RateLimiter: limiter,
    Interceptors: []kanarpc.Interceptor{
        telemetry,
        metrics.Interceptor(),
        kanarpc.Credentials(provider),
    },
    Retry: kanarpc.RetryPolicy{
        MaxAttempts:       2,
        IdempotentMethods: []string{"/app.catalog.Catalog/Get"},
    },
})
```

`ClientPipeline` 在成功创建后接管底层 caller 的关闭职责。拦截器按注册顺序进入、逆序退出且保证仅回调一次；`Metrics` 可直接作为 HTTP handler 导出 Prometheus 文本指标，`observability.Interceptor` 负责接入应用自管的 OpenTelemetry TracerProvider / MeterProvider。

### 2. 本地运行完整演示与 CLI 调试

```sh
# 完整本地演示（支持 -transport tcp|tls|quic，可选 -etcd http://127.0.0.1:2379）
go run ./cmd/production-demo
go run ./cmd/production-demo -transport quic

# 启动常驻演示服务并用 CLI 调试
export KANARPC_DEMO_TOKEN="dev-secret"
go run ./cmd/production-demo -mode server -listen 127.0.0.1:9090

go run ./cmd/kanarpc -token-env KANARPC_DEMO_TOKEN -address 127.0.0.1:9090 -mode health
go run ./cmd/kanarpc -token-env KANARPC_DEMO_TOKEN -address 127.0.0.1:9090 -mode methods
go run ./cmd/kanarpc -token-env KANARPC_DEMO_TOKEN -address 127.0.0.1:9090 -method /demo/json -request '{"hello":"world"}' -gzip
go run ./cmd/kanarpc -token-env KANARPC_DEMO_TOKEN -address 127.0.0.1:9090 -descriptor api/schema.binpb \
  -method /kanarpc.examples.EchoService/Watch -request '{"text":"hello","count":3}'
```

### 3. 其他专项验证脚本

| 脚本 | 用途 |
| --- | --- |
| `scripts/verify-production.py` | 真实单成员 etcd + TCP/TLS/QUIC 独立进程链路（鉴权、压缩、CLI、追踪、取消、Drain） |
| `scripts/verify-governance.py` | 固定并发、方法公平、AIMD 自适应、客户端反馈与固定回退对照 |
| `scripts/verify-protobuf.py` | Protobuf 可重复生成、Editions/Opaque SDK 与预期拒绝检查 |
| `scripts/verify-module.py` | 独立消费模块打包与无 `replace` 构建校验 |
| `scripts/compare-grpc.py` | 与 `grpc-go` 的同条件双进程吞吐/延迟/pprof 对照 |

---

## 三、工程约束与明确边界

在接入或评估本框架时，请注意以下明确边界：

1. **安全与信任边界**：明文 TCP 仅适用于受信任内网；跨信任边界应启用 TLS/QUIC 与 mTLS。鉴权在业务解压和解码之前执行，但具体身份校验与方法级 ACL 策略由应用提供。`cmd/showcase` 控制台仅监听 loopback，不应用于公网暴露。
2. **协作式取消**：Go 无法强行终止忽略 `context.Context` 的用户代码；如果业务处理器或自定义编解码函数阻塞不退出，对应执行槽和字节租约会持续保留，并在 `DrainWithReport` / `WaitIdle` 中如实体现。
3. **协议回执 vs 业务幂等**：`ACK` 仅确认协议层终态送达，不代表业务数据已落库提交；`ClientPipeline` 重试不提供业务去重或副作用回滚，业务幂等键与状态恢复由上层负责。
4. **验证范围**：已有测试覆盖本机 TCP/TLS/QUIC、独立单成员 etcd 与本地 Linux VM netem；跨机房物理网络、多成员 etcd 分区以及小时/天级长稳压力尚未在本仓库中覆盖。
