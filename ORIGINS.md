# 项目沿革与第三方依赖说明

`github.com/KanaDoodle/KanaRPC` 是基于早期实验仓库 `KanaRPC-Go` 的经验从头重写的 v2 版本，独立设计了 `KNR2` 帧格式、请求状态机、资源租约、过载治理与优雅关闭流程，核心运行时不依赖旧版代码。

## 核心第三方依赖

| 组件 | 依赖与许可 | 用途 |
| --- | --- | --- |
| 标准库 | Go `net` / `context` / `encoding/json` / `compress/gzip` | 基础网络、并发取消、JSON 编解码与按消息压缩 |
| Protobuf | `google.golang.org/protobuf` v1.36.12 (BSD-3-Clause) | 二进制消息编解码与 `protogen` 代码生成插件 |
| QUIC 传输 | `github.com/quic-go/quic-go` v0.64.1 (MIT) | 原生 QUIC 会话、独立请求流与关闭屏障适配 |
| 服务发现 | `go.etcd.io/etcd/client/v3` v3.7.3 (Apache-2.0) | etcd 租约注册、快照新鲜度与 watch 恢复 |
| 分布式观测 | `go.opentelemetry.io/otel` v1.44.0 (Apache-2.0) | OTel span、指标与 W3C `traceparent` 传播适配 |
| 对照基准工具 | `tools/grpc-compare` 独立依赖 `google.golang.org/grpc` v1.85.0 (Apache-2.0) | 同条件性能对照，不进入根模块运行依赖 |

过载控制思路参考了 Netflix `concurrency-limits` 与 Envoy adaptive concurrency，结合本框架实现方法加权公平调度、P90 延迟窗口 AIMD 与固定限额回退。

## 许可

项目沿用 [AGPL-3.0](LICENSE) 许可证；各第三方依赖遵循各自原有许可协议（详见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)）。
