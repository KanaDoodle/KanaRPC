# Protobuf 与类型化 Go SDK

KanaRPC 支持从 `.proto` 文件生成消息类型、强类型客户端与原子服务注册代码。生成的 SDK 通过统一的 `ServiceCaller` 接口工作，可无缝对接直连 `*Client`、`*QUICClient`、`*routing.Client` 以及 `*ClientPipeline`。

---

## 一、运行内置示例

仓库已包含预生成文件（[examples/echo](../examples/echo)），直接运行无需安装 `protoc`：

```sh
go run ./cmd/protobuf-demo
```

该示例会在本地启动 TCP 服务，依次演示类型化普通调用、同连接 JSON 混合调用、3 段服务端流式响应、远端取消与 `DrainWithReport` 优雅关闭。

---

## 二、定义 Schema 与代码生成

目前支持普通调用（Unary）与服务端流式调用（Server Streaming）；客户端流和双向流会在代码生成阶段显式报错。兼容 proto3 及 Editions 2023/2024。

```protobuf
syntax = "proto3";
package app.echo;
option go_package = "example.com/myapp/pb";

message Request {
  string text = 1;
  optional string label = 2;
}

message Response {
  string text = 1;
}

service Echo {
  rpc Call(Request) returns (Response);
  rpc Watch(Request) returns (stream Response);
}
```

在消费方模块中安装对应版本的 `protoc-gen-go` 与 `protoc-gen-kanarpc` 后生成代码：

```sh
mkdir -p .tools/bin
GOBIN="$(pwd)/.tools/bin" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go build -o .tools/bin/protoc-gen-kanarpc github.com/KanaDoodle/KanaRPC/cmd/protoc-gen-kanarpc

protoc \
  --plugin="protoc-gen-go=$(pwd)/.tools/bin/protoc-gen-go" \
  --plugin="protoc-gen-kanarpc=$(pwd)/.tools/bin/protoc-gen-kanarpc" \
  --go_out=. --go_opt=module=example.com/myapp \
  --kanarpc_out=. --kanarpc_opt=module=example.com/myapp \
  service.proto
```

生成产物为 `pb/service.pb.go`（消息结构）与 `pb/service_kanarpc.pb.go`（RPC 接口、客户端和注册绑定）。

仓库自身示例的再生成与验证：

```sh
PROTOC=/path/to/protoc sh scripts/generate-protobuf.sh
python3 scripts/verify-protobuf.py --protoc /path/to/protoc --output /tmp/kanarpc-protobuf-check
```

---

## 三、服务注册与客户端调用

### 服务端

实现生成的 `EchoServiceServer` 接口并嵌入 `UnimplementedEchoServiceServer`，在 `Serve` 之前调用生成的 `RegisterEchoServiceServer(server, impl)` 完成原子注册（若路径冲突或非法则整组回滚，不会只注册半个服务）。

### 客户端

使用 Protobuf 时，客户端在建连配置中显式声明所需能力（会在发送业务前完成 `HELLO`/`WELCOME` 能力与帧上限协商）：

```go
client, err := kanarpc.Dial(ctx, addr, kanarpc.ClientConfig{
    RequiredFeatures: kanarpc.FeatureProtobuf | kanarpc.FeatureServerStreaming,
})
// 检查 err 后构造生成客户端（也可传入 *routing.Client 或 *ClientPipeline）
sdk := echo.NewEchoServiceClient(client)

resp, err := sdk.Echo(ctx, &echo.EchoRequest{Text: "hello"})
stream, err := sdk.Watch(ctx, &echo.EchoRequest{Count: 3})
// 循环 stream.Recv() 直至 io.EOF，提前结束时调用 stream.Close()
```

如果不使用代码生成，也可以手工注册 `RegisterProtobufUnary` / `RegisterProtobufStream`，并通过 `kanarpc.Protobuf(req)` 包装消息发起调用。

---

## 四、关键契约

- **无 base64 封装**：Protobuf 正文以原始二进制帧（`OPEN_ENCODED` / `DATA_ENCODED` / `OPEN_OPTIONS`）传输，仅控制元数据使用 JSON；Protobuf 解码递归深度上限为 64。
- **不自动降级**：若对端不支持 Protobuf 能力，建连协商阶段直接返回匹配 `kanarpc.ErrCapabilities` 的错误，不会静默降级为 JSON 或自动重放请求。
- **空消息生命周期**：空 Protobuf 消息可产生 0 字节 `DATA` 帧，但依然遵守序号、信用窗口、未读流预算与连接退休规则。
- **并发访问约束**：编码期间不要并发修改请求消息对象，接收目标也应独占使用。
