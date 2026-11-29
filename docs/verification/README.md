# Verification Boundary

`docs/verification` 通过独立的 `go.mod` 作为嵌套模块边界保留在仓库中，确保任何本地验证产物都不会被打进根模块（`github.com/KanaDoodle/KanaRPC`）的 Go module ZIP 分发包。

为保持 Git 仓库轻量，历史大体积压测原始归档（`.tar.gz` 与原始运行日志）已移出仓库主干；压测汇总、优化分析与本地复现命令见 [docs/benchmarks.md](../benchmarks.md)。
