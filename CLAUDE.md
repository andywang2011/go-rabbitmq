# go-rabbitmq AI 开发上下文

> 单一事实源（中文）。`AGENTS.md` 是指向本文件的符号链接。
> monorepo 规则见 [../AGENTS.md](../AGENTS.md)；建库/发布规范见 [../docs/GO_LIBS.md](../docs/GO_LIBS.md)；职责索引见 [../GO_MODULES.md](../GO_MODULES.md)。

## 定位

- 独立 module `github.com/andywang2011/go-rabbitmq`：RabbitMQ Producer / Consumer 封装（amqp 协议）。
- 不依赖其他 go-*；消费方：demo API 可选 producer、demo-script consumer。
- 已发布 v0.2.0。

## Commands

```bash
go build ./... && go test ./...
go doc .
```

## API 概览（详见 doc.go / README）

| 入口 | 说明 |
|---|---|
| `NewConn(ctx, cfg)` / `NewConnWithRetry(ctx, cfg)` | 多 URL failover、启动重试 |
| `NewProducer(ctx, cfg)` / `NewProducerWithRetry(...)` | `Producer` 接口 |
| `NewConsumer(ctx, cfg)` / `NewConsumerWithRetry(...)` | `ConsumeWithConcurrency` + Prefetch（Qos） |
| `Close` / `NotifyClose` | **重连策略由调用方决定**（库不自动重连） |

## 设计约束（doc.go 为事实源）

- 调用方注入 `Config`；无 viper / 不读环境变量 / 无 `log.Fatal` / 无包级单例；禁 init/New 自动 Start。
- `New*` 返回接口；`mock_test.go` 提供 fake（channel_iface / conn 注入）。
- Secure defaults：amqps/TLS 优先，明文需显式开关。

## 改库规则

- 公共 API 破坏性变更 → CHANGELOG + major；行为变更（failover/Qos/并发语义）→ CHANGELOG + 提醒人打 tag；不碰应用侧 go.mod、不加 replace。
- 测试：构造成败、多 URL failover、Prefetch、幂等 Close；集成可用 testcontainers。
- README 仅四段；Quick start 与 `example_test.go` 逐字一致；导出标识符英文 godoc。

## 文档索引

[doc.go](doc.go) · [README.md](README.md) · [CHANGELOG.md](CHANGELOG.md) · [examples/](examples/) · [../docs/GO_LIBS.md](../docs/GO_LIBS.md)
