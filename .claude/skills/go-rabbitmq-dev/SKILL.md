---
name: go-rabbitmq-dev
description: >-
  Modify, extend, or fix the go-rabbitmq library (Producer/Consumer with
  failover, retry, Qos). Use when the user asks to change go-rabbitmq itself —
  dial/failover logic, prefetch, channel handling — or when a defect is found
  while using it. Not for writing demo-script consumer commands.
---

# go-rabbitmq 库开发

事实以 [CLAUDE.md](../../../CLAUDE.md) 为单一事实源；通用规范见 [docs/GO_LIBS.md](../../../../docs/GO_LIBS.md)。

## Hard rules

- 入口 `NewConn(WithRetry)` / `NewProducer(...)` / `NewConsumer(...)` 返回接口；重连策略归调用方（NotifyClose）。
- 无 viper / env / Fatal / 单例；amqps/TLS 优先。
- failover / Qos / 并发消费语义 = 行为契约，改动 = 破坏性 → CHANGELOG + major。
- 提醒人打 tag；不碰应用侧 go.mod。

## 流程

1. 读 [doc.go](../../../doc.go) + `go doc .`。
2. 实现 + 测试（channel/conn mock；覆盖 failover、Prefetch、幂等 Close）。
3. 同步 doc.go / example_test.go / CHANGELOG.md。
4. `go build ./... && go test ./...`。
5. 提醒打 tag；列出消费方需跟进点。

## Done checklist

- [ ] 生命周期契约未破坏（库不自动重连）
- [ ] mock 测试覆盖 failover/Qos
- [ ] CHANGELOG / example 已同步；已提醒打 tag
