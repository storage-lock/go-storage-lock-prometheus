# Changelog

## v0.2.3
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0

## v0.2.2
_发布日期：2026-12-30_

### 新增

- `ratelimit`：进程内令牌桶限流器（`New` / `NewPerMinute`、`Allow` 返回
  `Retry-After`、`RunSweeper` 后台回收空闲桶、`SetNow` 注入时钟）。
  容量按"一分钟额度"设计，NAT 后多客户端共享同一 IP 时不会互相挤掉；
  惰性淘汰 + 后台扫描，避免 map 只增不减导致 OOM。
- `servermetrics`：服务端指标注册表（`http_requests_total` /
  `http_request_duration_seconds` 直方图 / `rate_limited_total` /
  `auth_failures_total` / `panics_total` / 清理触发与结果），
  附带低基数路由归一化（`/locks/{id}`）与 HTTP 中间件（含 panic 兜底、
  429/401 也计入指标）；以及 gRPC 服务端的 `rpc_calls_total{method,result}`
  与 `rpc_duration_seconds{method,code}`（方法与结果均归一化为固定枚举）。

### 构建

- `go` 指令由 `1.25.0` 降回 `1.23.0`，并把 `golang.org/x/sys` 钉到 `v0.35.0`。
  x/sys 自 v0.42 起声明 `go 1.25.0`，会把整条依赖闭包的 go 指令抬到 1.25，
  下游声明 `go 1.23` 的服务端就无法引用本模块。


## v0.0.3
_发布日期：2026-10-23_

- build: update published go-events checksum

## v0.0.2
_发布日期：2026-10-23_

- build: consume published go-events v0.0.5
- feat: 重写 Prometheus 指标 + 新增可观测性扩展测试 + CI

## v0.0.1
_发布日期：2026-10-12_

- 更新 go-storage-lock-prometheus

