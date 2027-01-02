## 2027-01-02（Staging 验收闭环与生产发布硬门禁）

- `scripts/verify-staging.sh` 改用系统 `curl` 发起飞书 HTTPS POST（`python3` 仅负责 HMAC-SHA256 签名与响应 JSON 校验），兼容 macOS Python 3.15 / OpenSSL 严格证书校验。
- 新增 `scripts/verify-staging.sh`：加载本地 `0600` 权限 `.env.staging`，在隔离临时目录校验 `APP_ENV=staging` 编译与 `check-config`（不触碰生产 `:4222` 与生产库），向测试群发送 HMAC-SHA256 签名验收卡片并写入 `var/.staging-verified-sha`。
- `scripts/deploy-local.sh` 增加硬门禁：上线前强制校验 `var/.staging-verified-sha` 与 `git rev-parse HEAD` 一致，支持紧急参数 `--emergency-skip-staging`；同步更新 `README.md`。

# 更新日志

本文件遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 格式。每次功能、修复或行为变更合入 `main` 时请在此记录；修改代码的 PR 若未更新 `CHANGELOG.md`、`README.md` 或 `docs/`，CI 的文档门禁会拦截。

## [Unreleased]

### Added
- Wired `github.com/EthanShen10086/bilibili-common-go@v0.1.0` for shared `redact`, `feishu`, `natsutil`, and `procutil` helpers.
- Added `APP_ENV` (`dev|staging|prod|test`, default `prod`) startup isolation, optional `CONFIG_FILE`, and `config.staging.example.yaml` so non-production processes cannot point at the production NATS port, `BILI_LIVE` stream, production Feishu webhook, or production SQLite file.
- Added `scripts/deploy-local.sh` for local blue-green deploys: build `dist/monitor.new`, `check-config`, back up `dist/monitor.prev`, atomic swap, LaunchAgent restart, `/healthz` probe, and automatic rollback.
- Added env-gated real integration tests `TestIntegrationEnvPostgresCRUDAndIdempotency` (`TEST_POSTGRES_DSN`) and `TestIntegrationEnvKafkaPublishConsume` (`TEST_KAFKA_BROKERS`), plus a CI `integration` job with `postgres:16-alpine` and single-node Redpanda. Both tests skip when the env vars are unset.

### Changed
- Raised the `make coverage-check` unit statement coverage floor for `./internal/...` from 80.0% to 88.0%.


### Changed
- Updated Go module dependencies (`nats-server/v2` v2.15.4, `pgx/v5` v5.14.1, `franz-go` v1.22.5, `go-jose/v4` v4.1.9) and aligned toolchain/Dockerfiles to Go 1.27.5; added reconnect backoff in `natsLiveBridge.run` after `consumeUntilError` exits so graceful server shutdowns do not stall `ensureStream` on a closing socket.
- Raised the `make coverage-check` unit statement coverage floor for `./internal/...` from 52.0% to 80.0%.

### Added
- Added isolated unit tests for worker delivery and scheduling, CLI, deployment switching, official WebSocket detection, event-platform runtime, and PostgreSQL/Redis storage using local stubs and temporary directories.

### Fixed
- Preserved the JetStream durable consumer (`live-event-deliverer`) and its `ack_floor` across restarts by removing `sub.Unsubscribe()` from `natsLiveBridge.Close()` and flushing pending ACKs with `nc.FlushTimeout(2s)` before closing the connection.
- Added a database-backed idempotent delivery guard (`DeliveryStatusLookup.IsSent` on SQLite `Store`, `PostgresStore`, and `endAwareRepository`) in `registerMQDelivery()` so already-delivered `job_key` notifications are ACKed and skipped instead of re-posted to Feishu even if JetStream replays a stream.
- Added a hard test-to-prod isolation guard (`checkTestLiveNATSGuard`) refusing connections to default loopback `:4222` NATS during `go test`.
- Added regression smoke tests `TestSmoke_RestartDoesNotReplayDeliveredJetStreamEvents`, `TestSmoke_RealLiveStartStillDeliversAfterRestart`, and `TestGuard_RefusesDefaultLiveNATSInTests`.

### Added
- Self-service DLQ operations: added `monitor dlq list [--limit N]` and `monitor dlq replay [--key KEY] [--limit N]` CLI subcommands, plus local HTTP `GET /admin/dlq` and `POST /admin/dlq/replay` endpoints (protected by `MONITOR_STATUS_TOKEN` when set) covering both SQLite failed jobs across all monitored rooms and NATS JetStream `bili.dlq.live` messages.
- DLQ replay avoids duplicate delivery when both SQLite and NATS retain the same failure; admin HTTP endpoints reject cross-origin requests and malformed replay requests.
- Cloud/multi-node NATS JetStream auth & TLS readiness: added optional `mq.token` (with `NATS_AUTH_TOKEN` env fallback) and `mq.tls_ca_file` validation and dial options.
- Added `make coverage-check` CI coverage-floor gate (excluding `cmd/*` and generated `api/transcript/v1`) and eliminated all `0%` business packages across `internal/...`.

### Fixed & Refactored
- Prevented Git quality hooks from generating Python bytecode in exported snapshots, avoiding false positives in the subsequent secret scan.
- Decoupled all tests in `internal/monitor` from the working-directory `config.yaml` via an isolated in-memory baseline fixture so `go test -race ./...` passes cleanly even when local production `config.yaml` has multi-room or MQ edits.
- Refactored `RunWithDependencies` into cohesive helpers (`openWorkerResources`, `newWorkerLoop`, `registerMQDelivery`) with rollback-on-error resource cleanup.


### Added
- Optional NATS JetStream integration (mq: config, stream BILI_LIVE, subject bili.live.events, DLQ bili.dlq.live, durable consumer live-event-deliverer) with Nats-Msg-Id deduplication, NakWithDelay backoff retry, DLQ routing, and graceful fallback to local SQLite direct delivery during NATS outages.
- Prometheus metrics live_monitor_mq_connected and live_monitor_mq_messages_total{direction,status}.
- Embedded-NATS -race tests: TestSmoke_NATSJetStreamLiveEventsAndDLQ and TestEdge_NATSOutageFallback.


### Added
- Added commercial-grade SLI Prometheus metrics on `:19029/metrics` (`live_monitor_notification_total{status}`, `live_monitor_rpc_dispatch_total{action,status}`, `live_monitor_poll_total{outcome}`, `live_monitor_blind_spot_seconds`) and bounded non-blocking retry + queue-full drop tracking for transcript RPC dispatches.
- Added full backend testing pyramid (`internal/monitor/commercial_pyramid_test.go`, `internal/observability/sli_metrics_test.go`) covering API/contract boundaries, rapid start/stop flapping, midnight weekday schedule rollover, Feishu 429/500 retry, transcript RPC retry/drop, blind-spot tracking, SQLite crash recovery, secret redaction, and bounded benchmarks.
- Added TestSmoke_* main-flow smoke regression suite (live start/end Feishu cards, schedule & override expiry, dual-room transcript isolation, risk/health & SQLite restart recovery) and enforced it in make smoke, .githooks/pre-push, and GitHub CI.

## [Unreleased]

### 可观测黄金指标、B 站风控/OOM 监控、日志轮转与质量门禁
- 新增黄金业务、B 站安全风控与性能/OOM Prometheus 指标（`:19029/metrics`）：
  - `live_monitor_pending_jobs`（待发通知队列深度）
  - `live_monitor_publish_to_push_seconds{event}`（开播/下播/补发端到端推送延迟直方图）
  - `live_monitor_poll_duration_seconds`（完整轮询周期耗时直方图）
  - `live_monitor_bili_api_requests_total{endpoint,outcome}` 与 `live_monitor_bili_api_duration_seconds{endpoint}`
  - `live_monitor_bili_risk_events_total{endpoint,code}`（显式追踪 HTTP `412`/`403`/`429` 及 B 站风控码 `-352`/`-401`/`-412`/`-509`/`-799`）与 `live_monitor_bili_risk_backoff_seconds`
  - `live_monitor_feishu_requests_total{outcome}` 与 `live_monitor_feishu_duration_seconds`
  - `live_monitor_process_rss_bytes`（macOS/Linux 可靠常驻内存采集）与 `live_monitor_process_start_time_seconds`（异常重启/OOM 检测）
- `cmd/monitor` 启动时自动设置默认软内存上限 `512 MiB`（`debug.SetMemoryLimit`，若已显式配置 `GOMEMLIMIT` 则尊重环境变量）。
- 日志轮转升级为线程安全的大小/天数双重治理（单文件上限 `10 MB`、保留 `5` 份备份、自动清理超过 `14` 天历史归档），覆盖 `var/events.log`、`var/error.log` 与 `var/service.log`。
- 新增故障注入与重启恢复回归测试（`internal/observability/fault_injection_test.go`），覆盖 B 站 `412`/`-352`/`429`/超时退避与指标上报、飞书 `503`/超时重试零丢零重，以及进程重启重开 SQLite 零漏推零重复。
- 硬化代码质量门禁：`.golangci.yml` 启用 `gocyclo`（上限 `30`）并拆分重构 `RunWithDependencies`、`CLI`、`Config.Validate`、`Store.Observe`、`PostgresStore.Observe` 与 `eventplatform.Run`；`.githooks/pre-commit` 增加 `gitleaks` 暂存区扫描，`.githooks/pre-push` 增加 `golangci-lint run`，CI 增加 `GOOS=darwin GOARCH=arm64 go build ./...` 全包编译检查。

### 轮询请求浏览器 User-Agent 与有界抖动
- `HTTP.JSON` 默认携带桌面 Chrome `User-Agent` 请求头（仍允许调用方显式覆盖），替代 Go 默认 UA，降低 B 站轮询风控特征。
- 新增 `PollDelay` 为正常轮询与跨窗口尾随轮询增加有界正向抖动（`0 ~ min(3s, 5% 间隔)`），避免多房间在同一毫秒并发请求且不早于配置间隔触发。
- 新增 `internal/monitor/http_ua_jitter_test.go` 覆盖默认/自定义 UA 与 `PollDelay` 抖动边界。

### 跨监控窗口下播检测与延迟下播时长修正
- 已处于直播状态的房间在监控时间窗（或临时放行）结束后，不再立即停止轮询，而是按开播通知后的低频间隔（`notified_live_interval_minutes`）继续续盯，直到真正下播；续盯期间检测到的下播通知会在时间窗外正常发送。续盯最长持续到开播后 18 小时，防止上游状态卡住时无限轮询。
- 未开播的房间在时间窗外仍不轮询；续盯期间如果原场次已结束且房间以新的开播时间再次开播，只结束原场次，新场次等到下一个时间窗再记录，不会在排班外新开直播会话。
- SQLite 与 PostgreSQL 的观测表新增 `last_live_at`（最后确认在线时间），旧库启动时自动补列，兼容旧数据；同一场直播期间最多每 30 秒写一次。
- 下播检测时间距离最后确认在线超过 `max(30 分钟, 3 × notified_live_interval_minutes)` 时（电脑休眠、服务中断、监控空档），下播卡片不再用「检测时间 − 开播时间」计算直播时长，而是显示 `未知（监控曾中断，最后确认在线 YYYY-MM-DD HH:MM:SS）`。旧数据没有 `last_live_at` 时以开播时间作为参照。
- `/status` 新增 `cross_window_tail` 字段，续盯期间 `polling_phase` 为 `cross_window_tail`。
- 新增 `internal/monitor/cross_window_test.go`，覆盖跨窗口续盯到下播并发送下播通知、未开播房间窗外不轮询、窗外补发待发送通知、延迟下播显示真实未知时长、正常下播保持精确时长与旧库迁移、续盯上限与新场次保护、延迟判定阈值。

### 按房间开关直播转写
- `subscription.rooms` 条目新增可选字段 `transcript_enabled`（`*bool`）：未设置时继承全局 `transcript.enabled`，设置后仅对该房间生效。
- `transcript_enabled: false` 的房间保留开播 / 下播飞书通知，但使用空转写客户端，不再触发转写服务的 `StartLiveJob` / `StopLiveJob`。
- 旧版 `subscription.room_id` 与 `rooms` 重复列出同一房间时，后出现的条目可补充 `transcript_enabled`。
- `check-config` 配置摘要为每个房间输出生效的 `transcript_enabled`。
- 新增 `internal/monitor/room_transcript_test.go` 覆盖继承、关闭、开启与重复房间合并。

### 临时放行监控时间窗
- 新增 `monitor override set (--duration 4h | --until RFC3339) [--reason TEXT]`、`monitor override status`、`monitor override clear`，把临时放行写入 `var/temporary-override.json`，到期自动失效，不需要修改 `schedule.weekdays`。
- 监控循环每轮重新读取临时放行文件，设置或清除后无需重启；在正常时间窗外且临时放行有效时照常轮询、发送开播提醒并触发可选的直播转写。
- `/status` 与 `monitor status` 新增 `temporary_override_*`、`normal_schedule_in_window`、`effective_in_window` 字段。
- 新增 `internal/monitor/override_test.go` 覆盖设置、到期、清除与时间窗判断。
- 多房间监控中，附加房间运行在 `var/rooms/room-<id>/` 独立状态目录。临时放行现在对附加房间同样生效：附加房间在自己的目录里找不到 `var/temporary-override.json` 时，会读取部署根目录的 `var/temporary-override.json`，因此一次 `override set` 会同时放行主房间和所有附加房间。附加房间沿用同一份 `transcript` 配置，开播 / 下播时同样调用转写服务的 `StartLiveJob` / `StopLiveJob`。
- 新增 `TestSecondaryRoomSharesTemporaryOverride`。

### 多房间监控与飞书卡片
- 新增多房间监控：`subscription.rooms`（支持房间号或 `{room_id, alias|label}`）、`subscription.room_ids` 与环境变量 `BILIBILI_ROOM_IDS`；原 `subscription.room_id` 仍为主房间，单房间配置与状态完全兼容。额外房间在 `var/rooms/room-<id>/` 独立保存状态、锁与日志（PostgreSQL 使用独立 scope），失败时退避重启且不影响其他房间；多房间要求 `detector.mode: polling`。
- 开播通知默认改为飞书交互卡片（绿色标题、主播、房间、分区、标题、时间与「前往直播间」按钮），群机器人与应用私聊均支持；`notification.format: text` 可恢复旧版纯文本。
- 新增下播通知（灰色卡片，含直播时长），默认开启，可用 `notification.notify_live_end: false` 关闭。
- 主播名优先使用别名，否则按 uid 查询并缓存 B 站昵称，查询失败不影响检测。
- `check-config` 与启动日志输出不含密钥的配置摘要；`probe`、`test-notification` 覆盖全部房间。
- 范围说明：`backup`、`retry-failed` 与主 `/status` 目前仍只针对主房间，以保持本次改动聚焦。

### 安全、可观测性与 CI 基线
- 新增 `.github/dependabot.yml`：每周分组更新 `gomod` 与 `github-actions`。
- GitHub Actions 工作流与 job 均声明最小 `permissions: contents: read`，并将 `actions/checkout`、`actions/setup-go`、`actions/upload-artifact` 固定到具体 commit SHA。
- `cmd/monitor` 启动/失败日志改为经脱敏的结构化 JSON；`command_failed` 不再输出原始 error 文本。事件平台入口共用同一 JSON 脱敏 logger。
- 状态服务继续强制回环监听。配置 `MONITOR_STATUS_TOKEN` 后，`/status` 与 `/metrics` 使用常量时间 Bearer 校验；`/livez`、`/readyz`、`/healthz` 保持开放以便探针。未配置令牌时本地默认行为不变。
- 事件平台 APISIX/Nginx 改为只发布 `127.0.0.1:443`。部分 GitHub runner 的 `outbound-proxy` 占用 `127.0.0.2:443` 时，通配绑定 `0.0.0.0:443` 会失败；契约测试仍通过本机 `api.localhost` 访问入口。

## [0.3.0] - 2026-12-23

### 安全与日志脱敏
- 新增 `internal/monitor/redact.go`：`events.log` 写入前对字符串、error、结构体、map、切片递归脱敏，覆盖 `SESSDATA`、`bili_jct`、`DedeUserID`、`buvid3`、飞书/Lark Webhook 地址、`Authorization`/`Bearer`/`Basic`、`app_secret`、`api_key`、`*token`、`*secret`、密码以及 `ghp_`/`sk-` 等令牌形态；`$VAR` 占位符保留。
- `status.json` 写入前对 `last_error`、`notification_error`、`queue_error` 脱敏，读取时再次脱敏，旧版本写出的未脱敏文件经 `/status` 返回时同样会被掩码。

### 链路追踪
- 新增 `internal/monitor/trace.go`：每次直播会话生成一个 32 位十六进制 `trace_id`，`StartLiveJob` 与对应的 `StopLiveJob` 通过 tRPC 元数据 `trace_id` / `x-trace-id` / `traceparent` 透传给转写服务；转写失败日志带 `trace_id` 和出错 `stage`（`start_live_job` / `stop_live_job`），错误内容先脱敏。

### 崩溃与 OOM 防护
- 新增 `internal/monitor/recover.go`：转写分发循环按单个事件隔离 panic（`safeHandle`），状态心跳、日志拷贝协程 panic 只记录脱敏后的堆栈，不拖垮监控进程。
- 实例锁心跳协程 panic 时记录日志后以退出码 1 退出，交给 launchd `KeepAlive` / systemd `Restart` 拉起，避免锁失效导致双实例重复发送。
- 进程级防护沿用既有机制：launchd `KeepAlive` + `ThrottleInterval=20`、systemd `Restart=always`、进度看门狗在心跳停滞时退出进程让监督进程重启；HTTP 处理 panic 由 tRPC recovery 过滤器兜底。

### 测试
- 新增 `internal/monitor/backend_suite_test.go`：脱敏规则、`events.log` 递归脱敏、`status.json` 写入/读取脱敏、panic 恢复、转写分发器在客户端 panic 后继续工作、基于 `go-net` 模拟 tRPC 服务的 `trace_id` 透传、trace id 注入拒绝。
- 新增 `internal/trpchost/backend_http_test.go`：HTTP `/healthz` 与 `/status` 契约（状态码、Content-Type、字段结构、405、503）以及旧版未脱敏状态文件经 `/status` 输出时的脱敏。
- 测试中的 tRPC 客户端与服务端均使用标准 `go-net` transport（`transport.DefaultClientTransport` / `DefaultServerTransport`），避免 Linux CI `go test -race` 触发上游 `tnet` 竞态。

### 工程化与文档
- 新增 `CHANGELOG.md`、`.github/pull_request_template.md`（功能改动、测试、文档、安全勾选清单）。
- 新增 `.githooks/`：`pre-commit`（gofmt、Python 语法、`go vet`、敏感文件与密钥检查）、`pre-push`（待推送提交密钥扫描、gofmt、`go vet`、`go test`），以及 `commit-msg`、`post-checkout`、`post-commit`、`post-merge`、`prepare-commit-msg` 透传脚本；全部先串接本机全局 `~/.git-hooks`（全局 hook 会继续调用 `.git/hooks` 中原有的质量门禁）。
- `Makefile` 新增 `install-hooks`、`fmt`、`lint`、`test-all`。
- `Makefile` 的 `test-all` 与 `scripts/quality.py` 在 macOS 上：当 `SDKROOT` 未设置且默认 C 链接失败（如 Xcode 16.4 无法解析较新 CommandLineTools 的 MacOSX27 `.tbd` 文件）时，自动改用 `xcrun --sdk macosx --show-sdk-path` 选出的 SDK 运行 `go test -race` 等命令；Linux CI 不受影响。
- CI 增加 `gofmt`、`go vet`、`go test -race -count=1 ./...`、`linux/amd64` 与 `darwin/arm64` 交叉编译检查，以及 PR 文档更新门禁。
