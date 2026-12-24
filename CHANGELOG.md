# 更新日志

本文件遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 格式。每次功能、修复或行为变更合入 `main` 时请在此记录；修改代码的 PR 若未更新 `CHANGELOG.md`、`README.md` 或 `docs/`，CI 的文档门禁会拦截。

## [Unreleased]

### 临时放行监控时间窗
- 新增 `monitor override set (--duration 4h | --until RFC3339) [--reason TEXT]`、`monitor override status`、`monitor override clear`，把临时放行写入 `var/temporary-override.json`，到期自动失效，不需要修改 `schedule.weekdays`。
- 监控循环每轮重新读取临时放行文件，设置或清除后无需重启；在正常时间窗外且临时放行有效时照常轮询、发送开播提醒并触发可选的直播转写。
- `/status` 与 `monitor status` 新增 `temporary_override_*`、`normal_schedule_in_window`、`effective_in_window` 字段。
- 新增 `internal/monitor/override_test.go` 覆盖设置、到期、清除与时间窗判断。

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
