# B站开播提醒：tRPC-Go 独立仓库

本仓库独立管理 tRPC-Go 服务，有自己的 Go 模块、测试、CI、部署脚本和运行状态。云端直接部署本仓库的确定 main 提交，无需 clone Node 或其他 Go 仓库，也不依赖 Mac 路径。

云端按能力组合：单订阅数据库选 **SQLite 或 PostgreSQL**，两者均可选择内存缓存或 Redis；多租户事件平台采用 **PostgreSQL + Kafka + 可选 Redis**。Redis 缓存与数据库、Kafka 不互斥。先验收云端，再停用 Mac Node 自动启动、迁移场次/队列并启用唯一云端发送端。见 [独立部署与交接手册](docs/STANDALONE_DEPLOYMENT.md)。

默认房间 1616，北京时间周三、周五、周六、周日 18:00–24:00 每约 1 分钟轮询，飞书签名群提醒，每场去重，不设每周通知次数上限。支持配置切换官方授权事件、飞书应用私聊、本机和 Linux 云端。

```sh
./bin/setup
cp .env.example .env
chmod 600 .env
# 填入 Webhook 和签名密钥后：
./bin/monitor check-config --probe
./bin/monitor test-notification
```

Go 1.26.12 或兼容更高版本。编译后只需 dist/monitor、config.yaml、.env、bin/monitor；tRPC-Go 另需 trpc_go.yaml。凭证各机器独立配置。缓存、二进制、数据库与日志不提交；go.mod/go.sum 提交。首次下载慢可临时设置 GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct，保留 checksum 校验。

- [Mac 运行和迁移](docs/MAC.md)
- [Linux 云端部署](docs/CLOUD.md)
- [原理与依赖](docs/ARCHITECTURE.md)
- [测试与验收](docs/VALIDATION.md)
- [GitHub 发布](docs/PUBLISH.md)

三个实现的管理服务名相同；选择一个作为后台实例，切换版本前停止旧服务并迁移 SQLite 状态。各仓库的 var/ 不自动共享，也不自动同步代码。原生 Go 入口只运行后台检测；tRPC-Go 入口实际启动框架并提供仅监听回环地址的状态和健康接口。

轮询间隔设置：[分钟级配置和重启步骤](docs/POLLING_INTERVAL.md)。

后台资源优化：[实现说明、Mac 与云端更新步骤](docs/RESOURCE_OPTIMIZATION.md)。保持每 1 分钟轮询。

开播通知成功后自动改为每 5 分钟确认直播状态，观测到下播恢复每 1 分钟；可用 `notified_live_interval_minutes` 调整。详见资源优化手册。

资源保护与复现：[响应上限、日志轮转、历史保留和等待确认节流](docs/RESOURCE_SAFETY.md)。

可选云端平台扩展已实现：PostgreSQL、Redis 缓存、Redis Streams 唤醒、调度与任务租约，以及 Linux Docker Compose / 可选 Nginx HTTPS。默认仍为本机 SQLite，不依赖外部服务。详见 [平台部署与迁移手册](docs/CLOUD_PLATFORM.md)。

上线前改造、组件选型、健康探针、Prometheus/OTLP、备份恢复与验收：[生产就绪手册](docs/PRODUCTION_READINESS.md)。

多人开发入口：[协作、代码风格、测试和 Git 门禁](CONTRIBUTING.md)。首次运行 `make tools && make hooks`，提交前检查 `make verify`。

多租户事件平台使用独立 `event-platform` 入口，提供共享房间检测、PostgreSQL
事务 Outbox、Kafka、飞书/SMTP、多渠道任务、Keycloak 管理 API、统计与只读回放。
公网入口默认 APISIX，可替换为 Nginx；配套 Alloy、Loki、Prometheus、Tempo、
Grafana 和 Alertmanager。启用平台需要显式部署，不改变原 CLI 的运行模式。
见 [平台部署](deploy/event-platform/README.md)、[SQLite 迁移](docs/event-platform/MIGRATION.md)
和 [OpenAPI](docs/event-platform/openapi.json)。Compose 用于单机学习与验收，不能视为生产高可用部署。

可选转写微服务默认关闭，不影响现有飞书开播提醒。将 `config.yaml` 中 `transcript.enabled` 设为 `true`，按环境填写 `transcript.target`（默认 `ip://127.0.0.1:19049`，Docker 可用 `ip://transcript-monitor:19049` 或环境变量 `TRANSCRIPT_TARGET`），并在 `.env` 配置可选的 `TRANSCRIPT_API_TOKEN`。监视房间开播时以原生 tRPC 调用 `StartLiveJob`，下播时调用 `StopLiveJob`；调用失败只记日志，不阻断飞书通知。`trpc_go.yaml` 含同名 client 配置，协议为 `trpc`。


## 多房间监控与飞书卡片

**多房间（完全兼容原单房间配置）**：保留 `subscription.room_id` 作为主房间，可追加 `rooms` / `room_ids`，也可用环境变量 `BILIBILI_ROOM_IDS`（逗号分隔，最多共 50 个房间）：

```yaml
subscription:
  room_id: 1616            # 主房间，沿用原有 var/ 状态
  rooms:
    - room_id: 21452505
      alias: 示例主播 A     # 可选别名（也可用 label），显示在通知中
    - 7734200              # 也可直接写房间号
  room_ids: [5050]
```

- 每个额外房间在 `var/rooms/room-<房间号>/` 下保存独立的 SQLite 状态、锁、`status.json` 和日志；PostgreSQL 模式下使用独立 scope `<subscription_id>-r<房间号>`。各房间独立记录直播状态和去重。
- 某个额外房间检测失败或异常退出时会退避重启，不影响主房间和其他房间；主房间监控退出时进程仍按原行为退出。
- 多房间仅支持 `detector.mode: polling`；`official` 模式绑定单个主播，配置多个房间会在启动校验时报错。
- `probe` 与 `test-notification` 会覆盖全部房间；`check-config` 输出不含密钥的配置摘要（房间数、轮询间隔、通知方式与格式等），启动时也会写入日志。
- 目前 `backup`、`retry-failed` 和主 `/status` 仍只针对主房间；额外房间的状态见各自目录下的 `var/status.json`。
- **按房间开关转写**：`subscription.rooms` 中的条目可设置 `transcript_enabled: true|false`，仅覆盖该房间的全局 `transcript.enabled`；不设置时继承全局值。设为 `false` 的房间仍照常发送开播 / 下播飞书通知，但不会创建转写客户端，也不会调用 `StartLiveJob` / `StopLiveJob`。例如 `rooms: [{room_id: 1616, alias: zettaranc, transcript_enabled: false}, {room_id: 23564349, alias: 呆咪, transcript_enabled: true}]`。`check-config` 摘要中每个房间会显示生效后的 `transcript_enabled`。

**飞书交互卡片**：开播/下播通知默认改为飞书交互卡片（`msg_type: interactive`），群机器人和应用私聊都支持：

- 开播：绿色标题「🔴 主播名 开播了」（补发时为「🟢 主播名 正在直播」），展示主播、房间、分区、标题、开播时间和检测时间，底部「前往直播间」按钮。
- 下播：灰色标题「⚫ 主播名 下播了」，额外展示下播检测时间和本场直播时长。下播通知默认开启，可用 `notification.notify_live_end: false` 关闭。
- 主播名优先使用配置的别名，否则自动查询 B 站昵称（查询失败不影响检测），再退回「房间 房间号」。

```yaml
notification:
  mode: feishu_group
  format: card             # card（默认）或 text（旧版纯文本）
  notify_live_end: true    # 是否发送下播通知，默认 true
```

## 文档、PR 与变更记录

- 每次功能、修复或行为变更合入 `main` 时，请同步更新 [CHANGELOG.md](CHANGELOG.md)，必要时更新本 README 或 `docs/`。
- PR 请使用 [.github/pull_request_template.md](.github/pull_request_template.md) 的清单。
- CI 的 **PR 文档更新门禁**：PR 修改了代码（`.go`、`.py`、`.proto`、`.sh`、`Makefile`、`go.mod`/`go.sum`）却没有更新 `CHANGELOG.md`、`README.md` 或 `docs/` 时，检查失败。

## 本地检查命令

```sh
make install-hooks   # 启用 .githooks（先串接本机全局 ~/.git-hooks）
make fmt             # gofmt -w .
make lint            # gofmt 检查 + CGO_ENABLED=0 go vet ./...
make test-all        # CGO_ENABLED=0 go test ./...、go test -race ./...、go vet
make verify          # 原有完整质量检查（golangci-lint、测试、密钥扫描、公开文件清单）
```

## Git hooks 与 CI

- `.githooks/pre-commit`：先执行本机全局 `~/.git-hooks/pre-commit`（它会继续调用 `.git/hooks` 中原有的质量门禁和提交信息规范），再检查暂存的 Go 文件是否已 `gofmt`、Python 文件语法、`go vet`，并拦截 `.env`、`var/`、`dist/`、明文密钥赋值、`ghp_`/`sk-` 令牌和飞书 Webhook 地址（`$VAR` 占位符放行）。
- `.githooks/pre-commit`：除 `gofmt`、`go vet` 与密钥防护外，若本机已安装 `gitleaks` 会自动执行暂存区密钥扫描。
- `.githooks/pre-push`：先执行全局 `pre-push`，再扫描待推送提交中的敏感文件和密钥，并运行 `gofmt`、`go vet`、`go test` 与 `golangci-lint run`（含 `gocyclo` 圈复杂度上限 `30`）。
- `commit-msg`、`prepare-commit-msg`、`post-commit`、`post-checkout`、`post-merge` 透传给全局同名 hook。
- GitHub Actions（`.github/workflows/ci.yml`）：`gofmt`、`go vet`、`go test`、`go test -race -count=1 ./...`、`linux/amd64` 与 `darwin/arm64` 交叉编译、原有 `make verify`/密钥历史扫描/冒烟测试，以及 PR 文档门禁。

## 日志脱敏与 trace_id

- `var/events.log` 写入前递归脱敏字符串、error、结构体、map 与切片中的 `SESSDATA`、`bili_jct`、`DedeUserID`、飞书/Lark Webhook、`Authorization`/`Bearer`、`app_secret`、`api_key`、token、secret、密码等。
- `cmd/monitor` 与 `cmd/event-platform` 默认输出结构化 JSON 日志；启动失败与 `command_failed` 的 error 字段先经 `RedactSecrets` 再写出。
- `status.json` 的 `last_error`、`notification_error`、`queue_error` 在写入和读取时脱敏，因此 HTTP `/status` 与 CLI `status` 不会输出密钥。
- 状态/管理端口继续只监听回环。可选环境变量 `MONITOR_STATUS_TOKEN` 为 `/status` 与 `/metrics` 启用常量时间 Bearer 校验；未设置时保持本机无令牌访问。探针路径 `/livez`、`/readyz`、`/healthz` 不要求该令牌。
- 每次直播会话生成一个 `trace_id`，开播 `StartLiveJob` 与下播 `StopLiveJob` 通过 tRPC 元数据 `trace_id` / `x-trace-id` / `traceparent` 传给转写服务；失败日志带 `trace_id` 与 `stage`，便于跨服务定位。

## 可观测指标、内存软上限与日志轮转

- `/metrics` 暴露黄金业务、B 站风控、飞书投递与进程健康指标：`live_monitor_health`、`live_monitor_pending_jobs`、`live_monitor_publish_to_push_seconds`、`live_monitor_poll_duration_seconds`、`live_monitor_bili_api_requests_total`、`live_monitor_bili_api_duration_seconds`、`live_monitor_bili_risk_events_total`（追踪 `412`/`403`/`429` 与 `-352`/`-401`/`-412`/`-509`/`-799`）、`live_monitor_bili_risk_backoff_seconds`、`live_monitor_feishu_requests_total`、`live_monitor_feishu_duration_seconds`、`live_monitor_process_rss_bytes` 与 `live_monitor_process_start_time_seconds`。
- 未显式设置 `GOMEMLIMIT` 时，`cmd/monitor` 启动自动应用 `512 MiB` 软内存上限（`debug.SetMemoryLimit`），避免本机 OOM。
- `var/events.log`、`var/error.log` 与 `var/service.log` 采用线程安全日志轮转：单文件最大 `10 MB`，最多保留 `5` 份历史归档，自动清理超过 `14` 天的过期备份。

## 崩溃、OOM 与自动重启

- 转写调用在独立分发协程中执行，单个事件 panic 只记录脱敏堆栈并继续处理后续开播/下播；状态心跳、日志拷贝协程 panic 同样被隔离。
- 实例锁心跳协程 panic 时主动以非零码退出，避免锁失效后出现双实例重复通知。
- 进程崩溃或被系统因内存不足（OOM）杀掉后，由监督进程拉起：macOS launchd `KeepAlive`（`ThrottleInterval` 20 秒），Linux systemd `Restart=always`；进度看门狗发现心跳或调度停滞时也会退出进程以触发重启。HTTP 处理 panic 由 tRPC recovery 过滤器兜底，返回错误而不影响进程。

## 临时放行监控时间窗（override）

正常情况下只在 `schedule.weekdays` 与 `start`–`end` 时间窗内轮询直播间。遇到临时加播（例如不在监控星期内的某一天临时开播）时，不必修改 `config.yaml`，可以写入一个到期自动失效的临时放行：

```sh
./dist/monitor override set --until 2026-12-24T23:59:59+08:00 --reason "周四临时加播"
./dist/monitor override set --duration 4h --reason "临时加播"
./dist/monitor override status
./dist/monitor override clear
```

- 临时放行保存在 `var/temporary-override.json`（字段 `until`、`reason`、`created_at`），`--until` 与 `--duration` 必须二选一，且到期时间必须晚于当前时间。
- 监控循环每轮都重新读取该文件，所以设置、清除后无需重启即可生效；到期后自动回到正常时间窗，文件可以保留，也可以用 `override clear` 删除。
- `/status` 与 `monitor status` 会额外给出 `temporary_override_present`、`temporary_override_active`、`temporary_override_until`、`temporary_override_reason`、`normal_schedule_in_window`、`effective_in_window` 等字段。
- 临时放行只影响是否轮询，不改变 `schedule.weekdays` 本身。

- 多房间监控时，附加房间（`var/rooms/room-<id>/`）共用部署根目录的 `var/temporary-override.json`，一次临时放行对所有监控房间生效。

## 跨时间窗续盯与延迟下播时长

- 时间窗或临时放行结束时，如果某个房间仍处于直播状态，监控不会停止，而是按 `notified_live_interval_minutes` 的低频间隔继续轮询该房间，直到检测到真正下播；这时的下播通知即使在时间窗外也会发送。续盯最长到开播后 18 小时。未开播的房间在时间窗外不会被轮询，续盯期间也不会在排班外记录新的直播场次。
- 监控会记录每场直播最后一次确认在线的时间（`last_live_at`）。如果下播是在最后确认在线之后很久才检测到的（超过 `max(30 分钟, 3 × notified_live_interval_minutes)`，例如电脑休眠或服务中断），下播通知的直播时长显示为 `未知（监控曾中断，最后确认在线 YYYY-MM-DD HH:MM:SS）`，不会把中断时间算进直播时长。
- `/status` 的 `cross_window_tail: true` 表示当前正在时间窗外续盯仍在直播的房间。

- **轮询风控细节加固（2026-12-27）**：HTTP 探测默认使用桌面 Chrome `User-Agent`，并在轮询间隔上叠加 `0 ~ min(3s, 5%)` 有界正向抖动（`PollDelay`），避免多房间同毫秒齐发请求。

## 环境隔离（APP_ENV）与本地蓝绿发布

- `APP_ENV` 支持 `dev`、`staging`、`prod`、`test`，未设置时默认为 `prod`，与现有 LaunchAgent 保持兼容。
- 当 `APP_ENV` 不是 `prod` 时，启动阶段会硬拒绝连接生产 NATS `127.0.0.1:4222` / `localhost:4222`、生产流 `BILI_LIVE`、生产飞书 Webhook 环境变量 `FEISHU_WEBHOOK`，以及生产 SQLite 文件名，避免开发或测试进程误写现网。
- `CONFIG_FILE` 可指定配置文件路径（相对路径相对于 `--root`）。staging 模板见 `config.staging.example.yaml`，使用独立端口 `14222`、流前缀 `BILI_STAGING_*` 和测试群 Webhook 环境变量 `STAGING_FEISHU_WEBHOOK`，不含任何真实密钥。
- 公共能力复用 `github.com/EthanShen10086/bilibili-common-go@v0.1.0`（`redact`、`feishu`、`natsutil`、`procutil`）。
- 本地发布使用 `./scripts/deploy-local.sh`：`CGO_ENABLED=0` 编译到 `dist/monitor.new`，执行不发消息的 `check-config`，备份当前二进制为 `dist/monitor.prev`，原子替换 `dist/monitor`，`launchctl kickstart -k` 重启 `com.bilibili.live-monitor`，轮询 `http://127.0.0.1:19029/healthz`，探活失败自动回滚 `.prev`。

## 真实 PostgreSQL 与 Kafka 集成测试

CI 的 `integration` 任务启动 `postgres:16-alpine` 和单节点 Redpanda（Kafka API）。以下测试在未设置环境变量时会自动跳过，本地 `go test ./...` 不依赖外部服务：

- `TEST_POSTGRES_DSN`：`TestIntegrationEnvPostgresCRUDAndIdempotency`，覆盖 Postgres 存储写入、重复观测幂等、发送状态与重开后的持久化。
- `TEST_KAFKA_BROKERS`：`TestIntegrationEnvKafkaPublishConsume`，覆盖真实 Kafka 发布与消费组端到端消费。

## Staging 验收与生产蓝绿发布门禁

- 生产发布前必须先执行 `./scripts/verify-staging.sh`：读取本地 `0600` 权限 `.env.staging`，在隔离临时目录验证 `APP_ENV=staging`（`CGO_ENABLED=0`）编译与 `check-config` 隔离护栏（不触碰生产配置、SQLite 或 NATS `:4222`），并向测试群发送一条 HMAC-SHA256 签名交互卡片，通过后写入 `var/.staging-verified-sha`。
- `./scripts/deploy-local.sh` 内置硬门禁：要求 `var/.staging-verified-sha` 与当前 `git rev-parse HEAD` 一致才允许蓝绿上线；仅在紧急止血时可显式传入 `--emergency-skip-staging` 跳过。
