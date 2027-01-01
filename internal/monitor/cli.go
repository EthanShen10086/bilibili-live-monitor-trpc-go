package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/EthanShen10086/bilibili-live-monitor-trpc-go/internal/resource"

	"gopkg.in/yaml.v3"
)

type Options struct {
	Root, Side, Managed string
	Probe, OfficialAuth bool
	Args                []string
}

func ParseOptions(args []string) (Options, error) {
	root, err := os.Getwd()
	if err != nil {
		return Options{}, err
	}
	o := Options{Root: root}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--root", "--side", "--managed":
			if i+1 >= len(args) {
				return o, fmt.Errorf("missing option value")
			}
			k, v := args[i], args[i+1]
			i++
			switch k {
			case "--root":
				o.Root = v
			case "--side":
				o.Side = v
			case "--managed":
				o.Managed = v
			}
		case "--probe":
			o.Probe = true
		case "--official-auth":
			o.OfficialAuth = true
		default:
			o.Args = append(o.Args, args[i])
		}
	}
	var errAbs error
	o.Root, errAbs = filepath.Abs(o.Root)
	if errAbs != nil {
		return o, errAbs
	}
	return o, nil
}

func Print(v any) error {
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		return e
	}
	fmt.Println(string(b))
	return nil
}

func PrepareRun(ctx context.Context, o Options) (Config, error) {
	c, e := Load(o.Root)
	if e != nil {
		return c, e
	}
	side := o.Managed
	if side == "" {
		side = "cloud"
		if runtime.GOOS == "darwin" {
			side = "local"
		}
	}
	if side != c.Deployment.Active {
		return c, fmt.Errorf("worker disabled by deployment.active")
	}
	if e = c.Credentials(); e != nil {
		return c, e
	}
	if o.Managed == "local" && c.Deployment.Local.Confirm {
		e = AwaitApproval(ctx, o.Root, c)
	}
	return c, e
}

func CLI(ctx context.Context, o Options) error {
	cmd := "help"
	if len(o.Args) > 0 {
		cmd = o.Args[0]
	}
	if cmd == "help" {
		fmt.Println("monitor check-config [--probe] [--official-auth]\nmonitor platform-import-sqlite SOURCE_ROOT (stopped source, empty target)\nmonitor platform-check (connect selected backends; no messages)\nmonitor healthcheck live|ready|business\nmonitor platform-migrate\nmonitor backup /absolute/new-file.sqlite\nmonitor restore /absolute/backup.sqlite (empty stopped target)\nmonitor probe\nmonitor run\nmonitor status\nmonitor override set (--duration 4h | --until RFC3339) [--reason TEXT] | override status | override clear\nmonitor test-notification\nmonitor retry-failed\nmonitor dlq list [--limit N] | dlq replay [--key KEY] [--limit N]\nmonitor confirm-start\nmonitor service install|start|stop|health|doctor|verify-recovery --side local|cloud\nmonitor switch local|cloud\nmonitor set-active local|cloud (initial setup only)")
		return nil
	}
	c, e := Load(o.Root)
	if e != nil {
		return e
	}
	if e = os.MkdirAll(filepath.Join(o.Root, "var"), 0o700); e != nil {
		return e
	}
	h := NewHTTP()
	arg := ""
	if len(o.Args) > 1 {
		arg = o.Args[1]
	}
	switch cmd {
	case "healthcheck":
		return cliHealthcheck(o.Root, arg)
	case "platform-migrate":
		return cliPlatformMigrate(ctx, c)
	case "backup":
		return cliBackup(ctx, o.Root, c, arg)
	case "restore":
		return cliRestore(ctx, o.Root, c, arg)
	case "platform-import-sqlite":
		return cliPlatformImportSQLite(ctx, o, c)
	case "platform-check":
		return cliPlatformCheck(ctx, o.Root, c)
	case "run":
		return cliRun(ctx, o, h)
	case "probe":
		return cliProbe(ctx, c, h)
	case "check-config":
		return cliCheckConfig(ctx, o, c, h)
	case "test-notification":
		return cliTestNotification(ctx, c, h)
	case "confirm-start":
		return cliConfirmStart(o.Root, c)
	case "override":
		return overrideCLI(o.Root, o.Args)
	case "status":
		return cliStatus(ctx, o, c)
	case "retry-failed":
		return cliRetryFailed(ctx, o.Root, c)
	case "dlq":
		return cliDLQ(ctx, o, c)
	case "service":
		return cliService(ctx, o, c, arg)
	case "switch":
		return DeploySwitch(ctx, o.Root, c, arg)
	case "set-active":
		return cliSetActive(o.Root, arg)
	case "state-export":
		return cliStateExport(o.Root)
	case "state-import":
		return cliStateImport(o.Root)
	case "check-import-config", "config-import":
		return cliImportConfig(ctx, o, h, cmd)
	}
	return fmt.Errorf("unknown command: %s", strings.TrimSpace(cmd))
}

func cliHealthcheck(root, kind string) error {
	s, err := ReadStatus(root)
	if err != nil {
		return fmt.Errorf("status unavailable")
	}
	valid := false
	switch kind {
	case "live":
		valid = s.Live(time.Now())
	case "ready":
		valid = s.Ready(time.Now())
	case "business":
		valid = s.BusinessHealthy(time.Now())
	default:
		return fmt.Errorf("healthcheck live|ready|business")
	}
	if !valid {
		return fmt.Errorf("worker %s unhealthy", kind)
	}
	return nil
}

func cliPlatformMigrate(ctx context.Context, c Config) error {
	if c.Platform.StorageMode() != "postgres" {
		return fmt.Errorf("platform-migrate requires PostgreSQL")
	}
	if os.Getenv(c.Platform.Postgres.DSNEnv) == "" {
		return fmt.Errorf("PostgreSQL DSN missing")
	}
	apply := true
	c.Platform.Postgres.AutoMigrate = &apply
	db, err := OpenPostgres(ctx, c)
	if err != nil {
		return err
	}
	defer resource.Close(db)
	return Print(map[string]any{"schema_version": 1, "notification_sent": false})
}

func cliBackup(ctx context.Context, root string, c Config, target string) error {
	if c.Platform.StorageMode() != "sqlite" {
		return fmt.Errorf("use pg_dump for PostgreSQL backups")
	}
	if target == "" {
		return fmt.Errorf("backup /absolute/new-file.sqlite")
	}
	if err := BackupSQLite(ctx, root, target); err != nil {
		return err
	}
	return Print(map[string]any{"backup": target, "notification_sent": false})
}

func cliRestore(ctx context.Context, root string, c Config, source string) error {
	if c.Platform.StorageMode() != "sqlite" {
		return fmt.Errorf("use pg_restore for PostgreSQL")
	}
	if source == "" {
		return fmt.Errorf("restore /absolute/backup.sqlite (empty stopped target)")
	}
	return RestoreSQLite(ctx, root, source)
}

func cliPlatformImportSQLite(ctx context.Context, o Options, c Config) error {
	if c.Platform.StorageMode() != "postgres" || len(o.Args) != 2 {
		return fmt.Errorf("usage: platform-import-sqlite /absolute/stopped/source-root (PostgreSQL mode)")
	}
	if err := AssertStopped(o.Root); err != nil {
		return err
	}
	if err := c.Credentials(); err != nil {
		return err
	}
	db, err := OpenPostgres(ctx, c)
	if err != nil {
		return err
	}
	defer resource.Close(db)
	n, err := db.ImportSQLite(ctx, o.Args[1], c)
	if err != nil {
		return err
	}
	return Print(map[string]any{"imported_jobs": n, "notification_sent": false})
}

func cliPlatformCheck(ctx context.Context, root string, c Config) error {
	if err := c.Credentials(); err != nil {
		return err
	}
	db, err := OpenRepository(ctx, root, c)
	if err != nil {
		return err
	}
	defer resource.Close(db)
	if c.Platform.CacheMode() == "redis" {
		cache, err := OpenCache(c)
		if err != nil {
			return err
		}
		resource.Close(cache)
	}
	if c.Platform.QueueMode() == "redis_streams" {
		pg, ok := db.(*PostgresStore)
		if !ok {
			return fmt.Errorf("streams require postgres repository")
		}
		q, err := OpenStreamQueue(c, pg)
		if err != nil {
			return err
		}
		resource.Close(q)
	}
	return Print(map[string]any{"ready": true, "storage": c.Platform.StorageMode(), "queue": c.Platform.QueueMode(), "cache": c.Platform.CacheMode(), "role": c.Platform.WorkerRole(), "notification_sent": false})
}

func cliProbe(ctx context.Context, c Config, h *HTTP) error {
	rooms := c.Rooms()
	if len(rooms) > 1 {
		results := []map[string]any{}
		failed := 0
		for _, room := range rooms {
			r, err := h.Probe(ctx, c.roomConfig(room))
			item := map[string]any{"configured_room_id": room.RoomID}
			if room.Name() != "" {
				item["alias"] = room.Name()
			}
			if err != nil {
				failed++
				item["error"] = err.Error()
			} else {
				item["observation"] = r
			}
			results = append(results, item)
		}
		if err := Print(map[string]any{"rooms": results}); err != nil {
			return err
		}
		if failed > 0 {
			return fmt.Errorf("%d of %d rooms failed to probe", failed, len(rooms))
		}
		return nil
	}
	if len(rooms) == 1 {
		c = c.roomConfig(rooms[0])
	}
	r, err := h.Probe(ctx, c)
	if err != nil {
		return err
	}
	return Print(r)
}

func cliCheckConfig(ctx context.Context, o Options, c Config, h *HTTP) error {
	if err := c.Credentials(); err != nil {
		return err
	}
	rooms := c.Rooms()
	probes := []map[string]any{}
	if o.Probe {
		primary := c
		if len(rooms) > 0 {
			primary = c.roomConfig(rooms[0])
		}
		r, err := h.Probe(ctx, primary)
		if err != nil {
			return err
		}
		for _, room := range rooms[min(1, len(rooms)):] {
			pr, err := h.Probe(ctx, c.roomConfig(room))
			item := map[string]any{"room_id": room.RoomID, "ok": err == nil}
			if err != nil {
				item["error"] = err.Error()
			} else {
				item["live"] = pr.Live
			}
			probes = append(probes, item)
		}
		if o.OfficialAuth && c.Detector.Mode == "official" {
			if err := AssertStopped(o.Root); err != nil {
				return err
			}
			of := NewOfficial(c, h, r.RoomID)
			err = of.Start(ctx)
			cleanup := of.Stop(ctx)
			if err != nil {
				return err
			}
			if cleanup != nil {
				return cleanup
			}
		}
	}
	result := c.StartupSummary()
	result["valid"], result["network_probe"] = true, o.Probe
	if len(probes) > 0 {
		result["additional_room_probes"] = probes
	}
	return Print(result)
}

func cliTestNotification(ctx context.Context, c Config, h *HTTP) error {
	if err := c.Credentials(); err != nil {
		return err
	}
	f := Feishu{Config: c, HTTP: h}
	rooms := c.Rooms()
	if len(rooms) == 0 {
		rooms = []RoomSpec{{RoomID: c.Subscription.RoomID}}
	}
	for _, room := range rooms {
		text := "[B站订阅] tRPC-Go 真实通知测试。https://live.bilibili.com/" + fmtRoom(room.RoomID)
		if room.Name() != "" {
			text = "[B站订阅] " + room.Name() + " tRPC-Go 真实通知测试。https://live.bilibili.com/" + fmtRoom(room.RoomID)
		}
		view := NoticeView{Template: "blue", Header: "🔔 B站开播提醒测试", Streamer: room.Name(), Room: room.RoomID, RealRoom: room.RoomID, Title: "tRPC-Go 真实通知测试", Link: "https://live.bilibili.com/" + fmtRoom(room.RoomID), Detected: time.Now().In(shanghai).Format("2006-01-02 15:04:05")}
		if view.Streamer == "" {
			view.Streamer = "房间 " + fmtRoom(room.RoomID)
		}
		if err := f.SendNotice(ctx, view, text, "test:"+ID()); err != nil {
			return fmt.Errorf("room %d: %w", room.RoomID, err)
		}
	}
	fmt.Println("Feishu accepted notification; verify chat visibility and phone separately")
	return nil
}

func cliStatus(ctx context.Context, o Options, c Config) error {
	s, e := ReadStatus(o.Root)
	var state any
	if e == nil {
		state = s
	}
	result := map[string]any{"configured_active": c.Deployment.Active, "local_status": state, "status_fresh": e == nil && s.Running && time.Now().UnixMilli()-s.Updated < 20000}
	localOnly := false
	for _, a := range o.Args {
		if a == "--local-only" {
			localOnly = true
		}
	}
	if c.Deployment.Active == "cloud" && !localOnly {
		out, err := Remote(ctx, c, nil, "status", "--local-only")
		if err != nil {
			result["cloud_status"] = map[string]string{"error": "cloud status unavailable"}
		} else {
			var remote any
			if err := json.Unmarshal([]byte(out), &remote); err != nil {
				return fmt.Errorf("invalid cloud status JSON")
			}
			result["cloud_status"] = remote
		}
	}
	return Print(result)
}

func cliRetryFailed(ctx context.Context, root string, c Config) error {
	if err := c.Credentials(); err != nil {
		return err
	}
	release, err := Lock(root, "management")
	if err != nil {
		return err
	}
	defer release()
	db, err := OpenRepository(ctx, root, c)
	if err != nil {
		return err
	}
	defer resource.Close(db)
	n, err := db.Retry(time.Now())
	if err != nil {
		return err
	}
	return Print(map[string]int64{"requeued": n})
}

func cliService(ctx context.Context, o Options, c Config, action string) error {
	if o.Side != "local" && o.Side != "cloud" {
		return fmt.Errorf("expected --side local|cloud")
	}
	if action == "doctor" {
		if err := c.Credentials(); err != nil {
			return err
		}
		r, err := Doctor(ctx, o.Side)
		if err != nil {
			return err
		}
		return Print(r)
	}
	if action == "verify-recovery" {
		if c.Deployment.Active != o.Side {
			return fmt.Errorf("active side differs")
		}
		r, err := Recovery(ctx, o.Root, o.Side)
		if err != nil {
			return err
		}
		return Print(r)
	}
	if action == "install" || action == "start" || action == "stop" {
		release, err := Lock(o.Root, "management")
		if err != nil {
			return err
		}
		defer release()
	}
	if action == "start" {
		if c.Deployment.Active != o.Side {
			return fmt.Errorf("active side differs")
		}
		if err := c.Credentials(); err != nil {
			return err
		}
	}
	if err := Service(ctx, o.Root, o.Side, action); err != nil {
		return err
	}
	fmt.Println("service", action, "completed")
	return nil
}

func cliSetActive(root, side string) error {
	if err := AssertStopped(root); err != nil {
		return err
	}
	release, err := Lock(root, "instance")
	if err != nil {
		return err
	}
	defer release()
	return SetActive(root, side)
}

func cliImportConfig(ctx context.Context, o Options, h *HTTP, cmd string) error {
	b, err := io.ReadAll(io.LimitReader(os.Stdin, 1024*1024))
	if err != nil {
		return err
	}
	var incoming Config
	if yaml.Unmarshal(b, &incoming) != nil {
		return fmt.Errorf("invalid incoming YAML")
	}
	if err = incoming.Validate(); err != nil {
		return err
	}
	if err = incoming.Credentials(); err != nil {
		return err
	}
	if cmd == "check-import-config" {
		if o.Probe {
			if _, err = h.Probe(ctx, incoming); err != nil {
				return err
			}
		}
		fmt.Println("incoming config valid")
		return nil
	}
	if err = AssertStopped(o.Root); err != nil {
		return err
	}
	release, err := Lock(o.Root, "instance")
	if err != nil {
		return err
	}
	defer release()
	return Atomic(filepath.Join(o.Root, "config.yaml"), b)
}

func cliRun(ctx context.Context, o Options, h *HTTP) error {
	c, err := PrepareRun(ctx, o)
	if err != nil {
		return err
	}
	return Run(ctx, o.Root, c, h)
}

func cliConfirmStart(root string, c Config) error {
	if err := c.Credentials(); err != nil {
		return err
	}
	return Confirm(root)
}

func cliStateExport(root string) error {
	out, err := Export(root)
	if err != nil {
		return err
	}
	fmt.Println(out)
	return nil
}

func cliStateImport(root string) error {
	b, err := io.ReadAll(io.LimitReader(os.Stdin, 4*1024*1024+1))
	if err != nil || len(b) > 4*1024*1024 {
		return fmt.Errorf("state input too large")
	}
	return Import(root, string(b))
}

func cliDLQ(ctx context.Context, o Options, c Config) error {
	if len(o.Args) < 2 {
		return fmt.Errorf("usage: monitor dlq list [--limit N] | dlq replay [--key KEY] [--limit N]")
	}
	sub := o.Args[1]
	limit := defaultDLQLimit
	key := ""
	for i := 2; i < len(o.Args); i++ {
		switch o.Args[i] {
		case "--limit":
			if i+1 >= len(o.Args) {
				return fmt.Errorf("missing --limit value")
			}
			v, err := strconv.Atoi(o.Args[i+1])
			if err != nil || v <= 0 {
				return fmt.Errorf("invalid --limit value")
			}
			limit = v
			i++
		case "--key":
			if i+1 >= len(o.Args) {
				return fmt.Errorf("missing --key value")
			}
			key = o.Args[i+1]
			i++
		default:
			return fmt.Errorf("unknown dlq option: %s", o.Args[i])
		}
	}
	switch sub {
	case "list":
		res, err := ListDLQ(ctx, o.Root, c, limit)
		if err != nil {
			return err
		}
		return Print(res)
	case "replay":
		res, err := ReplayDLQ(ctx, o.Root, c, key, limit)
		if err != nil {
			return err
		}
		return Print(res)
	default:
		return fmt.Errorf("unknown dlq action: %s", sub)
	}
}
