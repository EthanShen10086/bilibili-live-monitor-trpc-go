package monitor

import (
	"fmt"
	"strings"
	"time"
)

var shanghai = time.FixedZone("Asia/Shanghai", 8*60*60)

// NoticeView is the rendered content of one notification, independent of format.
type NoticeView struct {
	End      bool
	Catchup  bool
	Template string // Feishu header colour
	Header   string
	Streamer string
	Room     int64
	RealRoom int64
	Title    string
	Area     string
	Start    string
	EndTime  string
	Duration string
	Detected string
	Link     string
}

func escapeLark(s string) string {
	r := strings.NewReplacer("&", "&#38;", "<", "&#60;", ">", "&#62;", "*", "&#42;", "_", "&#95;", "~", "&#126;", "[", "&#91;", "]", "&#93;")
	return r.Replace(s)
}

func clip(s string, n int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) > n {
		return string(r[:n]) + "…"
	}
	return string(r)
}

func formatLiveDuration(d time.Duration) string {
	if d < 0 {
		return ""
	}
	m := int(d.Minutes())
	h := m / 60
	m %= 60
	switch {
	case h > 0 && m > 0:
		return fmt.Sprintf("%d 小时 %d 分钟", h, m)
	case h > 0:
		return fmt.Sprintf("%d 小时", h)
	default:
		return fmt.Sprintf("%d 分钟", m)
	}
}

// BuildNoticeView assembles display fields for a start or end notice.
// alias is the configured per-room label, if any.
func BuildNoticeView(n Notice, room int64, alias string) NoticeView {
	v := NoticeView{End: n.IsEnd(), Catchup: n.Catchup, Room: room, RealRoom: n.RoomID}
	if v.RealRoom <= 0 {
		v.RealRoom = room
	}
	v.Link = "https://live.bilibili.com/" + fmtRoom(room)
	name := strings.TrimSpace(alias)
	if name == "" {
		name = strings.TrimSpace(n.DisplayName)
	}
	if name == "" {
		name = "房间 " + fmtRoom(room)
	}
	v.Streamer = clip(name, 64)
	v.Title = clip(n.Title, 200)
	if v.Title == "" {
		v.Title = "暂无标题"
	}
	switch {
	case n.ParentArea != "" && n.Area != "" && n.ParentArea != n.Area:
		v.Area = clip(n.ParentArea+" · "+n.Area, 64)
	case n.Area != "":
		v.Area = clip(n.Area, 64)
	default:
		v.Area = clip(n.ParentArea, 64)
	}
	var start time.Time
	if n.Start != "" {
		if t, e := time.Parse(time.RFC3339, n.Start); e == nil {
			start = t
			v.Start = t.In(shanghai).Format("2006-01-02 15:04:05")
		}
	}
	detected := n.At
	switch {
	case v.End:
		v.Template = "grey"
		v.Header = "⚫ " + v.Streamer + " 下播了"
		if n.EndedAt > 0 {
			detected = n.EndedAt
		}
		v.EndTime = time.UnixMilli(detected).In(shanghai).Format("2006-01-02 15:04:05")
		if !start.IsZero() {
			v.Duration = formatLiveDuration(time.UnixMilli(detected).Sub(start))
		}
		// A detection long after the last confirmed-live observation (sleep,
		// outage, monitoring gap) would overstate EndedAt-Start, so say so.
		if n.EndDelayed {
			v.Duration = "未知（监控曾中断）"
			if n.LastLiveAt > 0 {
				v.Duration = "未知（监控曾中断，最后确认在线 " + time.UnixMilli(n.LastLiveAt).In(shanghai).Format("2006-01-02 15:04:05") + "）"
			}
		}
	case n.Catchup:
		v.Template = "green"
		v.Header = "🟢 " + v.Streamer + " 正在直播"
	default:
		v.Template = "green"
		v.Header = "🔴 " + v.Streamer + " 开播了"
	}
	if detected > 0 {
		v.Detected = time.UnixMilli(detected).In(shanghai).Format("2006-01-02 15:04:05")
	}
	return v
}

func (v NoticeView) roomLabel() string {
	if v.RealRoom != v.Room {
		return fmt.Sprintf("%d（真实 ID %d）", v.Room, v.RealRoom)
	}
	return fmtRoom(v.Room)
}

// Text renders the plain-text fallback.
func (v NoticeView) Text() string {
	var b strings.Builder
	if v.End {
		fmt.Fprintf(&b, "[B站订阅] 下播了\n主播：%s\n房间：%s\n标题：%s", v.Streamer, v.roomLabel(), v.Title)
		if v.Area != "" {
			b.WriteString("\n分区：" + v.Area)
		}
		if v.Start != "" {
			b.WriteString("\n开播时间：" + v.Start)
		}
		b.WriteString("\n下播检测：" + v.EndTime)
		if v.Duration != "" {
			b.WriteString("\n直播时长：" + v.Duration)
		}
		return b.String() + "\n" + v.Link
	}
	kind := "开播了"
	if v.Catchup {
		kind = "当前正在直播"
	}
	fmt.Fprintf(&b, "[B站订阅] %s\n房间：%s\n标题：%s", kind, v.roomLabel(), v.Title)
	if v.Start != "" {
		b.WriteString("\n开播时间：" + v.Start)
	}
	return b.String() + "\n检测时间：" + v.Detected + "\n" + v.Link
}

func mdField(label, value string) map[string]any {
	return map[string]any{"is_short": true, "text": map[string]string{"tag": "lark_md", "content": "**" + label + "**\n" + escapeLark(value)}}
}

// Card renders a Feishu interactive card (card JSON 1.0 schema).
func (v NoticeView) Card() map[string]any {
	fields := []any{mdField("主播", v.Streamer), mdField("房间", v.roomLabel())}
	if v.Area != "" {
		fields = append(fields, mdField("分区", v.Area))
	}
	if v.Start != "" {
		fields = append(fields, mdField("开播时间", v.Start))
	}
	if v.End {
		fields = append(fields, mdField("下播检测", v.EndTime))
		duration := v.Duration
		if duration == "" {
			duration = "未知"
		}
		fields = append(fields, mdField("直播时长", duration))
	} else if v.Detected != "" {
		fields = append(fields, mdField("检测时间", v.Detected))
	}
	buttonType := "primary"
	if v.End {
		buttonType = "default"
	}
	elements := []any{
		map[string]any{"tag": "div", "text": map[string]string{"tag": "lark_md", "content": "**标题**\n" + escapeLark(v.Title)}},
		map[string]any{"tag": "div", "fields": fields},
		map[string]any{"tag": "hr"},
		map[string]any{"tag": "action", "actions": []any{map[string]any{
			"tag":  "button",
			"type": buttonType,
			"text": map[string]string{"tag": "plain_text", "content": "前往直播间"},
			"url":  v.Link,
		}}},
	}
	return map[string]any{
		"config": map[string]any{"wide_screen_mode": true},
		"header": map[string]any{
			"template": v.Template,
			"title":    map[string]string{"tag": "plain_text", "content": v.Header},
		},
		"elements": elements,
	}
}
