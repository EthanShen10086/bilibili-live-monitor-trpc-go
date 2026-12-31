package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Observation struct {
	RoomID      int64  `json:"roomId"`
	Live        bool   `json:"live"`
	Title       string `json:"title"`
	Start       string `json:"startTime,omitempty"`
	At          int64  `json:"detectedAt"`
	DisplayName string `json:"displayName,omitempty"`
	Area        string `json:"area,omitempty"`
	ParentArea  string `json:"parentArea,omitempty"`
	// NotifyEnd asks the repository to enqueue a live-end notice when a
	// previously live room is observed offline. Never persisted itself.
	NotifyEnd bool  `json:"-"`
	UID       int64 `json:"-"`
	// StaleAfterMs is the maximum gap between the last confirmed-live time and
	// an offline detection that still counts as a timely detection. Never persisted itself.
	StaleAfterMs int64 `json:"-"`
}
type Notice struct {
	Observation
	Key     string `json:"key"`
	Catchup bool   `json:"catchup"`
	// Kind is empty for live-start notices and "end" for live-end notices.
	Kind string `json:"kind,omitempty"`
	// EndedAt is the detection time (Unix ms) of a live-end notice.
	EndedAt int64 `json:"endedAt,omitempty"`
	// EndDelayed is set when the offline detection happened long after the
	// session was last confirmed live (sleep, outage, monitoring gap), so
	// EndedAt-Start would overstate the live duration.
	EndDelayed bool `json:"endDelayed,omitempty"`
	// LastLiveAt is the last time (Unix ms) the session was confirmed live.
	LastLiveAt int64 `json:"lastLiveAt,omitempty"`
}

func (n Notice) IsEnd() bool { return n.Kind == "end" }

func NormalizeStart(v any) string {
	var t time.Time
	switch x := v.(type) {
	case float64:
		if x <= 0 {
			return ""
		}
		t = time.Unix(int64(x), 0)
	case string:
		var e error
		t, e = time.Parse("2006-01-02 15:04:05 -0700", x+" +0800")
		if e != nil || t.Year() < 1970 {
			return ""
		}
	default:
		return ""
	}
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func ParseRoom(b []byte, requested int64, at time.Time) (Observation, error) {
	var r struct {
		Code *int `json:"code"`
		Data struct {
			RoomID int64   `json:"room_id"`
			Short  int64   `json:"short_id"`
			Live   *int    `json:"live_status"`
			Title  *string `json:"title"`
			Start  any     `json:"live_time"`
			Uname  string  `json:"uname"`
			Area   string  `json:"area_name"`
			Parent string  `json:"parent_area_name"`
			UID    int64   `json:"uid"`
		} `json:"data"`
	}
	if json.Unmarshal(b, &r) != nil || r.Code == nil {
		return Observation{}, &RemoteError{"Bilibili", "schema_changed", true}
	}
	if *r.Code != 0 {
		return Observation{}, &RemoteError{"Bilibili", strconv.Itoa(*r.Code), true}
	}
	d := r.Data
	if d.RoomID <= 0 || d.Live == nil || *d.Live < 0 || *d.Live > 2 || d.Title == nil {
		return Observation{}, &RemoteError{"Bilibili", "schema_changed", true}
	}
	if d.RoomID != requested && d.Short != requested {
		return Observation{}, &RemoteError{"Bilibili", "wrong_room", false}
	}
	return Observation{RoomID: d.RoomID, Live: *d.Live == 1, Title: *d.Title, Start: NormalizeStart(d.Start), At: at.UnixMilli(), DisplayName: d.Uname, Area: d.Area, ParentArea: d.Parent, UID: d.UID}, nil
}

func (h *HTTP) Probe(ctx context.Context, c Config) (Observation, error) {
	const endpoint = "room_get_info"
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.Detector.Polling.Timeout)*time.Second)
	defer cancel()
	var raw json.RawMessage
	e := h.JSON(ctx, "GET", fmt.Sprintf("https://api.live.bilibili.com/room/v1/Room/get_info?room_id=%d", c.Subscription.RoomID), nil, nil, &raw)
	if e != nil {
		var r *RemoteError
		if errors.As(e, &r) {
			r.Retry = true
		}
		h.recordBiliResult(endpoint, e, time.Since(start))
		return Observation{}, e
	}
	o, err := ParseRoom(raw, c.Subscription.RoomID, time.Now())
	h.recordBiliResult(endpoint, err, time.Since(start))
	if err == nil && o.DisplayName == "" && o.UID > 0 {
		o.DisplayName = h.anchorName(ctx, o.UID)
	}
	return o, err
}

func (h *HTTP) recordBiliResult(endpoint string, err error, dur time.Duration) {
	outcome, riskCode := classifyBiliOutcome(err)
	recordBiliAPI(h.observer, endpoint, outcome, dur)
	if riskCode != "" {
		recordBiliRisk(h.observer, endpoint, riskCode)
	}
}

// anchorName resolves the streamer nickname once per uid and caches it.
// Failures are ignored: the name is cosmetic and must never fail detection.
func (h *HTTP) anchorName(ctx context.Context, uid int64) string {
	if v, ok := anchorNames.Load(uid); ok {
		if name, isString := v.(string); isString {
			return name
		}
	}
	const endpoint = "anchor_info"
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var r struct {
		Code *int `json:"code"`
		Data struct {
			Info struct {
				Uname string `json:"uname"`
			} `json:"info"`
		} `json:"data"`
	}
	err := h.JSON(ctx, "GET", fmt.Sprintf("https://api.live.bilibili.com/live_user/v1/Master/info?uid=%d", uid), nil, nil, &r)
	if err == nil {
		if r.Code == nil {
			err = &RemoteError{"Bilibili", "schema_changed", true}
		} else if *r.Code != 0 {
			err = &RemoteError{"Bilibili", strconv.Itoa(*r.Code), true}
		}
	}
	h.recordBiliResult(endpoint, err, time.Since(start))
	if err != nil {
		return ""
	}
	name := strings.TrimSpace(r.Data.Info.Uname)
	if name != "" {
		anchorNames.Store(uid, name)
	}
	return name
}

var anchorNames sync.Map
