package hass

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/singularityos-lab/sinty-home/internal/home"
	"github.com/singularityos-lab/sinty-home/internal/ws"
)

type entity struct {
	ID    string         `json:"entity_id"`
	State string         `json:"state"`
	Attrs map[string]any `json:"attributes"`
}

type registryEntry struct {
	EntityID string `json:"entity_id"`
	AreaID   string `json:"area_id"`
	DeviceID string `json:"device_id"`
}

type deviceEntry struct {
	ID     string `json:"id"`
	AreaID string `json:"area_id"`
}

type area struct {
	ID   string `json:"area_id"`
	Name string `json:"name"`
}

type reply struct {
	ID      int64           `json:"id"`
	Type    string          `json:"type"`
	Success bool            `json:"success"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Event *struct {
		Data struct {
			EntityID string  `json:"entity_id"`
			NewState *entity `json:"new_state"`
			OldState *entity `json:"old_state"`
		} `json:"data"`
	} `json:"event"`
}

type Bridge struct {
	URL      string
	Token    string
	Snapshot string

	mu       sync.Mutex
	conn     *ws.Conn
	next     atomic.Int64
	pending  map[int64]chan reply
	entities map[string]*entity
	areas    []area
	area     map[string]string
	status   atomic.Value
	shots    map[string]int
	sink     home.Sink
}

func New(url, token, snapshots string) *Bridge {
	b := &Bridge{URL: strings.TrimRight(url, "/"), Token: token, Snapshot: snapshots}
	b.status.Store("connecting")
	return b
}

func (b *Bridge) setStatus(s string) {
	if old, _ := b.status.Load().(string); old == s {
		return
	}
	b.status.Store(s)
	if b.sink != nil {
		b.sink.Touch()
	}
}

func (b *Bridge) Status() string {
	return b.status.Load().(string)
}

func (b *Bridge) wsURL() string {
	u := b.URL
	u = strings.Replace(u, "https://", "wss://", 1)
	u = strings.Replace(u, "http://", "ws://", 1)
	return u + "/api/websocket"
}

func (b *Bridge) Run(ctx context.Context, sink home.Sink) {
	b.sink = sink
	wait := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := b.session(ctx)
		if ctx.Err() != nil {
			break
		}
		b.setStatus("offline: " + err.Error())
		log.Printf("home assistant %s: %v", b.URL, err)
		if time.Since(start) > time.Minute {
			wait = time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(wait*2, time.Minute)
	}
	b.mu.Lock()
	if b.conn != nil {
		b.conn.Close()
	}
	b.mu.Unlock()
}

func (b *Bridge) session(ctx context.Context) error {
	c, err := ws.Dial(b.wsURL(), 15*time.Second)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	defer c.Close()
	var hello struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}
	read := func() error {
		m, err := c.ReadMessage()
		if err != nil {
			return err
		}
		return json.Unmarshal(m, &hello)
	}
	if err := read(); err != nil {
		return err
	}
	auth, _ := json.Marshal(map[string]string{"type": "auth", "access_token": b.Token})
	c.WriteText(auth)
	if err := read(); err != nil {
		return err
	}
	if hello.Type != "auth_ok" {
		b.setStatus("rejected")
		return fmt.Errorf("authentication refused: %s", hello.Message)
	}
	b.mu.Lock()
	b.conn = c
	b.pending = map[int64]chan reply{}
	b.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- b.reader(c) }()
	if err := b.load(); err != nil {
		c.Close()
		<-done
		return err
	}
	b.setStatus("connected")
	log.Printf("home assistant %s: connected, %d entities, %d in rooms", b.URL, len(b.entities), len(b.area))
	return <-done
}

func (b *Bridge) reader(c *ws.Conn) error {
	defer func() {
		b.mu.Lock()
		for _, ch := range b.pending {
			close(ch)
		}
		b.pending = nil
		b.conn = nil
		b.mu.Unlock()
	}()
	for {
		m, err := c.ReadMessage()
		if err != nil {
			return err
		}
		var r reply
		if json.Unmarshal(m, &r) != nil {
			continue
		}
		if r.Type == "event" && r.Event != nil {
			b.changed(r.Event.Data.EntityID, r.Event.Data.OldState, r.Event.Data.NewState)
			continue
		}
		b.mu.Lock()
		ch := b.pending[r.ID]
		delete(b.pending, r.ID)
		b.mu.Unlock()
		if ch != nil {
			ch <- r
		}
	}
}

func (b *Bridge) call(msg map[string]any, out any) error {
	id := b.next.Add(1)
	msg["id"] = id
	ch := make(chan reply, 1)
	b.mu.Lock()
	c := b.conn
	if c == nil || b.pending == nil {
		b.mu.Unlock()
		return fmt.Errorf("home assistant is offline")
	}
	b.pending[id] = ch
	b.mu.Unlock()
	data, _ := json.Marshal(msg)
	if err := c.WriteText(data); err != nil {
		return err
	}
	select {
	case r, ok := <-ch:
		if !ok {
			return fmt.Errorf("home assistant went away")
		}
		if !r.Success {
			if r.Error != nil {
				return fmt.Errorf("%s: %s", r.Error.Code, r.Error.Message)
			}
			return fmt.Errorf("request failed")
		}
		if out != nil {
			return json.Unmarshal(r.Result, out)
		}
		return nil
	case <-time.After(20 * time.Second):
		b.mu.Lock()
		delete(b.pending, id)
		b.mu.Unlock()
		return fmt.Errorf("home assistant did not answer")
	}
}

func (b *Bridge) load() error {
	if err := b.call(map[string]any{"type": "subscribe_events", "event_type": "state_changed"}, nil); err != nil {
		return err
	}
	var states []*entity
	if err := b.call(map[string]any{"type": "get_states"}, &states); err != nil {
		return err
	}
	var areas []area
	var entries []registryEntry
	var devices []deviceEntry
	for _, q := range []struct {
		kind string
		out  any
	}{{"config/area_registry/list", &areas}, {"config/entity_registry/list", &entries}, {"config/device_registry/list", &devices}} {
		if err := b.call(map[string]any{"type": q.kind}, q.out); err != nil {
			log.Printf("home assistant %s: %s: %v", b.URL, q.kind, err)
		}
	}
	devArea := map[string]string{}
	for _, d := range devices {
		devArea[d.ID] = d.AreaID
	}
	where := map[string]string{}
	for _, e := range entries {
		a := e.AreaID
		if a == "" {
			a = devArea[e.DeviceID]
		}
		if a != "" {
			where[e.EntityID] = a
		}
	}
	b.mu.Lock()
	b.entities = map[string]*entity{}
	for _, s := range states {
		b.entities[s.ID] = s
	}
	b.areas = areas
	b.area = where
	b.mu.Unlock()
	for _, s := range states {
		if kindOf(s) == home.Camera {
			go b.snapshot(s.ID)
		}
	}
	b.publish()
	return nil
}

func (b *Bridge) changed(id string, old, next *entity) {
	b.mu.Lock()
	if b.entities == nil {
		b.mu.Unlock()
		return
	}
	if next == nil {
		delete(b.entities, id)
	} else {
		b.entities[id] = next
	}
	b.mu.Unlock()
	if next != nil && rings(old, next) {
		camera := b.cameraNear(id)
		shot := ""
		if camera != "" {
			shot = b.snapshot(camera)
		}
		log.Printf("home assistant %s: doorbell %s rang", b.URL, id)
		b.sink.Ring("", camera, shot)
	}
	b.publish()
}

func rings(old, next *entity) bool {
	domain, _, _ := strings.Cut(next.ID, ".")
	class, _ := next.Attrs["device_class"].(string)
	switch domain {
	case "event":
		return class == "doorbell" && old != nil && old.State != next.State && next.State != "unavailable" && next.State != "unknown"
	case "binary_sensor", "input_boolean":
		return isBell(next) && next.State == "on" && (old == nil || old.State != "on")
	}
	return false
}

var bellWords = []string{"doorbell", "door bell", "intercom", "citofono", "campanello"}

func isBell(e *entity) bool {
	name, _ := e.Attrs["friendly_name"].(string)
	text := strings.ToLower(e.ID + " " + name)
	for _, w := range bellWords {
		if strings.Contains(text, w) || strings.Contains(text, strings.ReplaceAll(w, " ", "_")) {
			return true
		}
	}
	return false
}

func (b *Bridge) cameraNear(id string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	room := b.area[id]
	first := ""
	for eid, e := range b.entities {
		if kindOf(e) != home.Camera {
			continue
		}
		if room != "" && b.area[eid] == room {
			return eid
		}
		if first == "" || eid < first {
			first = eid
		}
	}
	return first
}

func (b *Bridge) snapshot(camera string) string {
	if b.Snapshot == "" {
		return ""
	}
	req, err := http.NewRequest("GET", b.URL+"/api/camera_proxy/"+camera, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("Authorization", "Bearer "+b.Token)
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return ""
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return ""
	}
	b.mu.Lock()
	if b.shots == nil {
		b.shots = map[string]int{}
	}
	b.shots[camera]++
	n := b.shots[camera]
	b.mu.Unlock()
	base := filepath.Join(b.Snapshot, home.Slug(b.URL)+"-"+home.Slug(camera))
	path := fmt.Sprintf("%s-%d.jpg", base, n)
	os.MkdirAll(b.Snapshot, 0o755)
	if err := os.WriteFile(path+".part", data, 0o644); err != nil {
		return ""
	}
	os.Rename(path+".part", path)
	os.Remove(fmt.Sprintf("%s-%d.jpg", base, n-2))
	b.mu.Lock()
	if e, ok := b.entities[camera]; ok {
		e.Attrs["sinty_snapshot"] = path
	}
	b.mu.Unlock()
	b.publish()
	return path
}

func kindOf(e *entity) home.Kind {
	domain, _, _ := strings.Cut(e.ID, ".")
	class, _ := e.Attrs["device_class"].(string)
	switch domain {
	case "light":
		return home.Light
	case "switch":
		return home.Plug
	case "climate":
		return home.Thermostat
	case "lock":
		return home.Lock
	case "camera":
		return home.Camera
	case "cover":
		return home.Cover
	case "media_player":
		return home.Speaker
	case "sensor":
		if class == "temperature" {
			return home.Sensor
		}
	}
	return ""
}

func (b *Bridge) publish() {
	b.mu.Lock()
	var snap home.Snapshot
	for _, a := range b.areas {
		snap.Rooms = append(snap.Rooms, home.Room{ID: a.ID, Name: a.Name})
	}
	humidity := map[string]float64{}
	for _, e := range b.entities {
		if c, _ := e.Attrs["device_class"].(string); c == "humidity" && strings.HasPrefix(e.ID, "sensor.") {
			if v, ok := number(e.State); ok && b.area[e.ID] != "" {
				humidity[b.area[e.ID]] = v
			}
		}
	}
	for _, e := range b.entities {
		if strings.HasPrefix(e.ID, "scene.") {
			snap.Scenes = append(snap.Scenes, home.Scene{ID: e.ID, Name: name(e), Icon: sceneIcon(e)})
			continue
		}
		k := kindOf(e)
		if k == "" {
			continue
		}
		snap.Devices = append(snap.Devices, home.Device{ID: e.ID, Name: name(e), Room: b.area[e.ID], Kind: k, Attrs: attrs(e, k, humidity[b.area[e.ID]])})
	}
	b.mu.Unlock()
	if b.sink != nil {
		b.sink.Update("", snap)
	}
}

func name(e *entity) string {
	if n, ok := e.Attrs["friendly_name"].(string); ok && n != "" {
		return n
	}
	return e.ID
}

func sceneIcon(e *entity) string {
	icon, _ := e.Attrs["icon"].(string)
	switch {
	case strings.Contains(icon, "movie"), strings.Contains(icon, "television"):
		return "video-display-symbolic"
	case strings.Contains(icon, "sleep"), strings.Contains(icon, "night"), strings.Contains(icon, "bed"):
		return "weather-clear-night-symbolic"
	case strings.Contains(icon, "home"):
		return "go-home-symbolic"
	}
	return "starred-symbolic"
}

func number(s string) (float64, bool) {
	var v float64
	if _, err := fmt.Sscanf(s, "%g", &v); err != nil {
		return 0, false
	}
	return v, true
}

func float(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case string:
		return number(n)
	}
	return 0, false
}

func attrs(e *entity, k home.Kind, humidity float64) map[string]any {
	a := map[string]any{"reachable": e.State != "unavailable"}
	switch k {
	case home.Light:
		a["on"] = e.State == "on"
		if v, ok := float(e.Attrs["brightness"]); ok {
			a["level"] = math.Round(v/255*100) / 100
		}
	case home.Plug, home.Speaker:
		a["on"] = e.State != "off" && e.State != "unavailable" && e.State != "standby"
		if v, ok := float(e.Attrs["volume_level"]); ok {
			a["level"] = v
		}
	case home.Lock:
		a["on"] = e.State == "locked"
	case home.Cover:
		a["on"] = e.State == "open" || e.State == "opening"
		if v, ok := float(e.Attrs["current_position"]); ok {
			a["level"] = v / 100
		}
	case home.Thermostat:
		a["on"] = e.State != "off"
		if v, ok := float(e.Attrs["current_temperature"]); ok {
			a["temperature"] = v
		}
		if v, ok := float(e.Attrs["temperature"]); ok {
			a["target"] = v
		}
		if v, ok := float(e.Attrs["current_humidity"]); ok {
			a["humidity"] = v
		} else if humidity > 0 {
			a["humidity"] = humidity
		}
	case home.Sensor:
		if v, ok := number(e.State); ok {
			a["temperature"] = v
		}
		if humidity > 0 {
			a["humidity"] = humidity
		}
	case home.Camera:
		a["on"] = e.State != "unavailable" && e.State != "off"
		if p, ok := e.Attrs["sinty_snapshot"].(string); ok {
			a["snapshot"] = p
		}
	}
	return a
}

func (b *Bridge) service(domain, svc, id string, data map[string]any) error {
	msg := map[string]any{"type": "call_service", "domain": domain, "service": svc, "target": map[string]any{"entity_id": id}}
	if len(data) > 0 {
		msg["service_data"] = data
	}
	return b.call(msg, nil)
}

func (b *Bridge) Set(id string, attrs map[string]any) error {
	b.mu.Lock()
	e, ok := b.entities[id]
	b.mu.Unlock()
	if !ok {
		return home.ErrUnknown
	}
	domain, _, _ := strings.Cut(id, ".")
	k := kindOf(e)
	if t, ok := attrs["target"].(float64); ok && k == home.Thermostat {
		if err := b.service("climate", "set_temperature", id, map[string]any{"temperature": t}); err != nil {
			return err
		}
	}
	if l, ok := attrs["level"].(float64); ok {
		switch k {
		case home.Light:
			return b.service("light", "turn_on", id, map[string]any{"brightness_pct": math.Round(l * 100)})
		case home.Cover:
			return b.service("cover", "set_cover_position", id, map[string]any{"position": math.Round(l * 100)})
		case home.Speaker:
			return b.service("media_player", "volume_set", id, map[string]any{"volume_level": l})
		}
	}
	if on, ok := attrs["on"].(bool); ok {
		switch k {
		case home.Lock:
			if on {
				return b.service("lock", "lock", id, nil)
			}
			return b.service("lock", "unlock", id, nil)
		case home.Cover:
			if on {
				return b.service("cover", "open_cover", id, nil)
			}
			return b.service("cover", "close_cover", id, nil)
		case home.Camera:
			return nil
		default:
			if on {
				return b.service(domain, "turn_on", id, nil)
			}
			return b.service(domain, "turn_off", id, nil)
		}
	}
	return nil
}

func (b *Bridge) Scene(id string) error {
	return b.service("scene", "turn_on", id, nil)
}
