package matter

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/singularityos-lab/sinty-home/internal/home"
	"github.com/singularityos-lab/sinty-home/internal/ws"
)

const (
	clusterDescriptor  = 29
	clusterBasic       = 40
	clusterOnOff       = 6
	clusterLevel       = 8
	clusterDoorLock    = 257
	clusterCovering    = 258
	clusterThermostat  = 513
	clusterTemperature = 1026
	clusterHumidity    = 1029
	clusterSwitch      = 59
)

const (
	typeDoorLock      = 0x000A
	typeGenericSwitch = 0x000F
	typeOnOffLight    = 0x0100
	typeDimmableLight = 0x0101
	typeOnOffPlug     = 0x010A
	typeDimmablePlug  = 0x010B
	typeColorLight    = 0x010C
	typeExtendedLight = 0x010D
	typeCovering      = 0x0202
	typeThermostat    = 0x0301
	typeTemperature   = 0x0302
	typeSpeaker       = 0x0022
	typeDoorbell      = 0x0143
)

type node struct {
	ID         int64          `json:"node_id"`
	Available  bool           `json:"available"`
	Attributes map[string]any `json:"attributes"`
}

type message struct {
	MessageID string          `json:"message_id"`
	Result    json.RawMessage `json:"result"`
	ErrorCode *int            `json:"error_code"`
	Details   string          `json:"details"`
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data"`
}

type Bridge struct {
	URL   string
	State string

	mu      sync.Mutex
	conn    *ws.Conn
	next    atomic.Int64
	pending map[string]chan message
	nodes   map[int64]*node
	rooms   map[string]string
	status  atomic.Value
	sink    home.Sink
}

func New(url, state string) *Bridge {
	b := &Bridge{URL: url, State: state, rooms: map[string]string{}}
	b.status.Store("connecting")
	if data, err := os.ReadFile(state); err == nil {
		json.Unmarshal(data, &b.rooms)
	}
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
		log.Printf("matter %s: %v", b.URL, err)
		if time.Since(start) > time.Minute {
			wait = time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(wait*2, time.Minute)
	}
}

func (b *Bridge) session(ctx context.Context) error {
	c, err := ws.Dial(b.URL, 15*time.Second)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	defer c.Close()
	if _, err := c.ReadMessage(); err != nil {
		return err
	}
	b.mu.Lock()
	b.conn = c
	b.pending = map[string]chan message{}
	b.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- b.reader(c) }()
	var nodes []*node
	if err := b.call("start_listening", map[string]any{}, &nodes); err != nil {
		c.Close()
		<-done
		return err
	}
	b.mu.Lock()
	b.nodes = map[int64]*node{}
	for _, n := range nodes {
		b.nodes[n.ID] = n
	}
	b.mu.Unlock()
	b.setStatus("connected")
	log.Printf("matter %s: connected, %d nodes", b.URL, len(nodes))
	b.publish()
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
		var msg message
		if json.Unmarshal(m, &msg) != nil {
			continue
		}
		if msg.Event != "" {
			b.event(msg.Event, msg.Data)
			continue
		}
		b.mu.Lock()
		ch := b.pending[msg.MessageID]
		delete(b.pending, msg.MessageID)
		b.mu.Unlock()
		if ch != nil {
			ch <- msg
		}
	}
}

func (b *Bridge) call(command string, args map[string]any, out any) error {
	id := strconv.FormatInt(b.next.Add(1), 10)
	ch := make(chan message, 1)
	b.mu.Lock()
	c := b.conn
	if c == nil || b.pending == nil {
		b.mu.Unlock()
		return fmt.Errorf("matter server is offline")
	}
	b.pending[id] = ch
	b.mu.Unlock()
	data, _ := json.Marshal(map[string]any{"message_id": id, "command": command, "args": args})
	if err := c.WriteText(data); err != nil {
		return err
	}
	timeout := 30 * time.Second
	if command == "commission_with_code" {
		timeout = 5 * time.Minute
	}
	select {
	case r, ok := <-ch:
		if !ok {
			return fmt.Errorf("matter server went away")
		}
		if r.ErrorCode != nil {
			return fmt.Errorf("%s: error %d %s", command, *r.ErrorCode, r.Details)
		}
		if out != nil && len(r.Result) > 0 {
			return json.Unmarshal(r.Result, out)
		}
		return nil
	case <-time.After(timeout):
		b.mu.Lock()
		delete(b.pending, id)
		b.mu.Unlock()
		return fmt.Errorf("%s: matter server did not answer", command)
	}
}

func (b *Bridge) event(kind string, data json.RawMessage) {
	switch kind {
	case "node_added", "node_updated":
		var n node
		if json.Unmarshal(data, &n) != nil {
			return
		}
		b.mu.Lock()
		if b.nodes != nil {
			b.nodes[n.ID] = &n
		}
		b.mu.Unlock()
	case "node_removed":
		var id int64
		if json.Unmarshal(data, &id) != nil {
			return
		}
		b.mu.Lock()
		delete(b.nodes, id)
		b.mu.Unlock()
	case "attribute_updated":
		var update []json.RawMessage
		if json.Unmarshal(data, &update) != nil || len(update) != 3 {
			return
		}
		var id int64
		var path string
		var value any
		json.Unmarshal(update[0], &id)
		json.Unmarshal(update[1], &path)
		json.Unmarshal(update[2], &value)
		b.mu.Lock()
		if n, ok := b.nodes[id]; ok {
			if n.Attributes == nil {
				n.Attributes = map[string]any{}
			}
			n.Attributes[path] = value
		}
		b.mu.Unlock()
	case "node_event":
		var ev struct {
			Node     int64 `json:"node_id"`
			Endpoint int   `json:"endpoint_id"`
			Cluster  int   `json:"cluster_id"`
			Event    int   `json:"event_id"`
		}
		if json.Unmarshal(data, &ev) != nil {
			return
		}
		if ev.Cluster == clusterSwitch && ev.Event == 1 && b.isDoorbell(ev.Node, ev.Endpoint) {
			log.Printf("matter %s: doorbell on node %d rang", b.URL, ev.Node)
			b.sink.Ring("", "", "")
		}
		return
	case "node_available", "node_unavailable":
		var id int64
		if json.Unmarshal(data, &id) != nil {
			return
		}
		b.mu.Lock()
		if n, ok := b.nodes[id]; ok {
			n.Available = kind == "node_available"
		}
		b.mu.Unlock()
	default:
		return
	}
	b.publish()
}

func (b *Bridge) isDoorbell(id int64, ep int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, ok := b.nodes[id]
	if !ok {
		return false
	}
	for _, t := range types(n, ep) {
		if t == typeDoorbell {
			return true
		}
	}
	label := strings.ToLower(label(n))
	return strings.Contains(label, "doorbell") || strings.Contains(label, "citofono") || strings.Contains(label, "campanello")
}

func attr(n *node, ep, cluster, id int) (any, bool) {
	v, ok := n.Attributes[fmt.Sprintf("%d/%d/%d", ep, cluster, id)]
	return v, ok && v != nil
}

func num(v any) (float64, bool) {
	f, ok := v.(float64)
	return f, ok
}

func label(n *node) string {
	for _, id := range []int{5, 3} {
		if v, ok := attr(n, 0, clusterBasic, id); ok {
			if s, _ := v.(string); s != "" {
				return s
			}
		}
	}
	return fmt.Sprintf("Matter device %d", n.ID)
}

func endpoints(n *node) []int {
	seen := map[int]bool{}
	for path := range n.Attributes {
		ep, _, _ := strings.Cut(path, "/")
		if v, err := strconv.Atoi(ep); err == nil && v != 0 {
			seen[v] = true
		}
	}
	out := make([]int, 0, len(seen))
	for ep := range seen {
		out = append(out, ep)
	}
	sort.Ints(out)
	return out
}

func types(n *node, ep int) []int {
	v, ok := attr(n, ep, clusterDescriptor, 0)
	if !ok {
		return nil
	}
	list, _ := v.([]any)
	var out []int
	for _, item := range list {
		m, _ := item.(map[string]any)
		for _, key := range []string{"0", "deviceType", "device_type"} {
			if t, ok := num(m[key]); ok {
				out = append(out, int(t))
				break
			}
		}
	}
	return out
}

func kindFor(n *node, ep int) home.Kind {
	for _, t := range types(n, ep) {
		switch t {
		case typeOnOffLight, typeDimmableLight, typeColorLight, typeExtendedLight:
			return home.Light
		case typeOnOffPlug, typeDimmablePlug:
			return home.Plug
		case typeDoorLock:
			return home.Lock
		case typeCovering:
			return home.Cover
		case typeThermostat:
			return home.Thermostat
		case typeTemperature:
			return home.Sensor
		case typeSpeaker:
			return home.Speaker
		}
	}
	if _, ok := attr(n, ep, clusterOnOff, 0); ok {
		return home.Plug
	}
	return ""
}

func localID(node int64, ep int) string {
	return fmt.Sprintf("%d-%d", node, ep)
}

func parseID(id string) (int64, int, error) {
	a, c, ok := strings.Cut(id, "-")
	if !ok {
		return 0, 0, home.ErrUnknown
	}
	n, err := strconv.ParseInt(a, 10, 64)
	if err != nil {
		return 0, 0, home.ErrUnknown
	}
	ep, err := strconv.Atoi(c)
	if err != nil {
		return 0, 0, home.ErrUnknown
	}
	return n, ep, nil
}

func (b *Bridge) publish() {
	b.mu.Lock()
	var snap home.Snapshot
	roomSeen := map[string]bool{}
	ids := make([]int64, 0, len(b.nodes))
	for id := range b.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n := b.nodes[id]
		eps := endpoints(n)
		count := 0
		for _, ep := range eps {
			if kindFor(n, ep) != "" {
				count++
			}
		}
		for _, ep := range eps {
			k := kindFor(n, ep)
			if k == "" {
				continue
			}
			lid := localID(n.ID, ep)
			name := label(n)
			if count > 1 {
				name = fmt.Sprintf("%s %d", name, ep)
			}
			room := b.rooms[lid]
			if room != "" && !roomSeen[room] {
				roomSeen[room] = true
				snap.Rooms = append(snap.Rooms, home.Room{ID: room, Name: room})
			}
			snap.Devices = append(snap.Devices, home.Device{ID: lid, Name: name, Room: room, Kind: k, Attrs: values(n, ep, k)})
		}
	}
	b.mu.Unlock()
	if b.sink != nil {
		b.sink.Update("", snap)
	}
}

func values(n *node, ep int, k home.Kind) map[string]any {
	a := map[string]any{"reachable": n.Available}
	if v, ok := attr(n, ep, clusterOnOff, 0); ok {
		on, _ := v.(bool)
		a["on"] = on
	}
	if v, ok := attr(n, ep, clusterLevel, 0); ok {
		if f, ok := num(v); ok {
			a["level"] = f / 254
		}
	}
	switch k {
	case home.Lock:
		if v, ok := attr(n, ep, clusterDoorLock, 0); ok {
			f, _ := num(v)
			a["on"] = f == 1
		}
	case home.Cover:
		if v, ok := attr(n, ep, clusterCovering, 14); ok {
			if f, ok := num(v); ok {
				a["level"] = 1 - f/10000
				a["on"] = f < 10000
			}
		}
	case home.Thermostat:
		if v, ok := attr(n, ep, clusterThermostat, 0); ok {
			if f, ok := num(v); ok {
				a["temperature"] = f / 100
			}
		}
		if v, ok := attr(n, ep, clusterThermostat, 18); ok {
			if f, ok := num(v); ok {
				a["target"] = f / 100
			}
		}
		a["on"] = true
	case home.Sensor:
		if v, ok := attr(n, ep, clusterTemperature, 0); ok {
			if f, ok := num(v); ok {
				a["temperature"] = f / 100
			}
		}
	}
	for _, e := range endpoints(n) {
		if v, ok := attr(n, e, clusterHumidity, 0); ok {
			if f, ok := num(v); ok && (k == home.Sensor || k == home.Thermostat) {
				a["humidity"] = f / 100
			}
		}
	}
	return a
}

func (b *Bridge) command(node int64, ep, cluster int, name string, payload map[string]any, timed bool) error {
	args := map[string]any{"node_id": node, "endpoint_id": ep, "cluster_id": cluster, "command_name": name, "payload": payload}
	if timed {
		args["timed_request_timeout_ms"] = 10000
	}
	return b.call("device_command", args, nil)
}

func (b *Bridge) Set(id string, attrs map[string]any) error {
	node, ep, err := parseID(id)
	if err != nil {
		return err
	}
	b.mu.Lock()
	n, ok := b.nodes[node]
	b.mu.Unlock()
	if !ok {
		return home.ErrUnknown
	}
	k := kindFor(n, ep)
	if room, ok := attrs["room"].(string); ok {
		b.mu.Lock()
		if room == "" {
			delete(b.rooms, id)
		} else {
			b.rooms[id] = room
		}
		data, _ := json.Marshal(b.rooms)
		b.mu.Unlock()
		os.MkdirAll(filepath.Dir(b.State), 0o755)
		os.WriteFile(b.State, data, 0o644)
		b.publish()
	}
	if t, ok := attrs["target"].(float64); ok && k == home.Thermostat {
		path := fmt.Sprintf("%d/%d/18", ep, clusterThermostat)
		if err := b.call("write_attribute", map[string]any{"node_id": node, "attribute_path": path, "value": int(t * 100)}, nil); err != nil {
			return err
		}
	}
	if l, ok := attrs["level"].(float64); ok {
		switch k {
		case home.Cover:
			return b.command(node, ep, clusterCovering, "GoToLiftPercentage", map[string]any{"liftPercent100thsValue": int((1 - l) * 10000)}, false)
		default:
			return b.command(node, ep, clusterLevel, "MoveToLevelWithOnOff", map[string]any{"level": int(l * 254), "transitionTime": 0, "optionsMask": 0, "optionsOverride": 0}, false)
		}
	}
	if on, ok := attrs["on"].(bool); ok {
		switch k {
		case home.Lock:
			if on {
				return b.command(node, ep, clusterDoorLock, "LockDoor", map[string]any{}, true)
			}
			return b.command(node, ep, clusterDoorLock, "UnlockDoor", map[string]any{}, true)
		case home.Cover:
			if on {
				return b.command(node, ep, clusterCovering, "UpOrOpen", map[string]any{}, false)
			}
			return b.command(node, ep, clusterCovering, "DownOrClose", map[string]any{}, false)
		default:
			if on {
				return b.command(node, ep, clusterOnOff, "On", map[string]any{}, false)
			}
			return b.command(node, ep, clusterOnOff, "Off", map[string]any{}, false)
		}
	}
	return nil
}

func (b *Bridge) Scene(string) error {
	return home.ErrUnknown
}

func (b *Bridge) Commission(code string) error {
	return b.call("commission_with_code", map[string]any{"code": code, "network_only": true}, nil)
}
