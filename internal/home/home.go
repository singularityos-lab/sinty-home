package home

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

type Kind string

const (
	Light      Kind = "light"
	Plug       Kind = "plug"
	Thermostat Kind = "thermostat"
	Lock       Kind = "lock"
	Camera     Kind = "camera"
	Cover      Kind = "cover"
	Sensor     Kind = "sensor"
	Speaker    Kind = "speaker"
)

type Room struct {
	ID   string
	Name string
}

type Device struct {
	ID    string
	Name  string
	Room  string
	Kind  Kind
	Attrs map[string]any
}

type Scene struct {
	ID   string
	Name string
	Icon string
}

type Snapshot struct {
	Rooms   []Room
	Devices []Device
	Scenes  []Scene
}

type Sink interface {
	Update(bridge string, s Snapshot)
	Ring(bridge, camera, snapshot string)
	Touch()
}

type Backend interface {
	Run(ctx context.Context, sink Sink)
	Set(device string, attrs map[string]any) error
	Scene(id string) error
	Status() string
}

type Commissioner interface {
	Commission(code string) error
}

var ErrUnknown = errors.New("unknown device")

type Hub struct {
	mu       sync.Mutex
	backends map[string]Backend
	cancel   map[string]context.CancelFunc
	state    map[string]Snapshot
	changed  chan struct{}
	OnChange func()
	OnRing   func(camera, snapshot string)
}

func NewHub() *Hub {
	h := &Hub{
		backends: map[string]Backend{},
		cancel:   map[string]context.CancelFunc{},
		state:    map[string]Snapshot{},
		changed:  make(chan struct{}, 1),
	}
	go h.notify()
	return h
}

func (h *Hub) notify() {
	for range h.changed {
		time.Sleep(150 * time.Millisecond)
		if h.OnChange != nil {
			h.OnChange()
		}
	}
}

func (h *Hub) poke() {
	select {
	case h.changed <- struct{}{}:
	default:
	}
}

func (h *Hub) Attach(id string, b Backend) {
	ctx, cancel := context.WithCancel(context.Background())
	h.mu.Lock()
	h.backends[id] = b
	h.cancel[id] = cancel
	h.mu.Unlock()
	go b.Run(ctx, bridgeSink{h, id})
}

func (h *Hub) Detach(id string) {
	h.mu.Lock()
	if c, ok := h.cancel[id]; ok {
		c()
	}
	delete(h.backends, id)
	delete(h.cancel, id)
	delete(h.state, id)
	h.mu.Unlock()
	h.poke()
}

func (h *Hub) Backend(id string) (Backend, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	b, ok := h.backends[id]
	return b, ok
}

func (h *Hub) Status(id string) string {
	if b, ok := h.Backend(id); ok {
		return b.Status()
	}
	return ""
}

type bridgeSink struct {
	h  *Hub
	id string
}

func (s bridgeSink) Update(_ string, snap Snapshot) {
	s.h.mu.Lock()
	if _, ok := s.h.backends[s.id]; ok {
		s.h.state[s.id] = snap
	}
	s.h.mu.Unlock()
	s.h.poke()
}

func (s bridgeSink) Touch() {
	s.h.poke()
}

func (s bridgeSink) Ring(_ string, camera, snapshot string) {
	if s.h.OnRing == nil {
		return
	}
	id := ""
	if camera != "" {
		id = s.id + ":" + camera
	}
	s.h.OnRing(id, snapshot)
}

func (h *Hub) State() Snapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := make([]string, 0, len(h.state))
	for id := range h.state {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out Snapshot
	rooms := map[string]bool{}
	for _, bid := range ids {
		s := h.state[bid]
		names := map[string]string{}
		for _, r := range s.Rooms {
			rid := Slug(r.Name)
			names[r.ID] = rid
			if !rooms[rid] {
				rooms[rid] = true
				out.Rooms = append(out.Rooms, Room{ID: rid, Name: r.Name})
			}
		}
		for _, d := range s.Devices {
			d.ID = bid + ":" + d.ID
			d.Room = names[d.Room]
			out.Devices = append(out.Devices, d)
		}
		for _, sc := range s.Scenes {
			sc.ID = bid + ":" + sc.ID
			out.Scenes = append(out.Scenes, sc)
		}
	}
	return out
}

func (h *Hub) Find(id string) (Device, bool) {
	for _, d := range h.State().Devices {
		if d.ID == id {
			return d, true
		}
	}
	return Device{}, false
}

func split(id string) (string, string, bool) {
	return strings.Cut(id, ":")
}

func (h *Hub) Set(id string, attrs map[string]any) error {
	bid, local, ok := split(id)
	b, found := h.Backend(bid)
	if !ok || !found {
		return ErrUnknown
	}
	return b.Set(local, attrs)
}

func (h *Hub) Activate(id string) error {
	bid, local, ok := split(id)
	b, found := h.Backend(bid)
	if !ok || !found {
		return ErrUnknown
	}
	return b.Scene(local)
}

func Slug(name string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(name) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			dash = false
		} else if !dash && b.Len() > 0 {
			b.WriteByte('-')
			dash = true
		}
	}
	return strings.TrimSuffix(b.String(), "-")
}
