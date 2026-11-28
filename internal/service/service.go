package service

import (
	"errors"
	"fmt"
	"log"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/godbus/dbus/v5"
	"github.com/godbus/dbus/v5/introspect"

	"github.com/singularityos-lab/sinty-home/internal/hass"
	"github.com/singularityos-lab/sinty-home/internal/home"
	"github.com/singularityos-lab/sinty-home/internal/matter"
)

const (
	BusName    = "dev.sinty.Home1"
	ObjectPath = dbus.ObjectPath("/dev/sinty/Home1")
	Iface      = "dev.sinty.Home1"
	polkitName = "org.freedesktop.PolicyKit1"
	actionEdit = "dev.sinty.Home1.manage"
)

const intro = `<interface name="dev.sinty.Home1">
  <method name="GetState">
    <arg direction="out" type="a(ss)"/>
    <arg direction="out" type="a(ssssa{sv})"/>
    <arg direction="out" type="a(sss)"/>
  </method>
  <method name="SetDevice">
    <arg direction="in" type="s" name="id"/>
    <arg direction="in" type="a{sv}" name="attrs"/>
  </method>
  <method name="ActivateScene">
    <arg direction="in" type="s" name="id"/>
  </method>
  <method name="ListBridges">
    <arg direction="out" type="a(ssss)"/>
  </method>
  <method name="AddBridge">
    <arg direction="in" type="s" name="kind"/>
    <arg direction="in" type="s" name="url"/>
    <arg direction="in" type="s" name="token"/>
    <arg direction="out" type="s" name="id"/>
  </method>
  <method name="RemoveBridge">
    <arg direction="in" type="s" name="id"/>
  </method>
  <method name="Commission">
    <arg direction="in" type="s" name="bridge"/>
    <arg direction="in" type="s" name="code"/>
  </method>
  <signal name="Changed"/>
  <signal name="Doorbell">
    <arg type="s" name="camera"/>
    <arg type="s" name="snapshot"/>
  </signal>
</interface>`

var errDenied = errors.New("only an administrator can change the home bridges")

type Service struct {
	conn      *dbus.Conn
	hub       *home.Hub
	cfg       *Config
	state     string
	snapshots string
	mu        sync.Mutex
	isAdmin   func(uint32) bool
}

func New(conn *dbus.Conn, cfg *Config, state, snapshots string) *Service {
	s := &Service{conn: conn, hub: home.NewHub(), cfg: cfg, state: state, snapshots: snapshots, isAdmin: adminGroups}
	s.hub.OnChange = func() { conn.Emit(ObjectPath, Iface+".Changed") }
	s.hub.OnRing = func(camera, snapshot string) {
		if camera == "" {
			for _, d := range s.hub.State().Devices {
				if d.Kind == home.Camera {
					camera = d.ID
					if p, ok := d.Attrs["snapshot"].(string); ok && snapshot == "" {
						snapshot = p
					}
					break
				}
			}
		}
		log.Printf("doorbell: camera %q snapshot %q", camera, snapshot)
		conn.Emit(ObjectPath, Iface+".Doorbell", camera, snapshot)
	}
	for _, b := range cfg.Bridges {
		s.attach(b)
	}
	return s
}

func (s *Service) attach(b Bridge) {
	switch b.Kind {
	case "homeassistant":
		s.hub.Attach(b.ID, hass.New(b.URL, b.Token, s.snapshots))
	case "matter":
		s.hub.Attach(b.ID, matter.New(b.URL, filepath.Join(s.state, b.ID+"-rooms.json")))
	default:
		log.Printf("bridge %s: unknown kind %q", b.ID, b.Kind)
	}
}

func (s *Service) Export() error {
	if err := s.conn.Export(s, ObjectPath, Iface); err != nil {
		return err
	}
	node := `<node>` + intro + introspect.IntrospectDataString + `</node>`
	return s.conn.Export(introspect.Introspectable(node), ObjectPath, "org.freedesktop.DBus.Introspectable")
}

type room struct {
	ID, Name string
}

type device struct {
	ID, Name, Room, Kind string
	Attrs                map[string]dbus.Variant
}

type scene struct {
	ID, Name, Icon string
}

func (s *Service) GetState() ([]room, []device, []scene, *dbus.Error) {
	st := s.hub.State()
	rooms := []room{}
	devices := []device{}
	scenes := []scene{}
	for _, r := range st.Rooms {
		rooms = append(rooms, room{r.ID, r.Name})
	}
	for _, d := range st.Devices {
		attrs := map[string]dbus.Variant{}
		for k, v := range d.Attrs {
			attrs[k] = dbus.MakeVariant(v)
		}
		devices = append(devices, device{d.ID, d.Name, d.Room, string(d.Kind), attrs})
	}
	for _, sc := range st.Scenes {
		scenes = append(scenes, scene{sc.ID, sc.Name, sc.Icon})
	}
	return rooms, devices, scenes, nil
}

func failed(err error) *dbus.Error {
	if errors.Is(err, home.ErrUnknown) {
		return dbus.NewError("dev.sinty.Home1.Error.UnknownDevice", []any{err.Error()})
	}
	return dbus.NewError("dev.sinty.Home1.Error.Failed", []any{err.Error()})
}

func (s *Service) SetDevice(id string, attrs map[string]dbus.Variant) *dbus.Error {
	plain := map[string]any{}
	for k, v := range attrs {
		switch x := v.Value().(type) {
		case int32:
			plain[k] = float64(x)
		case int64:
			plain[k] = float64(x)
		case uint32:
			plain[k] = float64(x)
		default:
			plain[k] = x
		}
	}
	if err := s.hub.Set(id, plain); err != nil {
		log.Printf("set %s: %v", id, err)
		return failed(err)
	}
	return nil
}

func (s *Service) ActivateScene(id string) *dbus.Error {
	if err := s.hub.Activate(id); err != nil {
		log.Printf("scene %s: %v", id, err)
		return failed(err)
	}
	return nil
}

type bridgeInfo struct {
	ID, Kind, URL, Status string
}

func (s *Service) ListBridges() ([]bridgeInfo, *dbus.Error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []bridgeInfo{}
	for _, b := range s.cfg.Bridges {
		out = append(out, bridgeInfo{b.ID, b.Kind, b.URL, s.hub.Status(b.ID)})
	}
	return out, nil
}

func (s *Service) AddBridge(sender dbus.Sender, kind, url, token string) (string, *dbus.Error) {
	if err := s.authorize(sender); err != nil {
		return "", err
	}
	kind = strings.ToLower(strings.TrimSpace(kind))
	url = strings.TrimSpace(url)
	switch kind {
	case "homeassistant":
		if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
			return "", failed(fmt.Errorf("a Home Assistant address starts with http:// or https://"))
		}
		if token == "" {
			return "", failed(fmt.Errorf("Home Assistant needs a long-lived access token"))
		}
	case "matter":
		if url == "" {
			url = "ws://127.0.0.1:5580/ws"
		}
		if !strings.HasPrefix(url, "ws://") && !strings.HasPrefix(url, "wss://") {
			return "", failed(fmt.Errorf("a Matter server address starts with ws:// or wss://"))
		}
	default:
		return "", failed(fmt.Errorf("unknown bridge kind %q", kind))
	}
	s.mu.Lock()
	n := 1
	for {
		id := kind[:2] + strconv.Itoa(n)
		taken := false
		for _, b := range s.cfg.Bridges {
			if b.ID == id {
				taken = true
			}
		}
		if !taken {
			break
		}
		n++
	}
	b := Bridge{ID: kind[:2] + strconv.Itoa(n), Kind: kind, URL: url, Token: token}
	s.cfg.Bridges = append(s.cfg.Bridges, b)
	err := s.cfg.Save()
	s.mu.Unlock()
	if err != nil {
		return "", failed(err)
	}
	s.attach(b)
	log.Printf("bridge %s added: %s %s", b.ID, b.Kind, b.URL)
	return b.ID, nil
}

func (s *Service) RemoveBridge(sender dbus.Sender, id string) *dbus.Error {
	if err := s.authorize(sender); err != nil {
		return err
	}
	s.mu.Lock()
	kept := s.cfg.Bridges[:0]
	found := false
	for _, b := range s.cfg.Bridges {
		if b.ID == id {
			found = true
			continue
		}
		kept = append(kept, b)
	}
	s.cfg.Bridges = kept
	err := s.cfg.Save()
	s.mu.Unlock()
	if !found {
		return failed(home.ErrUnknown)
	}
	if err != nil {
		return failed(err)
	}
	s.hub.Detach(id)
	return nil
}

func (s *Service) Commission(sender dbus.Sender, bridge, code string) *dbus.Error {
	if err := s.authorize(sender); err != nil {
		return err
	}
	b, ok := s.hub.Backend(bridge)
	if !ok {
		return failed(home.ErrUnknown)
	}
	c, ok := b.(home.Commissioner)
	if !ok {
		return failed(fmt.Errorf("bridge %s cannot add devices", bridge))
	}
	if err := c.Commission(strings.TrimSpace(code)); err != nil {
		log.Printf("commission on %s: %v", bridge, err)
		return failed(err)
	}
	return nil
}

func (s *Service) authorize(sender dbus.Sender) *dbus.Error {
	var uid uint32
	if err := s.conn.BusObject().Call("org.freedesktop.DBus.GetConnectionUnixUser", 0, string(sender)).Store(&uid); err != nil {
		return failed(err)
	}
	if uid == 0 {
		return nil
	}
	var owned bool
	if s.conn.BusObject().Call("org.freedesktop.DBus.NameHasOwner", 0, polkitName).Store(&owned) == nil && owned {
		subject := struct {
			Kind    string
			Details map[string]dbus.Variant
		}{"system-bus-name", map[string]dbus.Variant{"name": dbus.MakeVariant(string(sender))}}
		var res struct {
			Authorized bool
			Challenge  bool
			Details    map[string]string
		}
		obj := s.conn.Object(polkitName, "/org/freedesktop/PolicyKit1/Authority")
		if obj.Call("org.freedesktop.PolicyKit1.Authority.CheckAuthorization", 0, subject, actionEdit, map[string]string{}, uint32(1), "").Store(&res) == nil {
			if res.Authorized {
				return nil
			}
			return dbus.NewError("org.freedesktop.DBus.Error.AccessDenied", []any{errDenied.Error()})
		}
	}
	if s.isAdmin(uid) {
		return nil
	}
	return dbus.NewError("org.freedesktop.DBus.Error.AccessDenied", []any{errDenied.Error()})
}

func adminGroups(uid uint32) bool {
	u, err := user.LookupId(strconv.FormatUint(uint64(uid), 10))
	if err != nil {
		return false
	}
	ids, err := u.GroupIds()
	if err != nil {
		return false
	}
	for _, id := range ids {
		g, err := user.LookupGroupId(id)
		if err != nil {
			continue
		}
		switch g.Name {
		case "wheel", "sudo", "admin":
			return true
		}
	}
	return false
}
