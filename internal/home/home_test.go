package home

import (
	"context"
	"testing"
)

type fake struct {
	snap Snapshot
	set  map[string]map[string]any
}

func (f *fake) Run(ctx context.Context, sink Sink) { sink.Update("", f.snap) }
func (f *fake) Set(id string, a map[string]any) error {
	f.set[id] = a
	return nil
}
func (f *fake) Scene(string) error { return nil }
func (f *fake) Status() string     { return "connected" }

func TestRoomsMergeAcrossBridges(t *testing.T) {
	h := NewHub()
	a := &fake{snap: Snapshot{Rooms: []Room{{ID: "area_1", Name: "Living room"}}, Devices: []Device{{ID: "light.sofa", Room: "area_1", Kind: Light}}}, set: map[string]map[string]any{}}
	b := &fake{snap: Snapshot{Rooms: []Room{{ID: "Living Room", Name: "Living Room"}}, Devices: []Device{{ID: "4-1", Room: "Living Room", Kind: Light}}}, set: map[string]map[string]any{}}
	h.backends["ha"] = a
	h.backends["mt"] = b
	a.Run(context.Background(), bridgeSink{h, "ha"})
	b.Run(context.Background(), bridgeSink{h, "mt"})
	s := h.State()
	if len(s.Rooms) != 1 || s.Rooms[0].ID != "living-room" {
		t.Fatalf("rooms %+v", s.Rooms)
	}
	for _, d := range s.Devices {
		if d.Room != "living-room" {
			t.Fatalf("device %s in %q", d.ID, d.Room)
		}
	}
	if err := h.Set("mt:4-1", map[string]any{"on": true}); err != nil {
		t.Fatal(err)
	}
	if b.set["4-1"]["on"] != true {
		t.Fatalf("set did not reach the bridge: %+v", b.set)
	}
	if err := h.Set("nope:1", nil); err != ErrUnknown {
		t.Fatalf("unknown bridge: %v", err)
	}
}

func TestSlug(t *testing.T) {
	for in, want := range map[string]string{"Living room": "living-room", "Cucina": "cucina", "  Camera da letto ": "camera-da-letto", "Bagno 2": "bagno-2"} {
		if got := Slug(in); got != want {
			t.Errorf("Slug(%q) = %q, want %q", in, got, want)
		}
	}
}
