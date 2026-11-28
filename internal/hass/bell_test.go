package hass

import "testing"

func TestRings(t *testing.T) {
	cases := []struct {
		id, name, old, next string
		want                bool
	}{
		{"binary_sensor.campanello", "Campanello", "off", "on", true},
		{"binary_sensor.front", "Front doorbell", "off", "on", true},
		{"input_boolean.citofono", "", "off", "on", true},
		{"binary_sensor.front_door", "Front door", "off", "on", false},
		{"binary_sensor.campanello", "Campanello", "on", "on", false},
		{"binary_sensor.campanello", "Campanello", "on", "off", false},
	}
	for _, c := range cases {
		old := &entity{ID: c.id, State: c.old, Attrs: map[string]any{"friendly_name": c.name}}
		next := &entity{ID: c.id, State: c.next, Attrs: map[string]any{"friendly_name": c.name}}
		if got := rings(old, next); got != c.want {
			t.Errorf("%s %s->%s: got %v", c.id, c.old, c.next, got)
		}
	}
}
