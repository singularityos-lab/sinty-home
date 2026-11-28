# sinty-home

The home devices service of Sinty. `sinty-homed` owns `dev.sinty.Home1` on the system bus and gives the
Smart Home screen, the TV and the desktop one view of the lights, plugs, locks, covers, thermostats,
sensors, speakers and cameras of the house, wherever they live.

Devices come from bridges:

| Bridge | Talks to | Brings |
| --- | --- | --- |
| `homeassistant` | a Home Assistant instance, over its WebSocket API with a long-lived access token | every supported entity, its area, scenes, camera snapshots, doorbells |
| `matter` | a Matter controller server (`ws://host:5580/ws`, the server Home Assistant also uses) | commissioning with a pairing code, on/off, level, locks, covers, thermostats, sensors, doorbell buttons |

Rooms with the same name on different bridges are shown as one room.

## Build

```sh
go build ./...
go test ./...
make install DESTDIR=/path/to/root
```

## D-Bus interface

Object `/dev/sinty/Home1`, interface `dev.sinty.Home1`.

| Member | Signature | |
| --- | --- | --- |
| `GetState` | `() -> (a(ss) a(ssssa{sv}) a(sss))` | rooms (id, name), devices (id, name, room, kind, attributes), scenes (id, name, icon) |
| `SetDevice` | `(s a{sv})` | `on` (b), `level` (d, 0 to 1), `target` (d, degrees), `room` (s, Matter devices) |
| `ActivateScene` | `(s)` | |
| `ListBridges` | `() -> a(ssss)` | id, kind, address, status |
| `AddBridge` | `(sss) -> s` | kind, address, token; administrators only |
| `RemoveBridge` | `(s)` | administrators only |
| `Commission` | `(ss)` | bridge id and Matter pairing code; administrators only |
| `Changed` | signal | the state changed, call `GetState` again |
| `Doorbell` | signal `(ss)` | camera device id and the path of a fresh snapshot |

Device attributes: `on`, `level`, `temperature`, `target`, `humidity`, `snapshot`, `reachable`.

Bridges and their tokens are kept in `/var/lib/sinty-home/bridges.json`, readable by root only. Camera
snapshots are written to `/run/sinty-home`.

Administrators are root, members of `wheel`, `sudo` or `admin`, or whoever polkit authorizes for
`dev.sinty.Home1.manage`.

## License

GPL-3.0-only.
