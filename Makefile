DAEMON := sinty-homed
PREFIX ?= /usr

.PHONY: all build release test vet install clean

all: build

build:
	go build -o $(DAEMON) ./cmd/sinty-homed

release:
	go build -trimpath -ldflags "-s -w" -o $(DAEMON) ./cmd/sinty-homed

test:
	go test ./...

vet:
	go vet ./...

install: release
	install -Dm755 $(DAEMON) $(DESTDIR)$(PREFIX)/libexec/$(DAEMON)
	install -Dm644 packaging/dev.sinty.Home1.conf $(DESTDIR)$(PREFIX)/share/dbus-1/system.d/dev.sinty.Home1.conf
	install -Dm644 packaging/dev.sinty.Home1.service $(DESTDIR)$(PREFIX)/share/dbus-1/system-services/dev.sinty.Home1.service
	install -Dm644 packaging/dev.sinty.Home1.policy $(DESTDIR)$(PREFIX)/share/polkit-1/actions/dev.sinty.Home1.policy
	install -Dm644 packaging/sinty-homed.service $(DESTDIR)$(PREFIX)/lib/systemd/system/sinty-homed.service

clean:
	rm -f $(DAEMON)
