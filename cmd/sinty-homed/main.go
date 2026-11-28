package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/godbus/dbus/v5"

	"github.com/singularityos-lab/libsingularity/src/system/core/go/busname"

	"github.com/singularityos-lab/sinty-home/internal/service"
)

func connectBus() (*dbus.Conn, error) {
	if os.Getenv("DBUS_SYSTEM_BUS_ADDRESS") == "" {
		os.Setenv("DBUS_SYSTEM_BUS_ADDRESS", "unix:path=/run/dbus/system_bus_socket")
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		conn, err := dbus.ConnectSystemBus()
		if err == nil {
			return conn, nil
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func main() {
	log.SetFlags(0)
	log.SetPrefix("sinty-homed: ")
	state := flag.String("state", "/var/lib/sinty-home", "directory holding the bridges")
	run := flag.String("run", "/run/sinty-home", "directory for camera snapshots")
	flag.Parse()

	cfg, err := service.Load(filepath.Join(*state, "bridges.json"))
	if err != nil {
		log.Fatalf("bridges: %v", err)
	}
	conn, err := connectBus()
	if err != nil {
		log.Fatalf("system bus: %v", err)
	}
	defer conn.Close()
	os.MkdirAll(*run, 0o755)
	svc := service.New(conn, cfg, *state, *run)
	if err := svc.Export(); err != nil {
		log.Fatalf("export: %v", err)
	}
	if err := busname.Own(context.Background(), conn, service.BusName); err != nil {
		log.Fatalf("request name %s: %v", service.BusName, err)
	}
	log.Printf("serving %s with %d bridges", service.BusName, len(cfg.Bridges))
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
}
