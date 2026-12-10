package kine

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func TestStartStopEmbeddedQuasar(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	dir := t.TempDir()
	dsn := fmt.Sprintf("quasar://%s?node-id=embed-test", dir)
	h, err := StartEmbedded(addr, "0", dsn)
	if err != nil {
		t.Fatalf("StartEmbedded failed: %v", err)
	}
	defer h.Stop()

	if !h.Running() {
		t.Fatal("expected Running() == true")
	}

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("failed to dial embedded kine adapter on %s: %v", addr, err)
	}
	_ = conn.Close()

	h.Stop()
	if h.Running() {
		t.Fatal("expected Running() == false after Stop()")
	}
}
