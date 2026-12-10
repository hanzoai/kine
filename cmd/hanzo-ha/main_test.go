package main

import (
	"strings"
	"testing"
)

func TestResolveAdapterName(t *testing.T) {
	if got := resolveAdapterName([]string{"hanzo-ha"}); got != "kine" {
		t.Fatalf("default adapter = %q, want kine", got)
	}
	if got := resolveAdapterName([]string{"hanzo-ha", "--adapter=kine"}); got != "kine" {
		t.Fatalf("flag= adapter = %q, want kine", got)
	}
	if got := resolveAdapterName([]string{"hanzo-ha", "--adapter", "kine"}); got != "kine" {
		t.Fatalf("flag space adapter = %q, want kine", got)
	}
	t.Setenv("HANZO_HA_ADAPTER", "custom")
	if got := resolveAdapterName([]string{"hanzo-ha"}); got != "custom" {
		t.Fatalf("env adapter = %q, want custom", got)
	}
}

func TestUnknownAdapterRejected(t *testing.T) {
	err := run([]string{"hanzo-ha", "--adapter=nonexistent"})
	if err == nil || !strings.Contains(err.Error(), "unknown adapter") {
		t.Fatalf("expected unknown adapter error, got %v", err)
	}
}
