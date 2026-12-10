package kine

import (
	"testing"

	"github.com/k3s-io/kine/pkg/adapter"
	"github.com/urfave/cli/v2"
)

func TestKineAdapterRegistered(t *testing.T) {
	a, ok := adapter.Get("kine")
	if !ok {
		t.Fatal("expected kine adapter to be registered")
	}
	if a.Name() != "kine" {
		t.Fatalf("unexpected adapter name %q", a.Name())
	}
	app := a.CLI()
	if app.Name != "hanzo-ha" {
		t.Fatalf("expected app.Name=hanzo-ha, got %q", app.Name)
	}

	var foundAdapter, foundListenHA bool
	for _, f := range app.Flags {
		switch fl := f.(type) {
		case *cli.StringFlag:
			if fl.Name == "adapter" && fl.Value == "kine" {
				foundAdapter = true
			}
			if fl.Name == "listen-address" {
				for _, e := range fl.EnvVars {
					if e == "HANZO_HA_LISTEN_ADDRESS" {
						foundListenHA = true
					}
				}
			}
		}
	}
	if !foundAdapter {
		t.Fatal("missing --adapter flag with default kine")
	}
	if !foundListenHA {
		t.Fatal("missing HANZO_HA_LISTEN_ADDRESS env var alias")
	}
}
