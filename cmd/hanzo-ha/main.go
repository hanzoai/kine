package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/k3s-io/kine/pkg/adapter"
	_ "github.com/k3s-io/kine/pkg/adapter/kine"
	"github.com/sirupsen/logrus"
)

const defaultAdapter = "kine"

func resolveAdapterName(args []string) string {
	for i := 1; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "--adapter=") {
			return strings.TrimPrefix(arg, "--adapter=")
		}
		if strings.HasPrefix(arg, "-adapter=") {
			return strings.TrimPrefix(arg, "-adapter=")
		}
		if (arg == "--adapter" || arg == "-adapter") && i+1 < len(args) {
			return args[i+1]
		}
	}
	if env := strings.TrimSpace(os.Getenv("HANZO_HA_ADAPTER")); env != "" {
		return env
	}
	return defaultAdapter
}

func run(args []string) error {
	name := resolveAdapterName(args)
	adp, ok := adapter.Get(name)
	if !ok {
		return fmt.Errorf("hanzo-ha: unknown adapter %q (available: %s)", name, strings.Join(adapter.Names(), ", "))
	}
	return adp.CLI().Run(args)
}

func main() {
	if err := run(os.Args); err != nil {
		if !errors.Is(err, context.Canceled) {
			logrus.Fatal(err)
		}
	}
}
