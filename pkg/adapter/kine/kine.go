package kine

import (
	"fmt"
	"strings"

	"github.com/k3s-io/kine/pkg/adapter"
	"github.com/k3s-io/kine/pkg/app"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v2"
)

const Name = "kine"

func init() {
	adapter.Register(New())
}

// Kine adapts Hanzo HA Quasar+ZAP consensus storage to the etcd v3 / kine protocol.
type Kine struct{}

func New() *Kine { return &Kine{} }

func (k *Kine) Name() string { return Name }

func (k *Kine) Description() string {
	return "Kubernetes / etcd v3 storage adapter over Hanzo HA Quasar+ZAP consensus"
}

// CLI returns the urfave/cli App configured for hanzo-ha running the kine adapter.
func (k *Kine) CLI() *cli.App {
	a := app.New()
	a.Name = "hanzo-ha"
	a.Usage = "Hanzo HA Quasar+ZAP consensus daemon with pluggable adapters (default: kine)"

	// Prepend HANZO_HA_* aliases ahead of legacy KINE_* env vars.
	for _, f := range a.Flags {
		addHanzoHAEnv(f)
	}

	a.Flags = append([]cli.Flag{
		&cli.StringFlag{
			Name:    "adapter",
			Usage:   fmt.Sprintf("Protocol adapter to serve (%s).", strings.Join(adapter.Names(), ", ")),
			Value:   Name,
			EnvVars: []string{"HANZO_HA_ADAPTER"},
		},
	}, a.Flags...)

	origAction := a.Action
	a.Action = func(c *cli.Context) error {
		logrus.Infof("hanzo-ha: starting adapter=%s listen=%s metrics=%s",
			c.String("adapter"), c.String("listen-address"), c.String("metrics-bind-address"))
		return origAction(c)
	}
	return a
}

func addHanzoHAEnv(f cli.Flag) {
	prepend := func(envs []string) []string {
		var extra []string
		for _, e := range envs {
			if strings.HasPrefix(e, "KINE_") {
				ha := "HANZO_HA_" + strings.TrimPrefix(e, "KINE_")
				extra = append(extra, ha)
			}
		}
		if len(extra) == 0 {
			return envs
		}
		return append(extra, envs...)
	}
	switch fl := f.(type) {
	case *cli.StringFlag:
		fl.EnvVars = prepend(fl.EnvVars)
	case *cli.BoolFlag:
		fl.EnvVars = prepend(fl.EnvVars)
	case *cli.IntFlag:
		fl.EnvVars = prepend(fl.EnvVars)
	case *cli.Int64Flag:
		fl.EnvVars = prepend(fl.EnvVars)
	case *cli.DurationFlag:
		fl.EnvVars = prepend(fl.EnvVars)
	}
}
