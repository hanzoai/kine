package adapter

import (
	"fmt"
	"sort"
	"sync"

	"github.com/urfave/cli/v2"
)

// Adapter exposes a protocol surface (e.g. kine etcd v3 API) over Hanzo HA.
type Adapter interface {
	Name() string
	Description() string
	CLI() *cli.App
}

var (
	mu       sync.RWMutex
	registry = map[string]Adapter{}
)

// Register registers a named adapter. Panics on empty name or duplicate.
func Register(a Adapter) {
	if a == nil || a.Name() == "" {
		panic("adapter: nil adapter or empty name")
	}
	mu.Lock()
	defer mu.Unlock()
	if _, exists := registry[a.Name()]; exists {
		panic(fmt.Sprintf("adapter: %q already registered", a.Name()))
	}
	registry[a.Name()] = a
}

// Get returns the registered adapter by name.
func Get(name string) (Adapter, bool) {
	mu.RLock()
	defer mu.RUnlock()
	a, ok := registry[name]
	return a, ok
}

// Names returns all registered adapter names in sorted order.
func Names() []string {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]string, 0, len(registry))
	for name := range registry {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
