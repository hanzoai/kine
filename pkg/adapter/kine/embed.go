package kine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/k3s-io/kine/pkg/endpoint"
	"github.com/k3s-io/kine/pkg/metrics"
	"github.com/sirupsen/logrus"
)

var registerMetricsOnce sync.Once

// Handle owns an in-process hanzo-ha kine adapter instance.
type Handle struct {
	cancel  context.CancelFunc
	wg      *sync.WaitGroup
	running atomic.Bool
	stopMu  sync.Mutex
	stopped bool
}

// StartEmbedded starts the kine etcd-v3 adapter over the configured endpoint
// (e.g. quasar://...) without installing OS signal handlers, so the hosting
// process (hanzod) retains full ownership of SIGINT/SIGTERM.
func StartEmbedded(listenAddr, metricsAddr, endpointDSN string) (*Handle, error) {
	if listenAddr == "" {
		listenAddr = "0.0.0.0:2379"
	}
	if endpointDSN == "" {
		return nil, fmt.Errorf("hanzo-ha: endpoint DSN is required")
	}

	registerMetricsOnce.Do(func() {
		metrics.RegisterCoreCollectors()
	})

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}
	cfg := endpoint.Config{
		Listener:             listenAddr,
		Endpoint:             endpointDSN,
		LogFormat:            "plain",
		WaitGroup:            wg,
		MetricsRegisterer:    metrics.Registry,
		EmulatedETCDVersion:  "3.6.11",
		CompactInterval:      0,
		CompactTimeout:       5 * time.Second,
		CompactMinRetain:     1000,
		CompactBatchSize:     1000,
	}

	logrus.Infof("hanzo-ha (embedded): starting adapter=kine listen=%s metrics=%s", listenAddr, metricsAddr)
	if _, err := endpoint.Listen(ctx, cfg); err != nil {
		cancel()
		return nil, err
	}

	if metricsAddr != "" && metricsAddr != "0" {
		mcfg := metrics.Config{ServerAddress: metricsAddr}
		go metrics.Serve(ctx, mcfg)
	}

	h := &Handle{cancel: cancel, wg: wg}
	h.running.Store(true)
	return h, nil
}

// Running reports whether the embedded adapter is currently active.
func (h *Handle) Running() bool {
	if h == nil {
		return false
	}
	return h.running.Load()
}

// Stop cancels the embedded adapter and waits up to 5s for graceful WAL flush.
func (h *Handle) Stop() {
	if h == nil {
		return
	}
	h.stopMu.Lock()
	if h.stopped {
		h.stopMu.Unlock()
		return
	}
	h.stopped = true
	h.running.Store(false)
	h.stopMu.Unlock()

	h.cancel()
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}
