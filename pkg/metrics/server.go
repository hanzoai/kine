package metrics

import (
	"context"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"

	"github.com/k3s-io/kine/pkg/tls"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
)

type Config struct {
	ServerAddress   string
	ServerTLSConfig tls.Config
	EnableProfiling bool
}

const (
	defaultBindAddress = ":8080"
	metricsPath        = "/metrics"
)


var (
	extraMu       sync.RWMutex
	extraHandlers = map[string]http.Handler{}
)

// RegisterHandler mounts an additional HTTP handler (such as Quasar blockchain-kine
// /chain/* endpoints) on the metrics HTTP server.
func RegisterHandler(pattern string, h http.Handler) {
	extraMu.Lock()
	extraHandlers[pattern] = h
	extraMu.Unlock()
}

func Serve(ctx context.Context, config Config) {
	if config.ServerAddress == "" {
		config.ServerAddress = defaultBindAddress
	}
	if config.ServerAddress == "0" {
		return
	}

	logrus.Infof("metrics server is starting to listen at %s", config.ServerAddress)
	listener, err := net.Listen("tcp", config.ServerAddress)
	if err != nil {
		logrus.Fatalf("error creating the metrics listener: %v", err)
	}

	handler := promhttp.HandlerFor(Registry, promhttp.HandlerOpts{
		ErrorHandling: promhttp.HTTPErrorOnError,
	})
	mux := http.NewServeMux()
	mux.Handle(metricsPath, handler)
	extraMu.RLock()
	for pattern, h := range extraHandlers {
		mux.Handle(pattern, h)
	}
	extraMu.RUnlock()

	if config.EnableProfiling {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}

	server := http.Server{
		Handler: mux,
	}

	go func() {
		logrus.Infof("starting metrics server path %s", metricsPath)
		var err error
		if config.ServerTLSConfig.CertFile != "" && config.ServerTLSConfig.KeyFile != "" {
			err = server.ServeTLS(listener, config.ServerTLSConfig.CertFile, config.ServerTLSConfig.KeyFile)
		} else {
			err = server.Serve(listener)
		}
		if err != nil && err != http.ErrServerClosed {
			logrus.Fatalf("error starting the metrics server: %v", err)
		}
	}()

	<-ctx.Done()
	if err := server.Shutdown(context.Background()); err != nil {
		logrus.Fatalf("error shutting down the metrics server: %v", err)
	}
}
