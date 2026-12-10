package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"unsafe"

	"github.com/k3s-io/kine/pkg/adapter/kine"
	"github.com/k3s-io/kine/pkg/ha/proxy"
	"github.com/k3s-io/kine/pkg/version"
)

var (
	mu          sync.Mutex
	active      *kine.Handle
	activeProxy *proxy.Handle
	verCStr     *C.char
	verOnce     sync.Once
)

func writeErr(errBuf *C.char, errBufLen C.int, msg string) {
	if errBuf == nil || errBufLen <= 0 {
		return
	}
	dst := unsafe.Slice((*byte)(unsafe.Pointer(errBuf)), int(errBufLen))
	n := copy(dst[:len(dst)-1], msg)
	dst[n] = 0
}

//export hanzo_ha_start
func hanzo_ha_start(adapterName *C.char, listenAddr *C.char, metricsAddr *C.char, endpointDSN *C.char, errBuf *C.char, errBufLen C.int) C.int {
	adp := "kine"
	if adapterName != nil {
		if s := C.GoString(adapterName); s != "" {
			adp = s
		}
	}
	if adp != "kine" {
		writeErr(errBuf, errBufLen, fmt.Sprintf("hanzo-ha: unknown adapter %q (available: kine)", adp))
		return -1
	}

	listen := ""
	if listenAddr != nil {
		listen = C.GoString(listenAddr)
	}
	metrics := ""
	if metricsAddr != nil {
		metrics = C.GoString(metricsAddr)
	}
	dsn := ""
	if endpointDSN != nil {
		dsn = C.GoString(endpointDSN)
	}

	mu.Lock()
	defer mu.Unlock()
	if active != nil && active.Running() {
		return 0
	}

	h, err := kine.StartEmbedded(listen, metrics, dsn)
	if err != nil {
		writeErr(errBuf, errBufLen, err.Error())
		return -1
	}
	active = h
	return 0
}

//export hanzo_ha_stop
func hanzo_ha_stop() {
	mu.Lock()
	p := activeProxy
	activeProxy = nil
	h := active
	active = nil
	mu.Unlock()
	if p != nil {
		p.Stop()
	}
	if h != nil {
		h.Stop()
	}
}

//export hanzo_ha_running
func hanzo_ha_running() C.int {
	mu.Lock()
	h := active
	mu.Unlock()
	if h != nil && h.Running() {
		return 1
	}
	return 0
}

//export hanzo_ha_proxy_start
func hanzo_ha_proxy_start(configJSON *C.char, errBuf *C.char, errBufLen C.int) C.int {
	cfg := proxy.DefaultConfig()
	if configJSON != nil {
		raw := strings.TrimSpace(C.GoString(configJSON))
		if raw != "" {
			if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
				writeErr(errBuf, errBufLen, fmt.Sprintf("hanzo-ha-proxy: invalid config JSON: %v", err))
				return -1
			}
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if activeProxy != nil && activeProxy.Running() {
		return 0
	}

	h, err := proxy.Start(cfg)
	if err != nil {
		writeErr(errBuf, errBufLen, err.Error())
		return -1
	}
	activeProxy = h
	return 0
}

//export hanzo_ha_proxy_stop
func hanzo_ha_proxy_stop() {
	mu.Lock()
	p := activeProxy
	activeProxy = nil
	mu.Unlock()
	if p != nil {
		p.Stop()
	}
}

//export hanzo_ha_proxy_running
func hanzo_ha_proxy_running() C.int {
	mu.Lock()
	p := activeProxy
	mu.Unlock()
	if p != nil && p.Running() {
		return 1
	}
	return 0
}

//export hanzo_ha_proxy_status_json
func hanzo_ha_proxy_status_json(outBuf *C.char, outBufLen C.int) C.int {
	if outBuf == nil || outBufLen <= 0 {
		return -1
	}

	mu.Lock()
	p := activeProxy
	mu.Unlock()

	var st proxy.Status
	if p != nil {
		st = p.Status()
	} else {
		st = proxy.Status{
			Running:   false,
			Listeners: map[string]proxy.ListenerStatus{},
		}
	}

	data, err := json.Marshal(st)
	if err != nil {
		return -1
	}

	dst := unsafe.Slice((*byte)(unsafe.Pointer(outBuf)), int(outBufLen))
	if len(data)+1 > len(dst) {
		dst[0] = 0
		return -1
	}
	n := copy(dst, data)
	dst[n] = 0
	return C.int(n)
}

//export hanzo_ha_version
func hanzo_ha_version() *C.char {
	verOnce.Do(func() {
		verCStr = C.CString(fmt.Sprintf("%s (%s)", version.Version, version.GitCommit))
	})
	return verCStr
}

func main() {}
