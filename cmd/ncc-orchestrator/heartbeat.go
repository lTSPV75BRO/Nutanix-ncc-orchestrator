package main

import (
	"os"
	"strings"
	"time"
)

// heartbeatRefreshEvery is how often a running run touches its heartbeat file.
// The API server treats a heartbeat from another host (a runner pod on
// Kubernetes) as gone when it has not been touched for a few of these, because
// it cannot look that process up.
const heartbeatRefreshEvery = 30 * time.Second

// heartbeatHost names this machine (on Kubernetes, the pod) in the heartbeat.
func heartbeatHost() string {
	h, _ := os.Hostname()
	return strings.TrimSpace(h)
}

// keepHeartbeatFresh touches path every heartbeatRefreshEvery until the
// returned stop function is called.
func keepHeartbeatFresh(path string) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(heartbeatRefreshEvery)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case now := <-t.C:
				_ = os.Chtimes(path, now, now)
			}
		}
	}()
	var stopped bool
	return func() {
		if !stopped {
			stopped = true
			close(done)
		}
	}
}
