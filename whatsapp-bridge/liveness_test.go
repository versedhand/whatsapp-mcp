package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

type recLogger struct {
	mu    sync.Mutex
	lines []string
}

func (r *recLogger) add(level, msg string, args ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, level+" "+fmt.Sprintf(msg, args...))
}
func (r *recLogger) Warnf(msg string, args ...interface{})  { r.add("WARN", msg, args...) }
func (r *recLogger) Errorf(msg string, args ...interface{}) { r.add("ERROR", msg, args...) }
func (r *recLogger) Infof(msg string, args ...interface{})  { r.add("INFO", msg, args...) }
func (r *recLogger) Debugf(msg string, args ...interface{}) { r.add("DEBUG", msg, args...) }
func (r *recLogger) Sub(string) waLog.Logger                { return r }

func (r *recLogger) count(substr string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, l := range r.lines {
		if strings.Contains(l, substr) {
			n++
		}
	}
	return n
}

func runProbeFor(t *testing.T, d time.Duration, ping pingFunc, connected func() bool) *recLogger {
	t.Helper()
	log := &recLogger{}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	done := make(chan struct{})
	go func() { runLivenessProbe(ctx, ping, connected, 10*time.Millisecond, log); close(done) }()
	select {
	case <-done:
	case <-time.After(d + 2*time.Second):
		t.Fatal("runLivenessProbe did not return after ctx was done")
	}
	return log
}

func TestLiveness_LogsEachAnsweredPing(t *testing.T) {
	var calls atomic.Int32
	ping := func(context.Context) error { calls.Add(1); return nil }
	log := runProbeFor(t, 120*time.Millisecond, ping, func() bool { return true })
	if calls.Load() < 5 {
		t.Fatalf("expected >=5 pings in 120ms at 10ms interval, got %d", calls.Load())
	}
	if got := log.count("INFO liveness: ping answered"); got != int(calls.Load()) {
		t.Fatalf("answered lines %d != pings %d", got, calls.Load())
	}
}

func TestLiveness_WarnsOnFailedPing(t *testing.T) {
	ping := func(context.Context) error { return errors.New("timed out") }
	log := runProbeFor(t, 60*time.Millisecond, ping, func() bool { return true })
	if log.count("WARN liveness: ping NOT answered") == 0 {
		t.Fatal("expected a WARN for a failed ping")
	}
	if log.count("ping answered in") != 0 {
		t.Fatal("a failed ping must not log as answered")
	}
}

func TestLiveness_DisconnectedReportedOnceAndNoPing(t *testing.T) {
	var calls atomic.Int32
	ping := func(context.Context) error { calls.Add(1); return nil }
	log := runProbeFor(t, 80*time.Millisecond, ping, func() bool { return false })
	if calls.Load() != 0 {
		t.Fatalf("must not ping while disconnected, pinged %d times", calls.Load())
	}
	if got := log.count("not connected"); got != 1 {
		t.Fatalf("expected exactly one not-connected WARN, got %d", got)
	}
}
