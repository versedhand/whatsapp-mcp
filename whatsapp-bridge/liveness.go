package main

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Liveness probe (added 2026-11-20).
//
// Why: whatsmeow 19d61352436f (2026-11-16) stopped logging its own keepalive pings and their
// results (client.go isKeepAliveNode filter). Until then a connected bridge logged a
// `<iq from="s.whatsapp.net" ... type="result">` line every 20-30 s, and cron-watchdog counts
// exactly those lines to decide whether the bridge is connected. After the update the journal
// went silent on a perfectly healthy connection and the watchdog alarmed "no keepalive answered".
//
// The probe sends its own `w:p` ping on a fixed interval and waits for the answer, so the journal
// again proves, end to end, that WhatsApp's server answers: whatsmeow logs the probe's iq and its
// result at DEBUG (only its OWN keepalive id is filtered), and the bridge adds one INFO line per
// answer. A failed probe logs a WARN; whatsmeow's keepalive loop still owns reconnecting.

const (
	livenessInterval = 30 * time.Second
	livenessTimeout  = 10 * time.Second
)

// pingFunc sends one ping and returns when it is answered or fails.
type pingFunc func(ctx context.Context) error

// whatsmeowPing pings s.whatsapp.net the same way whatsmeow's keepalive does.
func whatsmeowPing(client *whatsmeow.Client) pingFunc {
	return func(ctx context.Context) error {
		_, err := client.DangerousInternals().SendIQ(ctx, whatsmeow.DangerousInfoQuery{
			Namespace: "w:p",
			Type:      whatsmeow.DangerousInfoQueryType("get"),
			To:        types.ServerJID,
			Timeout:   livenessTimeout,
			NoRetry:   true,
		})
		return err
	}
}

// runLivenessProbe pings every interval until ctx is done. isConnected gates the ping so a
// disconnected socket is reported once, not every interval.
func runLivenessProbe(ctx context.Context, ping pingFunc, isConnected func() bool, interval time.Duration, logger waLog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	reportedDown := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !isConnected() {
			if !reportedDown {
				logger.Warnf("liveness: not connected, skipping ping")
				reportedDown = true
			}
			continue
		}
		reportedDown = false
		start := time.Now()
		pctx, cancel := context.WithTimeout(ctx, livenessTimeout+time.Second)
		err := ping(pctx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Warnf("liveness: ping NOT answered after %s: %v", time.Since(start).Round(time.Millisecond), err)
			continue
		}
		logger.Infof("liveness: ping answered in %s", time.Since(start).Round(time.Millisecond))
	}
}
