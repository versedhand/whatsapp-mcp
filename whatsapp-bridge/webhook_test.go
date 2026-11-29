package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

type countingTransport struct{ calls []string }

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.calls = append(c.calls, r.URL.String())
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
}

func withTransport(t *testing.T) *countingTransport {
	t.Helper()
	ct := &countingTransport{}
	old := http.DefaultTransport
	http.DefaultTransport = ct
	t.Cleanup(func() { http.DefaultTransport = old })
	return ct
}

// With WEBHOOK_URL unset the bridge must post nothing (the old localhost:8769 default had no listener).
func TestSendWebhookOptIn_UnsetPostsNothing(t *testing.T) {
	ct := withTransport(t)
	t.Setenv("WEBHOOK_URL", "")
	SendWebhook("s", "hello", "jid", false, "", "", "")
	if len(ct.calls) != 0 {
		t.Fatalf("WEBHOOK_URL empty: expected no request, got %v", ct.calls)
	}
}

func TestSendWebhookOptIn_SetPostsOnce(t *testing.T) {
	ct := withTransport(t)
	t.Setenv("WEBHOOK_URL", "http://hook.test/whatsapp")
	SendWebhook("s", "hello", "jid", false, "", "", "")
	if len(ct.calls) != 1 || ct.calls[0] != "http://hook.test/whatsapp" {
		t.Fatalf("WEBHOOK_URL set: expected one POST to it, got %v", ct.calls)
	}
}
