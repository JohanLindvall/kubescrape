// SPDX-License-Identifier: MIT

package azurediag

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func capturedLog() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

// An undecodable message is committed past and cannot be inspected later, so the line
// must say what the decoder made of it.
func TestUndecodableDataIsLoggedWithoutItsBody(t *testing.T) {
	log, dump := capturedLog()
	r := New(Config{Logger: log, Exporter: nil})
	before := obs.AzureDecodeErrors.Value()

	// A record is customer data, so nothing may copy its body into the log.
	body := []byte(`{"records":[{"category":"x","properties":{"password":"hunter2"}}`)
	// A truncated envelope may still yield the elements it parsed.
	r.decode([][]byte{body})
	if obs.AzureDecodeErrors.Value() <= before {
		t.Error("kubescrape_azure_decode_errors_total did not move")
	}
	out := dump()
	if !strings.Contains(out, "could not be decoded") {
		t.Errorf("no warning for undecodable data:\n%s", out)
	}
	if !strings.Contains(out, "bytes=") {
		t.Errorf("the warning does not say how much was skipped:\n%s", out)
	}
	if strings.Contains(out, "hunter2") {
		t.Fatalf("the record's body reached the log:\n%s", out)
	}
}

// A producer writes the same broken shape forever, so the line is throttled.
func TestUndecodableDataWarningIsThrottled(t *testing.T) {
	log, dump := capturedLog()
	r := New(Config{Logger: log})
	for range 5 {
		r.decode([][]byte{[]byte("not json")})
	}
	if n := strings.Count(dump(), "level=WARN"); n != 1 {
		t.Errorf("want one throttled warning, got %d:\n%s", n, dump())
	}
}

// kgo retries a failed SASL handshake internally, so without this line the consumer
// just goes quiet.
func TestTokenFailureIsLoggedAndNeverCarriesTheToken(t *testing.T) {
	log, dump := capturedLog()
	now := time.Unix(1000, 0)
	calls := 0
	ts := &tokenSource{
		log: log, what: "imds",
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			if calls == 1 {
				return "super-secret-access-token", time.Hour, nil
			}
			return "", 0, errors.New("imds: HTTP 400: identity not found")
		},
	}
	if _, err := ts.get(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Inside the refresh margin, still valid: the stale token is served, and
	// reported.
	now = now.Add(time.Hour - time.Minute)
	if _, err := ts.get(context.Background()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := ts.get(context.Background()); err == nil {
		t.Fatal("want an error past expiry")
	}

	out := dump()
	for _, want := range []string{
		"acquired an entra token",     // the first acquisition is lifecycle
		"serving the last good token", // the fallback
		"cannot authenticate",         // no usable token
		"source=imds",                 // which protocol failed
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "super-secret-access-token") {
		t.Fatalf("the bearer token reached the log:\n%s", out)
	}
}

// A per-topic fetch error repeats on every poll for as long as the ACL gap exists.
func TestFetchErrorWarningIsThrottledPerTopic(t *testing.T) {
	log, dump := capturedLog()
	tab := logdedupe.New(fetchWarnKeys, fetchWarnEvery)
	f := errFetch("insights-logs-audit", 0, kerr.TopicAuthorizationFailed)
	for range 4 {
		if _, err := pollResult(f, log, tab); err != nil {
			t.Fatal(err)
		}
	}
	out := dump()
	if n := strings.Count(out, "event hubs fetch error"); n != 1 {
		t.Errorf("want one throttled warning per topic, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "topic=insights-logs-audit") {
		t.Errorf("the warning does not name the hub:\n%s", out)
	}

	// A different topic is a different condition and gets its own line.
	if _, err := pollResult(errFetch("insights-logs-other", 0, kerr.TopicAuthorizationFailed), log, tab); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dump(), "topic=insights-logs-other") {
		t.Errorf("a second failing hub was suppressed by the first:\n%s", dump())
	}
}

// A cluster-wide failure rebuilds the consumer, and the log must not make it look like
// the retried per-topic case.
func TestFatalFetchErrorIsLoggedAsSuch(t *testing.T) {
	log, dump := capturedLog()
	// The shape kgo produces for a namespace-wide credential refusal.
	f := errFetch("", 0, &kgo.ErrGroupSession{Err: kerr.GroupAuthorizationFailed})
	if _, err := pollResult(f, log, logdedupe.New(fetchWarnKeys, fetchWarnEvery)); err == nil {
		t.Fatal("want the poll to fail")
	}
	if !strings.Contains(dump(), "closed and rebuilt") {
		t.Errorf("the client rebuild is not reported:\n%s", dump())
	}
}

// kgo retries dial and SASL failures internally, so only its own logging shows them.
// Warnings must survive at Info; its chatter is asked for only at Debug.
func TestKgoLoggerLevels(t *testing.T) {
	log, dump := capturedLog()
	kl := kgoLoggerFor(log)
	if kl.Level() != kgo.LogLevelDebug {
		t.Errorf("Level() = %v under a Debug logger, want Debug", kl.Level())
	}
	kl.Log(kgo.LogLevelError, "unable to dial", "addr", "ns.servicebus.windows.net:9093", "err", "i/o timeout")
	out := dump()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "unable to dial") {
		t.Errorf("a kgo error did not reach the log as a warning:\n%s", out)
	}
	if !strings.Contains(out, "addr=ns.servicebus.windows.net:9093") {
		t.Errorf("kgo's own fields were dropped:\n%s", out)
	}

	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if lv := kgoLoggerFor(quiet).Level(); lv != kgo.LogLevelInfo {
		t.Errorf("Level() = %v under an Info logger, want Info (kgo must not format its Debug chatter)", lv)
	}
}

// kgo logs per connection attempt and retries forever, so its warnings are throttled
// per message: a flood would bury the wrong credential, and a looping dial failure
// must not hide the SASL failure that explains it.
func TestKgoWarningsAreThrottledPerMessage(t *testing.T) {
	log, dump := capturedLog()
	kl := kgoLoggerFor(log)

	for range 6 {
		kl.Log(kgo.LogLevelError, "unable to initialize sasl", "broker", "ns.servicebus.windows.net:9093",
			"err", "SASL authentication failed")
	}
	if n := strings.Count(dump(), "unable to initialize sasl"); n != 1 {
		t.Errorf("six identical kgo errors produced %d lines, want 1:\n%s", n, dump())
	}
	// The surviving line still carries that attempt's own detail.
	if !strings.Contains(dump(), "broker=ns.servicebus.windows.net:9093") {
		t.Errorf("the surviving line lost kgo's fields:\n%s", dump())
	}

	// A different condition is not suppressed by the first one's window.
	for range 3 {
		kl.Log(kgo.LogLevelWarn, "read from broker errored, killing connection", "err", "EOF")
	}
	if n := strings.Count(dump(), "read from broker errored"); n != 1 {
		t.Errorf("a second kgo condition produced %d lines, want 1:\n%s", n, dump())
	}
}

// One condition per partition: this is how kgo reports a consumer overtaken by
// retention, and nothing else names the hub.
func TestKgoWarningsAreThrottledPerPartition(t *testing.T) {
	log, dump := capturedLog()
	kl := kgoLoggerFor(log)
	for range 3 {
		for partition := range int32(2) {
			kl.Log(kgo.LogLevelWarn, "received OFFSET_OUT_OF_RANGE while consuming", "broker", "1",
				"topic", "insights-logs-audit", "partition", partition)
		}
	}
	if n := strings.Count(dump(), "OFFSET_OUT_OF_RANGE"); n != 2 {
		t.Errorf("want one line per partition, got %d:\n%s", n, dump())
	}
}

// Debug is read during an incident, where a gap is worse than volume.
func TestKgoDebugArmIsNotThrottled(t *testing.T) {
	log, dump := capturedLog()
	kl := kgoLoggerFor(log)
	for range 4 {
		kl.Log(kgo.LogLevelInfo, "metadata update triggered", "why", "opportunistic load")
	}
	if n := strings.Count(dump(), "metadata update triggered"); n != 4 {
		t.Errorf("kgo's Debug arm was throttled: %d lines for 4 records:\n%s", n, dump())
	}
}

// With one client per credential, one hub's broker trouble must not silence another's.
func TestKgoThrottlesArePerAdapter(t *testing.T) {
	log, dump := capturedLog()
	a, b := kgoLoggerFor(log), kgoLoggerFor(log)
	a.Log(kgo.LogLevelError, "unable to dial", "addr", "one:9093")
	b.Log(kgo.LogLevelError, "unable to dial", "addr", "two:9093")
	if n := strings.Count(dump(), "unable to dial"); n != 2 {
		t.Errorf("two clients share one throttle: %d lines, want 2:\n%s", n, dump())
	}
}
