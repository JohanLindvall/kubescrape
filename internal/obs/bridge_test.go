// SPDX-License-Identifier: MIT

// Tests for the /metrics bridge: kubescrape_* served exactly when the OTLP
// push is off.
package obs

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

func scrapeBody(t *testing.T, internal bool) string {
	t.Helper()
	srv := httptest.NewServer(RuntimeHandler(internal))
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// RuntimeHandler(false), used when the OTLP push is enabled, keeps /metrics
// runtime-only so that the same series never ship twice.
func TestRuntimeHandlerInternalToggle(t *testing.T) {
	HTTPRequests.WithLabelValues("/bridge-test", "200").Inc()

	with := scrapeBody(t, true)
	if !strings.Contains(with, "kubescrape_http_requests_total") {
		t.Fatalf("internal=true body lacks kubescrape_* metrics:\n%.400s", with)
	}
	if !strings.Contains(with, "go_goroutines") {
		t.Fatal("internal=true body lacks runtime metrics")
	}
	without := scrapeBody(t, false)
	if strings.Contains(without, "kubescrape_") {
		t.Fatal("internal=false body must stay runtime-only")
	}
}

// bridgeSeq gives each run of TestBridgeHistogramExposition its own series. Registry is
// process-global and never resets, so a fixed label value would accumulate across
// `go test -count=N`.
var bridgeSeq atomic.Int64

// A regrouping slip would ship a plausible-looking but wrong distribution.
func TestBridgeHistogramExposition(t *testing.T) {
	pipeline := fmt.Sprintf("bridge-test-%d", bridgeSeq.Add(1))
	for _, v := range []float64{0.003, 0.02, 2} {
		ScrapeDuration.WithLabelValues(pipeline).Observe(v)
	}
	body := scrapeBody(t, true)
	var got []string
	for ln := range strings.SplitSeq(body, "\n") {
		if strings.Contains(ln, `pipeline="`+pipeline+`"`) {
			got = append(got, strings.TrimSpace(ln))
		}
	}
	if len(got) == 0 {
		t.Fatalf("no bridged histogram series:\n%.600s", body)
	}
	joined := strings.Join(got, "\n")
	// durationBuckets: 0.005 catches the first observation, 0.025 the first
	// two, +Inf all three.
	for _, want := range []string{
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_bucket{pipeline=%q,le="0.005"} 1`, pipeline),
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_bucket{pipeline=%q,le="0.025"} 2`, pipeline),
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_bucket{pipeline=%q,le="+Inf"} 3`, pipeline),
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_sum{pipeline=%q} 2.023`, pipeline),
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_count{pipeline=%q} 3`, pipeline),
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing %q in:\n%s", want, joined)
		}
	}
}

// Attempts are bounded by -scrape-timeout and -otlp-timeout, 15s by default. One
// between 10s and the timeout must land in a finite bucket, or histogram_quantile
// flatlines at the highest bound and an alert near the timeout never fires.
func TestDurationHistogramsResolvePastTheDefaultTimeouts(t *testing.T) {
	label := fmt.Sprintf("duration-test-%d", bridgeSeq.Add(1))
	ScrapeDuration.WithLabelValues(label).Observe(12)
	ExportDuration.WithLabelValues(label).Observe(12)
	body := scrapeBody(t, true)
	for _, want := range []string{
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_bucket{pipeline=%q,le="10"} 0`, label),
		fmt.Sprintf(`kubescrape_scrape_duration_seconds_bucket{pipeline=%q,le="15"} 1`, label),
		fmt.Sprintf(`kubescrape_export_duration_seconds_bucket{signal=%q,le="10"} 0`, label),
		fmt.Sprintf(`kubescrape_export_duration_seconds_bucket{signal=%q,le="15"} 1`, label),
		fmt.Sprintf(`kubescrape_export_duration_seconds_bucket{signal=%q,le="60"} 1`, label),
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q: a duration under the default timeout must resolve to a finite bucket", want)
		}
	}
}

// A point client_golang will not build must be counted and named, or its series is
// silently absent from /metrics. Driven with a reserved label name and a label value
// that is not valid UTF-8, which internal/metrics does not validate.
func TestBridgeRefusalIsCountedAndNamed(t *testing.T) {
	r := metrics.NewRegistry()
	r.Counter("kubescrape_bridge_good_total", "good").Inc()
	r.CounterVec("kubescrape_bridge_badvalue_total", "bad value", "gate").WithLabelValues("\xff").Inc()
	r.CounterVec("kubescrape_bridge_badname_total", "bad name", "__reserved").WithLabelValues("x").Inc()

	buf := &lockedBuf{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, nil)))
	defer slog.SetDefault(prev)

	preg := prometheus.NewRegistry()
	preg.MustRegister(registryCollector{reg: r})
	srv := httptest.NewServer(promhttp.HandlerFor(preg, promhttp.HandlerOpts{}))
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200: one refused point must not fail the whole scrape\n%s", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "kubescrape_bridge_good_total 1") {
		t.Errorf("the valid series is missing:\n%s", body)
	}
	for _, bad := range []string{"kubescrape_bridge_badvalue_total", "kubescrape_bridge_badname_total"} {
		if strings.Contains(string(body), bad+"{") {
			t.Errorf("%s was served; client_golang should have refused it:\n%s", bad, body)
		}
	}
	if got := r.SkippedPoints(); got != 2 {
		t.Errorf("SkippedPoints = %d, want 2: a refused point must be counted, not silently absent", got)
	}
	if out := buf.String(); !strings.Contains(out, "level=WARN") || !strings.Contains(out, "metric=kubescrape_bridge_bad") {
		t.Errorf("want a WARN naming the refused metric, got:\n%s", out)
	}
}

// lockedBuf is a log sink safe to read after a handler goroutine wrote to it.
type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
