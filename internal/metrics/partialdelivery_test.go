// SPDX-License-Identifier: MIT

package metrics_test

// A failed export can have delivered part of its payload. The points that arrived must
// not be followed by baseline zeros. These run the real router and the real client.

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// received is the values accepted so far, by metric name.
type received map[string][]float64

func (r received) add(md pmetric.Metrics) {
	for _, rm := range md.ResourceMetrics().All() {
		for _, sm := range rm.ScopeMetrics().All() {
			for _, m := range sm.Metrics().All() {
				for _, dp := range m.Sum().DataPoints().All() {
					r[m.Name()] = append(r[m.Name()], dp.DoubleValue())
				}
			}
		}
	}
}

// tenant is a destination that answers every payload with err, or accepts it.
type tenant struct {
	got received
	err error
}

func (d *tenant) ExportLogs(context.Context, plog.Logs) error { return errors.ErrUnsupported }

func (d *tenant) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	if d.err == nil {
		d.got.add(md)
	}
	return d.err
}

// counters is a set with one counter per name, created an hour ago so that both
// baseline zeros are due. A line counts in the counter its namespace names.
func counters(t *testing.T, log *slog.Logger, names ...string) (set *metrics.DynamicMetricSet, observe func(name string)) {
	t.Helper()
	now := time.Now().Unix() - 3600
	var rules []metrics.Dynamic
	for _, name := range names {
		rules = append(rules, metrics.Dynamic{Name: name, Type: metrics.CounterType, Value: "1", Match: []string{"m=" + name}})
	}
	set, err := metrics.NewDynamicMetricSet(rules, metrics.WithClock(func() int64 { return now }),
		metrics.WithLogger(log), metrics.WithPermanentClassifier(otlpexport.IsPermanent))
	if err != nil {
		t.Fatal(err)
	}
	now += 3600
	return set, func(name string) {
		res := pcommon.NewMap()
		res.PutStr("k8s.namespace.name", name)
		set.Bind(res).Add(nil, func(string) string { return name }, "")
	}
}

func TestBaselineIsNotResentToADestinationThatAcceptedIt(t *testing.T) {
	for name, refusal := range map[string]error{
		"permanent": &otlpexport.HTTPStatusError{Code: 400},
		"transient": errors.New("connection refused"),
	} {
		t.Run(name, func(t *testing.T) {
			a, b := &tenant{got: received{}}, &tenant{got: received{}, err: refusal}
			router := route.New(&tenant{got: received{}}, []route.Destination{
				{Name: "a", Namespaces: []string{"a"}, Exporter: a},
				{Name: "b", Namespaces: []string{"b"}, Exporter: b},
			})
			var out strings.Builder
			log := slog.New(slog.NewTextHandler(&out, nil))
			set, observe := counters(t, log, "a", "b")
			for range 3 {
				observe("a")
				observe("b")
				if err := set.Export(context.Background(), router, 0); err == nil {
					t.Fatal("the refusal must be reported")
				}
			}
			if got, want := strings.Contains(out.String(), "upper bound"), otlpexport.IsPermanent(refusal); got != want {
				t.Errorf("partial rejection should describe the loss bound only for a permanent failure:\n%s", out.String())
			}
			if got, want := a.got["a"], []float64{0, 0, 1, 2, 3}; !slices.Equal(got, want) {
				t.Errorf("the accepting destination got %v, want %v", got, want)
			}
		})
	}
}

// With every destination refusing, nothing arrived and the baseline is still due.
func TestBaselineIsResentWhenEveryDestinationRefused(t *testing.T) {
	refusal := &otlpexport.HTTPStatusError{Code: 400}
	a, b := &tenant{got: received{}, err: refusal}, &tenant{got: received{}, err: refusal}
	router := route.New(&tenant{got: received{}}, []route.Destination{
		{Name: "a", Namespaces: []string{"a"}, Exporter: a},
		{Name: "b", Namespaces: []string{"b"}, Exporter: b},
	})
	set, observe := counters(t, nil, "a", "b")
	observe("a")
	observe("b")
	if err := set.Export(context.Background(), router, 0); err == nil {
		t.Fatal("the refusal must be reported")
	}
	a.err, b.err = nil, nil
	if err := set.Export(context.Background(), router, 0); err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string][]float64{"a": a.got["a"], "b": b.got["b"]} {
		if want := []float64{0, 0, 1}; !slices.Equal(got, want) {
			t.Errorf("%s got %v, want %v", name, got, want)
		}
	}
}

const maxSendBytes = 400

// partFiller is a description so long that no two counters share a part.
var partFiller = strings.Repeat("x", maxSendBytes/2)

// splittingClient is a client whose send cap gives every counter its own part, and a
// collector that answers each part with status(first metric's name).
func splittingClient(t *testing.T, status func(metric string) int) (*otlpexport.Client, received) {
	t.Helper()
	got := received{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := pmetricotlp.NewExportRequest()
		if err := req.UnmarshalProto(body); err != nil {
			t.Error(err)
		}
		part := received{}
		part.add(req.Metrics())
		if len(part) != 1 {
			t.Errorf("a part holds %d metrics, want 1", len(part))
		}
		for name := range part {
			if code := status(name); code != http.StatusOK {
				w.WriteHeader(code)
				return
			}
		}
		got.add(req.Metrics())
	}))
	t.Cleanup(srv.Close)
	c, err := otlpexport.New(otlpexport.Config{
		Endpoint: srv.URL, Protocol: "http", Compression: "none", Timeout: 5 * time.Second,
		RetryAttempts: 2, RetryBackoff: time.Millisecond, MaxSendBytes: maxSendBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, got
}

func TestBaselineIsNotResentAfterAnEarlierPartArrived(t *testing.T) {
	c, got := splittingClient(t, func(metric string) int {
		if metric == "b" {
			return http.StatusBadRequest
		}
		return http.StatusOK
	})
	r := metrics.NewRegistry()
	a, b := r.Counter("a", partFiller), r.Counter("b", partFiller)
	for range 3 {
		a.Add(1)
		b.Add(1)
		if err := r.Export(context.Background(), c, pcommon.NewResource()); err == nil {
			t.Fatal("the refused part must be reported")
		}
	}
	if want := []float64{0, 1, 2, 3}; !slices.Equal(got["a"], want) {
		t.Errorf("the accepted counter arrived as %v, want %v", got["a"], want)
	}
}

// The first attempt delivers a and fails transiently on b; the retry is refused outright.
func TestBaselineIsNotResentWhenOnlyAnEarlierAttemptDelivered(t *testing.T) {
	answers := []int{http.StatusOK, http.StatusServiceUnavailable, http.StatusBadRequest, http.StatusOK, http.StatusOK}
	c, got := splittingClient(t, func(string) int {
		code := answers[0]
		answers = answers[1:]
		return code
	})
	r := metrics.NewRegistry()
	a, b := r.Counter("a", partFiller), r.Counter("b", partFiller)
	a.Add(1)
	b.Add(1)
	if err := r.Export(context.Background(), c, pcommon.NewResource()); err == nil {
		t.Fatal("the refusal must be reported")
	}
	if err := r.Export(context.Background(), c, pcommon.NewResource()); err != nil {
		t.Fatal(err)
	}
	if want := []float64{0, 1, 1}; !slices.Equal(got["a"], want) {
		t.Errorf("the accepted counter arrived as %v, want %v", got["a"], want)
	}
}
