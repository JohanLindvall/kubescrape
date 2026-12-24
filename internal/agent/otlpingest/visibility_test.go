// SPDX-License-Identifier: MIT

package otlpingest

// What an operator can see when the receiver refuses or degrades a push. The
// sender gets a retryable answer or a success, so its own telemetry looks
// healthy and the receiver has to say what it did. The same bound must count
// in the same series and log the same line on both transports.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

func capturedLogger() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

func oneLogsPush() plog.Logs {
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
	return ld
}

// Shedding at the in-flight bound must be logged with the flag that raises it,
// not only counted, or it can be diagnosed only from the sender's side.
func TestSheddingAtTheInFlightBoundIsReportedOnBothTransports(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			log, dump := capturedLogger()
			s := NewServer(ServerConfig{
				Enricher:    newEnricher(newMeta(), MetricsAuto),
				Exporter:    exporterFunc(func(plog.Logs) error { return nil }),
				MaxInFlight: 1,
				Logger:      log,
			})
			if !s.acquire() {
				t.Fatal("could not take the only in-flight slot")
			}
			defer s.release()

			before := ingestRejectedTotal()
			beforeInFlight := obs.IngestRejected.WithLabelValues(shedInFlight).Value()
			switch transport {
			case "grpc":
				_, err := s.limitUnary(context.Background(), nil, &grpc.UnaryServerInfo{},
					func(context.Context, any) (any, error) { return nil, nil })
				if err == nil {
					t.Fatal("expected the gRPC arm to shed")
				}
			case "http":
				body, err := plogotlp.NewExportRequestFromLogs(oneLogsPush()).MarshalProto()
				if err != nil {
					t.Fatal(err)
				}
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/x-protobuf")
				req.RemoteAddr = "10.4.5.6:34567"
				s.handleHTTPLogs(rec, req)
				if rec.Code != http.StatusTooManyRequests {
					t.Fatalf("status = %d, want 429", rec.Code)
				}
			}
			if got := ingestRejectedTotal() - before; got != 1 {
				t.Errorf("kubescrape_ingest_rejected_total delta = %v, want 1", got)
			}
			if got := obs.IngestRejected.WithLabelValues(shedInFlight).Value() - beforeInFlight; got != 1 {
				t.Errorf("kubescrape_ingest_rejected_total{reason=%q} delta = %v, want 1: the label must name the bound", shedInFlight, got)
			}
			out := dump()
			if !strings.Contains(out, "shedding pushes at an admission bound") {
				t.Fatalf("no line for a shed push:\n%s", out)
			}
			for _, want := range []string{"reason=" + shedInFlight, "limit=1", "flag=-ingest-max-in-flight"} {
				if !strings.Contains(out, want) {
					t.Errorf("the shed line does not carry %q:\n%s", want, out)
				}
			}
			// The HTTP arm knows the peer; the gRPC pre-decode tap does not (see
			// noteShed), but the interceptor does when a peer is set. It is
			// logged as the bare IP (peerip.ForLog), so one grep for a sender
			// matches every line about it.
			if transport == "http" && (!strings.Contains(out, "peer=10.4.5.6") || strings.Contains(out, "peer=10.4.5.6:")) {
				t.Errorf("the HTTP shed line must name the sender as peer=10.4.5.6:\n%s", out)
			}
		})
	}
}

// Both transports answer with the same sentence (errInFlight).
func TestInFlightRefusalReadsTheSameOnBothTransports(t *testing.T) {
	s := NewServer(ServerConfig{
		Enricher:    newEnricher(newMeta(), MetricsAuto),
		Exporter:    exporterFunc(func(plog.Logs) error { return nil }),
		MaxInFlight: 1,
	})
	if !s.acquire() {
		t.Fatal("could not take the only in-flight slot")
	}
	defer s.release()

	_, err := s.limitUnary(context.Background(), nil, &grpc.UnaryServerInfo{},
		func(context.Context, any) (any, error) { return nil, nil })
	st, _ := status.FromError(err)
	if st.Code() != codes.ResourceExhausted || !otlpexport.RetryableStatus(st) {
		t.Fatalf("gRPC answer = %v, want a retryable ResourceExhausted", err)
	}

	body, err := plogotlp.NewExportRequestFromLogs(oneLogsPush()).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-protobuf")
	s.handleHTTPLogs(rec, req)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("HTTP answer = %d (Retry-After %q), want a retryable 429", rec.Code, rec.Header().Get("Retry-After"))
	}

	if httpText := strings.TrimSpace(rec.Body.String()); httpText != st.Message() {
		t.Errorf("the transports describe one refusal differently:\n  gRPC: %q\n  HTTP: %q", st.Message(), httpText)
	}
}

// A receiver at a bound stays there while the load does, and the listener is
// unauthenticated, so a line per refusal would let a stranger choose the log
// volume.
func TestTheShedLineIsThrottledPerBound(t *testing.T) {
	log, dump := capturedLogger()
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
		Logger:   log,
	})
	for range 50 {
		s.noteShed(shedInFlight, "10.0.0.1:1")
	}
	if n := strings.Count(dump(), "shedding pushes"); n != 1 {
		t.Fatalf("want 1 line for 50 sheds, got %d", n)
	}
	// A different bound must not be suppressed by the busy one.
	s.noteShed(shedDecoded, "")
	if n := strings.Count(dump(), "shedding pushes"); n != 2 {
		t.Errorf("a second bound must report even while the first is throttled, got %d lines", n)
	}
}

// The byte bounds derive from max(maxBufferBytes, 4 x MaxRecvBytes), so
// -ingest-grpc-max-recv-bytes moves them only above maxBufferBytes/4. Below
// that the line must not name the flag, or an operator raises a value that
// changes nothing.
func TestTheByteShedLineNamesTheFlagOnlyWhenItMovesTheBudget(t *testing.T) {
	for _, reason := range []string{shedBuffer, shedDecoded} {
		t.Run(reason, func(t *testing.T) {
			log, dump := capturedLogger()
			s := NewServer(ServerConfig{
				Enricher: newEnricher(newMeta(), MetricsAuto),
				Exporter: exporterFunc(func(plog.Logs) error { return nil }),
				Logger:   log,
			})
			s.noteShed(reason, "")
			out := dump()
			if strings.Contains(out, "flag=-ingest-grpc-max-recv-bytes") {
				t.Errorf("the line names a flag that cannot move this budget at the default receive cap:\n%s", out)
			}
			for _, want := range []string{
				"floorBytes=" + strconv.Itoa(maxBufferBytes),
				"recvBytes=" + strconv.Itoa(maxIngestGRPCMessage),
				"built-in floor",
			} {
				if !strings.Contains(out, want) {
					t.Errorf("the line does not carry %q:\n%s", want, out)
				}
			}

			// Above maxBufferBytes/4 the flag is the knob, and the line must say
			// so.
			log2, dump2 := capturedLogger()
			s2 := NewServer(ServerConfig{
				Enricher:     newEnricher(newMeta(), MetricsAuto),
				Exporter:     exporterFunc(func(plog.Logs) error { return nil }),
				MaxRecvBytes: maxBufferBytes/4 + 1,
				Logger:       log2,
			})
			s2.noteShed(reason, "")
			if out := dump2(); !strings.Contains(out, "flag=-ingest-grpc-max-recv-bytes") {
				t.Errorf("a raised receive cap DOES size the budget; the line must name the flag:\n%s", out)
			}
		})
	}
}

// The chain's bounds forward the data and skip the processing, so the sender
// sees success while a log-derived metric under-counts or a drop rule does not
// fire.
func TestChainSkipsAreExplainedNotJustCounted(t *testing.T) {
	log, dump := capturedLogger()
	set := newCountingSet(t)
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   exporterFunc(func(plog.Logs) error { return nil }),
		LogMetrics: set,
		Logger:     log,
	})

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	// One resource over the observation cap, carrying one body over the render
	// cap: two bounds in one push.
	for i := range maxObservedResourceAttrs + 1 {
		rl.Resource().Attributes().PutStr("k"+string(rune('a'+i%26))+string(rune('a'+i/26)), "v")
	}
	lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
	lrs.AppendEmpty().Body().SetStr(strings.Repeat("x", maxChainBodyBytes+1))

	beforeWide := obs.IngestChainSkipped.WithLabelValues(chainSkipTooWide).Value()
	beforeBody := obs.IngestChainSkipped.WithLabelValues(chainSkipBody).Value()
	if _, forward := s.applyLogChain(ld); !forward {
		t.Fatal("skipped records must still be forwarded")
	}
	if obs.IngestChainSkipped.WithLabelValues(chainSkipTooWide).Value() <= beforeWide {
		t.Error("kubescrape_ingest_log_chain_skipped_total{resource_too_wide} did not move")
	}
	if obs.IngestChainSkipped.WithLabelValues(chainSkipBody).Value() <= beforeBody {
		t.Error("kubescrape_ingest_log_chain_skipped_total{body_too_large} did not move")
	}
	out := dump()
	for _, want := range []string{"reason=" + chainSkipTooWide, "reason=" + chainSkipBody, "maxAttributes=", "maxBytes="} {
		if !strings.Contains(out, want) {
			t.Errorf("the skip lines do not carry %q:\n%s", want, out)
		}
	}
}

// The warning table admits a new reason only once a resident one lapses, so a
// table smaller than the reason set would silence the last reason while the
// others keep binding.
func TestEveryChainSkipReasonWarnsWhenAllCoOccur(t *testing.T) {
	// One chainSkips field per reason: a reason added only to the struct would
	// undersize the table.
	if got, want := len(chainSkipReasons), reflect.TypeFor[chainSkips]().NumField(); got != want {
		t.Fatalf("chainSkipReasons lists %d reasons, chainSkips tallies %d", got, want)
	}
	log, dump := capturedLogger()
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
		Logger:   log,
	})
	s.noteChainSkipped(chainSkips{resources: 1, tooWide: 1, bodies: 1, valueTooLarge: 1})
	out := dump()
	for _, reason := range chainSkipReasons {
		if !strings.Contains(out, "reason="+reason+" ") {
			t.Errorf("no skip line for reason %q while every bound bound at once:\n%s", reason, out)
		}
	}
}

// An unreachable metadata service moves the same counter (unresolved) as an
// ordinary stale container id. Only the log line separates them, so only a
// failure other than 404 gets one.
func TestAnUnreachableMetadataServiceIsWarnedButAMissIsNot(t *testing.T) {
	t.Run("unreachable", func(t *testing.T) {
		log, dump := capturedLogger()
		e := NewEnricher(Config{Meta: brokenMeta{}, Logger: log})
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("container.id", "cafe01")
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
		e.EnrichLogs(context.Background(), ld)

		out := dump()
		if !strings.Contains(out, "the metadata service is not answering lookups") {
			t.Errorf("a broken metadata service must be reported:\n%s", out)
		}
	})
	// Every id-less sender takes the peer-IP fallback while it is on, so its
	// lookup failures must warn too.
	t.Run("unreachable over the peer-IP fallback", func(t *testing.T) {
		log, dump := capturedLogger()
		e := NewEnricher(Config{Meta: brokenMeta{}, Logger: log, PeerIPFallback: true})
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "no-id") // nothing to look up by id
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
		e.EnrichLogs(withPeerIP(context.Background(), "10.1.2.3:41234"), ld)

		if out := dump(); !strings.Contains(out, "the metadata service is not answering lookups") {
			t.Errorf("a broken metadata service must be reported on the peer-IP path too:\n%s", out)
		}
	})
	t.Run("unknown peer", func(t *testing.T) {
		log, dump := capturedLogger()
		e := NewEnricher(Config{Meta: notFoundMeta{}, Logger: log, PeerIPFallback: true})
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
		e.EnrichLogs(withPeerIP(context.Background(), "10.9.9.9:41234"), ld)

		if strings.Contains(dump(), "the metadata service is not answering") {
			t.Errorf("a peer no pod owns (a hostNetwork sender) is ordinary and must not read as an outage:\n%s", dump())
		}
	})
	t.Run("unknown id", func(t *testing.T) {
		log, dump := capturedLogger()
		e := NewEnricher(Config{Meta: notFoundMeta{}, Logger: log})
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("container.id", "gone")
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
		e.EnrichLogs(context.Background(), ld)

		if strings.Contains(dump(), "the metadata service is not answering") {
			t.Errorf("an id the store simply does not know is ordinary and must not read as an outage:\n%s", dump())
		}
	})
}

type brokenMeta struct{}

func (brokenMeta) Container(context.Context, string, time.Duration) (*kubemeta.ContainerMetadata, error) {
	return nil, errors.New("dial tcp 10.0.0.9:8080: connect: connection refused")
}
func (brokenMeta) PodByUID(context.Context, string) (*kubemeta.Pod, error) {
	return nil, errors.New("dial tcp 10.0.0.9:8080: connect: connection refused")
}
func (brokenMeta) PodByIP(context.Context, string) (*kubemeta.Pod, error) {
	return nil, errors.New("dial tcp 10.0.0.9:8080: connect: connection refused")
}

// notFoundMeta answers a typed 404, which metaclient.IsNotFound recognises.
type notFoundMeta struct{}

func (notFoundMeta) Container(context.Context, string, time.Duration) (*kubemeta.ContainerMetadata, error) {
	return nil, notFound()
}
func (notFoundMeta) PodByUID(context.Context, string) (*kubemeta.Pod, error) { return nil, notFound() }
func (notFoundMeta) PodByIP(context.Context, string) (*kubemeta.Pod, error)  { return nil, notFound() }

func notFound() error {
	return &metaclient.StatusError{Code: http.StatusNotFound, URL: "/v1/containers/gone", Body: "not found"}
}

func newCountingSet(t *testing.T) *metrics.DynamicMetricSet {
	t.Helper()
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "ingested_lines", Type: "counter", Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// Past the splitter's caps the remaining points fold into one unenriched
// overflow resource per input resource (overflowID). The line must say which
// bound was hit and how far past it the sender is.
func TestTheSplitCapExplainsItself(t *testing.T) {
	log, dump := capturedLogger()
	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	const n = maxSplitGroups + 5
	for i := range n {
		m := sm.Metrics().AppendEmpty()
		m.SetName("m")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("uid-%d", i))
	}
	before := obs.Ingested.WithLabelValues("split_capped").Value()
	NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsDatapoint, Logger: log}).
		EnrichMetrics(context.Background(), md)

	if obs.Ingested.WithLabelValues("split_capped").Value() <= before {
		t.Error("kubescrape_ingest_resources_total{split_capped} did not move")
	}
	out := dump()
	if !strings.Contains(out, "more objects than one payload may split into") {
		t.Fatalf("the split cap must explain itself:\n%s", out)
	}
	if !strings.Contains(out, "maxObjects=") {
		t.Errorf("the line must name the bound:\n%s", out)
	}
	// One line for thousands of refused objects.
	if n := strings.Count(out, "more objects than one payload"); n != 1 {
		t.Errorf("want the split-cap line throttled to one per push, got %d", n)
	}
}

// hungMeta answers no container lookup, like a metadata service that has hung.
type hungMeta struct{ *fakeMeta }

func (hungMeta) Container(ctx context.Context, _ string, _ time.Duration) (*kubemeta.ContainerMetadata, error) {
	<-ctx.Done()
	return nil, fmt.Errorf("Get metadata: %w", ctx.Err())
}

// The service may be healthy when a sender leaves, or the sender may have given up
// on a hung one: the report must exist, say which it saw and for how long, and not
// silence a later report of a real outage.
func TestASenderThatLeavesIsNotReportedAsAMetadataOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, dump := capturedLogger()
		e := NewEnricher(Config{Meta: hungMeta{}, Logger: log})
		push := func(ctx context.Context) {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("container.id", "cafe01")
			rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
			e.EnrichLogs(ctx, ld)
		}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(3*time.Second, cancel)
		push(ctx)

		out := dump()
		if strings.Contains(out, "is not answering lookups") {
			t.Errorf("a sender's own cancellation was reported as an outage:\n%s", out)
		}
		if !strings.Contains(out, "the sender gave up") || !strings.Contains(out, "elapsed=3s") {
			t.Errorf("want a report of the sender giving up after 3s:\n%s", out)
		}

		e.cfg.Meta = brokenMeta{}
		push(t.Context())
		if out := dump(); !strings.Contains(out, "is not answering lookups") {
			t.Errorf("the sender's report used up the outage's warning slot:\n%s", out)
		}
	})
}

// slowMeta takes a second to answer that it does not know a container.
type slowMeta struct{ *fakeMeta }

func (slowMeta) Container(ctx context.Context, _ string, _ time.Duration) (*kubemeta.ContainerMetadata, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(time.Second):
		return notFoundMeta{}.Container(ctx, "", 0)
	}
}

// Many slow lookups use up a sender's timeout together, and the last one may be short.
func TestTheSendersPatienceIsMeasuredOverThePush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, dump := capturedLogger()
		e := NewEnricher(Config{Meta: slowMeta{}, Logger: log})
		ld := plog.NewLogs()
		for i := range 10 {
			ld.ResourceLogs().AppendEmpty().Resource().Attributes().PutStr("container.id", fmt.Sprintf("cafe%02d", i))
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5100*time.Millisecond)
		defer cancel()
		e.EnrichLogs(ctx, ld)
		if out := dump(); !strings.Contains(out, "elapsed=5.1s") {
			t.Errorf("want the 5.1s the sender waited, not the last lookup's 0.1s:\n%s", out)
		}
	})
}
