// SPDX-License-Identifier: MIT

package promscrape

// Nothing in the warnOnce table ever expires, so reaching maxWarnKeys suppresses every
// FUTURE distinct warning for the life of the process (clearing it instead would be a
// permanent storm).
//
// That makes the KEY a security boundary: anything that can mint distinct keys, such as
// text from a SCRAPED BODY or a monitor's free-form field VALUE, can silence this package's
// diagnostics.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// recordingLogger captures rendered lines so a test can assert HOW MANY warnings were
// emitted and WHICH, the saturation notice in particular.
func recordingLogger() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

// mixedHistogramFamily carries BOTH representations, which is what makes protoFamily
// report. The name is the attacker-controlled part.
func mixedHistogramFamily(name string) *dto.MetricFamily {
	native := &dto.Metric{
		Label: []*dto.LabelPair{{Name: new("svc"), Value: new("a")}},
		Histogram: &dto.Histogram{
			SampleCount: new(uint64(3)), SampleSum: new(0.9),
			Schema: new(int32(2)), ZeroThreshold: new(1e-9), ZeroCount: new(uint64(1)),
			PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
			PositiveDelta: []int64{2},
		},
	}
	classic := &dto.Metric{
		Label: []*dto.LabelPair{{Name: new("svc"), Value: new("b")}},
		Histogram: &dto.Histogram{
			SampleCount: new(uint64(4)), SampleSum: new(1.5),
			Bucket: []*dto.Bucket{
				{UpperBound: new(0.5), CumulativeCount: new(uint64(3))},
				{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(4))},
			},
		},
	}
	return &dto.MetricFamily{Name: new(name), Type: dto.MetricType_HISTOGRAM.Enum(), Metric: []*dto.Metric{native, classic}}
}

// A target serving mixed, uniquely named histogram families must not mint a permanent key
// per family: one scrape would fill the table and suppress every later complaint in this
// package.
func TestScrapedBodyCannotMintWarnKeys(t *testing.T) {
	log, dump := recordingLogger()
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, Targets: staticTargets{},
		Exporter: &captureExporter{}, StartTime: time.Now(), Logger: log,
	})
	s.cfg.Kubelet.TokenFile = filepath.Join(t.TempDir(), "never-existed")
	s.kubeletToken = bearer.NewFile(s.cfg.Kubelet.TokenFile, log)

	fams := make([]*dto.MetricFamily, 0, maxWarnKeys*2)
	for i := range maxWarnKeys * 2 {
		fams = append(fams, mixedHistogramFamily(fmt.Sprintf("attack_bucket_shape_%d", i)))
	}
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	ss := s.newScrapeSession(context.Background(), cb, pipelineTargets,
		"http://10.4.0.1:9090/metrics", "servicemonitor:monitoring/api", nil, true)
	if _, err := ss.parseProtoAndExport(strings.NewReader(string(protoBody(t, fams...)))); err != nil {
		t.Fatal(err)
	}

	if got := s.warned.Len(); got != 1 {
		t.Errorf("the dedupe table holds %d keys after one scrape of %d uniquely named mixed families, want 1: the target is choosing the keys",
			got, len(fams))
	}
	if strings.Contains(dump(), "dedupe table is full") {
		t.Errorf("a single scrape saturated the warning table:\n%s", firstLines(dump(), 3))
	}

	// An unrelated complaint, later, must still reach the operator.
	const unreadable = "the kubelet bearer token could not be read"
	before := strings.Count(dump(), unreadable)
	if _, err := s.kubeletGet(context.Background(), "https://node:10250/metrics", acceptExposition); err == nil {
		t.Fatal("a kubelet scrape without a readable token succeeded")
	}
	if strings.Count(dump(), unreadable)-before != 1 {
		t.Errorf("an unrelated warning was suppressed after the scrape: the table has been wedged shut:\n%s", firstLines(dump(), 3))
	}
}

// The family name still has to REACH the operator, so it rides as an attribute, clipped: a
// target's megabyte-long name must not land in a log record.
func TestMixedHistogramNamesTheFamilyOnTheLineClipped(t *testing.T) {
	log, dump := recordingLogger()
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, Targets: staticTargets{},
		Exporter: &captureExporter{}, StartTime: time.Now(), Logger: log,
	})
	huge := "h_" + strings.Repeat("x", 64*1024)
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	ss := s.newScrapeSession(context.Background(), cb, pipelineTargets, "http://10.4.0.1:9090/metrics", "wk", nil, true)
	if _, err := ss.parseProtoAndExport(strings.NewReader(string(protoBody(t, mixedHistogramFamily(huge))))); err != nil {
		t.Fatal(err)
	}
	out := dump()
	if !strings.Contains(out, "metric=h_xxxx") {
		t.Errorf("the mixed-representation line does not name the family:\n%s", firstLines(out, 2))
	}
	if len(out) > 4096 {
		t.Errorf("the line carried the whole family name: %d bytes of log for one warning", len(out))
	}
}

// A monitor's duration field is free-form text that anyone with edit rights on one
// ServiceMonitor can rewrite at will, so its value may not be part of the key.
func TestMonitorFieldValueCannotMintWarnKeys(t *testing.T) {
	log, dump := recordingLogger()
	s := New(Config{Interval: time.Minute, Timeout: 5 * time.Second, Logger: log})

	for i := range maxWarnKeys * 2 {
		tgt := testTarget("http://10.4.0.1:9090/metrics")
		tgt.Source, tgt.Monitor = "servicemonitor", "monitoring/api"
		tgt.Interval = fmt.Sprintf("%d pancakes", i)
		if got := s.targetInterval(tgt); got != time.Minute {
			t.Fatalf("targetInterval = %v, want the default", got)
		}
	}
	if got := s.warned.Len(); got != 1 {
		t.Errorf("the dedupe table holds %d keys after %d edits of ONE monitor field, want 1", got, maxWarnKeys*2)
	}
	if strings.Contains(dump(), "dedupe table is full") {
		t.Errorf("editing one CR field saturated the warning table:\n%s", firstLines(dump(), 3))
	}
	// A DIFFERENT monitor still gets through: identity is bounded by the cluster's own
	// objects.
	other := testTarget("http://10.9.9.9:9090/metrics")
	other.Source, other.Monitor, other.Interval = "servicemonitor", "monitoring/other", "10 pancakes"
	s.targetInterval(other)
	if got := s.warned.Len(); got != 2 {
		t.Errorf("a second monitor's broken field was suppressed: table holds %d keys, want 2", got)
	}
}

func TestClipForLogCutsOnARuneBoundary(t *testing.T) {
	// One ASCII byte then 3-byte runes, so the cut lands INSIDE a rune.
	v := "x" + strings.Repeat("€", maxLoggedValueBytes)
	got := clipForLog(v)
	if len(got) > maxLoggedValueBytes+len("…") {
		t.Errorf("clipped value is %d bytes, want <= %d", len(got), maxLoggedValueBytes+len("…"))
	}
	if strings.ContainsRune(got, '�') {
		t.Errorf("clip cut a rune in half: %q", got)
	}
	if short := "10 pancakes"; clipForLog(short) != short {
		t.Errorf("clipForLog rewrote a short value: %q", clipForLog(short))
	}
}

func firstLines(s string, n int) string {
	lines := strings.SplitN(s, "\n", n+1)
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, "\n")
}

// This table lives for the PROCESS, so a cluster that keeps creating owner-less annotated
// pods (kubectl run, debug pods) would mint one permanent key per incarnation. They are
// keyed by namespace alone.
func TestOwnerlessPodsDoNotChurnWarnKeys(t *testing.T) {
	keys := map[string]bool{}
	for i := range 4096 {
		keys[warnTarget(podTargetIn("debug", fmt.Sprintf("shell-%d", i), nil))] = true
	}
	if len(keys) != 1 {
		t.Fatalf("%d owner-less pod incarnations minted %d warn keys, want 1 — %d of them wedge the table shut for the process",
			4096, len(keys), maxWarnKeys)
	}

	// The distinctions that MATTER are kept: namespace, source, and the workload root of an
	// owned pod.
	distinct := map[string]bool{}
	for _, tgt := range []kubemeta.ScrapeTarget{
		podTargetIn("debug", "shell-1", nil),
		podTargetIn("other", "shell-1", nil),
		podTargetIn("debug", "web-1", []kubemeta.Owner{{Kind: "Deployment", Name: "web"}}),
		podTargetIn("debug", "api-1", []kubemeta.Owner{{Kind: "Deployment", Name: "api"}}),
	} {
		distinct[warnTarget(tgt)] = true
	}
	if len(distinct) != 4 {
		t.Fatalf("namespace/owner distinctions collapsed into %d keys, want 4", len(distinct))
	}
}

// podTargetIn is an annotation-discovered POD target: no Service and no
// Monitor, so warnTarget reaches its pod arms.
func podTargetIn(namespace, name string, owners []kubemeta.Owner) kubemeta.ScrapeTarget {
	return kubemeta.ScrapeTarget{
		URL:    "http://10.4.0.1:9090/metrics",
		Source: "pod",
		Pod:    kubemeta.Pod{Namespace: namespace, Name: name, Owners: owners},
	}
}
