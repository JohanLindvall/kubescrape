// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Probing the ids of a push's data points must not spend the allowance the
// resource's own attribution is paid from, or a sender with thousands of
// unresolvable point ids comes out unenriched itself.
func TestAttributionSurvivesABudgetExhaustingProbeWalk(t *testing.T) {
	meta := &recordingMeta{fakeMeta: newMeta()}
	e := NewEnricher(Config{Meta: meta, MetricsMode: MetricsAuto})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("container.id", "cafe01") // resolvable
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints()
	points := maxLookupsPerRequest + 10
	for i := range points {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("bogus-%d", i))
	}

	out := e.EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != points {
		t.Fatalf("forwarded %d points, want all %d", got, points)
	}
	a := out.ResourceMetrics().At(0).Resource().Attributes()
	if v, ok := a.Get("k8s.pod.name"); !ok || v.Str() != "web-1" {
		t.Errorf("k8s.pod.name = %q (present=%v), want web-1: the probe walk spent the sender's attribution budget", v.Str(), ok)
	}
	if meta.calls > maxLookupsPerRequest {
		t.Errorf("lookups = %d, want <= %d: the reserved share must not raise the total", meta.calls, maxLookupsPerRequest)
	}
}

// One id-less resource whose point names an object settles the push: it has to
// split. That check needs no lookup, so it must finish before the walk for
// foreign ids, which spends the lookup budget.
func TestResourceIDPassPrecedesThePointWalk(t *testing.T) {
	meta := &recordingMeta{fakeMeta: newMeta()}
	e := NewEnricher(Config{Meta: meta, MetricsMode: MetricsAuto, Wait: 3 * time.Second})

	md := pmetric.NewMetrics()
	rm0 := md.ResourceMetrics().AppendEmpty()
	rm0.Resource().Attributes().PutStr("container.id", "cafe01")
	dps := rm0.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints()
	for i := range 5000 {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("container.id", fmt.Sprintf("bogus-%d", i))
	}
	// No id of its own but a point naming an object, so resource mode cannot
	// suffice whatever rm0's points say.
	rm1 := md.ResourceMetrics().AppendEmpty()
	rm1.Resource().Attributes().PutStr("service.name", "no-id-here")
	dp := rm1.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.Attributes().PutStr("k8s.pod.uid", "pod-uid-2")

	e.EnrichMetrics(context.Background(), md)

	// A wait-free container lookup is a probe (attribution carries
	// Config.Wait), and none may be issued for a decision already made.
	for id, waits := range meta.waits {
		for _, w := range waits {
			if w == 0 {
				t.Fatalf("probed %s while a later resource already decided the answer", id)
			}
		}
	}
}

// blockingMeta parks every waited container lookup for its full wait, as the
// metadata service does for an id that never appears, and records the waits.
type blockingMeta struct {
	*fakeMeta
	mu    sync.Mutex
	waits []time.Duration
}

func (b *blockingMeta) Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error) {
	b.mu.Lock()
	b.waits = append(b.waits, wait)
	b.mu.Unlock()
	if wait > 0 {
		time.Sleep(wait)
	}
	return b.fakeMeta.Container(ctx, id, wait)
}

// ghostLogs is one ResourceLogs per distinct container id that never resolves.
func ghostLogs(ids int) plog.Logs {
	ld := plog.NewLogs()
	for i := range ids {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("container.id", fmt.Sprintf("ghost-%d", i))
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	}
	return ld
}

// The count budget does not bound time: each fabricated id would park for the
// full wait, serially, while the handler holds its slot and byte charge. Total
// waits are clamped to lookupWaitBudgetFactor x Wait, and later lookups run
// wait-free.
func TestWaitBudgetBoundsARequestsBlockedTime(t *testing.T) {
	const wait = 25 * time.Millisecond
	const ids = 12
	meta := &blockingMeta{fakeMeta: newMeta()}
	e := NewEnricher(Config{Meta: meta, Wait: wait})

	start := time.Now()
	e.EnrichLogs(context.Background(), ghostLogs(ids))
	elapsed := time.Since(start)

	if len(meta.waits) != ids {
		t.Fatalf("lookups = %d, want %d: the wait budget must not spend the count budget", len(meta.waits), ids)
	}
	var granted time.Duration
	zeroed := 0
	for _, w := range meta.waits {
		granted += w
		if w == 0 {
			zeroed++
		}
	}
	if budget := lookupWaitBudgetFactor * wait; granted > budget {
		t.Errorf("granted waits sum to %v, want <= the %v budget", granted, budget)
	}
	if zeroed == 0 {
		t.Error("no lookup ran wait-free: the push should have exhausted the wait budget")
	}
	// Generous slack: unbounded stacking is ids x wait.
	if limit := time.Duration(ids-2) * wait; elapsed >= limit {
		t.Errorf("the handler blocked %v; the budget bounds it well under %v", elapsed, limit)
	}
}

// A push resolving one id, such as an app racing the kubelet with its own,
// must be granted the full configured wait.
func TestSingleIDPushKeepsItsFullWait(t *testing.T) {
	const wait = 5 * time.Millisecond
	meta := &blockingMeta{fakeMeta: newMeta()}
	e := NewEnricher(Config{Meta: meta, Wait: wait})

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("container.id", "cafe01")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()

	e.EnrichLogs(context.Background(), ld)

	if len(meta.waits) != 1 || meta.waits[0] != wait {
		t.Errorf("granted waits = %v, want exactly [%v]", meta.waits, wait)
	}
	if v, ok := rl.Resource().Attributes().Get("k8s.pod.name"); !ok || v.Str() != "web-1" {
		t.Errorf("k8s.pod.name = %q (present=%v), want web-1", v.Str(), ok)
	}
}

// The budget is charged by time elapsed, not waits requested, so lookups that
// return at once leave it intact for the ids that park.
func TestFastLookupsSpendNoWaitBudget(t *testing.T) {
	const wait = 250 * time.Millisecond
	const ids = 20
	meta := &recordingMeta{fakeMeta: newMeta()} // records waits, returns instantly
	e := NewEnricher(Config{Meta: meta, Wait: wait})

	e.EnrichLogs(context.Background(), ghostLogs(ids))

	if got := len(meta.waits); got != ids {
		t.Fatalf("distinct ids looked up = %d, want %d", got, ids)
	}
	for id, waits := range meta.waits {
		for _, w := range waits {
			if w != wait {
				t.Fatalf("lookup for %s granted %v, want the full %v: fast lookups must not spend the budget", id, w, wait)
			}
		}
	}
}
