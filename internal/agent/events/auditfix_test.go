// SPDX-License-Identifier: MIT

package events

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// listingClient answers List with a fixed revision, which is what the cold
// skip-the-backlog start takes.
func listingClient(rv string) *fake.Clientset {
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: rv}}, nil
	})
	return client
}

// The replay filter belongs to the backlog walk only. The watch after it delivers
// live events, and filtering those would silently drop every event from a reporter
// whose clock trails the boundary by more than replaySlack.
//
// The second half forces `replaying` on, which stream() cannot produce: with the flag
// clear wanted() accepts everything, so a filter wrongly added to handle would go
// unnoticed.
func TestAuditFixSecuredReplayDoesNotFilterLiveEvents(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1})
	base := time.Now()
	r.replaying, r.replaySecured = true, false
	r.replayFrom = base

	lagging := event("lagging", "OOMKilling", "m", "Warning", "9", 1, base.Add(-5*time.Minute))
	if r.wanted(lagging) {
		t.Fatal("an in-flight backlog walk must still filter against the frozen watermark")
	}
	r.replaying = false
	if !r.wanted(lagging) {
		t.Fatal("a live event was dropped after the backlog was read: the filter belongs to the backlog")
	}

	// Even in the state where wanted() rejects this event, asserted above, handle
	// must export it.
	r.replaying, r.replaySecured = true, false
	if err := r.handle(context.Background(), watch.Event{Type: watch.Added, Object: lagging}); err != nil {
		t.Fatal(err)
	}
	if got := len(exp.records()); got != 1 {
		t.Fatalf("exported %d records for a lagging-clock live event, want 1: the watch path must never "+
			"apply the replay watermark", got)
	}
}

// Without a watermark an expiry discards the gap instead of relisting, so counting it
// in obs.EventRelists would hide the loss.
func TestAuditFixWatermarklessExpiryIsNotCountedAsARelist(t *testing.T) {
	client := listingClient("999")
	before := obs.EventRelists.WithLabelValues("auditfix").Value()

	r := New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	r.expire("auditfix")
	if r.relist {
		t.Fatal("precondition: a zero watermark cannot arm a relist")
	}
	if got := obs.EventRelists.WithLabelValues("auditfix").Value(); got != before {
		t.Fatalf("EventRelists rose by %v for an expiry that relisted nothing", got-before)
	}

	r = New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	r.committed.Watermark = time.Now().Add(-time.Minute)
	r.expire("auditfix")
	if !r.relist {
		t.Fatal("precondition: an exported watermark arms the relist")
	}
	if got := obs.EventRelists.WithLabelValues("auditfix").Value(); got != before+1 {
		t.Fatalf("EventRelists delta = %v for a real relist, want 1", got-before)
	}
}

// expire must never disarm an armed relist. An unreadable position arms one with a
// zero committed watermark, and an unsecured replay keeps its high-water in
// heldWatermark; judging by the committed watermark alone would discard the gap.
func TestAuditFixExpireKeepsArmedRelistAndHeldExports(t *testing.T) {
	client := listingClient("999")

	// Armed by loadPosition, nothing exported: a watch that expires before the
	// replay secures must relist again.
	r := New(Config{Client: client}) // StartMode defaults to auto
	r.relist = true
	before := obs.EventRelists.WithLabelValues("auditfix-armed").Value()
	r.expire("auditfix-armed")
	if !r.relist {
		t.Fatal("expire disarmed a relist armed before anything was exported")
	}
	if got := obs.EventRelists.WithLabelValues("auditfix-armed").Value(); got != before+1 {
		t.Fatalf("EventRelists delta = %v for an armed relist's expiry, want 1", got-before)
	}

	// Exports made during an unsecured replay live in heldWatermark, with the
	// committed watermark still zero.
	r = New(Config{Client: client})
	r.heldWatermark = time.Now().Add(-time.Minute)
	r.expire("auditfix-held")
	if !r.relist {
		t.Fatal("an expiry with held (unsecured) exports must relist, not discard the gap")
	}
}

// Discarding a gap loses events, so it needs a counter of its own.
func TestAuditFixDiscardedGapIsCounted(t *testing.T) {
	client := listingClient("999")
	relistsBefore := obs.EventRelists.WithLabelValues("auditfix-discard").Value()
	discardsBefore := obs.EventGapDiscarded.WithLabelValues("auditfix-discard").Value()

	r := New(Config{Client: client, StartMode: StartEnd})
	r.expire("auditfix-discard")
	if r.relist {
		t.Fatal("precondition: nothing exported and nothing armed cannot relist")
	}
	if got := obs.EventGapDiscarded.WithLabelValues("auditfix-discard").Value(); got != discardsBefore+1 {
		t.Fatalf("EventGapDiscarded delta = %v for a discarded gap, want 1", got-discardsBefore)
	}
	if got := obs.EventRelists.WithLabelValues("auditfix-discard").Value(); got != relistsBefore {
		t.Fatal("a discarded gap must not count as a relist")
	}
}

// An unreadable position is not a cold start: skipping to the current revision would
// discard every event since the predecessor stopped and overwrite the record of where
// that was. Under `auto` it replays instead, at the cost of duplicates.
func TestAuditFixUnreadablePositionReplaysRatherThanSkipping(t *testing.T) {
	ctx := context.Background()
	client := listingClient("999")
	unreadable := failingPositions{err: errors.New("etcdserver: request timed out")}

	r := New(Config{Client: client, Positions: unreadable}) // StartMode defaults to auto
	r.loadPosition(ctx)
	start, err := r.startResourceVersion(ctx)
	if err != nil || !start.replay || !start.redelivers {
		t.Fatalf("start after an unreadable position = (%+v, %v); `auto` must replay the backlog, "+
			"not skip to the current revision", start, err)
	}

	// An explicit start mode is honoured.
	r = New(Config{Client: client, Positions: unreadable, StartMode: StartEnd})
	r.loadPosition(ctx)
	if start, err = r.startResourceVersion(ctx); err != nil || start.rv != "999" || start.replay {
		t.Fatalf("start after an unreadable position with -events-start=end = (%+v, %v), want the current revision", start, err)
	}
}

// One Reader serves every leadership term, and an armed relist is its only memory
// that a gap is owed. An unreadable position in the next term must not disarm it, or
// the gap is discarded uncounted.
func TestUnreadablePositionNeverDisarmsAPendingRelist(t *testing.T) {
	ctx := context.Background()
	r := New(Config{Client: listingClient("999"), StartMode: StartEnd})
	// Term one: something was exported, then the revision aged out.
	r.committed = Position{ResourceVersion: "500", Watermark: time.Now().Add(-time.Minute)}
	r.expire(stageWatch)
	if !r.relist {
		t.Fatal("precondition: the expiry must arm a relist")
	}
	r.cfg.Positions = failingPositions{err: errors.New("etcdserver: request timed out")}
	r.loadPosition(ctx)
	start, err := r.startResourceVersion(ctx)
	if err != nil || !start.replay {
		t.Fatalf("start = (%+v, %v) after an unreadable position with a relist pending; want the replay, "+
			"not the current revision — the gap since the expired revision would be discarded uncounted", start, err)
	}
}

type failingPositions struct{ err error }

func (s failingPositions) Load(context.Context) (Position, bool, error) {
	return Position{}, false, s.err
}

func (s failingPositions) Save(context.Context, Position) error { return nil }
