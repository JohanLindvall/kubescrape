// SPDX-License-Identifier: MIT

package events

// How the reader recovers a position that the API server no longer holds: it lists the
// backlog again, filters it by the watermark, and holds the position until every listed
// entry has been exported.

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Where the resourceVersion was found to have expired: label values of obs.EventRelists and
// obs.EventGapDiscarded.
const (
	stageWatch  = "watch"  // the watch itself returned Gone / Expired
	stageReplay = "replay" // a paginated backlog list lost its snapshot mid-walk
)

// replaySlack widens the replay boundary for the reporters' unsynchronised clocks and
// metav1.Time's truncation to seconds. An event let through twice is a duplicate; one
// excluded is lost.
const replaySlack = time.Minute

// replayPageSize bounds one backlog page. The backlog can be six figures, and one unpaged
// response could exceed the singleton's 256Mi limit.
const replayPageSize = 500

const replayProgressEvery = 10 * time.Second

// replayBacklog lists the backlog and returns the revision that the watch after it must
// start at. A watch from "" would deliver the same events, but only a list says where the
// backlog ends, and its snapshot revision is a boundary that no item exceeds.
//
// Not client-go's pager.ListPager: on an expired continue token its FullListIfExpired lists
// everything unpaged, and its per-item callback hides the page boundaries needed here.
//
// The watch starts at the first page's snapshot, so after a long walk it can fail Gone and
// cause another replay. A completed walk has exported its tail and committed, so the next
// one is filtered; one aborted midway exports its events again.
func (r *Reader) replayBacklog(ctx context.Context) (string, error) {
	// No ResourceVersion: a quorum read, so the watch cannot start behind the newest state.
	opts := metav1.ListOptions{Limit: replayPageSize}
	pages, listed, kept := 0, 0, 0
	walkStarted := time.Now()
	walkLogged := walkStarted
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		list, err := r.cfg.Client.CoreV1().Events(r.cfg.Namespace).List(ctx, opts)
		if err != nil {
			if isExpired(err) {
				// The snapshot behind the continue token expired. A new snapshot has
				// another revision and cannot complete the pages already read, so start
				// over.
				r.expire(stageReplay)
			}
			return "", fmt.Errorf("listing the event backlog: %w", err)
		}
		if r.replayRV == "" {
			// Every page of a continued list is served from the FIRST page's
			// snapshot, so this revision covers the whole walk.
			r.replayRV = list.ResourceVersion
		}
		for i := range list.Items {
			ok, err := r.replayItem(ctx, &list.Items[i])
			if err != nil {
				// ctx ended. The replay is unsecured, so the next stream lists again.
				return "", err
			}
			if ok {
				kept++
			}
		}
		listed += len(list.Items)
		pages++
		// The walk blocks the reader's only goroutine and can be long; without this line it
		// looks like a wedge.
		if time.Since(walkLogged) >= replayProgressEvery {
			walkLogged = time.Now()
			r.log.Info("replaying the event backlog", "pages", pages,
				"listed", listed, "kept", kept, "elapsed", time.Since(walkStarted).Round(time.Second))
		}
		if list.Continue == "" {
			break
		}
		if list.Continue == opts.Continue {
			// An error, not a break: breaking would secure a replay that was only partly
			// read. A page limit would do the same to a large backlog.
			return "", fmt.Errorf("the event backlog list repeated its continue token after %d pages", pages)
		}
		opts.Continue = list.Continue
	}
	if r.replayRV == "" {
		// The watch could then only start at "", and nothing could secure the replay. Run
		// retries with the relist still armed.
		return "", errors.New("the event backlog list carries no resourceVersion; the watch after it cannot be positioned")
	}
	// The watch delivers only what is newer than the snapshot, so the watermark filter must
	// not touch it.
	r.replaying = false
	// Read before securing, which clears it: a watch from "" would deliver the whole
	// backlog.
	rv := r.replayRV
	r.noteSeen(rv)
	// Export the tail before the watch is opened. If the snapshot has expired the watch
	// fails, and with the tail still owed every lap would replay the whole backlog. Wait
	// until it lands: with no watch open nothing is missed, while the watch loop would shed
	// at the cap.
	if err := r.exportUntil(ctx, 0); err != nil {
		return "", err
	}
	r.log.Info("replayed the event backlog", "resourceVersion", rv,
		"pages", pages, "listed", listed, "kept", kept, "awaitingExport", r.replayOwed,
		"elapsed", time.Since(walkStarted).Round(time.Millisecond))
	// Secures a backlog that was empty, entirely filtered or already flushed.
	r.maybeSecureReplay()
	return rv, nil
}

// replayItem consumes one backlog item and reports whether it was kept.
//
// At the cap the walk waits for an export instead of reading on: ingest would shed entries
// that are still in the API server, and the replay would be secured without them. The error
// is ctx's, returned when that wait was cut short.
func (r *Reader) replayItem(ctx context.Context, e *corev1.Event) (bool, error) {
	// Checked per item, not only per page: under a dead context every pod lookup fails, so
	// the final flush would export the rest of the page unresolved, and the successor would
	// export it again resolved.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !r.wanted(e) {
		return false, nil
	}
	if limit := r.retainCap(); len(r.batch) >= limit {
		if err := r.exportUntil(ctx, limit-1); err != nil {
			return false, err
		}
	}
	r.ingest(ctx, e)
	// Counted before the flush: settle retires owed entries, so one counted after the flush
	// that exported it would hold the position forever.
	r.replayOwed++
	r.flushIfFull(ctx)
	return true, nil
}

// exportUntil exports until at most keep entries remain, retrying in place with backoff.
// The error is ctx's.
//
// Only the backlog walk may wait like this. A watch would stall behind it and fall out of
// the API server's window, so that path paces its retries (flushDue) and sheds at the cap.
func (r *Reader) exportUntil(ctx context.Context, keep int) error {
	bo := backoff.New(r.cfg.RestartBackoff)
	for len(r.batch) > keep {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.tryFlush(ctx) {
			bo.Reset()
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		bo.Sleep(ctx)
	}
	return nil
}

// expire drops the committed resourceVersion so the next stream relists,
// keeping the watermark to filter the replay.
func (r *Reader) expire(stage string) {
	r.committed.ResourceVersion = ""
	// A bookmark carried into the replay would secure it while the backlog is only partly
	// read.
	r.pendingRV = ""
	// The in-process resume point expired with it.
	r.seenRV = ""
	// Never disarm an armed relist: loadPosition arms one with a zero watermark, and an
	// unsecured replay keeps its watermark in heldWatermark. Otherwise only a reader that
	// has exported something replays; a cold one follows the start mode.
	r.relist = r.relist || !r.committed.Watermark.IsZero() || !r.heldWatermark.IsZero()
	// Counted as a relist only when the next stream does replay; the other outcome discards
	// the gap.
	if r.relist || r.cfg.StartMode == StartBeginning {
		obs.EventRelists.WithLabelValues(stage).Inc()
		// Info: a relist is not loss, but it explains the duplicates that follow.
		r.log.Info("the stored resourceVersion aged out of the api server's watch window; replaying the event backlog and filtering it by the exported watermark",
			"stage", stage, "watermark", r.committed.Watermark)
		return
	}
	// This is loss, so it has a counter of its own.
	obs.EventGapDiscarded.WithLabelValues(stage).Inc()
	r.log.Warn("event watch expired before anything was exported; restarting per the start mode and discarding the gap",
		"stage", stage, "startMode", r.cfg.StartMode)
}

// wanted filters a replayed event against the watermark.
//
// It must apply only to the backlog list (replaying). Timestamps come from the reporter's
// clock, so on a watch it would silently drop every event of a reporter whose clock trails
// the watermark, and a watch re-delivers nothing that needs filtering.
func (r *Reader) wanted(e *corev1.Event) bool {
	if !r.replaying || r.replayFrom.IsZero() {
		return true
	}
	when := eventTime(e)
	return when.IsZero() || !when.Before(r.replayFrom)
}

// maybeSecureReplay secures the replay once the last page is read and every entry it
// contributed is settled or shed.
func (r *Reader) maybeSecureReplay() {
	if r.replaySecured || r.replaying || r.replayOwed > 0 {
		return
	}
	r.secureReplay()
}

// secureReplay marks the replay's backlog fully exported: it releases the position, commits
// the list snapshot's revision and folds in the held watermark. It does nothing outside a
// replay.
func (r *Reader) secureReplay() {
	if r.replaySecured && r.heldWatermark.IsZero() {
		return
	}
	r.replaySecured = true
	// The snapshot's revision, not the entries' maximum: everything up to it is handled,
	// and on an idle cluster the lower one would expire again.
	if r.replayRV != "" && newerRV(r.replayRV, r.committed.ResourceVersion) {
		r.committed.ResourceVersion = r.replayRV
	}
	r.replayRV, r.replayOwed = "", 0
	if r.heldWatermark.After(r.committed.Watermark) {
		r.committed.Watermark = r.heldWatermark
	}
	r.heldWatermark = time.Time{}
	if r.committed.ResourceVersion != "" {
		r.relist = false
	}
}
