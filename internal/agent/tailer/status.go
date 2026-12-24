// SPDX-License-Identifier: MIT

package tailer

import (
	"cmp"
	"context"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// FileStatus is one tracked file's snapshot, for /debug/tailer. Lag is the bytes on
// disk not yet exported and committed.
type FileStatus struct {
	Path        string `json:"path"`
	Source      string `json:"source,omitempty"`
	ContainerID string `json:"containerId,omitempty"`
	Size        int64  `json:"size"`
	ReadPos     int64  `json:"readPos"`
	Committed   int64  `json:"committed"`
	Lag         int64  `json:"lag"`
	Resolved    bool   `json:"resolved"`
	Compressed  bool   `json:"compressed,omitempty"`
	Segments    int    `json:"segments,omitempty"`
	RateLimited bool   `json:"rateLimited,omitempty"`
	// Stalled: the live tail is gated behind a rotated segment's replay (see
	// file.stalledReplay). Lag grows while it holds; nothing is lost yet.
	Stalled bool `json:"stalled,omitempty"`
	// PodConfigError: the pod's log annotation was unusable and ignored.
	PodConfigError string `json:"podConfigError,omitempty"`
	// Oversized: lines of this file discarded for exceeding MaxEntryBytes.
	Oversized int `json:"oversized,omitempty"`
	// UnresolvedFor: how long this file has been tracked, unread, without its
	// metadata resolving.
	UnresolvedFor string `json:"unresolvedFor,omitempty"`
}

// stalledReplay reports whether the live tail is gated behind a rotated segment that
// is not progressing. It tests the stall clock: a healthy replay is unfinished for
// many sweeps and must not raise the alert gauge.
func (f *file) stalledReplay() bool {
	if f.segmentsFed {
		return false
	}
	for _, sg := range f.segments {
		if !sg.stalledSince.IsZero() {
			return true
		}
	}
	return false
}

// Status returns the most recently published snapshot. Safe from any goroutine.
func (t *Tailer) Status() []FileStatus {
	if s := t.status.Load(); s != nil {
		return *s
	}
	return nil
}

// publishStatus must run on the sweep goroutine, which owns t.files; other
// goroutines read the published snapshot through Status.
func (t *Tailer) publishStatus() {
	out := make([]FileStatus, 0, len(t.files))
	var maxLag, totalLag int64
	var stalled, unresolved, limited, oversized int
	// The longest wait is the least likely to be a container that just started.
	var oldestPath string
	var oldestFor time.Duration
	now := time.Now()
	for _, f := range t.files {
		if f.excluded {
			continue // opted out: nothing is read, lag is not real
		}
		fs := FileStatus{
			Path:        f.path,
			ContainerID: f.containerID,
			ReadPos:     f.readPos,
			Committed:   f.frontier(),
			Resolved:    f.resolved,
			Compressed:  f.compressed,
			Segments:    len(f.segments),
			RateLimited: f.limited,
			Stalled:     f.stalledReplay(),
			Oversized:   f.oversized,

			PodConfigError: f.podConfigErr,
		}
		if !f.resolved && !f.discovered.IsZero() {
			fs.UnresolvedFor = now.Sub(f.discovered).Round(time.Second).String()
		}
		if fs.Stalled {
			stalled++
		}
		if !f.resolved {
			unresolved++
			if !f.discovered.IsZero() {
				if d := now.Sub(f.discovered); d > oldestFor {
					oldestFor, oldestPath = d, f.path
				}
			}
		}
		if f.limited {
			limited++
		}
		oversized += f.oversized
		if f.source != nil {
			fs.Source = f.source.name
		}
		if st, err := os.Stat(f.path); err == nil {
			fs.Size = st.Size()
		} else {
			fs.Size = f.readPos // gone/rotating; best effort
		}
		lag := fs.Size - fs.Committed
		if f.compressed {
			// Size is compressed bytes, the offsets are decompressed; the unread rest
			// is unknowable.
			lag = fs.ReadPos - fs.Committed
		}
		if lag > 0 {
			fs.Lag = lag
			totalLag += lag
			if lag > maxLag {
				maxLag = lag
			}
		}
		out = append(out, fs)
	}
	slices.SortFunc(out, func(a, b FileStatus) int { return cmp.Compare(b.Lag, a.Lag) })
	obs.LogLagMaxBytes.Set(float64(maxLag))
	obs.LogLagTotalBytes.Set(float64(totalLag))
	obs.LogSegmentsStalled.Set(float64(stalled))
	obs.LogFilesUnresolved.Set(float64(unresolved))
	t.status.Store(&out)
	t.lastStatus = now
	t.reportStatus(out, unresolved, limited, oversized, stalled, totalLag, maxLag, oldestPath, oldestFor)
}

// reportStatus logs the periodic summary, and warns about files that stay unresolved,
// which nothing else would show. Age-gated, because every file starts unresolved.
func (t *Tailer) reportStatus(out []FileStatus, unresolved, limited, oversized, stalled int,
	totalLag, maxLag int64, oldestPath string, oldestFor time.Duration,
) {
	if t.log.Enabled(context.Background(), slog.LevelDebug) {
		t.log.Debug("tailer status",
			"files", len(out), "unresolved", unresolved, "bytes", totalLag,
			"maxBytes", maxLag, "stalled", stalled, "rateLimited", limited,
			"oversized", oversized)
	}
	if oldestFor < unresolvedWarnAfter || !t.unresolvedWarn.Allow(unresolvedWarnEvery) {
		return
	}
	t.log.Warn("log files have been tracked without resolving their metadata, so nothing is being read from them",
		"files", unresolved, "path", oldestPath, "wait", oldestFor.Round(time.Second),
		"note", "the files are intact on disk and nothing is lost; check that the metadata service is reachable")
}
