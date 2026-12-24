// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

func TestStatus(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.statusEvery = 30 * time.Millisecond
	stop := startTailer(t, tl)
	defer stop()

	rateLines(t, dir, 0, 3)
	testsupport.WaitFor(t, "3 records", func() bool { return len(exp.get()) == 3 })

	testsupport.WaitFor(t, "a caught-up file status", func() bool {
		for _, fs := range tl.Status() {
			if fs.Path != "" && fs.Committed > 0 && fs.Lag == 0 && fs.Resolved {
				return true
			}
		}
		return false
	})

	st := tl.Status()
	if len(st) != 1 || st[0].ContainerID == "" || st[0].Size != st[0].Committed {
		t.Fatalf("status = %+v", st)
	}
}

// The -race exerciser for the published snapshot: concurrent /debug/tailer requests while
// the sweep goroutine publishes and the file grows.
func TestStatusConcurrentScrape(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.statusEvery = 10 * time.Millisecond // publish often
	stop := startTailer(t, tl)
	defer stop()

	// The handler as cmd/kubescrape-agent wires it.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/tailer", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(tl.Status())
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	duration := time.Second
	if testing.Short() {
		duration = 300 * time.Millisecond
	}
	done := make(chan struct{})

	// Keep the file growing, so positions and lag change under the scrapes.
	var wg sync.WaitGroup
	wg.Go(func() {
		i := 0
		for {
			select {
			case <-done:
				return
			default:
			}
			i++
			writeLog(t, dir, fmt.Sprintf("%s stdout F line %d", timeNowCRI(), i))
			time.Sleep(2 * time.Millisecond)
		}
	})

	// The default transport keeps 2 idle connections per host, so 16 looping goroutines
	// would redial constantly and exhaust the ephemeral ports, failing the GETs.
	client := &http.Client{Transport: &http.Transport{MaxIdleConns: 64, MaxIdleConnsPerHost: 64}}
	defer client.CloseIdleConnections()

	var scrapes, failures atomic.Int64
	for range 16 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				resp, err := client.Get(srv.URL + "/debug/tailer")
				if err != nil {
					failures.Add(1)
					return
				}
				var got []FileStatus
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &got) != nil {
					failures.Add(1)
					return
				}
				for _, fs := range got {
					if fs.Lag < 0 || fs.Committed < 0 || fs.ReadPos < 0 {
						failures.Add(1)
						return
					}
				}
				scrapes.Add(1)
			}
		})
	}

	time.Sleep(duration)
	close(done)
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("%d scrape failures", failures.Load())
	}
	if scrapes.Load() == 0 {
		t.Fatal("no scrapes completed")
	}
	testsupport.WaitFor(t, "status to include the file", func() bool { return len(tl.Status()) == 1 })
	t.Logf("status scrapes: %d in %v (%.0f/s)", scrapes.Load(), duration, float64(scrapes.Load())/duration.Seconds())
}

// Stalled means a segment's replay cannot proceed, and an alert selects on it. A large
// segment being replayed one byte budget at a time is healthy and must not raise it.
func TestStalledIsNotRaisedForAHealthyBudgetCutReplay(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	rot := path + ".1"
	// Fixed-width timestamps, so that the byte budget from the first line admits one line
	// per pass; RFC3339Nano trims zeros.
	var lines []string
	for i := range 8 {
		lines = append(lines, fmt.Sprintf("2026-07-05T10:00:%02dZ stdout F seg-%d", i, i))
	}
	writeLines(t, rot, lines...)
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F tail-one")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.MaxBytesPerSweep = len(lines[0]) + 1 // one line per pass: 8 passes
	tl.scanDir(tl.loadCheckpoints(), true)

	f := tl.files[path]
	for range 4 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		if f.segmentsFed {
			t.Fatal("setup: the replay finished too early to model a budget-cut one")
		}
		tl.publishStatus()
		for _, fs := range tl.Status() {
			if fs.Stalled {
				t.Fatalf("a progressing budget-cut replay reported STALLED (segments=%d committed=%d): "+
					"the gauge's documented alert fires on every outage recovery", fs.Segments, fs.Committed)
			}
		}
		if got := obs.LogSegmentsStalled.Value(); got != 0 {
			t.Fatalf("kubescrape_log_segments_stalled = %v during a healthy replay, want 0", got)
		}
	}

	// Control: an unreadable source raises it.
	wo, err := os.OpenFile(rot, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wo.Close() })
	f.segments[0].fd = wo
	tl.stallLimit = time.Hour // stay stalled instead of giving up
	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	tl.publishStatus()
	if got := obs.LogSegmentsStalled.Value(); got != 1 {
		t.Fatalf("kubescrape_log_segments_stalled = %v with an unreadable segment gating the tail, want 1", got)
	}
}
