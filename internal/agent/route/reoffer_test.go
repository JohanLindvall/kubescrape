// SPDX-License-Identifier: MIT

package route

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
)

// nopInner is the buffered chain's collector, never reached because the drain
// does not run.
type nopInner struct{}

func (nopInner) ExportLogs(context.Context, plog.Logs) error          { return nil }
func (nopInner) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

// spoolingRouter has a disk buffer as the default chain, which accepts by
// spooling, and one tenant route that is down.
func spoolingRouter(t *testing.T, routeErr error) (*Router, *otlpexport.Buffered) {
	t.Helper()
	buf, err := otlpexport.OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = buf.Close() })
	quiet := slog.New(slog.DiscardHandler)
	def := otlpexport.NewBuffered(nopInner{}, buf, nil, nil, time.Millisecond, quiet)
	down := &capDest{err: routeErr}
	return New(def, []Destination{{Name: "team-a", Namespaces: []string{"team-a-*"}, Exporter: down}}), def
}

// offerUntilGivenUp retries like the tailer's exportWithRetry, cycles times
// over, and returns the last error.
func offerUntilGivenUp(ctx context.Context, r *Router, cycles int) error {
	var err error
	for range cycles {
		err = otlpexport.Retry(ctx, 3, time.Millisecond, func() error {
			return r.ExportLogs(ctx, nsLogs("default", "team-a-web"))
		})
	}
	return err
}

// A producer that re-offers its batch until it lands must not spool the default
// share on every attempt while a route is down: each copy is a duplicate that
// also uses up the shared -buffer-max-bytes. Unmarked producers never send
// again, so for them every share goes out on every attempt.
func TestReofferedPayloadDoesNotSpoolTheDefaultSharePerAttempt(t *testing.T) {
	transient := errors.New("connection refused")

	r, buffered := spoolingRouter(t, transient)
	err := offerUntilGivenUp(Reoffer(context.Background()), r, 5)
	if err == nil || otlpexport.IsPermanent(err) {
		t.Fatalf("export = %v, want the route's transient failure (the producer must retry, not drop)", err)
	}
	if got := buffered.Stats()["logs"].Backlog; got != 0 {
		t.Errorf("a re-offered payload spooled %d bytes of default share across 15 failed attempts, want 0: "+
			"the retry would deliver it, so every copy is a duplicate", got)
	}

	r, buffered = spoolingRouter(t, transient)
	if err := offerUntilGivenUp(context.Background(), r, 5); err == nil {
		t.Fatal("the route is down; the export must fail")
	}
	if buffered.Stats()["logs"].Backlog == 0 {
		t.Error("an unmarked payload's default share was withheld; a single-shot producer would lose it")
	}
}

// No retry can deliver a permanently rejected route share, and the producer
// will drop the batch, so the default share must not be withheld.
func TestReofferedPayloadStillDeliversTheDefaultShareWhenNoRetryCanHelp(t *testing.T) {
	r, buffered := spoolingRouter(t, &otlpexport.HTTPStatusError{Code: 400})
	err := r.ExportLogs(Reoffer(context.Background()), nsLogs("default", "team-a-web"))
	if !otlpexport.IsPermanent(err) {
		t.Fatalf("export = %v, want the route's permanent rejection", err)
	}
	if buffered.Stats()["logs"].Backlog == 0 {
		t.Error("the default share was withheld behind a route rejection no retry can clear; the producer " +
			"drops the batch next, so it would never be delivered")
	}

	def, ok := &capDest{}, &capDest{}
	r = New(def, []Destination{{Name: "team-a", Namespaces: []string{"team-a-*"}, Exporter: ok}})
	if err := r.ExportLogs(Reoffer(context.Background()), nsLogs("default", "team-a-web")); err != nil {
		t.Fatal(err)
	}
	if len(def.logs) != 1 || len(ok.logs) != 1 {
		t.Errorf("default got %d payloads and the route %d, want 1 each", len(def.logs), len(ok.logs))
	}
}

// Every shutdown flush uses these wrappers.
func TestReofferSurvivesDetachedContexts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(Reoffer(context.Background())), time.Second)
	defer cancel()
	if !Reoffered(ctx) {
		t.Fatal("the Reoffer marker did not survive WithoutCancel + WithTimeout")
	}
	if Reoffered(context.Background()) {
		t.Fatal("an unmarked context reads as Reoffered")
	}
}

// The roster in reoffer.go ("Who marks" / "Who must NOT mark") claims to be
// exhaustive, so this pins the marks per file. A wrong mark withholds a default
// share nobody will send again: verify a new marker's failure path, add it to
// that list, then update the map.
var reofferMarkers = map[string]struct {
	n      int
	roster string
}{
	"internal/agent/tailer/flush.go":        {1, "agent/tailer"},
	"internal/agent/events/flush.go":        {1, "agent/events"},
	"internal/agent/journald/journald.go":   {1, "agent/journald"},
	"internal/agent/azurediag/azurediag.go": {1, "agent/azurediag"},
}

func TestReofferRosterNamesEveryProducerThatMarks(t *testing.T) {
	root := moduleRoot(t)
	got := map[string]int{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Dot-directories hold .git and nested worktrees.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			switch d.Name() {
			case "vendor", "bin", "hack":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if n := strings.Count(string(b), "route.Reoffer("); n > 0 {
			rel, _ := filepath.Rel(root, path)
			got[filepath.ToSlash(rel)] = n
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for file, n := range got {
		want, ok := reofferMarkers[file]
		if !ok {
			t.Errorf("%s marks route.Reoffer (%d site(s)) and is not in the roster map: verify that a failed "+
				"export's records come back until delivered, add it to reoffer.go's \"Who marks\" list, then here",
				file, n)
			continue
		}
		if n != want.n {
			t.Errorf("%s has %d route.Reoffer marks, the roster map expects %d: re-read reoffer.go's list",
				file, n, want.n)
		}
	}
	b, err := os.ReadFile(filepath.Join(root, "internal", "agent", "route", "reoffer.go"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	start, end := strings.Index(doc, "Who marks"), strings.Index(doc, "Who must NOT mark")
	if start < 0 || end < start {
		t.Fatal("reoffer.go no longer carries the \"Who marks\" / \"Who must NOT mark\" pair")
	}
	var names []string
	for file, m := range reofferMarkers {
		if _, ok := got[file]; !ok {
			t.Errorf("%s no longer marks route.Reoffer; drop it from the roster map and reoffer.go's list", file)
		}
		if !strings.Contains(doc[start:end], m.roster) {
			t.Errorf("reoffer.go's \"Who marks\" list does not name %q, which marks route.Reoffer", m.roster)
		}
		names = append(names, m.roster)
	}
	sort.Strings(names)
	t.Logf("roster covers %v", names)
}

// moduleRoot walks up from the test's directory to the module root.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test's working directory")
		}
		dir = parent
	}
}
