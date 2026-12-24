// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// fileLine is one physical line. Its text carries its number, so no two are equal.
type fileLine struct {
	id         int
	in         *incarnation
	start, end int64 // end is past the newline
	body       int64 // start of the text after the CRI header
	stream     string
	partial    bool
	oversized  bool

	settled      bool // delivered or rejected at least once
	settledEpoch int
}

// onDisk is the text of the line as far as it was written.
func (l *fileLine) onDisk() string {
	return string(l.in.data[l.body:min(l.end-1, int64(len(l.in.data)))])
}

func (l *fileLine) complete() bool { return l.end <= int64(len(l.in.data)) }

// incarnation is one content of the log, from its creation until the log is
// renamed, deleted or truncated.
type incarnation struct {
	id    int
	inode uint64
	data  []byte // on disk
	rest  []byte // of the last line, not yet written
	lines []*fileLine
	file  string // where it is on disk, "" once it is deleted or overwritten

	ended     bool
	truncated bool
	deleted   bool
	hidden    bool
	// seen: it was at the path during a sweep. What comes and goes between two
	// sweeps cannot be noticed.
	seen bool
	// stored: its identity has been in the positions file.
	stored bool
	// storedTo is the highest position of it in the positions file.
	storedTo int64
	// saveFailed: it was at the path during a saveOutage, so a crash can lose its identity.
	saveFailed bool
	// readTo is how much the tailer must have read, and holds in memory if not
	// delivered. A truncation can lose everything past it.
	readTo      int64
	cleanSweeps int

	// Reasons why undelivered lines may be missing at the end.
	forgotten   bool // without a count: nothing on disk shows it
	unreachable bool // must be counted: the tailer owes it but cannot read it
}

type fileRun struct {
	t    *testing.T
	plan filePlan
	dir  string
	path string // as the tailer sees it
	logs string // directory of the log and its rotated files
	live string // the log itself
	tl   *Tailer

	log    []string
	broken []string

	lines        []*fileLine
	incarnations []*incarnation
	at           *incarnation // at the path, nil when there is none
	scripts      map[string][]scriptLine
	rotations    int

	failNext, rejectNext int
	failedAttempts       int
	accepted, rejected   int
	// epoch changes with every event after which lines may be delivered again.
	epoch     int
	newest    map[string]int // by stream: the newest settled line
	joinedGap []joinedGap

	hidden           bool           // the rotated files are
	savesFail        bool           // the positions file cannot be written
	saveOutage       bool           // no save has worked since then
	writtenBefore    positionsWrite // positionsWritten when it began
	stalledFrom      time.Time      // when they were first hidden since a sweep could replay them
	trackedFrom      time.Time      // when the current agent discovered the path, zero while it is not tracked
	opened           bool           // the current agent has read the path
	discoveryUnsaved bool           // a crash now may lose the entry of the path (saveDiscovery)
	discoveryLost    bool           // the last restart did
	lossesAllowed    int
	mayReappear      bool // the agent keeps the position of a path that is absent
	before           fileMetrics
}

// joinedGap is a line left out between two that one record joined.
type joinedGap struct{ line, before, after *fileLine }

// scriptLine is a line that is not yet assigned to an incarnation. A # in its text
// becomes its number.
type scriptLine struct {
	text      string
	partial   bool
	oversized bool
}

type fileMetrics struct {
	lost, torn, oversized, rejected, entries, dropped, impossible float64
}

func readFileMetrics() fileMetrics {
	return fileMetrics{
		lost:      obs.LogPrefixLost.Value() + obs.LogUnresolvedLost.Value(),
		torn:      obs.LogTornFinalLines.Value(),
		oversized: obs.LogOversizedDropped.Value(),
		rejected:  obs.LogPermanentDropped.Value(),
		entries:   obs.LogEntries.Value(),
		dropped:   obs.LogRateLimited.WithLabelValues("drop").Value(),
		impossible: obs.LogReadErrors.Value() + obs.LogEntriesUnmapped.Value() +
			obs.LogDrainErrors.WithLabelValues("file").Value(),
	}
}

const (
	fileStreamRaw = "" // lines without a CRI header, and every line of a plain source
	fileMaxEntry  = 1024
	fileLoop      = "loop"
	fileHiddenDir = "hidden"
	fileGraveyard = "graveyard"
	fileMaxPasses = 400 // that settle may take, more than two stall limits
)

func newFileRun(t *testing.T, parent string, p filePlan) *fileRun {
	t.Helper()
	dir, err := os.MkdirTemp(parent, strconv.FormatInt(p.seed, 10)+"-")
	if err != nil {
		t.Fatal(err)
	}
	r := &fileRun{
		t: t, plan: p, dir: dir,
		logs:    filepath.Join(dir, "logs"),
		scripts: map[string][]scriptLine{},
		newest:  map[string]int{},
		before:  readFileMetrics(),
	}
	for _, sub := range []string{"logs", "links", fileHiddenDir, fileGraveyard} {
		r.must(os.Mkdir(filepath.Join(dir, sub), 0o755))
	}
	r.live = filepath.Join(r.logs, logName)
	r.path = r.live
	if p.symlinked {
		r.path = filepath.Join(dir, "links", logName)
		r.must(os.Symlink(r.live, r.path))
	}
	r.note("%s", p)
	r.startAgent()
	return r
}

func (r *fileRun) must(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
}

func (r *fileRun) note(format string, args ...any) {
	r.log = append(r.log, fmt.Sprintf(format, args...))
}

// fail records a broken rule, once.
func (r *fileRun) fail(rule, format string, args ...any) {
	if slices.ContainsFunc(r.broken, func(b string) bool { return strings.HasPrefix(b, rule+":") }) {
		return
	}
	r.broken = append(r.broken, rule+": "+fmt.Sprintf(format, args...))
	r.note("BROKEN %s", r.broken[len(r.broken)-1])
}

func (r *fileRun) startAgent() {
	cfg := Config{
		Dir:              filepath.Dir(r.path),
		Positions:        mustOpenPositions(r.t, filepath.Join(r.dir, "positions.json")),
		FingerprintBytes: r.plan.fingerprint,
		BatchSize:        r.plan.batchSize,
		MaxEntryBytes:    fileMaxEntry,
		MaxBytesPerSweep: r.plan.bytesPerSweep,
		Multiline:        r.plan.multiline,
		RateLimit:        r.plan.rateLimit,
		RateDrop:         r.plan.rateDrop,
		// Otherwise the content present at a first start is history, not a loss.
		UnknownFiles: "start",
		Metadata:     fakeMeta{},
		Exporter:     r,
	}
	if !r.plan.containerd {
		cfg.Sources = []Source{{Name: "plain", Include: []string{filepath.Join(cfg.Dir, "*.log")}}}
	}
	r.tl = New(cfg)
	r.tl.drainCap = r.plan.drainCap
	r.tl.scanDir(r.tl.loadCheckpoints(), true)
	r.opened, r.trackedFrom, r.discoveryUnsaved = false, time.Time{}, true
	r.noteTracked()
}

func (r *fileRun) noteTracked() {
	if _, tracked := r.tl.files[r.path]; !tracked {
		r.trackedFrom = time.Time{}
		r.discoveryUnsaved = true // the next one
	} else if r.trackedFrom.IsZero() {
		r.trackedFrom = time.Now()
	}
}

// storedPositions returns what is on disk, which the store itself only knows as long as
// its saves work.
func (r *fileRun) storedPositions() map[string]checkpoint {
	if r.plan.failSaves {
		return mustOpenPositions(r.t, filepath.Join(r.dir, "positions.json")).Logs()
	}
	return r.tl.cfg.Positions.Logs()
}

// positionsWritten identifies the last write of the positions file.
func (r *fileRun) positionsWritten() (w positionsWrite) {
	if st, err := os.Stat(filepath.Join(r.dir, "positions.json")); err == nil {
		w = positionsWrite{inodeOf(st), st.ModTime()}
	}
	return w
}

type positionsWrite struct {
	inode uint64
	at    time.Time
}

// failSaves makes the directory of the positions file read-only, or writable again.
func (r *fileRun) failSaves(on bool) {
	if on == r.savesFail {
		return
	}
	mode := os.FileMode(0o755)
	if on {
		mode = 0o555
	}
	if on && !r.saveOutage {
		r.writtenBefore = r.positionsWritten()
	}
	r.must(os.Chmod(r.dir, mode))
	r.savesFail = on
	r.note("saving positions fails=%v", on)
}

func (r *fileRun) close() {
	r.failSaves(false)
	r.releaseAgent()
	r.must(os.RemoveAll(r.dir))
}

func (r *fileRun) releaseAgent() {
	for _, f := range r.tl.files {
		r.tl.release(f)
	}
}

func (r *fileRun) apply(op fileOp) {
	// Every modification gets its own time, as the kernel cannot promise.
	time.Sleep(r.plan.pace)
	rnd := newRand(op.seed)
	switch op.kind {
	case opWrite:
		r.write(rnd)
	case opSweep:
		r.sweep(rnd.IntN(3) > 0, rnd.IntN(3) == 0)
	case opRename:
		r.rename()
		if rnd.IntN(4) > 0 {
			r.write(rnd)
		}
	case opTruncate:
		r.truncate()
		if rnd.IntN(3) > 0 {
			r.write(rnd)
		}
	case opDeleteLive:
		r.deleteLive()
	case opDeleteRotated:
		r.deleteRotated(rnd)
	case opFailExports:
		r.failNext = pick(rnd, 1, 3, 6, 30)
		r.note("fail the next %d export attempts", r.failNext)
	case opRejectExports:
		r.rejectNext = 1 + rnd.IntN(2)
		r.note("reject the next %d exports", r.rejectNext)
	case opSavePositions:
		r.note("save positions")
		r.savePositions()
	case opCrash:
		r.note("crash and restart")
		r.restart()
	case opStop:
		r.note("stop and restart")
		r.stop()
		r.restart()
	case opHideRotated:
		if !r.hidden {
			r.hideRotated()
		} else {
			r.showRotated()
		}
	case opFailSaves:
		r.failSaves(!r.savesFail)
	case opWait:
		d := pick(rnd, 300*time.Millisecond, 1500*time.Millisecond, 11*time.Second, 2*defaultStallLimit)
		r.note("%v pass", d)
		time.Sleep(d)
	}
	r.checkStored()
}

func (r *fileRun) sweep(scan, flush bool) {
	r.note("sweep scan=%v flush=%v", scan, flush)
	r.pass(scan, flush)
}

// pass is what Tailer.Run does on its tickers.
func (r *fileRun) pass(scan, flush bool) {
	ctx := context.Background()
	if scan {
		r.tl.scanDir(nil, false)
	}
	r.noteTracked()
	failures, lost := r.failedAttempts, readFileMetrics().lost
	in := r.at
	if r.trackedFrom.IsZero() {
		in = nil
	}
	if in != nil {
		in.seen = true
	}
	caughtUp := r.caughtUp()
	if !r.hidden {
		if in != nil { // without the path, goneGrace may hold the replay back
			r.stalledFrom = time.Time{}
		}
	} else if time.Since(r.stalledFrom) >= defaultStallLimit {
		for _, in := range r.incarnations {
			// chargeStall gives up on it.
			in.unreachable = in.unreachable || in.hidden && !r.agentHolds(in)
		}
	}
	r.tl.sweep(ctx, true)
	if in != nil {
		r.opened = true
		if failures == r.failedAttempts && r.plan.rateLimit == 0 && !r.hidden {
			// The first one may only finish with what was there before.
			if in.cleanSweeps++; in.cleanSweeps > 1 && (r.plan.bytesPerSweep == 1<<20 || caughtUp) {
				in.readTo = min(in.readTo+int64(r.plan.bytesPerSweep), int64(len(in.data)))
			}
		}
	}
	if !r.opened && readFileMetrics().lost > lost {
		// drainGone, countNeverOpened: an agent that finds the log gone before it
		// opened it gives up on it, and if it is unresolved on its rotated files too.
		for _, in := range r.incarnations {
			in.unreachable = in.unreachable || in.ended
		}
	}
	r.tl.housekeeping(ctx)
	if time.Since(r.trackedFrom) >= discoverySaveWindow {
		r.noteDiscoverySaved()
	}
	r.noteTracked()
	if flush {
		r.tl.flush(ctx)
	}
	if r.plan.saveOften {
		r.savePositions()
	}
	// After a failure the tailer waits for its periodic save (identitySaveDue).
	r.saveOutage = r.savesFail || r.saveOutage && r.positionsWritten() == r.writtenBefore
	if r.at != nil && r.saveOutage {
		r.at.saveFailed = true
	}
}

// caughtUp reports whether no replay of an earlier file can take a sweep's byte budget from
// the one at the path.
func (r *fileRun) caughtUp() bool {
	for _, in := range r.incarnations {
		if in != r.at && slices.ContainsFunc(in.lines, func(l *fileLine) bool { return !l.settled }) {
			return false
		}
	}
	return true
}

func (r *fileRun) savePositions() {
	r.tl.saveCheckpoints()
	r.noteDiscoverySaved()
}

func (r *fileRun) noteDiscoverySaved() {
	r.discoveryUnsaved = r.trackedFrom.IsZero()
	if r.plan.failSaves {
		_, saved := r.storedPositions()[r.path]
		r.discoveryUnsaved = !saved
	}
}

// stop is what Tailer.Run does when its context ends.
func (r *fileRun) stop() {
	ctx := context.Background()
	r.tl.stopping = true
	r.pass(false, false)
	for _, f := range r.tl.files {
		r.tl.stopPipeline(ctx, f)
	}
	r.tl.flush(ctx)
	r.savePositions()
}

// restart abandons the agent and starts one from the stored positions.
func (r *fileRun) restart() {
	r.checkStored()
	r.allowLosses()
	r.releaseAgent()
	r.epoch++
	r.discoveryLost = r.discoveryUnsaved
	for _, in := range r.incarnations {
		in.cleanSweeps, in.readTo = 0, 0
		if in == r.at {
			continue
		}
		if r.at == nil && !r.plan.symlinked {
			r.drop(in)
		}
		in.unreachable = in.unreachable || in.deleted
		r.orphan(in)
	}
	r.mayReappear = r.at == nil && r.plan.symlinked
	r.startAgent()
}
