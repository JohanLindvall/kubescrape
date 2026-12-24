// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

var fileSeeds = flag.String("file-seeds", defaultFileSeeds(),
	"seeds TestRandomFileOperations runs: one (17) or an inclusive range (0-99999)")

// defaultFileSeeds takes about seven seconds, or three with the race detector. The rarer
// defects this test has found each broke one seed in 240 to 400.
func defaultFileSeeds() string {
	if testrace.Enabled {
		return "0-149"
	}
	return "0-2999"
}

// TestRandomFileOperations applies random writer, rotation, collector and agent
// events to one uncompressed log and checks every line, every counted loss and
// every stored position. A seed always replays the same operations, and a
// failing run is reduced before it is printed. After changing ledger, flush,
// rotation or replay code, run many more: -file-seeds=1000-200000.
//
// It drives discovery, sweeps and saves itself, but judges the tailer only by its
// exports, stored positions, metrics and open descriptors, so that it holds for any
// arrangement of the offset state.
func TestRandomFileOperations(t *testing.T) {
	first, last, err := parseSeeds(*fileSeeds)
	if err != nil {
		t.Fatalf("-file-seeds=%s: %v", *fileSeeds, err)
	}
	defaultLog := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler)) // it would bury the operations
	t.Cleanup(func() { slog.SetDefault(defaultLog) })
	parent := memoryDir(t)
	const maxReported = 5
	failed := 0
	for seed := first; seed <= last && failed < maxReported; seed++ {
		plan := newFilePlan(seed)
		run := plan.run(t, parent)
		if len(run.broken) == 0 {
			continue
		}
		failed++
		short := plan.reduce(t, parent, run)
		t.Errorf("rerun with -run %s -file-seeds=%d\n  %s\n%d of %d operations suffice (%s):\n  %s",
			t.Name(), seed, strings.Join(run.broken, "\n  "),
			len(short.plan.ops), len(plan.ops), strings.Join(short.broken, "; "), strings.Join(short.log, "\n  "))
	}
}

type fileOpKind int

const (
	opWrite fileOpKind = iota
	opSweep
	opRename
	opTruncate
	opDeleteLive
	opDeleteRotated
	opFailExports
	opRejectExports
	opSavePositions
	opCrash
	opStop
	opHideRotated
	opWait
	// opFailSaves is not in the deck (newFilePlan).
	opFailSaves
)

// fileOpWeights are how often each operation is drawn.
var fileOpWeights = map[fileOpKind]int{
	opWrite: 12, opSweep: 14, opRename: 5, opTruncate: 2, opDeleteLive: 1,
	opDeleteRotated: 1, opFailExports: 3, opRejectExports: 1, opSavePositions: 2,
	opCrash: 2, opStop: 1, opHideRotated: 1, opWait: 2,
}

// fileOp draws its details from its own seed, so that leaving other operations
// out does not change it.
type fileOp struct {
	kind fileOpKind
	seed uint64
}

// filePlan is everything that decides a run.
type filePlan struct {
	seed           int64
	containerd     bool // CRI lines on several streams, or plain lines
	multiline      bool
	symlinked      bool // as in /var/log/containers
	batchSize      int
	bytesPerSweep  int
	drainCap       int64
	fingerprint    int
	rateLimit      float64
	rateDrop       bool
	pace           time.Duration // between operations
	saveOften      bool          // so that no wrong position goes unseen
	ops            []fileOp
	finishLastLine bool
	failSaves      bool // at times
}

func pick[T any](rnd *rand.Rand, from ...T) T { return from[rnd.IntN(len(from))] }

func newRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 0)) }

func newFilePlan(seed int64) filePlan {
	rnd := newRand(uint64(seed))
	p := filePlan{
		seed:           seed,
		containerd:     rnd.IntN(4) > 0,
		multiline:      rnd.IntN(3) > 0,
		symlinked:      rnd.IntN(2) == 0,
		batchSize:      pick(rnd, 1, 3, 20, 1<<20),
		bytesPerSweep:  pick(rnd, 100, 700, 1<<20),
		drainCap:       pick[int64](rnd, 200, defaultDrainCap, defaultDrainCap),
		fingerprint:    pick(rnd, 64, 1024),
		saveOften:      rnd.IntN(2) == 0,
		finishLastLine: rnd.IntN(2) == 0,
		// The slow pace spreads a group over several times the multi-line timeout.
		pace: pick(rnd, time.Millisecond, 300*time.Millisecond),
	}
	if rnd.IntN(5) == 0 {
		p.rateLimit, p.rateDrop = 5, rnd.IntN(2) == 0
	}
	var deck []fileOpKind
	for kind := opWrite; kind <= opWait; kind++ {
		deck = append(deck, slices.Repeat([]fileOpKind{kind}, fileOpWeights[kind])...)
	}
	for range 10 + rnd.IntN(50) {
		p.ops = append(p.ops, fileOp{pick(rnd, deck...), rnd.Uint64()})
	}
	// From its own source, so that the other seeds keep the operations they had before.
	rnd = newRand(uint64(seed) ^ 1<<63)
	if p.failSaves = rnd.IntN(6) == 0; p.failSaves {
		for range 1 + rnd.IntN(4) {
			p.ops = slices.Insert(p.ops, rnd.IntN(len(p.ops)+1), fileOp{kind: opFailSaves})
		}
	}
	return p
}

func (p filePlan) String() string {
	return fmt.Sprintf("containerd=%v multiline=%v symlinked=%v batch=%d bytes-per-sweep=%d drain-cap=%d fingerprint=%d rate=%v drop=%v pace=%v save-often=%v fail-saves=%v",
		p.containerd, p.multiline, p.symlinked, p.batchSize, p.bytesPerSweep, p.drainCap, p.fingerprint, p.rateLimit, p.rateDrop, p.pace, p.saveOften, p.failSaves)
}

// run executes the plan under a fake clock, so that every timeout is an operation.
func (p filePlan) run(t *testing.T, parent string) (r *fileRun) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r = newFileRun(t, parent, p)
		defer r.close()
		for _, op := range p.ops {
			r.apply(op)
		}
		r.settle()
		r.check()
	})
	return r
}

// reduce leaves out operations for as long as the first broken rule stays
// broken, and returns the shortest run it found.
func (p filePlan) reduce(t *testing.T, parent string, failed *fileRun) *fileRun {
	t.Helper()
	rule, _, _ := strings.Cut(failed.broken[0], ":")
	tries := 400
	for size := len(p.ops) / 2; size > 0; {
		shorter := false
		for at := 0; at < len(failed.plan.ops) && tries > 0; {
			candidate := p
			candidate.ops = slices.Delete(slices.Clone(failed.plan.ops), at, min(at+size, len(failed.plan.ops)))
			tries--
			run := candidate.run(t, parent)
			if slices.ContainsFunc(run.broken, func(b string) bool { return strings.HasPrefix(b, rule+":") }) {
				failed, shorter = run, true
			} else {
				at += size
			}
		}
		if !shorter || size > 1 {
			size /= 2
		}
	}
	return failed
}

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

const exceptionPrefix = "java.lang.IllegalStateException: "

// randomScript draws the next lines of one stream: a single line, a line in
// fragments or a stack trace.
func randomScript(rnd *rand.Rand, stream string, plan filePlan) (script []scriptLine) {
	filler := func() string { return strings.Repeat("x", rnd.IntN(40)) }
	switch kind := rnd.IntN(12); {
	case kind == 0 && rnd.IntN(4) == 0:
		return []scriptLine{{text: "#" + strings.Repeat("y", fileMaxEntry+oversizeSlack+rnd.IntN(3000)), oversized: true}}
	case kind < 4 && plan.containerd && stream != fileStreamRaw:
		for range 1 + rnd.IntN(4) {
			// A fragment that looks like a trace is held back by the second stage
			// when its run is given up.
			script = append(script, scriptLine{text: pick(rnd, "", "", exceptionPrefix) + "#" + filler(), partial: true})
		}
		return append(script, scriptLine{text: "#" + filler()})
	case kind < 7:
		script = append(script, scriptLine{text: exceptionPrefix + "#"})
		for range 1 + rnd.IntN(3) {
			script = append(script, scriptLine{text: "\tat #.run(App.java:1)"})
		}
		return script
	default:
		return []scriptLine{{text: "#" + filler()}}
	}
}

// write appends a few lines, the last one maybe without its end, and creates the
// log if there is none.
func (r *fileRun) write(rnd *rand.Rand) {
	if r.at == nil {
		r.at = &incarnation{id: len(r.incarnations), file: r.live}
		r.incarnations = append(r.incarnations, r.at)
		r.must(os.WriteFile(r.live, nil, 0o644))
		r.at.inode = inodeOfPath(r.t, r.live)
		r.note("create incarnation %d", r.at.id)
	}
	in := r.at
	text := in.rest
	first := len(r.lines)
	for range pick(rnd, 0, 1, 2, 5, 15) {
		if len(in.data)+len(text) > 0 && rnd.IntN(12) == 0 {
			text = append(text, '\n')
			continue
		}
		text = append(text, r.nextLine(rnd, int64(len(in.data)+len(text)))...)
	}
	cut := len(text)
	if len(text) > 0 && rnd.IntN(3) == 0 {
		cut = rnd.IntN(len(text) + 1)
	}
	text, in.rest = text[:cut:cut], text[cut:]
	// A head without a number would make two incarnations the same file.
	if len(in.lines) > 0 && len(text) > 0 {
		text = r.throughNumber(in.lines[0], text)
	}
	r.append(text)
	ids := "no line"
	if len(r.lines) > first {
		ids = fmt.Sprintf("lines %d-%d", first, len(r.lines)-1)
	}
	r.note("write %d bytes to incarnation %d (now %d; adds %s; unwritten %d)", len(text), in.id, len(in.data), ids, len(in.rest))
}

// throughNumber extends text, which is about to be written, until line l is on
// disk through its number, if it is touched at all.
func (r *fileRun) throughNumber(l *fileLine, text []byte) []byte {
	in := l.in
	all := slices.Concat(in.data, text, in.rest)
	end := l.start + int64(bytes.IndexByte(all[l.start:], '>')) + 1
	written := int64(len(in.data) + len(text))
	if written <= l.start || written >= end {
		return text
	}
	n := end - written
	text = append(text, in.rest[:n]...)
	in.rest = in.rest[n:]
	return text
}

func (r *fileRun) append(text []byte) {
	if len(text) == 0 {
		return
	}
	fh, err := os.OpenFile(r.at.file, os.O_APPEND|os.O_WRONLY, 0)
	r.must(err)
	_, err = fh.Write(text)
	r.must(err)
	r.must(fh.Close())
	r.stamp(r.at.file)
	r.at.data = append(r.at.data, text...)
}

// stamp gives a file the fake time, whose resolution is not up to the kernel.
func (r *fileRun) stamp(path string) {
	r.must(os.Chtimes(path, time.Now(), time.Now()))
}

// nextLine renders the next line of a random stream, to be written at offset at.
func (r *fileRun) nextLine(rnd *rand.Rand, at int64) []byte {
	stream := fileStreamRaw
	if r.plan.containerd {
		stream = pick(rnd, "stdout", "stdout", "stdout", "stderr", "stderr", "stderr", fileStreamRaw)
	}
	if len(r.scripts[stream]) == 0 {
		r.scripts[stream] = randomScript(rnd, stream, r.plan)
	}
	next := r.scripts[stream][0]
	r.scripts[stream] = r.scripts[stream][1:]

	l := &fileLine{id: len(r.lines), in: r.at, start: at, stream: stream, partial: next.partial, oversized: next.oversized}
	header := ""
	if stream != fileStreamRaw {
		tag := "F"
		if l.partial {
			tag = "P"
		}
		header = fmt.Sprintf("%s %s %s ", time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z07:00"), stream, tag)
	}
	raw := header + strings.Replace(next.text, "#", fmt.Sprintf("<%d>", l.id), 1) + "\n"
	l.body = at + int64(len(header))
	l.end = at + int64(len(raw))
	r.lines = append(r.lines, l)
	r.at.lines = append(r.at.lines, l)
	return []byte(raw)
}

// end closes the live incarnation. Its last line has its number on disk, so that
// the checks can tell whose fragment they see.
func (r *fileRun) end() *incarnation {
	in := r.at
	for _, l := range in.lines {
		if l.start < int64(len(in.data)) && !l.complete() {
			r.append(r.throughNumber(l, nil))
		}
	}
	in.rest = nil
	// Lines that never reached the disk do not exist.
	in.lines = slices.DeleteFunc(in.lines, func(l *fileLine) bool { return l.start >= int64(len(in.data)) })
	in.ended = true
	if r.epoch > 0 && !r.opened {
		r.orphan(in) // it goes before the restarted agent looks
	}
	return in
}

func (r *fileRun) rename() {
	if r.at == nil {
		return
	}
	in := r.end()
	r.rotations++
	in.file = fmt.Sprintf("%s.%d", r.live, r.rotations)
	r.must(os.Rename(r.live, in.file))
	r.at = nil
	r.note("rename incarnation %d away", in.id)
}

// truncate is copytruncate, without the copy that nothing reads.
func (r *fileRun) truncate() {
	if r.at == nil {
		return
	}
	in := r.end()
	in.truncated, in.file = true, ""
	r.must(os.Truncate(r.live, 0))
	r.stamp(r.live)
	r.at = &incarnation{id: len(r.incarnations), file: r.live, inode: in.inode}
	r.incarnations = append(r.incarnations, r.at)
	r.note("truncate incarnation %d, starting %d", in.id, r.at.id)
}

func (r *fileRun) deleteLive() {
	if r.at == nil {
		return
	}
	in := r.end()
	r.note("delete incarnation %d from the path", in.id)
	r.delete(in)
	r.at = nil
}

func (r *fileRun) deleteRotated(rnd *rand.Rand) {
	var rotated []*incarnation
	for _, in := range r.incarnations {
		if in != r.at && in.file != "" && !in.hidden {
			rotated = append(rotated, in)
		}
	}
	if len(rotated) == 0 {
		return
	}
	in := pick(rnd, rotated...)
	r.note("delete rotated incarnation %d", in.id)
	r.delete(in)
}

// delete unlinks a file. A second link outside the log directory keeps its inode
// number from being reused.
func (r *fileRun) delete(in *incarnation) {
	if !r.agentHolds(in) {
		in.unreachable = true
	}
	r.must(os.Rename(in.file, filepath.Join(r.dir, fileGraveyard, strconv.Itoa(in.id))))
	in.file, in.deleted = "", true
}

// agentHolds reports whether the agent has a descriptor on the incarnation.
func (r *fileRun) agentHolds(in *incarnation) bool {
	return slices.Contains(openInodesIn(r.t, r.dir), in.inode)
}

// hideRotated makes looking for the rotated files fail without proving them gone:
// the symlink loop in their place cannot be examined.
func (r *fileRun) hideRotated() {
	for _, in := range r.incarnations {
		if in != r.at && in.file != "" {
			r.move(in, filepath.Join(r.dir, fileHiddenDir))
			in.hidden = true
		}
	}
	loop := filepath.Join(r.logs, fileLoop)
	r.must(os.Symlink(loop, loop))
	r.hidden = true
	if r.stalledFrom.IsZero() {
		r.stalledFrom = time.Now()
	}
	r.note("rotated files become unreadable")
}

func (r *fileRun) showRotated() {
	if !r.hidden {
		return
	}
	for _, in := range r.incarnations {
		if !in.hidden {
			continue
		}
		in.hidden = false
		r.move(in, r.logs)
	}
	r.must(os.Remove(filepath.Join(r.logs, fileLoop)))
	r.hidden = false
	r.note("rotated files are readable again")
}

func (r *fileRun) move(in *incarnation, dir string) {
	to := filepath.Join(dir, filepath.Base(in.file))
	r.must(os.Rename(in.file, to))
	in.file = to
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

// drop marks content whose entry the next scan drops, because the path is gone. Behind a
// dangling symlink the entry is kept (scanSets.unproven).
func (r *fileRun) drop(in *incarnation) {
	entry := r.storedPositions()[r.path]
	switch {
	case !in.stored:
		in.forgotten = true
	case !storesInode(entry, in.inode):
	case entry.Inode == in.inode && filepath.Dir(in.file) != r.logs && entry.FingerprintLen <= entry.Offset:
		// countDropped: nothing shows that it was longer.
		in.forgotten = true
	default:
		in.unreachable = true
	}
}

// orphan marks content that the agent can no longer find through its positions.
func (r *fileRun) orphan(in *incarnation) {
	switch {
	case in.stored:
	case storesInode(r.storedPositions()[r.path], in.inode):
		// The entry names what the inode held before a truncation, which is not
		// saved at once. openSegmentSource counts that it is not found.
		in.unreachable = true
	case r.discoveryLost, in.saveFailed:
		in.forgotten = true
	}
}

func storesInode(p checkpoint, inode uint64) bool {
	if p.Inode == inode {
		return true
	}
	for _, pending := range p.Pending {
		if pending.Inode == inode {
			return true
		}
	}
	return false
}

// allowLosses adds how many losses the current agent may count: one for each
// incarnation it may owe but not be able to read.
func (r *fileRun) allowLosses() {
	for _, in := range r.incarnations {
		if in.truncated || in.deleted || in.unreachable || !in.stored && in != r.at {
			r.lossesAllowed++
		}
	}
}

// ExportLogs is the collector.
func (r *fileRun) ExportLogs(_ context.Context, ld plog.Logs) error {
	if r.rejectNext > 0 {
		r.rejectNext--
		r.rejected += ld.LogRecordCount()
		r.receive(ld, "reject")
		return &otlpexport.HTTPStatusError{Code: 413}
	}
	if r.failNext > 0 {
		r.failNext--
		r.failedAttempts++
		r.epoch++
		for _, in := range r.incarnations {
			// What was read may have to be read again.
			in.cleanSweeps, in.readTo = 0, 0
		}
		r.note("  export fails")
		return errors.New("collector down")
	}
	r.accepted += ld.LogRecordCount()
	r.receive(ld, "deliver")
	return nil
}

func (r *fileRun) receive(ld plog.Logs, verb string) {
	var ids []string
	for _, rl := range ld.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, record := range sl.LogRecords().All() {
				ids = append(ids, r.checkRecord(record))
			}
		}
	}
	r.note("  %s %s", verb, strings.Join(ids, " "))
}

var lineNumber = regexp.MustCompile(`<(\d+)>`)

// checkRecord checks one record and settles its lines. It returns their numbers.
func (r *fileRun) checkRecord(record plog.LogRecord) string {
	body := record.Body().Str()
	stream, truncated := "", false
	if v, ok := record.Attributes().Get("log.iostream"); ok {
		stream = v.Str()
	}
	if v, ok := record.Attributes().Get(logchain.AttrTruncated); ok {
		truncated = v.Bool()
	}
	var ids []string
	var want strings.Builder
	var previous *fileLine
	oversized := false
	for _, match := range lineNumber.FindAllStringSubmatch(body, -1) {
		ids = append(ids, match[1])
		id, err := strconv.Atoi(match[1])
		if err != nil || id >= len(r.lines) {
			r.fail("only written lines are delivered", "%.80q", body)
			return "?"
		}
		l := r.lines[id]
		oversized = oversized || l.oversized
		if l.stream != stream {
			r.fail("a line keeps its stream", "line %d of %q came on %q", id, l.stream, stream)
		}
		if previous != nil {
			// The CRI stage passes a run without its last fragment on line by line,
			// and the lines may then be joined as a trace.
			givenUp := want.Len() < len(body) && body[want.Len()] == '\n'
			if !previous.partial || givenUp {
				want.WriteString("\n")
			}
			r.noteGap(previous, l)
		}
		want.WriteString(l.onDisk())
		r.settleLine(l)
		previous = l
	}
	switch {
	case previous == nil:
		r.fail("only written lines are delivered", "%.80q", body)
	case truncated && !oversized:
		r.fail("only oversized lines are cut", "%.80q", body)
	case !oversized && body != want.String():
		r.fail("a record is its lines", "got %.200q, want %.200q", body, want.String())
	}
	return strings.Join(ids, "+")
}

func (r *fileRun) settleLine(l *fileLine) {
	switch {
	case !l.settled:
		// The limiter and the size cap may let a line through on a second reading,
		// and a restart may find a file that no sweep noticed or that was given up.
		// A crash can lose the giving up too, if it could not be saved.
		givenUp := l.in.unreachable || l.in.forgotten && r.plan.failSaves
		if l.id < r.newest[l.stream] && l.in.seen && !givenUp && !l.oversized && !r.plan.rateDrop {
			r.fail("lines of a stream arrive in order", "line %d first came after line %d", l.id, r.newest[l.stream])
		}
	case l.settledEpoch == r.epoch:
		r.fail("no duplicates without a failed export or restart", "line %d", l.id)
	case l.end <= l.in.storedTo && !r.plan.rateDrop:
		r.fail("no duplicates of what the positions file covers", "line %d ends at %d, stored %d", l.id, l.end, l.in.storedTo)
	}
	l.settled, l.settledEpoch = true, r.epoch
	r.newest[l.stream] = max(r.newest[l.stream], l.id)
}

// noteGap remembers the lines of the stream that a record passed over.
func (r *fileRun) noteGap(from, to *fileLine) {
	if to.id <= from.id {
		r.fail("a record joins lines in order", "line %d follows %d", to.id, from.id)
		return
	}
	for _, l := range r.lines[from.id+1 : to.id] {
		if l.stream == from.stream {
			r.joinedGap = append(r.joinedGap, joinedGap{l, from, to})
		}
	}
}

// checkStored checks that every line before a stored position is settled, and every
// line of a file that the positions no longer name.
func (r *fileRun) checkStored() {
	entry, ok := r.storedPositions()[r.path]
	if ok {
		r.checkFrontier(entry.Inode, fingerprint{entry.FingerprintLen, entry.FingerprintHash}, entry.Offset)
		for _, p := range entry.Pending {
			r.checkFrontier(p.Inode, fingerprint{p.FingerprintLen, p.FingerprintHash}, p.From)
		}
	}
	if r.plan.rateDrop {
		return
	}
	for _, in := range r.incarnations {
		// Truncated content is given up on while its last lines are still in memory.
		if !in.stored || !in.ended || in.truncated || ok && storesInode(entry, in.inode) {
			continue
		}
		for _, l := range in.lines {
			if why, _ := r.excuse(l); !l.settled && l.complete() && !l.oversized && why == "" {
				r.fail("the positions name every file still owed",
					"incarnation %d is gone from them, but line %d was never delivered", in.id, l.id)
			}
		}
	}
}

func (r *fileRun) checkFrontier(inode uint64, fp fingerprint, offset int64) {
	if inode == 0 && offset == 0 {
		return // file.inode: none is known between a rotation and the next open
	}
	named := r.identify(inode, fp)
	if len(named) == 0 {
		r.fail("a stored position names its content", "inode %d with %d fingerprinted bytes is at %d", inode, fp.Len, offset)
	}
	if len(named) != 1 {
		return // without a fingerprint it can be the content before or after a truncation
	}
	in := named[0]
	in.stored = true
	if offset < in.storedTo {
		r.fail("a stored position does not go back", "incarnation %d went from %d to %d", in.id, in.storedTo, offset)
	}
	in.storedTo = max(in.storedTo, offset)
	if offset > int64(len(in.data)) || offset > 0 && offset < int64(len(in.data)) && in.data[offset-1] != '\n' {
		r.fail("a stored position is at a line's end", "incarnation %d of %d bytes is at %d", in.id, len(in.data), offset)
	}
	for _, l := range in.lines {
		if l.end <= offset && !l.settled && !l.oversized && !r.plan.rateDrop {
			r.fail("the stored position covers only settled lines",
				"incarnation %d is stored at %d, but line %d ending at %d was never delivered", in.id, offset, l.id, l.end)
		}
	}
}

// identify finds the contents a stored identity can mean.
func (r *fileRun) identify(inode uint64, fp fingerprint) (named []*incarnation) {
	for _, in := range r.incarnations {
		if in.inode != inode || fp.Len > int64(len(in.data)) {
			continue
		}
		h := fnv.New64a()
		_, _ = h.Write(in.data[:fp.Len])
		if fp.Len == 0 || h.Sum64() == fp.Hash {
			named = append(named, in)
		}
	}
	return named
}

// settle removes every obstacle and runs the agent until it has nothing left to do.
func (r *fileRun) settle() {
	r.note("settle")
	r.failNext, r.rejectNext = 0, 0
	r.showRotated()
	r.failSaves(false)
	if r.at == nil && r.mayReappear {
		// The agent waits for the path before it reads the rotated files.
		r.write(newRand(uint64(r.plan.seed)))
	}
	if r.at != nil && r.plan.finishLastLine {
		text := r.at.rest
		r.at.rest = nil
		r.append(text)
	}
	unsettled := ""
	for range fileMaxPasses {
		time.Sleep(1100 * time.Millisecond)
		r.pass(true, true)
		r.tl.saveCheckpoints()
		r.checkStored()
		if unsettled = r.unsettled(); unsettled == "" {
			break
		}
	}
	if unsettled != "" {
		r.fail("everything settles", "%s", unsettled)
		return
	}
	accepted := r.accepted
	for range 3 {
		time.Sleep(1100 * time.Millisecond)
		r.pass(true, true)
	}
	if r.accepted != accepted {
		r.fail("everything settles", "records are still exported")
	}
}

// unsettled says what the agent still owes or holds.
func (r *fileRun) unsettled() string {
	entry, stored := r.storedPositions()[r.path]
	open := openInodesIn(r.t, r.dir)
	if r.at == nil {
		if stored || len(open) > 0 {
			return fmt.Sprintf("the deleted log is still stored (%v) or open (%d descriptors)", stored, len(open))
		}
		return ""
	}
	// An unterminated line can still grow.
	end := int64(bytes.LastIndexByte(r.at.data, '\n') + 1)
	switch {
	case !stored || entry.Inode != r.at.inode:
		return "the live log is not stored"
	case len(entry.Pending) > 0:
		return fmt.Sprintf("%d rotated files are still owed: %+v", len(entry.Pending), entry.Pending)
	case entry.Offset != end:
		return fmt.Sprintf("the live log is stored at %d, its last line ends at %d", entry.Offset, end)
	case len(open) != 1 || open[0] != r.at.inode:
		return fmt.Sprintf("%d descriptors are open, want only the live log's", len(open))
	}
	return ""
}

// excuse says why a line may be missing. counted reports whether that must have
// been counted as a loss of its file.
func (r *fileRun) excuse(l *fileLine) (why string, counted bool) {
	in := l.in
	switch {
	case !in.ended:
		if !l.complete() {
			return "not finished", false
		}
		return "", false
	case !in.seen:
		return "came and went between two sweeps", false
	case in.truncated && l.end > in.readTo:
		// LogTornFinalLines: truncation losses appear nowhere.
		return "truncated", false
	case in.forgotten:
		return "no longer known after a crash", false
	case in.unreachable, in.deleted && len(r.incarnations) > maxCarriedFds+1:
		// reopen, openSegmentSource, chargeStall, countNeverOpened.
		return "unreadable", true
	}
	return "", false
}

// lossCounter is a set of the counters that may account for a missing line.
type lossCounter int

const (
	countedLost lossCounter = 1 << iota // the file, once for all its lines
	countedTorn
	countedOversized
	countedDropped
	countedAnywhere lossCounter = 1<<iota - 1
)

// check compares the lines that are missing with the losses counted.
func (r *fileRun) check() {
	r.allowLosses()
	now := readFileMetrics()
	counted := map[lossCounter]float64{
		countedLost:      now.lost - r.before.lost,
		countedTorn:      now.torn - r.before.torn,
		countedOversized: now.oversized - r.before.oversized,
		countedDropped:   now.dropped - r.before.dropped,
	}
	missing := map[lossCounter]int{}         // by the counters allowed for a line
	missingFiles := map[uint64]lossCounter{} // the same, by inode, when the file may be counted
	tornLines := 0
	for _, in := range r.incarnations {
		for _, l := range in.lines {
			torn := in.ended && !l.complete()
			if torn || in.truncated {
				tornLines++ // a truncation can tear any line that was read in part
			}
			if l.settled {
				continue
			}
			why, unreadable := r.excuse(l)
			if why != "" && !unreadable {
				continue
			}
			var by lossCounter
			if torn {
				by |= countedTorn
			}
			if l.oversized {
				by |= countedOversized
			}
			if !torn && r.plan.rateDrop {
				by |= countedDropped
			}
			switch {
			case unreadable:
				missingFiles[in.inode] |= by | countedLost
			case by != 0:
				missing[by]++
			default:
				r.fail("no line is missing", "line %d of incarnation %d, %d-%d of %d bytes, stream %q",
					l.id, in.id, l.start, l.end, len(in.data), l.stream)
			}
		}
	}
	for _, by := range missingFiles {
		missing[by]++
	}
	// Whichever counters are left out, the others must account for the lines that
	// only they can.
	for set := lossCounter(1); set <= countedAnywhere; set++ {
		need, have := 0, 0.0
		for by, n := range missing {
			if by&^set == 0 {
				need += n
			}
		}
		for by, n := range counted {
			if by&set != 0 {
				have += n
			}
		}
		if have < float64(need) {
			r.fail("a loss is counted", "%v counted, %d missing (counters %04b)", have, need, set)
		}
	}
	if n := counted[countedLost]; n > float64(r.lossesAllowed) {
		r.fail("no loss is counted without a cause", "%v lost files counted, at most %d expected", n, r.lossesAllowed)
	}
	if n := counted[countedTorn]; n > 0 && tornLines == 0 {
		r.fail("no loss is counted without a cause", "%v torn lines counted, none exists", n)
	}
	if n := now.impossible - r.before.impossible; n != 0 {
		r.fail("no errors are counted", "%v", n)
	}
	if n := now.entries - r.before.entries; n != float64(r.accepted) {
		r.fail("exported records are counted", "%v counted, %d accepted", n, r.accepted)
	}
	if n := now.rejected - r.before.rejected; n != float64(r.rejected) {
		r.fail("rejected records are counted", "%v counted, %d rejected", n, r.rejected)
	}
	for _, gap := range r.joinedGap {
		if why, _ := r.excuse(gap.line); why == "" && !gap.line.oversized && gap.line.complete() && !r.plan.rateDrop {
			r.fail("a record leaves out no line", "lines %d and %d were joined without line %d", gap.before.id, gap.after.id, gap.line.id)
		}
	}
}
