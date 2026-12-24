// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

var archiveSeeds = flag.String("archive-seeds", defaultArchiveSeeds(),
	"seeds TestRandomArchiveOperations runs: one (17) or an inclusive range (0-99999)")

// defaultArchiveSeeds takes about a second, with and without the race detector.
func defaultArchiveSeeds() string {
	if testrace.Enabled {
		return "0-149"
	}
	return "0-499"
}

// TestRandomArchiveOperations applies random writer, collector and agent events
// to one compressed path and checks every delivered line and counted loss.
// A seed always replays the same operations. After changing archive, replay or
// drain code, run many more: -archive-seeds=1000-50000.
func TestRandomArchiveOperations(t *testing.T) {
	first, last, err := parseSeeds(*archiveSeeds)
	if err != nil {
		t.Fatalf("-archive-seeds=%s: %v", *archiveSeeds, err)
	}
	defaultLog := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler)) // it would bury the operations
	t.Cleanup(func() { slog.SetDefault(defaultLog) })
	dir := memoryDir(t)
	const maxReported = 5
	failed := 0
	for seed := first; seed <= last && failed < maxReported; seed++ {
		run := newArchiveRun(t, dir, seed)
		run.operate()
		run.settle()
		if broken := run.check(); len(broken) > 0 {
			failed++
			t.Errorf("rerun with -run %s -archive-seeds=%d\n  %s\noperations:\n  %s",
				t.Name(), seed, strings.Join(broken, "\n  "), strings.Join(run.log, "\n  "))
		}
		run.close()
	}
}

// memoryDir returns a directory where the fsyncs of a positions save are free, if
// the system has one.
func memoryDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/dev/shm", "kubescrape-archives")
	if err != nil {
		return t.TempDir()
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func parseSeeds(s string) (first, last int64, err error) {
	from, to, isRange := strings.Cut(s, "-")
	if first, err = strconv.ParseInt(from, 10, 64); err != nil || !isRange {
		return first, first, err
	}
	if last, err = strconv.ParseInt(to, 10, 64); err == nil && last < first {
		err = errors.New("the range is empty")
	}
	return first, last, err
}

const (
	randomMaxEntry  = 512
	randomRateBurst = 5
)

// randomArchive is one file that is, or was, at the path.
type randomArchive struct {
	id         int
	data       []byte // the whole archive, of which written bytes are on disk
	written    int
	memberEnds []int
	inode      uint64
	swept      int  // written as of the last sweep
	seen       bool // discovered by the tailer
	opened     bool // by the running agent, or settled by an earlier one
	gone       bool // deleted or replaced
	untold     bool // content was lost in a way the agent cannot know about
}

// newRandomArchive compresses random lines into members cut at any byte. Every
// line names its archive and number, so no two are equal.
func newRandomArchive(rnd *rand.Rand, id int) *randomArchive {
	var text strings.Builder
	number := 0
	name := func() string {
		number++
		return fmt.Sprintf("a%d.n%d", id, number)
	}
	for range rnd.Intn(60) {
		switch kind := rnd.Intn(40); {
		case kind < 2:
			size := randomMaxEntry + oversizeSlack + rnd.Intn(8000)
			fmt.Fprintf(&text, "%s|%s\n", name(), randomHex(rnd, size))
		case kind < 4:
			text.WriteString("\n")
		case kind < 9:
			fmt.Fprintf(&text, "java.lang.IllegalStateException: %s\n", name())
			for range 1 + rnd.Intn(3) {
				fmt.Fprintf(&text, "\tat %s.run(App.java:1)\n", name())
			}
		default:
			fmt.Fprintf(&text, "%s|%s\n", name(), randomHex(rnd, rnd.Intn(80)))
		}
	}
	plain := text.String()
	if rnd.Intn(3) == 0 {
		plain = strings.TrimSuffix(plain, "\n")
	}

	a := &randomArchive{id: id}
	for members := 1 + rnd.Intn(3); members > 0; members-- {
		cut := len(plain)
		if members > 1 {
			cut = rnd.Intn(len(plain) + 1)
			if rnd.Intn(2) == 0 {
				cut = strings.LastIndexByte(plain[:cut], '\n') + 1
			}
		}
		a.addMember(rnd, plain[:cut])
		plain = plain[cut:]
	}
	return a
}

// gzipWriters are reused because allocating them dominates the run time.
var gzipWriters = func() (writers []*gzip.Writer) {
	for _, level := range []int{gzip.NoCompression, gzip.BestSpeed} {
		zw, err := gzip.NewWriterLevel(nil, level)
		if err != nil {
			panic(err)
		}
		writers = append(writers, zw)
	}
	return writers
}()

func (a *randomArchive) addMember(rnd *rand.Rand, text string) {
	var buf bytes.Buffer
	zw := gzipWriters[rnd.Intn(len(gzipWriters))]
	zw.Reset(&buf)
	half := rnd.Intn(len(text) + 1)
	_, _ = io.WriteString(zw, text[:half])
	if rnd.Intn(2) == 0 {
		_ = zw.Flush() // makes the first half readable before the member ends
	}
	_, _ = io.WriteString(zw, text[half:])
	_ = zw.Close()
	a.data = append(a.data, buf.Bytes()...)
	a.memberEnds = append(a.memberEnds, len(a.data))
}

func randomHex(rnd *rand.Rand, n int) string {
	b := make([]byte, n/2)
	rnd.Read(b)
	return fmt.Sprintf("%x", b)
}

// randomSize picks how many bytes are on disk after the next write: up to any
// byte, the end of a member or the end of the archive.
func (a *randomArchive) randomSize(rnd *rand.Rand) int {
	switch rnd.Intn(3) {
	case 0:
		return a.written + rnd.Intn(len(a.data)-a.written+1)
	case 1:
		for _, end := range a.memberEnds {
			if end > a.written {
				return end
			}
		}
	}
	return len(a.data)
}

// archiveContent is what the bytes on disk decompress to.
type archiveContent struct {
	lines []string // terminated and not blank
	tail  string   // the unterminated last line
	whole bool     // ends at the end of a member
}

func (a *randomArchive) content() archiveContent {
	zr, err := gzip.NewReader(bytes.NewReader(a.data[:a.written]))
	var text []byte
	if err == nil {
		text, err = io.ReadAll(zr)
	}
	lines := strings.Split(string(text), "\n")
	last := len(lines) - 1
	return archiveContent{
		lines: slices.DeleteFunc(lines[:last:last], func(l string) bool { return l == "" }),
		tail:  lines[last],
		whole: err == nil,
	}
}

// mayBeDropped reports whether a line is over the size cap. It is delivered only
// when its end arrives in the same read as the byte that passes the cap.
func mayBeDropped(line string) bool { return len(line) > randomMaxEntry+oversizeSlack }

type archiveRun struct {
	t    *testing.T
	rnd  *rand.Rand
	dir  string
	path string
	exp  *fakeExporter
	tl   *Tailer
	log  []string

	multiline    bool
	batchSize    int
	bytesPerRead int
	rateLimited  bool

	archives []*randomArchive
	live     *randomArchive // the one at the path, nil when there is none

	exportsFailed bool
	restarts      int
	stallsExpired int
	unsettled     bool

	lostBefore, oversizedBefore, readErrorsBefore float64
}

func newArchiveRun(t *testing.T, parent string, seed int64) *archiveRun {
	t.Helper()
	rnd := rand.New(rand.NewSource(seed))
	dir := filepath.Join(parent, strconv.FormatInt(seed, 10))
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	r := &archiveRun{
		t: t, rnd: rnd, dir: dir, path: filepath.Join(dir, "app.log.gz"),
		exp:              &fakeExporter{},
		multiline:        rnd.Intn(2) == 0,
		batchSize:        []int{3, 20, 1 << 20}[rnd.Intn(3)],
		bytesPerRead:     []int{100, 3000, 1 << 20}[rnd.Intn(3)],
		rateLimited:      rnd.Intn(3) == 0,
		lostBefore:       totalLosses(),
		oversizedBefore:  obs.LogOversizedDropped.Value(),
		readErrorsBefore: obs.LogReadErrors.Value(),
	}
	r.note("multiline=%v batch=%d bytes-per-sweep=%d rate-limited=%v",
		r.multiline, r.batchSize, r.bytesPerRead, r.rateLimited)
	r.startAgent()
	return r
}

func totalLosses() float64 {
	return obs.LogArchiveErrors.Value() + obs.LogPrefixLost.Value() +
		obs.LogDrainErrors.WithLabelValues("archive").Value() + obs.LogUnresolvedLost.Value()
}

func (r *archiveRun) note(format string, args ...any) {
	r.log = append(r.log, fmt.Sprintf(format, args...))
}

func (r *archiveRun) startAgent() {
	tl := newSourceTailer(r.exp, []Source{{Name: "archives", Include: []string{filepath.Join(r.dir, "*.log.gz")}}}, r.multiline)
	tl.cfg.MaxEntryBytes = randomMaxEntry
	tl.cfg.BatchSize = r.batchSize
	tl.cfg.MaxBytesPerSweep = r.bytesPerRead
	tl.retryBackoff = time.Nanosecond
	// The clock must not decide anything: groups do not age out, stalls and
	// token refills are operations, and only the save operation saves.
	tl.cfg.MultilineTimeout = time.Hour
	tl.stallLimit = time.Hour
	if r.rateLimited {
		tl.cfg.RateLimit, tl.cfg.RateBurst = 1e-9, randomRateBurst
	}
	tl.lastCheckpoint = time.Now().Add(time.Hour)
	tl.cfg.Positions = mustOpenPositions(r.t, filepath.Join(r.dir, "positions.json"))
	r.tl = tl
	tl.scanDir(tl.loadCheckpoints(), true)
	r.observe()
}

func (r *archiveRun) close() {
	for _, f := range r.tl.files {
		r.tl.release(f)
	}
	if err := os.RemoveAll(r.dir); err != nil {
		r.t.Fatal(err)
	}
}

// observe records which archives the tailer has discovered and opened.
func (r *archiveRun) observe() {
	for _, f := range r.tl.files {
		for _, a := range r.archives {
			if a.inode == f.inode && !a.untold {
				a.seen = true
				a.opened = a.opened || f.f != nil || f.opened && f.archiveEOF
			}
		}
	}
}

func (r *archiveRun) operate() {
	for range 10 + r.rnd.Intn(40) {
		op := r.rnd.Intn(20)
		switch {
		case op < 8:
			r.sweep()
		case op == 8:
			failures := 1 + r.rnd.Intn(7)
			setExportFailures(r.exp, failures)
			r.exportsFailed = true
			r.note("fail the next %d exports", failures)
		case op == 9:
			r.restart()
		case op == 10:
			r.expireStalls()
		case r.live == nil || op == 11:
			r.create()
		case op == 12:
			r.remove()
		case r.live.written < len(r.live.data):
			r.grow(r.live.randomSize(r.rnd))
		default:
			r.sweep()
		}
	}
	setExportFailures(r.exp, 0)
	if r.live != nil && r.rnd.Intn(2) == 0 {
		r.grow(len(r.live.data))
	}
	if r.live != nil && r.rnd.Intn(2) == 0 {
		r.remove()
	}
}

func (r *archiveRun) sweep() {
	scan, refill, flush := r.rnd.Intn(3) > 0, r.rnd.Intn(2) == 0, r.rnd.Intn(2) == 0
	r.note("sweep scan=%v refill=%v flush=%v", scan, refill, flush)
	r.pass(scan, refill, flush)
}

func (r *archiveRun) pass(scan, refill, flush bool) {
	ctx := context.Background()
	if scan {
		r.tl.scanDir(nil, false)
		r.observe()
	}
	if refill {
		for _, f := range r.tl.files {
			f.tokens = randomRateBurst
		}
	}
	r.tl.sweep(ctx, true)
	r.observe()
	if r.live != nil {
		r.live.swept = r.live.written
	}
	if flush {
		r.tl.flush(ctx)
	}
}

// create puts a new archive at the path, renamed over the one already there.
func (r *archiveRun) create() {
	a := newRandomArchive(r.rnd, len(r.archives))
	r.archives = append(r.archives, a)
	next := r.path + ".new"
	r.write(next, a, a.randomSize(r.rnd))
	a.inode = inodeOfPath(r.t, next)
	r.retire()
	if err := os.Rename(next, r.path); err != nil {
		r.t.Fatal(err)
	}
	r.live = a
	r.note("create archive %d with %d of %d bytes", a.id, a.written, len(a.data))
}

func (r *archiveRun) remove() {
	r.note("delete archive %d", r.live.id)
	r.retire()
	if err := os.Remove(r.path); err != nil {
		r.t.Fatal(err)
	}
}

// retire marks the live archive gone. A second link keeps its inode number from
// being reused by a later archive.
func (r *archiveRun) retire() {
	if r.live == nil {
		return
	}
	if err := os.Link(r.path, fmt.Sprintf("%s.gone%d", r.path, r.live.id)); err != nil {
		r.t.Fatal(err)
	}
	a := r.live
	a.gone = true
	r.live = nil
	if a.opened && a.written > a.swept && !r.holds(a) {
		// Read to its end and closed, it grew just before it went.
		a.opened, a.untold = false, true
	}
}

// holds reports whether the agent has the archive open.
func (r *archiveRun) holds(a *randomArchive) bool {
	for _, f := range r.tl.files {
		if f.inode == a.inode && f.f != nil {
			return true
		}
	}
	return false
}

func (r *archiveRun) grow(size int) {
	r.write(r.path, r.live, size)
	r.note("grow archive %d to %d of %d bytes", r.live.id, size, len(r.live.data))
}

func (r *archiveRun) write(path string, a *randomArchive, size int) {
	fh, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		r.t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	if _, err := fh.Write(a.data[a.written:size]); err != nil {
		r.t.Fatal(err)
	}
	a.written = size
}

// restart crashes the agent, which resumes from the positions saved last.
func (r *archiveRun) restart() {
	save := r.rnd.Intn(2) == 0
	r.note("restart positions-saved=%v", save)
	if save {
		r.tl.saveCheckpoints()
	}
	for _, f := range r.tl.files {
		r.tl.release(f)
		for _, a := range r.archives {
			if a.inode == f.inode {
				a.opened = false
				a.untold = a.untold || a.gone
			}
		}
	}
	r.restarts++
	r.startAgent()
}

// expireStalls lets the stall limit pass for an incomplete archive that waits
// for more data.
func (r *archiveRun) expireStalls() {
	for _, f := range r.tl.files {
		if in := &f.incomplete; in.active && !in.counted && !in.since.IsZero() {
			in.since = in.since.Add(-2 * r.tl.stallLimit)
			r.stallsExpired++
			r.note("stall limit passes")
		}
	}
}

// settle runs the agent until nothing changes any more.
func (r *archiveRun) settle() {
	r.note("settle")
	r.tl.cfg.MaxBytesPerSweep = 1 << 20
	r.tl.cfg.MultilineTimeout = 0 // the last group ages out
	const maxPasses, quietPasses = 1000, 3
	before, quiet := "", 0
	for range maxPasses {
		r.pass(true, true, true)
		now := fmt.Sprint(len(r.exp.records), len(r.tl.batch))
		for _, f := range r.tl.files {
			now += fmt.Sprint(" ", f.inode, f.readPos, f.frontier(), f.f != nil, f.gone, f.limited)
		}
		if now != before {
			before, quiet = now, 0
		} else if quiet++; quiet == quietPasses {
			return
		}
	}
	r.unsettled = true
}

// check returns the rules the run broke.
func (r *archiveRun) check() []string {
	var broken []string
	fail := func(rule, format string, args ...any) {
		broken = append(broken, rule+": "+fmt.Sprintf(format, args...))
	}
	if r.unsettled {
		fail("the agent settles", "still changing after the last operation")
	}
	if n := obs.LogReadErrors.Value() - r.readErrorsBefore; n != 0 {
		fail("no read errors", "%v counted", n)
	}

	contents := make([]archiveContent, len(r.archives))
	for i, a := range r.archives {
		contents[i] = a.content()
	}
	delivered := r.checkDelivered(contents, fail)
	r.checkLosses(contents, delivered, fail)
	r.checkReleased(contents, fail)
	return broken
}

type ruleFailure func(rule, format string, args ...any)

// checkDelivered checks each delivered line and returns how often each came.
func (r *archiveRun) checkDelivered(contents []archiveContent, fail ruleFailure) map[string]int {
	type position struct{ archive, line int }
	positions := map[string]position{}
	tails := map[string]int{} // different archives can be cut to the same text
	for i, c := range contents {
		for n, line := range c.lines {
			positions[line] = position{i, n}
		}
		if c.tail != "" && r.archives[i].gone {
			tails[c.tail]++
		}
	}

	delivered := map[string]int{}
	var newest position
	for _, record := range r.exp.get() {
		for line := range strings.SplitSeq(record, "\n") {
			delivered[line]++
			at, isLine := positions[line]
			allowed := tails[line]
			if isLine {
				allowed++
			}
			switch {
			case allowed == 0:
				fail("only the archives' lines are delivered", "%.60q", line)
			case delivered[line] > allowed && !r.exportsFailed && r.restarts == 0:
				fail("no duplicates without a failed export or restart", "%.60q", line)
			}
			// An oversized line dropped at first can be delivered by a retry.
			if !isLine || delivered[line] > 1 || mayBeDropped(line) {
				continue
			}
			if at.archive < newest.archive || at.archive == newest.archive && at.line < newest.line {
				fail("lines arrive in order", "%.60q came after line %d of archive %d", line, newest.line, newest.archive)
			}
			newest = at
		}
	}
	return delivered
}

// checkLosses compares the lines that are missing with the losses counted.
func (r *archiveRun) checkLosses(contents []archiveContent, delivered map[string]int, fail ruleFailure) {
	// An incomplete archive is counted once per stop, and an agent restarted from
	// old positions counts the archive they name when another one is at the path.
	mustCount, mayCount := 0, r.stallsExpired+r.restarts
	oversizedMissing := 0
	for i, c := range contents {
		a := r.archives[i]
		owed := c.lines
		if a.gone && c.tail != "" {
			owed = append(owed, c.tail)
		}
		missing := 0
		for n, line := range owed {
			switch {
			case delivered[line] > 0:
			case mayBeDropped(line):
				if a.opened {
					oversizedMissing++
				}
			default:
				missing++
				if a.opened && missing == 1 {
					fail("an opened archive loses no readable line",
						"archive %d misses line %d of %d: %.60q", a.id, n, len(owed), line)
				}
			}
		}
		if a.seen && a.gone && !a.untold && (missing > 0 || !c.whole) {
			mustCount++
		}
		if a.seen && (!a.opened || !c.whole) {
			mayCount++
		}
	}
	lost := totalLosses() - r.lostBefore
	if lost < float64(mustCount) {
		fail("a loss is counted", "%v counted, but %d archives lost content", lost, mustCount)
	}
	if lost > float64(mayCount) {
		fail("no loss is counted for delivered content", "%v counted, at most %d expected", lost, mayCount)
	}
	if n := obs.LogOversizedDropped.Value() - r.oversizedBefore; n < float64(oversizedMissing) {
		fail("a dropped oversized line is counted", "%v counted, %d missing", n, oversizedMissing)
	}
}

// checkReleased checks that only the live archive is tracked, and held open only
// while more of it may come.
func (r *archiveRun) checkReleased(contents []archiveContent, fail ruleFailure) {
	tracked, mayHold := 0, 0
	if r.live != nil {
		tracked = 1
		if c := contents[r.live.id]; c.tail != "" || !c.whole {
			mayHold = 1
		}
	}
	if len(r.tl.files) != tracked {
		fail("no files-map entry is left behind", "%d entries, want %d", len(r.tl.files), tracked)
	}
	if open := openFilesIn(r.t, r.dir); open > mayHold {
		fail("no descriptor is left behind", "%d open, at most %d expected", open, mayHold)
	}
}

func openFilesIn(t *testing.T, dir string) int {
	t.Helper()
	const fds = "/proc/self/fd"
	entries, err := os.ReadDir(fds)
	if err != nil {
		t.Fatal(err)
	}
	open := 0
	for _, e := range entries {
		// The listing's own descriptor is closed by now.
		if target, err := os.Readlink(filepath.Join(fds, e.Name())); err == nil && strings.HasPrefix(target, dir+"/") {
			open++
		}
	}
	return open
}
