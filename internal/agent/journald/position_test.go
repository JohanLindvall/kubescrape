// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// Where the reader starts and resumes, driven through the journal interface by
// a fake whose seeks behave as measured against libsystemd 252 and 255.

// fakeJournal is the journal on disk: it outlives the readers opened on it.
//
// As in libsystemd, entries of one file are ordered as they were appended.
// Entries of different files that share neither a sequence-number ID nor a boot
// are ordered by their realtime stamps.
type fakeJournal struct {
	// version is the libsystemd version whose behaviour after a SeekTail that
	// found nothing to step back to is reproduced. Everything else the reader
	// uses was measured identical on both.
	version int

	mu       sync.Mutex
	entries  []fakeJournalEntry
	opens    int
	failNext int // this many Next calls fail
}

type fakeJournalEntry struct {
	file      string
	unit, msg string
	usec      uint64
}

// write appends entries of one unit in one step, so a reader sees the whole
// burst or none of it.
func (f *fakeJournal) write(unit string, msgs ...string) {
	f.writeAt(time.Now(), unit, msgs...)
}

func (f *fakeJournal) writeAt(at time.Time, unit string, msgs ...string) {
	f.writeFileAt("system", at, unit, msgs...)
}

func (f *fakeJournal) writeFileAt(file string, at time.Time, unit string, msgs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range msgs {
		f.entries = append(f.entries, fakeJournalEntry{file: file, unit: unit, msg: m, usec: uint64(at.UnixMicro())})
	}
}

func (f *fakeJournal) failReads(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext = n
}

func (f *fakeJournal) opened() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens
}

// open is a Reader.open over the production positioning. The open is counted
// once the source is positioned, so a test that waits for it writes strictly
// after the start.
func (f *fakeJournal) open(cfg Config, from position) (source, position, error) {
	src, start, err := newSource(&fakeHandle{f: f}, cfg, from)
	f.mu.Lock()
	f.opens++
	f.mu.Unlock()
	return src, start, err
}

type fakeLocation int

const (
	atHead  fakeLocation = iota // before every entry
	atTail                      // after every entry
	atTime                      // before the first entry stamped usec or later
	atSeek                      // before entry pos
	atEntry                     // on entry pos
)

// fakeHandle is one open journal.
type fakeHandle struct {
	f     *fakeJournal
	units []string
	loc   fakeLocation
	pos   int
	usec  uint64
}

func (h *fakeHandle) matches(i int) bool {
	return len(h.units) == 0 || slices.Contains(h.units, h.f.entries[i].unit)
}

func (h *fakeHandle) AddMatch(m string) error {
	h.units = append(h.units, strings.TrimPrefix(m, "_SYSTEMD_UNIT="))
	return nil
}

func (h *fakeHandle) SeekHead() error { h.loc = atHead; return nil }
func (h *fakeHandle) SeekTail() error { h.loc = atTail; return nil }

func (h *fakeHandle) SeekCursor(c string) error {
	i, err := strconv.Atoi(strings.TrimPrefix(c, "c"))
	if err != nil {
		return errors.New("invalid cursor")
	}
	h.loc, h.pos = atSeek, i
	return nil
}

func (h *fakeHandle) SeekRealtimeUsec(usec uint64) error {
	h.loc, h.usec = atTime, usec
	return nil
}

func (h *fakeHandle) Next() (uint64, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if h.f.failNext > 0 {
		h.f.failNext--
		return 0, errors.New("injected read error")
	}
	if h.loc == atTail {
		if h.f.version >= 255 {
			return 0, nil // never leaves the tail
		}
		// 252 lands on the newest match, past the rest of the burst.
		return h.step(-1, func(int) bool { return true }), nil
	}
	return h.step(1, func(i int) bool {
		switch h.loc {
		case atTime:
			return h.f.entries[i].usec >= h.usec
		case atSeek:
			return i == h.pos || h.f.before(h.pos, i)
		case atEntry:
			return h.f.before(h.pos, i)
		}
		return true
	}), nil
}

func (h *fakeHandle) Previous() (uint64, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	return h.step(-1, func(i int) bool {
		switch h.loc {
		case atHead:
			return false
		case atTime:
			return h.f.entries[i].usec < h.usec
		case atSeek, atEntry:
			return h.f.before(i, h.pos)
		}
		return true
	}), nil
}

// before is the order of two entries.
func (f *fakeJournal) before(i, j int) bool {
	a, b := f.entries[i], f.entries[j]
	if a.file == b.file {
		return i < j
	}
	if a.usec != b.usec {
		return a.usec < b.usec
	}
	return a.file < b.file
}

// step moves to the first (dir 1) or last (dir -1) match among the entries that
// eligible admits. With none the location is unchanged, which is what the tail
// case turns on.
func (h *fakeHandle) step(dir int, eligible func(i int) bool) uint64 {
	best := -1
	for i := range h.f.entries {
		if !h.matches(i) || !eligible(i) {
			continue
		}
		if best < 0 || dir > 0 && h.f.before(i, best) || dir < 0 && h.f.before(best, i) {
			best = i
		}
	}
	if best < 0 {
		return 0
	}
	h.loc, h.pos = atEntry, best
	return 1
}

func (h *fakeHandle) current() (fakeJournalEntry, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if h.loc != atEntry {
		return fakeJournalEntry{}, errors.New("not positioned on an entry")
	}
	return h.f.entries[h.pos], nil
}

func (h *fakeHandle) GetCursor() (string, error) {
	if _, err := h.current(); err != nil {
		return "", err
	}
	return fmt.Sprintf("c%06d", h.pos), nil
}

func (h *fakeHandle) TestCursor(c string) error {
	if got, err := h.GetCursor(); err != nil || got != c {
		return errors.New("cursor does not match")
	}
	return nil
}

func (h *fakeHandle) GetDataValue(field string) (string, error) {
	e, err := h.current()
	if err != nil {
		return "", err
	}
	switch field {
	case "MESSAGE":
		return e.msg, nil
	case "_SYSTEMD_UNIT":
		return e.unit, nil
	}
	return "", errors.New("no such field")
}

func (h *fakeHandle) GetRealtimeUsec() (uint64, error) {
	e, err := h.current()
	return e.usec, err
}

func (h *fakeHandle) Wait(time.Duration) int {
	time.Sleep(time.Millisecond)
	return 0
}

func (h *fakeHandle) Close() error { return nil }

// journalStarts are the journals a first start can find. The reader is
// restricted to a.service.
var journalStarts = []struct {
	name string
	seed func(f *fakeJournal)
}{
	{"empty journal", func(*fakeJournal) {}},
	{"no matching entry", func(f *fakeJournal) {
		f.writeAt(time.Now().Add(-time.Hour), "other.service", "other 1", "other 2")
	}},
	{"older match", func(f *fakeJournal) {
		f.writeAt(time.Now().Add(-time.Hour), "a.service", "old 1", "old 2")
		f.writeAt(time.Now().Add(-time.Hour), "other.service", "other")
	}},
	{"newest entry matches", func(f *fakeJournal) {
		f.writeAt(time.Now().Add(-time.Hour), "other.service", "other")
		f.writeAt(time.Now().Add(-time.Hour), "a.service", "old")
	}},
	{"no matching entry, another unit's an hour ahead", func(f *fakeJournal) {
		f.writeFileAt("skewed", time.Now().Add(time.Hour), "other.service", "ahead")
	}},
	{"older match, another unit's an hour ahead", func(f *fakeJournal) {
		f.writeAt(time.Now().Add(-time.Hour), "a.service", "old 1", "old 2")
		f.writeFileAt("skewed", time.Now().Add(time.Hour), "other.service", "ahead")
	}},
}

// forEachStart runs fn for every starting journal under both libsystemd
// behaviours.
func forEachStart(t *testing.T, fn func(t *testing.T, f *fakeJournal)) {
	for _, version := range []int{252, 255} {
		for _, s := range journalStarts {
			t.Run(fmt.Sprintf("libsystemd %d/%s", version, s.name), func(t *testing.T) {
				f := &fakeJournal{version: version}
				s.seed(f)
				fn(t, f)
			})
		}
	}
}

// startOn runs a reader of a.service over f and returns once it is positioned.
// stop is a graceful stop and returns when the reader has.
func startOn(t *testing.T, f *fakeJournal, store *positions.Store, opts ...func(*Reader)) (exp *captureExporter, stop func()) {
	t.Helper()
	exp = &captureExporter{}
	r := New(Config{
		Units: []string{"a.service"}, Positions: store, Exporter: exp,
		FlushInterval: 5 * time.Millisecond, RestartBackoff: time.Millisecond,
	})
	r.open = f.open
	for _, opt := range opts {
		opt(r)
	}
	opens := f.opened()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	testsupport.WaitFor(t, "the journal positioned", func() bool { return f.opened() > opens })
	return exp, stop
}

func wantRecords(t *testing.T, exp *captureExporter, want ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(exp.records()) < len(want) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := exp.records(); !slices.Equal(got, want) {
		t.Fatalf("delivered %q, want %q", got, want)
	}
}

func TestFirstEntriesAfterTheStartAreDelivered(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		exp, _ := startOn(t, f, nil)
		f.write("a.service", "new 1", "new 2")
		f.write("other.service", "unrelated")
		f.write("a.service", "new 3", "new 4")
		wantRecords(t, exp, "new 1", "new 2", "new 3", "new 4")
	})
}

// Before a restart nothing depends on the clock, also when no entry matched yet.
func TestFirstEntriesAfterTheClockIsSetBackAreDelivered(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		exp, _ := startOn(t, f, nil)
		f.writeAt(time.Now().Add(-10*time.Minute), "a.service", "new 1", "new 2")
		wantRecords(t, exp, "new 1", "new 2")
	})
}

// Nothing is ever exported before the last restart, so only the starting
// position can say what was written since.
func TestEntriesWrittenDuringARestartAreDelivered(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		path := filepath.Join(t.TempDir(), "positions.json")
		for range 2 {
			_, stop := startOn(t, f, mustOpenPositions(t, path))
			stop()
		}
		f.write("other.service", "unrelated")
		f.write("a.service", "new 1", "new 2")
		exp, stop := startOn(t, f, mustOpenPositions(t, path))
		wantRecords(t, exp, "new 1", "new 2")
		stop()

		// The commit replaces the starting position: nothing is repeated.
		f.write("a.service", "new 3")
		exp, _ = startOn(t, f, mustOpenPositions(t, path))
		wantRecords(t, exp, "new 3")
	})
}

// The starting position is on disk while the reader runs, so a kill that never
// reaches the shutdown save leaves no gap either.
func TestEntriesWrittenAfterAKillAreDelivered(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		path := filepath.Join(t.TempDir(), "positions.json")
		startOn(t, f, mustOpenPositions(t, path))
		var left []byte
		testsupport.WaitFor(t, "the starting position on disk", func() bool {
			left, _ = os.ReadFile(path)
			return len(left) > 0
		})
		killed := filepath.Join(t.TempDir(), "positions.json")
		if err := os.WriteFile(killed, left, 0o600); err != nil {
			t.Fatal(err)
		}

		f.write("a.service", "new 1", "new 2")
		exp, _ := startOn(t, f, mustOpenPositions(t, killed))
		wantRecords(t, exp, "new 1", "new 2")
	})
}

// A read error before the first export reopens at the starting position.
func TestEntriesWrittenDuringAReopenAreDelivered(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		f.failReads(1 << 30)
		exp, _ := startOn(t, f, nil)
		f.write("a.service", "new 1", "new 2")
		f.failReads(0)
		wantRecords(t, exp, "new 1", "new 2")
	})
}

// A positions file from an agent that saved nothing for a quiet unit is a first
// start for the journal: its backlog stays unread.
func TestUpgradeWithoutAJournalPositionDeliversNoBacklog(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		path := filepath.Join(t.TempDir(), "positions.json")
		if err := os.WriteFile(path, []byte(`{"logs":{"/var/log/a.log":{"offset":7,"inode":3}}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		exp, _ := startOn(t, f, mustOpenPositions(t, path))
		f.write("a.service", "new 1", "new 2")
		wantRecords(t, exp, "new 1", "new 2")
	})
}

// A journal that was not mounted looks empty. Mounting it must not deliver what
// it held before the first start.
func TestAJournalMountedLateDeliversNoOlderBacklog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")
	_, stop := startOn(t, &fakeJournal{version: 252}, mustOpenPositions(t, path))
	stop()

	mounted := &fakeJournal{version: 252}
	mounted.writeAt(time.Now().Add(-time.Hour), "a.service", "old 1", "old 2")
	mounted.write("a.service", "new 1", "new 2")
	exp, _ := startOn(t, mounted, mustOpenPositions(t, path))
	wantRecords(t, exp, "new 1", "new 2")
}

// A quiet unit settles no batch, so nothing else would retry the write. The clock stands
// still, so a retry that waited for the rate limit would never come.
func TestAFailedWriteOfTheStartIsRetried(t *testing.T) {
	forEachStart(t, func(t *testing.T, f *fakeJournal) {
		dir := filepath.Join(t.TempDir(), "positions")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "positions.json")
		store := mustOpenPositions(t, path)
		if err := os.Remove(dir); err != nil {
			t.Fatal(err)
		}
		failed := obs.PositionsSaveErrors.Value()
		held := time.Now()
		startOn(t, f, store, func(r *Reader) { r.now = func() time.Time { return held } })
		testsupport.WaitFor(t, "a failed write", func() bool { return obs.PositionsSaveErrors.Value() > failed })
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		testsupport.WaitFor(t, "the starting position on disk", func() bool {
			_, err := os.Stat(path)
			return err == nil
		})
	})
}
