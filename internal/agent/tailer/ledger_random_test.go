// SPDX-License-Identifier: MIT

package tailer

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

var ledgerSeeds = flag.String("ledger-seeds", defaultLedgerSeeds(),
	"seeds TestRandomLedgerEvents runs: one (17) or an inclusive range (0-99999)")

// defaultLedgerSeeds takes less than a second, with and without the race detector.
func defaultLedgerSeeds() string {
	if testrace.Enabled {
		return "0-1999"
	}
	return "0-19999"
}

// TestRandomLedgerEvents drives a ledger with random reads, exports, rewinds, rotations
// and restarts over files that are lists of lines. No commit may pass a line that was
// not delivered, no line may be read twice without a rewind or restart, and everything
// must be committed in the end. A seed always replays the same events.
func TestRandomLedgerEvents(t *testing.T) {
	first, last, err := parseSeeds(*ledgerSeeds)
	if err != nil {
		t.Fatalf("-ledger-seeds=%s: %v", *ledgerSeeds, err)
	}
	for seed := first; seed <= last; seed++ {
		s := &ledgerSim{rnd: newRand(uint64(seed)), live: &simFile{}, buffered: map[string][]*simLine{}}
		s.l.newIncarnation()
		for range 10 + s.rnd.IntN(40) {
			s.step()
		}
		s.settle()
		if s.broken != "" {
			t.Fatalf("rerun with -run %s -ledger-seeds=%d: %s\n  %s", t.Name(), seed, s.broken, strings.Join(s.log, "\n  "))
		}
	}
}

type simLine struct {
	file       *simFile
	start, end int64
	stream     string // "" for a line that is skipped
	fed        bool   // since the last rewind or restart
	delivered  bool
}

type simFile struct {
	inode uint64
	lines []*simLine
}

func (f *simFile) end() int64 {
	if len(f.lines) == 0 {
		return 0
	}
	return f.lines[len(f.lines)-1].end
}

type simEntry struct {
	start, end pos
	lines      []*simLine
}

// ledgerSim is the smallest tailer that uses a ledger as the real one does.
type ledgerSim struct {
	rnd      *rand.Rand
	l        ledger
	live     *simFile
	rotated  []*simFile
	readPos  int64
	buffered map[string][]*simLine
	batch    []simEntry
	log      []string
	broken   string
}

func (s *ledgerSim) fail(format string, args ...any) {
	if s.broken == "" {
		s.broken = fmt.Sprintf(format, args...)
		s.log = append(s.log, "FAILED")
	}
}

func (s *ledgerSim) step() {
	what := "read"
	switch n := s.rnd.IntN(20); {
	case n < 5:
		what = "write"
		s.write()
	case n < 9:
		s.read(1 + s.rnd.IntN(4))
	case n < 13:
		what = "emit"
		stream := pick(s.rnd, "out", "err")
		if lines := len(s.buffered[stream]); lines > 0 {
			s.emit(stream, 1+s.rnd.IntN(lines))
		}
	case n < 15:
		what = "export"
		s.export()
	case n < 16:
		what = "failed export"
		if len(s.batch) > 0 {
			s.rewind()
		}
	case n < 17:
		what = "rename, drained"
		s.rename(true)
	case n < 18:
		what = "rename, not drained"
		s.rename(false)
	case n < 19:
		what = "truncate"
		s.emitAll()
		s.l.newIncarnation()
		s.live, s.readPos = &simFile{inode: s.live.inode}, s.l.rewindTail()
	default:
		what = "restart"
		s.restart()
	}
	s.log = append(s.log, fmt.Sprintf("%s: frontier %d of %d, read to %d, %d segments, %d in the batch",
		what, s.l.frontier(), s.live.end(), s.readPos, len(s.l.segments), len(s.batch)))
	s.check()
}

func (s *ledgerSim) write() {
	for range 1 + s.rnd.IntN(4) {
		start := s.live.end()
		s.live.lines = append(s.live.lines, &simLine{
			file: s.live, start: start, end: start + 1 + s.rnd.Int64N(9), stream: pick(s.rnd, "out", "out", "err", ""),
		})
	}
}

// from returns the lines of f that start at or after off.
func (f *simFile) from(off int64) []*simLine {
	i := slices.IndexFunc(f.lines, func(l *simLine) bool { return l.start >= off })
	if i < 0 {
		return nil
	}
	return f.lines[i:]
}

// read reads up to n lines, of the segments first.
func (s *ledgerSim) read(n int) {
	if !s.l.replayDone() {
		s.replay(n)
		return
	}
	for _, line := range s.live.from(s.readPos) {
		if n--; n < 0 {
			break
		}
		if line.stream == "" {
			s.l.skip(line.end)
		} else {
			s.feed(line)
		}
		s.readPos = line.end
	}
	s.l.absorbSkipped()
}

// replay stands in for feedSegments and replaySegment.
func (s *ledgerSim) replay(n int) {
	defer func() { s.l.feeding = 0 }()
	for _, sg := range slices.Clone(s.l.segments) {
		if sg.fed {
			continue
		}
		s.l.feeding = sg.id
		fed := max(sg.committed, sg.fedTo)
		for _, line := range s.fileOf(sg).from(fed) {
			if sg.to >= 0 && line.start >= sg.to {
				break
			}
			if n--; n < 0 {
				sg.fedTo = fed
				return
			}
			if line.stream != "" {
				s.feed(line)
				fed = line.end
			}
		}
		if fed > sg.committed {
			sg.to, sg.fed = fed, true
		} else {
			s.l.drop(sg)
			s.checkRetired(sg)
		}
	}
	s.l.segmentsFed = true
}

func (s *ledgerSim) feed(line *simLine) {
	if line.fed {
		s.fail("line [%d, %d) of file %d is read twice", line.start, line.end, line.file.inode)
	}
	line.fed = true
	st, seg := s.l.state(line.stream), s.l.curSeg()
	st.lastEnd = pos{seg, line.end}
	st.push(logItem{start: pos{seg, line.start}, end: st.lastEnd})
	s.buffered[line.stream] = append(s.buffered[line.stream], line)
}

// emit joins the n oldest lines of a stream into one entry.
func (s *ledgerSim) emit(stream string, n int) {
	st := s.l.state(stream)
	items := st.live()
	s.batch = append(s.batch, simEntry{items[0].start, items[n-1].end, s.buffered[stream][:n]})
	st.pop(n)
	s.buffered[stream] = s.buffered[stream][n:]
}

func (s *ledgerSim) emitAll() {
	for _, stream := range []string{"out", "err"} {
		for len(s.buffered[stream]) > 0 {
			s.emit(stream, 1+s.rnd.IntN(len(s.buffered[stream])))
		}
	}
	s.l.resetStreams()
}

func (s *ledgerSim) export() {
	if len(s.batch) == 0 {
		return
	}
	c := claims{}
	for _, e := range s.batch {
		s.l.claim(c, e.start, e.end)
		for _, line := range e.lines {
			line.delivered = true
		}
	}
	s.batch = nil
	for _, sg := range s.l.settle(c) {
		s.checkRetired(sg)
	}
}

// forget drops everything that was read but not delivered.
func (s *ledgerSim) forget() {
	s.batch, s.buffered = nil, map[string][]*simLine{}
	for _, f := range append(slices.Clone(s.rotated), s.live) {
		for _, line := range f.lines {
			line.fed = false
		}
	}
}

func (s *ledgerSim) rewind() {
	s.forget()
	s.l.discardLive()
	s.readPos = s.l.rewindTail()
}

func (s *ledgerSim) restart() {
	s.forget()
	var pending []positions.Prefix
	for _, sg := range s.l.segments {
		pending = append(pending, positions.Prefix{Inode: sg.inode, From: sg.committed, To: sg.to})
	}
	off := s.l.frontier()
	s.l = ledger{}
	s.l.restore(off, pending)
	s.readPos = s.l.rewindTail()
}

// rename stands in for the drain and reopen.
func (s *ledgerSim) rename(drained bool) {
	if drained = drained && s.l.replayDone(); drained {
		s.read(len(s.live.lines))
	}
	s.l.rotate(s.live.inode, fingerprint{}, drained)
	if !drained || !s.l.replayDone() {
		s.emitAll()
	}
	s.rotated = append(s.rotated, s.live)
	s.live = &simFile{inode: uint64(len(s.rotated))}
	s.readPos = s.l.rewindTail()
}

func (s *ledgerSim) fileOf(sg *segment) *simFile { return s.rotated[sg.inode] }

func (s *ledgerSim) checkRetired(sg *segment) {
	s.checkCommitted(s.fileOf(sg), s.fileOf(sg).end())
}

func (s *ledgerSim) checkCommitted(f *simFile, frontier int64) {
	for _, line := range f.lines {
		if line.start < frontier && line.end > frontier {
			s.fail("frontier %d of file %d is inside the line [%d, %d)", frontier, f.inode, line.start, line.end)
		}
		if line.end <= frontier && line.stream != "" && !line.delivered {
			s.fail("file %d is committed to %d past the undelivered line [%d, %d)", f.inode, frontier, line.start, line.end)
		}
	}
}

func (s *ledgerSim) check() {
	s.checkCommitted(s.live, s.l.frontier())
	for _, sg := range s.l.segments {
		s.checkCommitted(s.fileOf(sg), sg.committed)
	}
}

// settle reads and delivers everything, after which nothing may be owed.
func (s *ledgerSim) settle() {
	s.read(1 << 30) // the segments
	s.read(len(s.live.lines))
	s.emitAll()
	s.export()
	s.check()
	if s.l.frontier() != s.live.end() || len(s.l.segments) > 0 || s.l.withholds() {
		s.fail("everything is delivered, but the frontier is %d of %d with %d segments owed",
			s.l.frontier(), s.live.end(), len(s.l.segments))
	}
}
