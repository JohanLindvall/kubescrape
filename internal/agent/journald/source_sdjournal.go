// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/coreos/go-systemd/v22/sdjournal"
)

// waitTimeout bounds a blocking journal wait so context cancellation is noticed
// promptly between waits.
const waitTimeout = time.Second

// journal is the part of *sdjournal.Journal the source drives. It is the seam
// the positioning tests fake: what a seek does when nothing matches yet differs
// between libsystemd versions.
type journal interface {
	AddMatch(match string) error
	SeekHead() error
	SeekTail() error
	SeekCursor(cursor string) error
	SeekRealtimeUsec(usec uint64) error
	Next() (uint64, error)
	Previous() (uint64, error)
	GetCursor() (string, error)
	TestCursor(cursor string) error
	GetDataValue(field string) (string, error)
	GetRealtimeUsec() (uint64, error)
	Wait(timeout time.Duration) int
	Close() error
}

// sdSource reads the systemd journal through libsystemd.
type sdSource struct {
	j journal
	// skipCursor, when set, is the resume cursor whose entry (already exported,
	// or older than the first start) must be skipped once — but only if it is still present (it may have been
	// rotated away, in which case the first entry is genuinely new).
	skipCursor string
}

// openJournal opens the journal at from. It is the default Reader.open.
func openJournal(cfg Config, from position) (source, position, error) {
	// A journal with no journal files under it opens FINE and then never
	// yields an entry, so the only report of a missing mount is this one
	// (journalfiles.go). It sits here rather than in New because this is the
	// function that decides which directories are read — and because tests
	// inject their own source and must not probe the host's journal.
	warnIfJournalUnreadable(cfg)
	var (
		j   *sdjournal.Journal
		err error
	)
	if cfg.Dir != "" {
		j, err = sdjournal.NewJournalFromDir(cfg.Dir)
	} else {
		j, err = sdjournal.NewJournal()
	}
	if err != nil {
		return nil, position{}, fmt.Errorf("opening journal: %w", err)
	}
	return newSource(j, cfg, from)
}

// newSource positions j at from, fixing a new starting position when from is
// zero, and closes it on failure.
func newSource(j journal, cfg Config, from position) (source, position, error) {
	if from == (position{}) {
		// Before the unit matches, so this sees entries of every unit.
		var err error
		if from, err = firstPosition(j); err != nil {
			_ = j.Close()
			return nil, position{}, err
		}
	}

	// Matches on the same field are OR'd by systemd, so multiple units become a
	// disjunction automatically.
	for _, unit := range cfg.Units {
		if err := j.AddMatch("_SYSTEMD_UNIT=" + unit); err != nil {
			_ = j.Close()
			return nil, position{}, fmt.Errorf("adding unit match %q: %w", unit, err)
		}
	}

	s := &sdSource{j: j}
	if from.cursor != "" {
		if err := j.SeekCursor(from.cursor); err != nil {
			_ = j.Close()
			return nil, position{}, fmt.Errorf("seeking cursor: %w", err)
		}
		s.skipCursor = from.cursor
	} else if err := j.SeekRealtimeUsec(from.since); err != nil {
		_ = j.Close()
		return nil, position{}, fmt.Errorf("seeking start time: %w", err)
	}
	return s, from, nil
}

// firstPosition returns the position after everything already in the journal.
//
// It is the newest entry of ANY unit, so it exists whether or not the wanted
// units have logged. Reading must not simply start from the tail when nothing
// matches: with no entry to step back to, libsystemd 252 goes on to the newest
// match, past the start of the unit's first burst, and 255 never leaves the
// tail. A cursor to an entry the matches exclude resumes at the next match.
//
// An empty journal has no entry to name, so the position is the time. The
// clock is read before the journal is found empty, so nothing written later is
// stamped earlier, unless the clock is set back before the first export and
// the agent then restarts. The time, not "from the head", because a journal
// that is merely not mounted also looks empty: once it is mounted, its backlog
// must stay unread.
func firstPosition(j journal) (position, error) {
	now := uint64(time.Now().UnixMicro())
	if err := j.SeekTail(); err != nil {
		return position{}, fmt.Errorf("seeking tail: %w", err)
	}
	n, err := j.Previous()
	if err != nil {
		return position{}, fmt.Errorf("finding the newest entry: %w", err)
	}
	if n == 0 {
		return position{since: now}, nil
	}
	cursor, err := j.GetCursor()
	if err != nil {
		return position{}, fmt.Errorf("reading the newest entry's cursor: %w", err)
	}
	return position{cursor: cursor}, nil
}

func (s *sdSource) next(ctx context.Context) (rawEntry, bool, error) {
	for {
		if ctx.Err() != nil {
			return rawEntry{}, false, ctx.Err()
		}
		n, err := s.j.Next()
		if err != nil {
			return rawEntry{}, false, err
		}
		if n == 0 {
			// Caught up; block for new entries, then re-check. A failed Wait
			// returns IMMEDIATELY — it only blocks on success — so ignoring
			// its status spins this loop at full CPU with nothing surfaced
			// while Next keeps returning 0 (realistically node-wide inotify
			// watch/fd exhaustion; sd_journal_wait needs inotify descriptors).
			// Surfacing it hands the failure to Run's close/reopen/backoff.
			if err := waitStatusErr(s.j.Wait(waitTimeout)); err != nil {
				return rawEntry{}, false, err
			}
			continue
		}
		cursor, err := s.j.GetCursor()
		if err != nil {
			return rawEntry{}, false, err
		}
		if s.skipCursor != "" {
			// TestCursor is the documented comparison: two distinct cursor
			// strings can name the same entry, so a strcmp can miss the
			// resume entry and duplicate one record per restart.
			skip := s.j.TestCursor(s.skipCursor) == nil
			s.skipCursor = ""
			if skip {
				continue // the already-exported resume entry
			}
		}
		// Read only the fields the converter consumes: GetEntry would copy
		// EVERY field of the entry (typically 20-30) through cgo into a fresh
		// map per entry. A missing field reads as "".
		re := rawEntry{cursor: cursor}
		re.message, _ = s.j.GetDataValue("MESSAGE")
		re.unit, _ = s.j.GetDataValue("_SYSTEMD_UNIT")
		re.ident, _ = s.j.GetDataValue("SYSLOG_IDENTIFIER")
		re.priority, _ = s.j.GetDataValue("PRIORITY")
		re.pid, _ = s.j.GetDataValue("_PID")
		re.transport, _ = s.j.GetDataValue("_TRANSPORT")
		if usec, err := s.j.GetRealtimeUsec(); err == nil {
			re.realtime = time.UnixMicro(int64(usec))
		}
		return re, true, nil
	}
}

// errWaitSymbolLookup is go-systemd's sentinel for a failed dlsym of
// sd_journal_wait (Journal.Wait returns a bare -1 for it, before any call).
const errWaitSymbolLookup = -1

// waitStatusErr classifies sd_journal_wait's return: non-negative statuses
// (SD_JOURNAL_NOP/APPEND/INVALIDATE) mean the wait blocked and may have news,
// negative is a failure spelled errno-style.
//
// -1 is NOT one of those. go-systemd returns it as its own sentinel when the
// dlsym lookup for sd_journal_wait fails, and rendering it errno-style makes
// it syscall.Errno(1) = EPERM, "operation not permitted" — which sends an
// operator after a permissions problem while the reader reopens every 30s
// forever against a symbol that will never appear. A real sd_journal_wait
// never answers -EPERM either, so the sentinel owns the value.
func waitStatusErr(status int) error {
	if status == errWaitSymbolLookup {
		return errors.New("journal wait: sd_journal_wait is unavailable (libsystemd symbol lookup failed); the linked libsystemd is too old or incomplete")
	}
	if status < 0 {
		return fmt.Errorf("journal wait: %w", syscall.Errno(-status))
	}
	return nil
}

func (s *sdSource) close() error { return s.j.Close() }
