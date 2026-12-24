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

type sdSource struct {
	j journal
	// skipCursor, when set, names the entry to resume after. It is skipped once,
	// if it is still present: when it was rotated away, the first entry read is
	// new.
	skipCursor string
}

// openJournal opens the journal at from. It is the default Reader.open.
func openJournal(cfg Config, from position) (source, position, error) {
	// A journal without journal files opens fine and never yields an entry, so this is the
	// only report of a missing mount (journalfiles.go). Not in New: tests inject their own
	// source and must not probe the host's journal.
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

// newSource positions j at from, or at a new starting position when from is
// zero, and closes it on failure.
func newSource(j journal, cfg Config, from position) (source, position, error) {
	start, err := seekStart(j, cfg.Units, from)
	if err != nil {
		_ = j.Close()
		return nil, position{}, err
	}
	return &sdSource{j: j, skipCursor: start.cursor}, start, nil
}

func seekStart(j journal, units []string, from position) (position, error) {
	// systemd ORs matches on the same field.
	for _, unit := range units {
		if err := j.AddMatch("_SYSTEMD_UNIT=" + unit); err != nil {
			return position{}, fmt.Errorf("adding unit match %q: %w", unit, err)
		}
	}
	if from == (position{}) {
		return firstPosition(j)
	}
	if from.cursor != "" {
		if err := j.SeekCursor(from.cursor); err != nil {
			return position{}, fmt.Errorf("seeking cursor: %w", err)
		}
	} else if err := j.SeekRealtimeUsec(from.since); err != nil {
		return position{}, fmt.Errorf("seeking start time: %w", err)
	}
	return from, nil
}

// firstPosition moves j behind the newest matching entry and returns that
// position.
//
// With no match it is the head: libsystemd does not read on correctly from a
// tail it could not step back from. A restart then resumes from the time, not
// from the head, because a journal that is merely not mounted looks empty too
// and its backlog must stay unread. The time is taken before the search, so that
// no later entry is stamped earlier.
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
		if err := j.SeekHead(); err != nil {
			return position{}, fmt.Errorf("seeking head: %w", err)
		}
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
			// Caught up: block for new entries. A failed Wait returns at once, so ignoring
			// its status would spin this loop at full CPU.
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
			// Not a string comparison: two distinct cursors can name the same entry, which
			// would then be exported twice.
			skip := s.j.TestCursor(s.skipCursor) == nil
			s.skipCursor = ""
			if skip {
				continue // the already-exported resume entry
			}
		}
		// Not GetEntry, which copies every field of the entry through cgo. A missing field
		// reads as "".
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

// waitStatusErr turns a failed sd_journal_wait status, a negative errno, into an error. -1
// is go-systemd's sentinel instead: read as an errno it would be EPERM, which sends an
// operator after a permissions problem.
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
