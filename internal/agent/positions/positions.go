// SPDX-License-Identifier: MIT

// Package positions is the agent's on-disk position store: one file holding the
// tailer's per-file offsets and the journald cursor.
//
// The two producers run on different goroutines, so the store keeps both sections
// in memory and rewrites the whole document under a mutex.
package positions

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/JohanLindvall/haste/xxh3"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// LogPos is one log file's position: Offset is committed within the CURRENT
// incarnation at the path, identified by Inode plus the head fingerprint.
type LogPos struct {
	Offset          int64  `json:"offset"`
	Inode           uint64 `json:"inode"`
	FingerprintLen  int64  `json:"fpLen,omitempty"`
	FingerprintHash uint64 `json:"fpHash,omitempty"`
	// Pending names every rotated-away incarnation of this path with
	// uncommitted bytes, oldest first. A restart re-reads them in order before
	// the current file, so a group straddling rotations is rebuilt.
	Pending []Prefix `json:"pending,omitempty"`
}

// Prefix identifies the uncommitted range of a rotated-away incarnation.
type Prefix struct {
	Inode           uint64 `json:"inode"`
	FingerprintLen  int64  `json:"fpLen,omitempty"`
	FingerprintHash uint64 `json:"fpHash,omitempty"`
	// From is the commit progress: a restart re-reads only [From, To).
	From int64 `json:"from"`
	// To is the end of the owed range, or -1 when unknown: the drain did not
	// finish, or the rotation happened with no descriptor held. The replay then
	// reads to EOF and pins To there.
	To int64 `json:"to"`
}

// doc is the on-disk shape.
type doc struct {
	Logs          map[string]LogPos `json:"logs,omitempty"`
	JournalCursor string            `json:"journalCursor,omitempty"`
	// JournalStart is the realtime (microseconds) at which the journald reader
	// first started without a matching entry: the resume position until a
	// cursor is stored.
	JournalStart uint64 `json:"journalStart,omitempty"`
}

// Store persists positions to a single file.
type Store struct {
	mu   sync.Mutex
	path string
	doc  doc
	// corrupt records that the file existed but failed to decode (see Corrupt).
	corrupt bool
	// written hashes the document this process last renamed into place, so save
	// can skip an identical one. A hash because the bytes reach ~1.8 MB, 128-bit
	// because a collision would skip a needed write. writtenValid is false until
	// a write succeeds: a file from an earlier process is not ours to assume.
	written      [16]byte
	writtenValid bool
	// logsJSON caches the encoded log section, so a journald cursor commit does
	// not re-marshal it. logsDirty says it must be re-encoded.
	logsJSON  []byte
	logsDirty bool
}

// Open loads the store at path, starting empty if the file is missing or corrupt.
// Any other read error is returned: starting empty on a transient EIO would skip
// every existing log to its end and then overwrite the good file.
func Open(path string) (*Store, error) {
	s := &Store{path: path, logsDirty: true}
	// Sweep temp files left by saves that died before Rename. Removing a live
	// writer's temp (an overlapping agent) only fails that one save.
	//
	// Match the prefix in code: a glob metacharacter in the path would make
	// filepath.Glob match, and remove, other files.
	if entries, err := os.ReadDir(filepath.Dir(path)); err != nil {
		// Not fatal: a bad parent directory is diagnosed below.
		slog.Debug("could not list the positions directory to sweep stale temporary files",
			"dir", filepath.Dir(path), "error", err)
	} else {
		prefix := filepath.Base(path) + ".tmp-"
		swept, failed := 0, 0
		for _, e := range entries {
			if !strings.HasPrefix(e.Name(), prefix) {
				continue
			}
			if err := os.Remove(filepath.Join(filepath.Dir(path), e.Name())); err != nil {
				failed++
				continue
			}
			swept++
		}
		if failed > 0 {
			slog.Warn("could not remove stale positions temporary files; the positions directory may not be writable",
				"dir", filepath.Dir(path), "entries", failed)
		} else if swept > 0 {
			slog.Info("swept stale positions temporary files left by a previous process", "dir", filepath.Dir(path), "entries", swept)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		// An absent file is a first run, but without its parent directory every
		// save fails, and callers only warn. Refuse at startup.
		dir := filepath.Dir(path)
		fi, statErr := os.Stat(dir)
		if statErr != nil {
			return nil, fmt.Errorf("positions file %s: parent directory %s does not exist (mistyped path, or its volume is not mounted?): %w", path, dir, statErr)
		}
		if !fi.IsDir() {
			return nil, fmt.Errorf("positions file %s: parent %s is not a directory", path, dir)
		}
		// Say so: under -logs-unknown-files=auto existing files are skipped to
		// their end, which otherwise looks like an agent collecting nothing.
		slog.Info("no positions file yet; this is a first run for this volume, so existing log files are treated per -logs-unknown-files and the journal starts at its tail",
			"path", path)
		return s, nil
	}
	// Must not wedge startup, nor look like a first run, which would skip the
	// unshipped window. A type error keeps the well-formed entries; a syntax
	// error keeps none.
	if err := json.Unmarshal(data, &s.doc); err != nil {
		obs.PositionsCorrupt.Inc()
		s.corrupt = true
		slog.Warn("positions file corrupt; whatever decoded is kept, and inputs without an entry are re-read from the start rather than skipped as history",
			"path", path, "error", err)
	}
	// A restart resuming from zero (wiped volume, mistyped path) must be visible.
	// Counts only: a path list is unbounded.
	slog.Info("positions loaded", "path", path, "entries", len(s.doc.Logs),
		"bytes", len(data), "journalCursor", s.doc.JournalCursor != "",
		"journalStart", s.doc.JournalStart != 0, "corrupt", s.corrupt)
	return s, nil
}

// Corrupt reports that the file existed but failed to decode, in full or in part.
// A missing entry is then not a first run, so callers must re-read unknown files
// rather than skip to their end.
func (s *Store) Corrupt() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.corrupt
}

// Logs returns a deep copy of the log positions: the caller uses it outside the
// mutex, so it must not share a Pending slice.
func (s *Store) Logs() map[string]LogPos {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]LogPos, len(s.doc.Logs))
	for k, v := range s.doc.Logs {
		v.Pending = clonePrefixes(v.Pending)
		out[k] = v
	}
	return out
}

// SetLogs replaces the log section and persists. m is deep-copied, so the caller
// may keep mutating it.
func (s *Store) SetLogs(m map[string]LogPos) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	logs := make(map[string]LogPos, len(m))
	for k, v := range m {
		v.Pending = clonePrefixes(v.Pending)
		logs[k] = v
	}
	s.doc.Logs, s.logsDirty = logs, true
	return s.save()
}

// SetLogsOwned is SetLogs without the copy: the store keeps m, so the caller must
// never read or write it, or a Pending slice in it, after the call.
func (s *Store) SetLogsOwned(m map[string]LogPos) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.doc.Logs, s.logsDirty = m, true
	return s.save()
}

// clonePrefixes copies a Pending slice, mapping empty to nil for omitempty.
func clonePrefixes(p []Prefix) []Prefix {
	if len(p) == 0 {
		return nil
	}
	return append([]Prefix(nil), p...)
}

// JournalCursor returns the stored journald cursor ("" if none).
func (s *Store) JournalCursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.doc.JournalCursor
}

// JournalStart returns the stored journald start time (0 if none, or once a
// cursor is stored).
func (s *Store) JournalStart() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.doc.JournalStart
}

// SetJournalStart records the journald start time and persists.
func (s *Store) SetJournalStart(usec uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.doc.JournalStart = usec
	return s.save()
}

// SetJournalCursor replaces the journald position with cursor and persists.
func (s *Store) SetJournalCursor(cursor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.doc.JournalCursor, s.doc.JournalStart = cursor, 0
	return s.save()
}

// save writes the whole document atomically and durably. The caller holds the
// mutex. Without the fsync a power loss after the rename can leave an empty file,
// and the unshipped window is then skipped. The directory sync is best effort.
//
// Failures are counted here because callers only warn and carry on.
//
// An unchanged document is not rewritten, which saves two fsyncs (~11 ms). So an
// overlapping agent's final save may stay in place until ours changes, as "last
// rename wins" already allows.
func (s *Store) save() error {
	data, err := s.encode()
	if err != nil {
		obs.PositionsSaveErrors.Inc()
		return err
	}
	sum := xxh3.Sum128(data).Bytes()
	if s.writtenValid && sum == s.written {
		return nil
	}
	if err := s.write(data); err != nil {
		// The path may now hold anything, so the next save must write.
		s.writtenValid = false
		obs.PositionsSaveErrors.Inc()
		return err
	}
	s.written, s.writtenValid = sum, true
	return nil
}

// encode renders exactly what json.Marshal(&s.doc) would, re-marshalling the log
// section only when it changed: a journald cursor commit otherwise costs ~1.5 MB
// at 3000 files, under the mutex. The caller holds the mutex.
func (s *Store) encode() ([]byte, error) {
	if s.logsDirty {
		s.logsJSON = nil
		if len(s.doc.Logs) > 0 { // omitempty: an empty section is omitted
			b, err := json.Marshal(s.doc.Logs)
			if err != nil {
				return nil, err // still dirty: the next encode retries
			}
			s.logsJSON = b
		}
		s.logsDirty = false
	}
	var cursor []byte
	if s.doc.JournalCursor != "" {
		c, err := json.Marshal(s.doc.JournalCursor)
		if err != nil {
			return nil, err
		}
		cursor = c
	}
	const logsKey, cursorKey, startKey = `"logs":`, `"journalCursor":`, `"journalStart":`
	data := make([]byte, 0, len(logsKey)+len(s.logsJSON)+len(cursorKey)+len(cursor)+len(startKey)+24)
	data = append(data, '{')
	if s.logsJSON != nil {
		data = append(data, logsKey...)
		data = append(data, s.logsJSON...)
	}
	if cursor != nil {
		if s.logsJSON != nil {
			data = append(data, ',')
		}
		data = append(data, cursorKey...)
		data = append(data, cursor...)
	}
	if s.doc.JournalStart != 0 {
		if len(data) > 1 {
			data = append(data, ',')
		}
		data = append(data, startKey...)
		data = strconv.AppendUint(data, s.doc.JournalStart, 10)
	}
	return append(data, '}'), nil
}

func (s *Store) write(data []byte) error {
	// A unique name, because a terminating agent and its replacement can overlap:
	// with a shared one, a writer could rename the other's half-written file.
	tmp, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := writeAndSync(tmp, data); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if d, err := os.Open(filepath.Dir(s.path)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func writeAndSync(f *os.File, data []byte) error {
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
