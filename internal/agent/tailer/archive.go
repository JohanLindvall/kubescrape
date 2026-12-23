// SPDX-License-Identifier: MIT

package tailer

// The one-shot compressed (gzip) archive path: bounded incremental reads
// in decompressed-offset space, in-place-rewrite detection, and fd
// retention for uncommitted archives.

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// readArchive reads a gzip archive: bounded decompressed bytes per sweep, fed
// through the same pipeline (offsets are decompressed positions). gzip is not
// seekable, so on resume openArchive re-decompresses from the start and
// discards what was already read. At the end of the stream the file is left
// alone until it changes.
func (t *Tailer) readArchive(ctx context.Context, f *file) error {
	if t.archiveReplaced(f) {
		t.restartArchive(ctx, f, "rewritten in place")
	}
	// A paused (rate-limited) file first retries its retained pending bytes, also
	// when the pause came with the end of the stream and nothing is left to read.
	if f.limited {
		if t.consume(ctx, f, false) {
			// A batch flush failed and rewound: rewind dropped the gzip reader
			// (f.gz is nil) and re-armed the range, so the next sweep
			// re-decompresses from the committed offset.
			return nil
		}
	}
	if f.gz == nil {
		if f.archiveEOF && !t.archiveChanged(f) {
			t.settleArchive(ctx, f)
			return nil
		}
		if err := t.openArchive(ctx, f); errors.Is(err, io.ErrUnexpectedEOF) {
			t.endArchive(ctx, f, err)
			return nil
		} else if err != nil {
			return err
		}
	}
	budget := t.cfg.MaxBytesPerSweep
	buf := t.scratch()
	for budget > 0 && !f.limited {
		n, err := f.gz.Read(buf[:min(len(buf), budget)])
		if n > 0 {
			budget -= n
			if t.ingestChunk(ctx, f, buf[:n], false) {
				// A batch flush inside consume failed and rewound the archive:
				// rewind CLOSES the gzip reader, so the loop's next f.gz.Read
				// would dereference nil and take the sweep goroutine — and with
				// it log collection for the whole node — down. The retained fd
				// re-decompresses from committed on the next sweep.
				return nil
			}
		}
		if err != nil {
			t.endArchive(ctx, f, err)
			return nil
		}
	}
	return nil // hit the sweep budget; continue next sweep with f.gz retained
}

// restartArchive starts f over on the content that replaced its old stream.
// Decompressed offsets mean nothing in the new content, so nothing of the old
// stream may survive: a leftover fed boundary or withheld high would be
// compared against positions of the new one.
//
// The old stream's remainder is lost unless it was read to its end (archiveEOF).
func (t *Tailer) restartArchive(ctx context.Context, f *file, how string) {
	obs.LogRotations.Inc()
	if f.archiveEOF {
		if f.incomplete.active {
			t.loseIncomplete(f, how)
		}
	} else {
		obs.LogPrefixLost.Inc()
		t.log.Warn("archive "+how+" with its content not fully shipped; the old stream's remainder is lost",
			"path", f.path, "committed", f.committed, "read", f.readPos)
	}
	// Complete lines a rate-limit pause retained are still deliverable.
	if len(f.pending) > 0 {
		t.consume(ctx, f, true)
	}
	t.stopPipeline(ctx, f)
	t.closeArchive(f)
	f.exportedHighs = nil
	f.beginIncarnation(0)
	// Cleared even though openArchive adopts a new identity: it returns before
	// that for a non-gzip replacement, and the next one must not count again.
	f.inode, f.fp = 0, fingerprint{}
	f.archiveEOF = false
	f.incomplete = incompleteArchive{}
	t.newPipeline(f)
}

// endArchive records that the stream was read to its end, and err is how it
// ended: io.EOF at its end marker, io.ErrUnexpectedEOF before it, and anything
// else for a corrupt stream, whose remainder is lost.
func (t *Tailer) endArchive(ctx context.Context, f *file, err error) {
	f.gz = nil
	f.archiveEOF = true
	if errors.Is(err, io.ErrUnexpectedEOF) {
		// The unfinished last line stays in pending and a buffered group in the
		// pipeline, so reading resumes at readPos as if it had never stopped.
		in := &f.incomplete
		if !in.active || in.size != f.archiveSize {
			*in = incompleteArchive{active: true, size: f.archiveSize, mod: f.archiveMod}
		} else if !in.mod.Equal(f.archiveMod) {
			in.mod, in.since = f.archiveMod, time.Time{}
		}
		t.chargeIncomplete(f)
		return
	}
	if !errors.Is(err, io.EOF) {
		obs.LogArchiveErrors.Inc()
		t.log.Warn("archive decode failed; remaining content lost",
			"path", f.path, "offset", f.readPos, "error", err)
	}
	f.incomplete = incompleteArchive{}
	t.stopPipeline(ctx, f)
}

// settleArchive waits, once an archive is read to its end, for what still needs
// its descriptor, and then closes it. A file that took the path is only opened
// after that.
func (t *Tailer) settleArchive(ctx context.Context, f *file) {
	if f.f == nil {
		return
	}
	_, replaced := f.replacedAtPath()
	if f.incomplete.active {
		if replaced {
			t.loseIncomplete(f, "replaced")
		} else {
			t.chargeIncomplete(f)
		}
	}
	if replaced {
		t.feedRemaining(ctx, f)
	}
	if !f.needsArchive() {
		t.closeArchive(f)
	}
}

// needsArchive reports whether an archive read to its end still needs its
// descriptor, the only way back to the content once the path is gone:
//   - lines are not committed. The bound is fedEnd, not readPos: bytes that were
//     never fed never commit.
//   - an unterminated last line is held back. Growth may continue it, and a
//     deletion makes it a record, whose export can fail.
//   - an incomplete archive may still grow, until its loss is counted. Inside an
//     oversized line that wait goes on, or its end would be read as a line.
func (f *file) needsArchive() bool {
	return f.committed < f.fedEnd() || len(f.pending) > 0 ||
		f.incomplete.active && (!f.incomplete.counted || f.discarding)
}

// chargeIncomplete gives the remainder up for lost once the file has stayed
// unchanged for the stall limit. Later growth is still read.
func (t *Tailer) chargeIncomplete(f *file) {
	if _, spent := t.stallSpent(&f.incomplete.since, false); spent {
		t.loseIncomplete(f, "no longer growing")
	}
}

// loseIncomplete counts the missing remainder of an incomplete archive, once.
func (t *Tailer) loseIncomplete(f *file, why string) {
	if f.incomplete.counted {
		return
	}
	f.incomplete.counted = true
	obs.LogArchiveErrors.Inc()
	t.log.Warn("incomplete archive "+why+"; the remainder of its stream is lost",
		"path", f.path, "offset", f.readPos, "bytes", f.incomplete.size)
}

// archiveChanged reports whether the archive differs from what openArchive saw
// before reading it: the held file, or the path when none is held.
func (t *Tailer) archiveChanged(f *file) bool {
	stat := func() (os.FileInfo, error) { return os.Stat(f.path) }
	if f.f != nil {
		stat = f.f.Stat
	}
	st, err := stat()
	return err == nil &&
		(f.inode != 0 && inodeOf(st) != f.inode || st.Size() != f.archiveSize || !st.ModTime().Equal(f.archiveMod))
}

// archiveReader decompresses a gzip file, all its members as one stream. Bytes
// after a member that cannot start another one are gzip.ErrHeader, which
// gzip.Reader reports as an early end when there are fewer than ten.
type archiveReader struct {
	src    *bufio.Reader
	member gzip.Reader
}

// nextMember returns io.EOF when the file ends here.
func (r *archiveReader) nextMember() error {
	const magic = "\x1f\x8b\x08"
	head, err := r.src.Peek(len(magic))
	if len(head) == 0 || err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if !strings.HasPrefix(magic, string(head)) {
		return gzip.ErrHeader
	}
	if err := r.member.Reset(r.src); err != nil {
		return err
	}
	r.member.Multistream(false)
	return nil
}

func (r *archiveReader) Read(p []byte) (int, error) {
	n, err := r.member.Read(p)
	if errors.Is(err, io.EOF) {
		err = r.nextMember()
	}
	return n, err
}

// gzipAt opens a gzip reader over fh positioned past the first `skip`
// decompressed bytes (gzip is not seekable, so positioning is decode-and-
// discard). A header error is wrapped with the path; a mid-stream discard
// error is returned as-is.
func gzipAt(fh *os.File, path string, skip int64) (*archiveReader, error) {
	gz := &archiveReader{src: bufio.NewReader(fh)}
	err := gz.nextMember()
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF // an empty file has yet to get its header
	}
	if err != nil {
		return nil, fmt.Errorf("gzip %s: %w", path, err)
	}
	if skip > 0 {
		if _, err := io.CopyN(io.Discard, gz, skip); err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
	}
	return gz, nil
}

// isGzipHeaderErr reports whether err is the wrapped not-a-gzip-file open
// error (vs a mid-stream read failure).
func isGzipHeaderErr(err error) bool {
	return errors.Is(err, gzip.ErrHeader)
}

// openArchive opens the gzip file and positions it at the committed offset by
// discarding that many decompressed bytes.
func (t *Tailer) openArchive(ctx context.Context, f *file) error {
	// A retained fd (uncommitted data, reader closed at EOF or by rewind) IS the
	// archive — reuse it rather than re-opening by path: the file may already be
	// unlinked, and that fd is then the only handle to the inode. gzip is not
	// seekable, so rewind the fd itself and re-decompress from the start.
	if f.f != nil {
		if _, err := f.f.Seek(0, 0); err != nil {
			return err
		}
		// Taken before reading, so that anything appended meanwhile still shows
		// as a change afterwards.
		st, err := f.f.Stat()
		if err != nil {
			return err
		}
		f.archiveSize, f.archiveMod = st.Size(), st.ModTime()
		f.archiveEOF = false
		// readPos is the committed offset after a rewind, and where the stream
		// ended early for an archive that has grown since.
		gz, err := gzipAt(f.f, f.path, f.readPos)
		if err != nil {
			if isGzipHeaderErr(err) {
				t.quarantineArchive(f, st)
			}
			return err
		}
		f.gz = gz
		t.extendFingerprint(f)
		return nil
	}
	// openRegular, not os.Open: an open(2) on a FIFO that took the archive's
	// name would block the sweep goroutine forever (see openRegular).
	fh, st, err := openRegular(f.path)
	if err != nil {
		return err
	}
	inode := inodeOf(st)
	// A replaced file (different inode or head fingerprint) restarts at zero.
	if f.identityChanged(inode, fh) {
		t.restartArchive(ctx, f, "replaced")
	}
	gz, err := gzipAt(fh, f.path, f.committed)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		_ = fh.Close()
		if isGzipHeaderErr(err) {
			t.quarantineArchive(f, st)
		}
		return err
	}
	if fp, err := computeFingerprint(fh, min(int64(t.cfg.FingerprintBytes), st.Size())); err == nil {
		f.fp = fp
	}
	f.f = fh
	f.gz = gz
	f.opened = true
	f.inode = inode
	f.restartAt(f.committed)
	f.archiveEOF = false // a retained EOF mark must not outlive a fresh open
	f.archiveSize, f.archiveMod = st.Size(), st.ModTime()
	t.watchTarget(f)
	return err // nil, or the early end of an incomplete archive
}

// quarantineArchive sets aside a file that is not gzip until it changes: it
// would otherwise be re-opened and warned about on every sweep.
func (t *Tailer) quarantineArchive(f *file, st os.FileInfo) {
	t.closeArchive(f)
	f.incomplete = incompleteArchive{}
	if f.committed == 0 {
		// Nothing was read, so a replacement loses nothing.
		f.inode, f.fp = 0, fingerprint{}
	}
	f.archiveEOF = true
	f.archiveSize, f.archiveMod = st.Size(), st.ModTime()
}

// archiveReplaced reports whether the archive we hold open has been REWRITTEN
// IN PLACE (same inode, new content: `gzip -c > x.gz`, os.WriteFile). The
// compressed path has no equivalent of the plain path's rotation detection, and
// its offsets are DECOMPRESSED positions — so without this, a rewrite makes the
// reader either resume at a stale offset in the new stream (skipping its prefix
// and splitting a line) or trip over a corrupt stream mid-member.
//
// It is deliberately keyed on the fingerprint of the fd WE hold, not of the
// path: when the old archive was unlinked and a different file took its name,
// our fd still sees the original, intact content — that data is still owed and
// must not be discarded (openArchive keeps reading it; the EOF path declines to
// mark the replacement consumed).
func (t *Tailer) archiveReplaced(f *file) bool {
	if f.f == nil {
		return false
	}
	st, err := os.Stat(f.path)
	if err != nil {
		return false // vanished: the gone path drains it from the fd
	}
	if st.Size() == f.archiveSize && st.ModTime().Equal(f.archiveMod) {
		return false // untouched since we opened it
	}
	return !f.fp.matches(f.f)
}

// drainArchive finishes reading a mid-read archive from its still-open fd
// (the file may already be unlinked) so its remainder is not lost when the
// file drops. It reports whether the drain reached the end of what the fd can
// yield — drainFile's contract, and read by drainGone the same way: a cycle
// that stopped early (a mid-drain flush failure, the per-drain cap, a reopen
// that failed, a file that grew meanwhile) must not settle the file.
func (t *Tailer) drainArchive(ctx context.Context, f *file) bool {
	if f.f == nil {
		// No handle: nothing can be re-read. Normally nothing is owed either
		// (needsArchive), but an owed range that survives here anyway would
		// keep goneEnd above committed and the entry pinned forever, so count
		// it and settle. Pending bytes are deliverable from memory; drainGone
		// feeds them right after this.
		if f.goneEnd > f.committed {
			obs.LogArchiveErrors.Inc()
			t.log.Warn("archive gone with uncommitted data and no retained fd; remainder lost",
				"path", f.path, "committed", f.committed, "owedTo", f.goneEnd)
			f.goneEnd = f.committed
		}
		return true
	}
	if f.gz == nil && (!f.archiveEOF || t.archiveChanged(f)) {
		if err := t.openArchive(ctx, f); errors.Is(err, io.ErrUnexpectedEOF) {
			t.endArchive(ctx, f, err)
			f.goneEnd = f.committed // nothing past it can be read again
		} else if err != nil {
			// A failed reopen is a drain that ended in an error without
			// reading anything: a corrupt committed prefix fails the CopyN
			// discard identically every sweep, which is the same
			// unreachable-goneEnd wedge chargeGoneStall bounds.
			f.drainErred = true
			t.log.Warn("re-opening archive to drain", "path", f.path, "error", err)
			return false
		}
	}
	if f.gz != nil {
		err := t.drainReader(ctx, f, f.gz, "archive")
		if err == nil {
			return false
		}
		if f.drainErred {
			return true
		}
		t.endArchive(ctx, f, err)
		if t.archiveChanged(f) {
			return false // it grew after it was opened: the next sweep reads the rest
		}
	}
	if f.incomplete.active {
		t.loseIncomplete(f, "deleted")
	}
	return true
}

// closeArchive releases the archive's reader and descriptor.
func (t *Tailer) closeArchive(f *file) {
	f.gz = nil
	if f.f != nil {
		_ = f.f.Close()
		f.f = nil
	}
}
