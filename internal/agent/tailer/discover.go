// SPDX-License-Identifier: MIT

package tailer

// File discovery: source scanning, the claim decision per globbed path, skip
// reporting, and checkpoint seeding.

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// parseFileName extracts the container ID and namespace from a
// <pod>_<namespace>_<container>-<containerID>.log name.
func parseFileName(name string) (containerID, namespace string, ok bool) {
	name, found := strings.CutSuffix(name, ".log")
	if !found {
		return "", "", false
	}
	i := strings.LastIndexByte(name, '-')
	if i < 0 || i == len(name)-1 {
		return "", "", false
	}
	// Exactly two underscores, or it is not a CRI name: ok with a bogus ID would
	// have the sweep goroutine block on a lookup that can never succeed, forever.
	// Cut rather than Split, which allocates per globbed file per pass.
	_, rest, ok := strings.Cut(name[:i], "_")
	if !ok {
		return "", "", false
	}
	ns, container, ok := strings.Cut(rest, "_")
	if !ok || strings.IndexByte(container, '_') >= 0 {
		return "", "", false
	}
	return name[i+1:], ns, true
}

// scanSets is what one discovery pass learned about the listed paths.
//
// seen is presence: the path was listed and stat'd, or deliberately claimed and
// skipped. A tracked file not in it is marked gone.
//
// unproven is "listed, but the stat failed". It only protects the STORED
// checkpoint from being pruned, which is irreversible and so needs proven
// absence. It must not suppress gone-marking, which the sweep can withdraw: the
// glob lists a dangling /var/log/containers symlink forever, and its file would
// never be released.
//
// skipped maps a path to the reason discovery declined it, for reportSkips.
type scanSets struct {
	seen     map[string]struct{}
	unproven map[string]struct{}
	skipped  map[string]string
	// detail is the error behind a skipStatError. Separate from skipped, whose
	// value is the change-detection key: a changed errno must not re-log.
	detail map[string]skipFailure
}

// skipFailure is the error behind a failure skip.
type skipFailure struct {
	msg string
	// vanished marks an ENOENT: a rename rotation caught between the readdir and
	// the stat. Benign and constant on a busy node, so it is counted but never
	// warned about.
	vanished bool
}

// skip records why this path is not being tracked. The last source's verdict wins.
func (s *scanSets) skip(path, reason string) {
	if s.skipped == nil {
		s.skipped = make(map[string]string)
	}
	s.skipped[path] = reason
}

// skipErr is skip for a reason that is a failure, recording the error.
func (s *scanSets) skipErr(path, reason string, err error) {
	s.skip(path, reason)
	if s.detail == nil {
		s.detail = make(map[string]skipFailure)
	}
	s.detail[path] = skipFailure{msg: err.Error(), vanished: errors.Is(err, os.ErrNotExist)}
}

// Discovery skip reasons. They are metric LABEL VALUES
// (kubescrape_log_files_skipped_total{reason}), and the metric's help text
// enumerates exactly these.
const (
	skipSourceExclude   = "source_exclude"
	skipExcludedNS      = "excluded_namespace"
	skipNamespaceNotSel = "namespace_not_selected"
	skipUnparseableName = "unparseable_name"
	skipTooOld          = "too_old"
	skipNonRegular      = "non_regular"
	skipStatError       = "stat_error"
)

// scanDir discovers new and removed log files across all sources. initial marks
// the startup scan, which seeds the stored positions (Tailer.checkpoints).
func (t *Tailer) scanDir(checkpoints map[string]checkpoint, initial bool) {
	t.retryScanWatches()
	if initial {
		t.checkpoints = checkpoints
		t.hadStoredCheckpoints = len(checkpoints) > 0
		for _, src := range t.sources {
			src.startingUp = true
		}
	}
	sets := scanSets{seen: make(map[string]struct{}), unproven: make(map[string]struct{}), skipped: make(map[string]string)}
	discovered := false
	listingOK := true
	defer func() {
		if !listingOK && !t.warnedListing {
			t.warnedListing = true
			t.log.Warn("a source glob failed; gone-detection is disabled until listings succeed")
		}
		if listingOK {
			t.warnedListing = false
		}
	}()
	for _, src := range t.sources {
		paths, ok := src.glob()
		if !ok {
			listingOK = false // a failed glob proves nothing about absent files
		}
		for _, path := range paths {
			if _, done := sets.seen[path]; done {
				continue // an earlier source already claimed this file
			}
			if src.excluded(path) {
				// Not claimed: a later source may still take the file.
				sets.skip(path, skipSourceExclude)
				continue
			}
			if t.claimPath(src, path, &sets) {
				discovered = true
			}
		}
		// Startup ends AFTER this source's own paths were claimed, so
		// -logs-unknown-files still governs them. A PARTIAL listing ends it too:
		// one permanently unreadable subdirectory would otherwise keep the source
		// in startup, and every new file would be skipped to its end as history.
		if ok || len(paths) > 0 {
			src.startingUp = false
		}
	}
	// Unlike startup, this needs EVERY source's listing: a path belongs to no
	// source until one globs it, so only a complete scan proves absence.
	if listingOK {
		for path, f := range t.files {
			if _, ok := sets.seen[path]; !ok {
				f.gone = true
			}
		}
		// A stored offset must not outlive its file: applied to a recreated path
		// it would skip bytes that never shipped. A path whose stat failed is not
		// proven absent.
		for path := range t.checkpoints {
			if _, ok := sets.seen[path]; ok {
				continue
			}
			if _, ok := sets.unproven[path]; ok {
				continue
			}
			delete(t.checkpoints, path)
		}
	}
	// Set before anything below can save: saveCheckpoints prunes on it, and a
	// stale verdict would destroy the offsets of files this scan could not see.
	t.lastListingOK = listingOK
	t.reportSkips(sets.skipped, sets.detail, listingOK)
	obs.LogFiles.Set(float64(len(t.files)))
	if discovered && t.checkpointing() {
		// Persist now: after a crash, a file without an entry is skipped to its end
		// as history under -logs-unknown-files=end, or auto with an empty store.
		// saveDiscovery coalesces bursts, since scanDir runs once per fsnotify event.
		t.saveDiscovery()
	}
}

// reportSkips counts and logs each declined file once. Skips are re-decided on
// every pass, so only a new skip or a changed reason is reported; a file that
// stopped being skipped is forgotten and reports again if it comes back. A path
// another source tracks is not a skip.
//
// The line is Debug because most reasons are the operator's own selection.
// skipStatError is a file they meant to collect, so it gets a Warn: keyless, one
// example plus a count, and not for a vanished path.
func (t *Tailer) reportSkips(skipped map[string]string, detail map[string]skipFailure, listingOK bool) {
	if !listingOK {
		// A failed glob decides nothing about the paths it did not list.
		// Forgetting them would count them again when the directory recovers.
		for path, reason := range t.skipped {
			if _, decided := skipped[path]; !decided {
				skipped[path] = reason
			}
		}
	}
	for path := range skipped {
		if _, tracked := t.files[path]; tracked {
			delete(skipped, path)
		}
	}
	debug := t.log.Enabled(context.Background(), slog.LevelDebug)
	var statErrPath, statErrMsg string
	statErrs := 0
	for path, reason := range skipped {
		if was, ok := t.skipped[path]; ok && was == reason {
			continue
		}
		obs.LogFilesSkipped.WithLabelValues(reason).Inc()
		if reason == skipStatError && !detail[path].vanished {
			statErrs++
			if statErrPath == "" {
				statErrPath, statErrMsg = path, detail[path].msg
			}
		}
		if debug {
			t.log.Debug("log file not tracked", "path", path, "reason", reason)
		}
	}
	if statErrs > 0 && t.statErrWarn.Allow(statErrWarnEvery) {
		t.log.Warn("log file could not be stat'd and is not being collected",
			"path", statErrPath, "error", statErrMsg, "files", statErrs,
			"note", "the path was listed but cannot be read: check the ownership and mode of the log hostPath mount, "+
				"or the node's disk. Further reports are suppressed for "+statErrWarnEvery.String())
	}
	t.skipped = skipped
}

// statErrWarnEvery is the re-warn cadence for unstattable log files.
const statErrWarnEvery = 5 * time.Minute

// tooOld reports whether a source's ignoreOlder cutoff excludes this file. Never
// one already tracked or with a stored offset: ignoring it would abandon its
// unshipped bytes and re-ingest it whole if it were written to again.
func (t *Tailer) tooOld(st os.FileInfo, path string, cutoff time.Duration) bool {
	if time.Since(st.ModTime()) <= cutoff {
		return false
	}
	if _, known := t.files[path]; known {
		return false
	}
	_, hasCheckpoint := t.checkpoints[path]
	return !hasCheckpoint
}

// claimPath decides one globbed path's fate for its source and reports whether a
// NEW file was tracked. A prohibited path is claimed (sets.seen) though skipped,
// so that no later source tails it.
func (t *Tailer) claimPath(src *compiledSource, path string, sets *scanSets) bool {
	if known, ok := t.files[path]; ok && known.swept() {
		// The sweep stats this path itself and marks the file gone on ENOENT, so
		// skip the stat: this pass runs synchronously from every create/remove
		// event, while the fsnotify channel is not drained.
		sets.seen[path] = struct{}{}
		return false
	}
	st, err := os.Stat(path)
	if err != nil || !st.Mode().IsRegular() {
		if err != nil {
			sets.unproven[path] = struct{}{}
			sets.skipErr(path, skipStatError, err)
		} else {
			// Never tracked: opening or reading a FIFO blocks indefinitely and
			// would wedge the sweep goroutine.
			sets.skip(path, skipNonRegular)
		}
		return false
	}
	var id string
	if src.containerd {
		cid, namespace, ok := parseFileName(filepath.Base(path))
		if ok && src.deniesNamespace(namespace) {
			// A PROHIBITION, so claimed: a later catch-all source would otherwise
			// tail it, such as the collector's own namespace in a feedback loop.
			sets.seen[path] = struct{}{}
			sets.skip(path, skipExcludedNS)
			return false
		}
		if ok && !src.allowsNamespace(namespace) {
			// An allowlist MISS is not claimed: a later source may want the
			// namespace. Reported, because a typo'd namespace glob is otherwise
			// silent.
			sets.skip(path, skipNamespaceNotSel)
			return false
		}
		if !ok || slices.Contains(t.cfg.ExcludeNamespaces, namespace) {
			// Claimed, like the source's own denylist: ExcludeNamespaces is global
			// and a later source must not export the raw CRI lines.
			sets.seen[path] = struct{}{}
			if !ok {
				sets.skip(path, skipUnparseableName)
			} else {
				sets.skip(path, skipExcludedNS)
			}
			return false
		}
		id = cid
	}
	// AFTER the prohibitions above: a stale file in an excluded namespace must
	// still be claimed. The cutoff itself is a selection, so it does not claim.
	if src.ignoreOlder > 0 && t.tooOld(st, path, src.ignoreOlder) {
		sets.skip(path, skipTooOld)
		return false
	}
	sets.seen[path] = struct{}{}
	if known, ok := t.files[path]; ok {
		// Listed again, so withdraw a gone verdict that raced a rename+recreate
		// rotation.
		known.resurrect()
		t.noteUnopenedRotation(known, st)
		return false
	}
	f := &file{
		path:        path,
		source:      src,
		containerID: id,
		discovered:  time.Now(),
		compressed:  src.compressed || strings.HasSuffix(path, ".gz"),
		dirty:       true, // read on the first (event-driven) sweep
	}
	t.newPipeline(f)
	t.initFile(f, st)
	t.files[path] = f
	return true
}

// noteUnopenedRotation detects a rotation of f before it is first opened, after
// which readFile takes over. Metadata may take minutes to resolve, and each
// incarnation that passes meanwhile would be lost uncounted.
//
// The old incarnation becomes an open-ended segment, which feedSegments replays
// or counts lost, even with nothing committed: all of it is owed.
func (t *Tailer) noteUnopenedRotation(f *file, st os.FileInfo) {
	inode := inodeOf(st)
	if f.opened || f.inode == 0 || f.inode == inode {
		return
	}
	recorded := false
	switch {
	case f.excluded: // never read, so nothing is lost
	case f.compressed:
		// Segments need plain offsets, so an archive has no replay.
		obs.LogRotations.Inc()
		obs.LogPrefixLost.Inc()
		t.log.Warn("archive replaced before it was opened; its content is lost",
			"path", f.path, "inode", f.inode, "newInode", inode, "committed", f.committed)
	default:
		obs.LogRotations.Inc()
		t.log.Debug("log file rotated before it was opened; recording it for replay",
			"path", f.path, "inode", f.inode, "newInode", inode, "committed", f.committed)
		f.segments = append(f.segments, &segment{
			id: f.tail, inode: f.inode, fp: f.fp, committed: f.committed, to: -1,
		})
		f.segmentsFed = false
		// Resolve now: the replay may run after the path is gone.
		if target, err := filepath.EvalSymlinks(f.path); err == nil {
			f.targetDir = filepath.Dir(target)
		}
		recorded = true
	}
	f.beginIncarnation(0)
	f.inode, f.fp = inode, fingerprint{}
	if recorded {
		t.noteHop(f)
	}
}

// initFile seeds a newly discovered file's identity and starting offset. st is the
// discovery stat, so both describe the same file. A stored position applies on
// whatever pass discovers the file; -logs-unknown-files only while the file's
// source is starting up.
func (t *Tailer) initFile(f *file, st os.FileInfo) {
	if cp, ok := t.checkpoints[f.path]; ok {
		// Consumed: re-applied to a recreated path it would skip the new
		// file's first bytes.
		delete(t.checkpoints, f.path)
		f.committed = cp.Offset
		f.inode = cp.Inode
		f.fp = fingerprint{Len: cp.FingerprintLen, Hash: cp.FingerprintHash}
		// Not for a compressed file: readArchive never calls feedSegments, so its
		// segments would be owed forever and settledGone could never be true.
		if !f.compressed {
			for _, pp := range cp.Pending {
				// Oldest first, all before the new inode is read. Ids are
				// per-process: issue them in list order, below the tail id.
				f.segSeq++
				f.segments = append(f.segments, &segment{
					id:        f.segSeq,
					inode:     pp.Inode,
					fp:        fingerprint{Len: pp.FingerprintLen, Hash: pp.FingerprintHash},
					committed: pp.From,
					to:        pp.To,
				})
			}
		}
		if f.inode == 0 {
			f.inode = inodeOf(st)
		}
		f.newTail()
		// The file may have rotated while the agent was down.
		t.noteUnopenedRotation(f, st)
		return
	}
	f.inode = inodeOf(st)
	if f.source.startingUp && !f.compressed {
		// Present at startup with no checkpoint entry: Config.UnknownFiles
		// decides. Compressed archives are always read whole.
		mode := t.cfg.UnknownFiles
		if mode == "" || mode == "auto" {
			// A CORRUPT store looks like a first run, which would skip every
			// file's unshipped window. Re-read instead: duplicates are tolerated.
			corrupt := t.cfg.Positions != nil && t.cfg.Positions.Corrupt()
			if t.hadStoredCheckpoints || corrupt {
				mode = "start"
			} else {
				mode = "end"
			}
		}
		if mode == "end" {
			f.committed = st.Size()
			// Logged because this is a common "nothing is collected" report on a
			// first run. Not counted: skipping history is not a failure.
			t.log.Debug("existing log file skipped to its end as history",
				"path", f.path, "bytes", st.Size(), "reason", mode,
				"flag", "-logs-unknown-files")
		}
	}
}
