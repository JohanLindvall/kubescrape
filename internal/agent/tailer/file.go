// SPDX-License-Identifier: MIT

package tailer

// The per-path tailing state, the entry it emits, and the byte-consumption
// resets every restart path shares.

import (
	"os"
	"syscall"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/multiline"
	"github.com/JohanLindvall/multiline/cri"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// file is the state of one tracked path, for as long as the path is tracked.
// Only the Run goroutine touches it.
//
// One value outlives every rotation of its path. Each on-disk incarnation is a
// segment with a per-file increasing id; the live one is the tail, and the
// scalar offsets below are always the tail's. A rename rotation that still owes
// bytes moves the old tail to file.segments; a truncation records no segment,
// because the old content is gone.
//
// Nothing is read before the metadata resolves, so every record can be
// attributed.
//
// Invariant: lineStart + len(pending) == readPos.
type file struct {
	path        string
	source      *compiledSource
	containerID string // set for containerd files only
	// compressed files are gzip archives read by readArchive, with offsets in
	// decompressed space.
	compressed bool
	gz         *archiveReader
	// goneEnd is the end of a vanished file's fed bytes, recorded once it is
	// drained. committed and readPos both rewind on a failed export, so they
	// cannot tell whether the drained bytes were exported.
	goneEnd int64
	// goneDrained: a drain has reached the end of the vanished file, so goneEnd
	// is meaningful. Without it the initial goneEnd of 0 would look settled and
	// release the only handle to the unlinked inode.
	goneDrained bool
	// archiveEOF: an archive's stream was read to its end, as the file was at
	// archiveSize/archiveMod, or the file is not gzip. Nothing is left to read
	// until it changes. A rewind clears it.
	archiveEOF  bool
	archiveSize int64
	archiveMod  time.Time
	incomplete  incompleteArchive
	// inode is recorded at discovery, before the first open. 0 means none is
	// known (between a rotation and the next open, or a quarantined archive).
	inode uint64
	// opened: an open of this file succeeded at least once.
	opened bool
	// fp identifies the content together with the inode, which alone may be
	// reused or rewritten in place.
	fp fingerprint
	// targetDir is the resolved directory of the symlink target. findRotated
	// needs it after the symlink may be gone.
	targetDir string
	// watchedDir is the directory this file holds a watch reference on. It
	// differs from targetDir when watcher.Add failed.
	watchedDir string
	// dirty marks files with pending fsnotify write events.
	dirty bool
	// lastMod is the modtime seen by the previous sweep, for detecting
	// same-size in-place rewrites.
	lastMod time.Time
	// lastLineTime is the newest log timestamp fed, lastFed the wall-clock time
	// it was fed. The multi-line age-out cuts off in log time while lines
	// arrive, or lag would tear groups, and needs the wall clock to age out
	// groups of an idle file.
	lastLineTime time.Time
	lastFed      time.Time

	f         *os.File
	readPos   int64 // fd position
	lineStart int64 // offset of the first byte not yet consumed as a line
	committed int64 // offset covered by successful exports / checkpoint
	// skipEnd is the end of the newest line consumed without being fed:
	// rate-dropped, blank or oversized. No entry ever commits such a line, so
	// absorbSkipped uses this to move committed past a trailing run of them;
	// otherwise a restart would re-deliver dropped lines.
	//
	// Always a line boundary, never a position inside an unfinished oversized
	// line, or a restart could resume mid-line.
	skipEnd int64
	pending []byte // incomplete physical line carried between sweeps
	// pendingBase is the backing array of pending. consume re-slices pending
	// forward, and appendPending moves the remainder back to the front, so that
	// reads do not allocate.
	pendingBase []byte

	// criStage joins CRI fragments into lines. Its data is the line's start
	// position, captured at feed time because a carried rotation may change the
	// tail id before emission. traces joins stack traces (nil when multiline is
	// off); its data is the first line's timestamp.
	criStage *cri.Aggregator[pos]
	traces   *multiline.Aggregator[time.Time]
	ledger

	resource pcommon.Resource // resolved metadata, valid when resolved
	resolved bool
	// discovered is when the file was first tracked. publishStatus warns about
	// files unresolved for too long, which nothing else would show.
	discovered time.Time
	// oversized counts this file's lines discarded for exceeding MaxEntryBytes;
	// the metric cannot say which file.
	oversized int
	// meta is kept so that buildResource can re-render when the node metadata
	// changes. Its maps are shared with metaclient and must not be modified.
	meta *kubemeta.ContainerMetadata
	// nodeInfo is what the resource was built from. refreshNodeAttrs compares
	// pointers: the provider allocates a new value per successful resolve.
	nodeInfo    *attrs.NodeInfo
	nextMetaTry time.Time
	// metaBackoff is the metadata retry interval, doubled per failure and reset
	// on success.
	metaBackoff time.Duration
	gone        bool
	// unresolvedLost: the loss of a file deleted before it resolved is already
	// counted.
	unresolvedLost bool
	// drainErred: this drainGone cycle's drain ended in a read or reopen error,
	// not at the end. For chargeGoneStall.
	drainErred bool
	// goneStalledSince is when a gone file's drain started erring without
	// commit progress; zero while advancing.
	goneStalledSince time.Time
	// goneSince is when drainGone first saw this gone verdict, which it acts on
	// only after goneGrace.
	goneSince time.Time
	// Per-pod annotation config (podconfig.go), stamped at resolve time.
	// podRules run before the global rules.
	excluded bool
	// podConfigErr is the parse error of a malformed, and therefore ignored,
	// kubescrape.io/logs annotation, shown on /debug/tailer.
	podConfigErr string
	multiline    *bool
	podRules     *logline.LineFilter
	// podService and podAttrs are the annotation's vetted resource overrides.
	// Kept for buildResource: parsing the annotation again on every re-render
	// would count obs.LogPodAttrsRefused again.
	podService string
	podAttrs   map[string]string

	// Token bucket for Config.RateLimit. limited marks a file paused until the
	// tokens refill; drop mode discards lines instead.
	tokens     float64
	lastRefill time.Time
	limited    bool
	// rewindGen counts rewinds. A loop that flushes mid-pass must stop when it
	// moved: what the loop had fed was purged unemitted.
	rewindGen int
	// exportedHighs are the ends of exported entries whose commit was withheld
	// because another stream's group was still buffered. The next flush offers
	// them again; otherwise committed would never reach them.
	//
	// Keyed by segment id: a single maximum would lose an older segment's high,
	// and that segment could then never retire.
	exportedHighs map[int]int64
	// observed identifies entries that have been through the per-record chain
	// and may be re-read after a rewind. They are rebuilt with
	// logchain.Input.Observed set, so that retries do not inflate log-derived
	// metrics.
	//
	// Per entry, never a byte range: a re-read may admit a line that the rate
	// limiter dropped before, and a range would suppress its first observation
	// (TestRateDroppedLineAdmittedLaterIsStillObserved).
	observed map[obsKey]struct{}
	// hopUnsaved: a segment was recorded that no save has persisted yet. See
	// noteHop.
	hopUnsaved bool
	// discarding: the prefix of an oversized line was dropped, and the bytes up
	// to its newline belong to it.
	discarding bool
	// idleClosed: closeIdleFiles released the fd of a caught-up file. readFile
	// reopens it only when the path shows activity. Cleared by a successful
	// open.
	idleClosed bool

	// Pipeline keys ("<containerID>/<stream>") and their ledger states, cached
	// because feedLine runs per line. stPlain also serves the containerd
	// passthrough key. newPipeline re-derives the states.
	keyStdout, keyStderr string
	stStdout, stStderr   *streamState
	stPlain              *streamState
}

// stateFor resolves a pipeline key handed back by an aggregator callback.
func (f *file) stateFor(key string) *streamState {
	switch key {
	case f.keyStdout:
		return f.stStdout
	case f.keyStderr:
		return f.stStderr
	}
	return f.state(key)
}

// incompleteArchive describes a compressed stream that ends before its end
// marker. It outlives a rewind, because re-reading to the same end is the same
// loss.
type incompleteArchive struct {
	active  bool
	size    int64
	mod     time.Time
	since   time.Time // when the file was first seen unchanged (stallSpent)
	counted bool
}

type entry struct {
	file      *file
	time      time.Time
	stream    string
	body      string
	truncated bool
	// match names the multiline pattern that joined the entry, "" for single
	// lines.
	match string
	// start is the entry's first byte (start.off is exposed as
	// log.file.position), end the position past its last physical line.
	// Committing end applies to end.seg only, so an entry from before a
	// rotation cannot advance the new tail.
	start pos
	end   pos
}

// restartAt resets the byte-consumption state to off, with everything whose
// lifetime is bound to pending. Every restart and rewind path uses it, so that
// none omits a reset.
func (f *file) restartAt(off int64) {
	f.readPos = off
	f.lineStart = off
	// From pendingBase, not pending, which may have been re-sliced forward.
	f.pending = f.pendingBase[:0]
	f.limited = false
	f.discarding = false
	// A stale skipEnd would let absorbSkipped move committed over lines the
	// re-read is about to feed.
	f.skipEnd = 0
}

// beginIncarnation starts a new incarnation of the path at offset off. Every
// path that finds different content goes through it, so that none omits a
// reset.
//
// Left to the caller: exportedHighs, because reopen's belong to the segment it
// just recorded and are all that can commit it; and the pipeline and identity,
// because reopen may carry the pipeline and ensureOpen adopts the new identity.
func (f *file) beginIncarnation(off int64) {
	f.newTail()
	f.committed = off
	f.goneEnd, f.goneDrained = 0, false
	f.goneSince = time.Time{}
	f.restartAt(off)
}

func inodeOf(st os.FileInfo) uint64 {
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		return sys.Ino
	}
	return 0
}
