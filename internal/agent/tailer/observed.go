// SPDX-License-Identifier: MIT

package tailer

// Per-entry observation dedup: the identities of entries already through the
// per-record chain, so the re-read after a rewind does not count them twice
// (logchain.Input.Observed).

import (
	"github.com/JohanLindvall/haste/rapidhash"
)

// obsKey identifies one emitted entry: its segment-qualified byte range plus a
// hash of its body. The hash is required, because a range alone repeats:
//
// - Dropping or admitting an interior line changes which lines a group joined
// over the same range (TestObservedIdentityIsPerEntryNotPerRange).
//
// - After a rewind to offset 0, a same-length truncate-and-rewrite goes
// undetected and is read at the old offsets under the old tail id
// (TestTruncatedFileIsObservedAgainAtTheSameOffsets).
//
// Accepted residual: replaced content with the same range and an identical body, or
// a hash collision, has its observation suppressed. Closing it needs a per-file
// epoch, more machinery than one record's observation is worth.
type obsKey struct {
	startSeg, endSeg int
	start, end       int64
	body             uint64
}

// obsRange is the identity without the body hash.
func (e entry) obsRange() obsKey {
	return obsKey{
		startSeg: e.start.seg, endSeg: e.end.seg,
		start: e.start.off, end: e.end.off,
	}
}

// obsKey is the entry's full identity. Take it before the parse hook or the scrubber
// rewrites the body, or the same bytes yield different keys. It hashes the body.
func (e entry) obsKey() obsKey {
	k := e.obsRange()
	k.body = rapidhash.Sum64String(e.body)
	return k
}

// maxObservedEntries bounds the per-file observed set. Reachable: a group held open
// on one stream withholds the other's commits. Past it a re-read over-counts.
const maxObservedEntries = 8192

// alreadyObserved reports whether this exact entry has been through the per-record
// chain before. The emptiness check avoids hashing the body.
func (f *file) alreadyObserved(e entry) bool {
	if len(f.observed) == 0 {
		return false
	}
	_, ok := f.observed[e.obsKey()]
	return ok
}

// observe records one just-flushed entry's identity if a rewind could still bring its
// bytes back; call it once the export outcome is known. An identity held longer than
// its bytes are reachable is one a later entry can be mistaken for.
func (f *file) observe(e *entry) {
	if !f.reReadable(e.obsRange()) || len(f.observed) >= maxObservedEntries {
		return
	}
	if f.observed == nil {
		f.observed = make(map[obsKey]struct{}, 8)
	}
	f.observed[e.obsKey()] = struct{}{}
}

// pruneObserved forgets the identities whose bytes no rewind can reach again.
func (f *file) pruneObserved() {
	for k := range f.observed {
		if !f.reReadable(k) {
			delete(f.observed, k)
		}
	}
}

// reReadable reports whether a rewind could still bring an entry's bytes back: it
// seeks to the committed frontier of the entry's segment.
func (f *file) reReadable(k obsKey) bool {
	c, ok := f.committedIn(k.endSeg)
	return ok && k.end > c
}
