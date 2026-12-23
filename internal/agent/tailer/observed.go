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
// Accepted residual: replaced content with the same range and an identical
// body, or a 2^-64 hash collision, is taken for the recorded entry and its
// observation suppressed. Closing it needs a per-file epoch, more machinery
// than one record's observation is worth.
type obsKey struct {
	startSeg, endSeg int
	start, end       int64
	body             uint64
}

// obsRange is the identity without the body hash, which is all reReadable
// needs.
func (e entry) obsRange() obsKey {
	return obsKey{
		startSeg: e.start.seg, endSeg: e.end.seg,
		start: e.start.off, end: e.end.off,
	}
}

// obsKey is the entry's full identity. Take it before the parse hook or the
// scrubber rewrites the body, or the same bytes yield different keys. It hashes
// the body, so call it only where the hash is used.
func (e entry) obsKey() obsKey {
	k := e.obsRange()
	k.body = rapidhash.Sum64String(e.body)
	return k
}

// maxObservedEntries bounds the per-file observed set. It is reachable: a group
// held open on one stream withholds everything the other stream flushes. Past
// it new identities are not recorded, so a re-read over-counts them.
const maxObservedEntries = 8192

// alreadyObserved reports whether this exact entry has been through the
// per-record chain before. The emptiness check avoids hashing the body. The set
// can be non-empty without any export failure: an open multi-line group on the
// other stream withholds commits. Each entry then costs a hash or two, plus its
// share of pruneObserved's pass over the set.
func (f *file) alreadyObserved(e entry) bool {
	if len(f.observed) == 0 {
		return false
	}
	_, ok := f.observed[e.obsKey()]
	return ok
}

// observe records one just-flushed entry's identity if a rewind could still
// bring its bytes back; call it once the export outcome is known. reReadable is
// required for correctness, not just economy: an identity held longer than its
// bytes are reachable is one a later entry can be mistaken for. It also runs
// before the body is hashed.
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

// reReadable reports whether a rewind could still bring an entry's bytes back:
// it seeks to the committed frontier of the entry's segment, so anything at or
// below that, or in a dead segment, is unreachable.
func (f *file) reReadable(k obsKey) bool {
	c, ok := f.committedIn(k.endSeg)
	return ok && k.end > c
}
