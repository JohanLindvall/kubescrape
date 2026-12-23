// SPDX-License-Identifier: MIT

package tailer

// Content identity: the head fingerprint that, with the inode, tells one
// incarnation of a path from another (inode reuse, copytruncate).

import (
	"errors"
	"hash/fnv"
	"io"
	"os"
)

// fingerprint identifies file content: an FNV-1a hash of the first Len
// bytes. A zero Len means "not recorded" and matches anything.
type fingerprint struct {
	Len  int64
	Hash uint64
}

// fingerprintChunk is the size of computeFingerprint's stack buffer. It does not
// affect the hash, so persisted fingerprints survive a change.
const fingerprintChunk = 4096

// fingerprintReadHook is called once per head read. TEST seam; nil in production.
var fingerprintReadHook func()

// computeFingerprint hashes the first n bytes of f, independent of the read
// offset. It takes *os.File, not io.ReaderAt, so the buffer stays on the STACK:
// this runs on every read of an active file (TestFingerprintMatchesIsAllocationFree).
func computeFingerprint(f *os.File, n int64) (fingerprint, error) {
	if n <= 0 {
		return fingerprint{}, nil
	}
	if fingerprintReadHook != nil {
		fingerprintReadHook()
	}
	var buf [fingerprintChunk]byte
	h := fnv.New64a()
	var got int64
	for got < n {
		read, err := f.ReadAt(buf[:min(n-got, fingerprintChunk)], got)
		_, _ = h.Write(buf[:read])
		got += int64(read)
		if errors.Is(err, io.EOF) || (err == nil && read == 0) {
			break // a head shorter than n: fingerprint what is there
		}
		if err != nil {
			return fingerprint{}, err
		}
	}
	return fingerprint{Len: got, Hash: h.Sum64()}, nil
}

// identityChanged reports whether the inode or head content at hand no longer
// matches the file's recorded identity, if it has one.
func (f *file) identityChanged(inode uint64, fh *os.File) bool {
	return f.inode != 0 && (f.inode != inode || !f.fp.matches(fh))
}

// check reports whether the file still begins with the fingerprinted content.
// An error means its head could not be read.
func (fp fingerprint) check(f *os.File) (bool, error) {
	if fp.Len == 0 {
		return true, nil
	}
	cur, err := computeFingerprint(f, fp.Len)
	return err == nil && cur == fp, err
}

// matches is check with an unreadable head taken for a mismatch.
func (fp fingerprint) matches(f *os.File) bool {
	same, _ := fp.check(f)
	return same
}

// extendFingerprint grows a short fingerprint as the file grows, but ONLY while
// the head already hashed is still there: otherwise a copytruncate landing after
// the read would adopt the REPLACEMENT's head and blind the rotation guards.
//
// readFile must call it too, not just saveCheckpoints: without a checkpoint store
// a file opened at size 0 would keep the matches-anything empty fingerprint.
func (t *Tailer) extendFingerprint(f *file) {
	if f.f == nil || t.cfg.FingerprintBytes <= 0 || f.fp.Len >= int64(t.cfg.FingerprintBytes) || !f.fp.matches(f.f) {
		return
	}
	if st, err := f.f.Stat(); err == nil && st.Size() > f.fp.Len {
		if fp, err := computeFingerprint(f.f, min(int64(t.cfg.FingerprintBytes), st.Size())); err == nil {
			f.fp = fp
		}
	}
}
