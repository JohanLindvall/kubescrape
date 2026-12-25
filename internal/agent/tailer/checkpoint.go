// SPDX-License-Identifier: MIT

package tailer

import (
	"maps"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
)

// checkpoint is one file's persisted position.
type checkpoint = positions.LogPos

func (t *Tailer) loadCheckpoints() map[string]checkpoint {
	if t.cfg.Positions == nil {
		return nil
	}
	return t.cfg.Positions.Logs()
}

func (t *Tailer) checkpointing() bool {
	return t.cfg.Positions != nil
}

func (t *Tailer) saveCheckpoints() {
	t.lastCheckpoint = time.Now()
	if !t.checkpointing() {
		return
	}
	// Rebuilding the map drops untracked files' entries. After a failed listing
	// t.files may be short, and a lost offset can make the next start skip that
	// file to its end: keep the stored entries.
	cps := make(map[string]checkpoint, len(t.files))
	if !t.lastListingOK {
		maps.Copy(cps, t.cfg.Positions.Logs())
	}
	// claimPath keeps a path here when its stat failed without proving it absent.
	for path, cp := range t.checkpoints {
		// SetLogsOwned takes ownership of cps, while t.checkpoints outlives it.
		if len(cp.Pending) > 0 {
			cp.Pending = append([]positions.Prefix(nil), cp.Pending...)
		}
		cps[path] = cp
	}
	for path, f := range t.files {
		t.extendFingerprint(f)
		cp := checkpoint{
			Offset: f.frontier(), Inode: f.inode,
			FingerprintLen: f.fp.Len, FingerprintHash: f.fp.Hash,
		}
		for _, c := range f.segments {
			cp.Pending = append(cp.Pending, positions.Prefix{
				Inode:           c.inode,
				FingerprintLen:  c.fp.Len,
				FingerprintHash: c.fp.Hash,
				From:            c.committed,
				To:              c.to,
			})
		}
		cps[path] = cp
	}
	// Nothing may touch cps afterwards.
	if err := t.cfg.Positions.SetLogsOwned(cps); err != nil {
		// Leave the unsaved flags armed: clearing them would let a file take a
		// second unsaved hop, and a crash would lose the intermediate inode.
		now := time.Now()
		if first, loud := t.positionsOutage.Fail(now, time.Minute); loud {
			if first {
				t.log.Warn("writing positions file", "error", err)
			} else {
				t.log.Warn("writing positions file", "error", err,
					"failures", t.positionsOutage.Failures(), "outage", t.positionsOutage.Lasted(now))
			}
		}
		return
	}
	if failures, lasted, ok := t.positionsOutage.Recover(time.Now()); ok {
		t.log.Info("positions file write recovered", "failures", failures, "outage", lasted)
	}
	t.hopsUnsaved, t.identitiesUnsaved = false, false
	t.discoveryUnsaved = false
	for _, f := range t.files {
		f.hopUnsaved, f.identityUnsaved = false, false
	}
}

// discoverySaveWindow coalesces the saves of a discovery burst, since each fsyncs
// twice on the sweep goroutine. Rotation hops (noteHop) must not be coalesced:
// nothing on disk names a lost intermediate inode, while a lost discovery entry
// only re-reads the file under -logs-unknown-files=auto.
const discoverySaveWindow = 250 * time.Millisecond

// saveDiscovery persists a discovery pass, or leaves it for housekeeping when
// the last save is within discoverySaveWindow.
func (t *Tailer) saveDiscovery() {
	t.discoveryUnsaved = true
	if time.Since(t.lastCheckpoint) >= discoverySaveWindow {
		t.saveCheckpoints()
	}
}

// discoverySaveDue reports that a coalesced discovery save is due. Not while the
// store is failing, or a full disk would be retried once per window.
func (t *Tailer) discoverySaveDue() bool {
	return t.discoveryUnsaved && !t.positionsOutage.Failing() && time.Since(t.lastCheckpoint) >= discoverySaveWindow
}
