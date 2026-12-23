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
	// Rebuilding the map from t.files drops untracked files' entries, which
	// is only safe after a successful listing. After a failed one t.files
	// may be short, and losing an offset can make the next start skip
	// that file to its end: keep the stored entries.
	cps := make(map[string]checkpoint, len(t.files))
	if !t.lastListingOK {
		maps.Copy(cps, t.cfg.Positions.Logs())
	}
	// Entries not yet matched to a discovered file must survive: claimPath
	// keeps a path here when its stat failed without proving it absent.
	for path, cp := range t.checkpoints {
		// Clone Pending: SetLogsOwned takes ownership of cps, while
		// t.checkpoints outlives the call.
		if len(cp.Pending) > 0 {
			cp.Pending = append([]positions.Prefix(nil), cp.Pending...)
		}
		cps[path] = cp
	}
	for path, f := range t.files {
		t.extendFingerprint(f)
		cp := checkpoint{
			Offset: f.committed, Inode: f.inode,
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
	// SetLogsOwned avoids SetLogs' defensive copy, on the sweep goroutine;
	// nothing may touch cps afterwards.
	if err := t.cfg.Positions.SetLogsOwned(cps); err != nil {
		// Leave the unsaved flags armed: clearing them would let a file
		// take a second unsaved hop, and a crash would lose the
		// intermediate inode. Logging is throttled; the counter carries
		// the rate.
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
	t.hopsUnsaved = false
	t.discoveryUnsaved = false
	for _, f := range t.files {
		f.hopUnsaved = false
	}
}

// discoverySaveWindow coalesces the saves of a discovery burst: each save
// marshals the whole document and fsyncs twice on the sweep goroutine. A
// discovery after a quiet period still saves at once. Rotation hops (noteHop)
// must not be coalesced: nothing on disk names a lost intermediate inode, while
// a lost discovery entry only re-reads the file under -logs-unknown-files=auto.
const discoverySaveWindow = 250 * time.Millisecond

// saveDiscovery persists a discovery pass, or leaves it for housekeeping when
// the last save is within discoverySaveWindow.
func (t *Tailer) saveDiscovery() {
	t.discoveryUnsaved = true
	if time.Since(t.lastCheckpoint) >= discoverySaveWindow {
		t.saveCheckpoints()
	}
}

// discoverySaveDue reports that a coalesced discovery save is waiting and its
// window has elapsed. Not while the store is failing: the flag stays armed, so
// a full disk would be retried once per window instead of on the 10s cadence.
func (t *Tailer) discoverySaveDue() bool {
	return t.discoveryUnsaved && !t.positionsOutage.Failing() && time.Since(t.lastCheckpoint) >= discoverySaveWindow
}
