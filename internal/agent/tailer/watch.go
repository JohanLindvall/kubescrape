// SPDX-License-Identifier: MIT

package tailer

// fsnotify plumbing: event dispatch, the watch on each file's resolved target
// directory, and retries of scan-directory watches.

import (
	"path/filepath"

	"github.com/fsnotify/fsnotify"
)

// handleEvent processes one fsnotify event; it reports whether a dirty sweep
// should be scheduled.
func (t *Tailer) handleEvent(ev fsnotify.Event) bool {
	dir := filepath.Dir(ev.Name)
	if _, isScanDir := t.scanDirs[dir]; isScanDir {
		// Also mark a tracked path dirty: a RETARGETED symlink gets no more
		// events from its old target directory.
		if ev.Op&(fsnotify.Create|fsnotify.Remove|fsnotify.Rename) != 0 {
			if f, ok := t.files[ev.Name]; ok {
				f.dirty = true
			}
			t.scanDir(nil, false)
			return true
		}
		// The log file may live directly in the watched directory.
		if f, ok := t.files[ev.Name]; ok && ev.Op&fsnotify.Write != 0 {
			f.dirty = true
			return true
		}
		return false
	}
	// Every file tailing that directory: rotation creates the new file there too.
	dirty := false
	for f := range t.byTargetDir[dir] {
		f.dirty = true
		dirty = true
	}
	return dirty
}

// retryScanWatches registers every discovery-directory watch on every discovery
// pass, including those believed watched: the kernel drops a watch when its
// directory is deleted or unmounted, with no event to key an invalidation on. Add
// is idempotent. Failures are Debug because the startup Warn named the directory.
func (t *Tailer) retryScanWatches() {
	if t.watcher == nil {
		return
	}
	for dir := range t.scanDirs {
		if err := t.watcher.Add(dir); err != nil {
			delete(t.watchedScan, dir)
			t.log.Debug("watching log directory still failing", "dir", dir, "error", err)
			continue
		}
		if _, ok := t.watchedScan[dir]; !ok {
			t.watchedScan[dir] = struct{}{}
			t.log.Info("log directory watch established", "dir", dir)
		}
	}
}

// watchTarget caches the file's resolved log directory and watches it.
func (t *Tailer) watchTarget(f *file) {
	target, err := filepath.EvalSymlinks(f.path)
	if err != nil {
		return // next open retries; any existing watch stays
	}
	dir := filepath.Dir(target)
	// Cached before anything can fail: findRotated needs it to locate rotated
	// segments after the live path is gone. Separate from watchedDir, the
	// directory this file holds a watch REFERENCE on: after a failed Add they
	// differ, and the next open must retry.
	f.targetDir = dir
	if t.watcher == nil {
		return
	}
	if dir == f.watchedDir {
		return // unchanged (the common case for every reopen)
	}
	// Acquire the new directory's watch BEFORE releasing the old one: in a
	// window with no watch a second rotation goes unseen and its segment is
	// lost.
	if t.watchRefs[dir] == 0 {
		if err := t.watcher.Add(dir); err != nil {
			// Keep any previous watch and poll meanwhile; the next open retries.
			t.log.Debug("watching log target directory", "dir", dir, "error", err)
			return
		}
	}
	t.watchRefs[dir]++
	if t.byTargetDir == nil {
		t.byTargetDir = make(map[string]map[*file]struct{})
	}
	set := t.byTargetDir[dir]
	if set == nil {
		set = make(map[*file]struct{})
		t.byTargetDir[dir] = set
	}
	set[f] = struct{}{}
	old := f.watchedDir
	f.watchedDir = dir
	t.releaseDir(f, old) // release the previous dir (refcounted; "" is a no-op)
}

// unwatchTarget releases the file's directory watch.
func (t *Tailer) unwatchTarget(f *file) {
	t.releaseDir(f, f.watchedDir)
	f.watchedDir = ""
	f.targetDir = ""
}

// releaseDir drops f's reference on a watched target directory.
func (t *Tailer) releaseDir(f *file, dir string) {
	if t.watcher == nil || dir == "" {
		return
	}
	if t.watchRefs[dir]--; t.watchRefs[dir] <= 0 {
		delete(t.watchRefs, dir)
		// Never remove a discovery directory's watch: discovery depends on it, and
		// during rotations every file sharing the directory can be momentarily
		// unregistered. The event gap would lose rotated segments.
		if _, isScanDir := t.scanDirs[dir]; !isScanDir {
			_ = t.watcher.Remove(dir)
		}
	}
	if set := t.byTargetDir[dir]; set != nil {
		delete(set, f)
		if len(set) == 0 {
			delete(t.byTargetDir, dir)
		}
	}
}
