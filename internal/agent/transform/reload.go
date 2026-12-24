// SPDX-License-Identifier: MIT

package transform

// Hot reload of the transforms file, which lives in its OWN ConfigMap mounted as a
// directory (never subPath: those mounts never update). A broken edit keeps the last
// good program running, counted and warned.

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// debounce coalesces an fsnotify burst: re-reading on the first event of a ConfigMap
// update can catch the half-swapped state.
const debounce = 100 * time.Millisecond

// reloadsFailing counts the watched files whose CURRENT content does not compile or
// cannot be read. The failed counter moves once per broken edit, so an alert on it
// resolves while the file is still broken, and a node restarted then crash-loops
// because the startup compile is fatal.
var reloadsFailing atomic.Int64

// registerReloadGauge registers the gauge when a reloader first RUNS, so a process
// without -transforms-file publishes nothing.
var registerReloadGauge sync.Once

// Reload watches path and swaps recompiled programs into w until ctx ends. The poll
// interval covers filesystems without inotify and missed events; 0 defaults to 30s.
func Reload(ctx context.Context, w *Wrapper, path string, poll time.Duration, log *slog.Logger) {
	if poll <= 0 {
		poll = 30 * time.Second
	}
	watcher, err := fsnotify.NewWatcher()
	if err == nil {
		// Watch the directory: ConfigMap updates swap the ..data symlink, which never
		// fires a Write on the file itself.
		if err := watcher.Add(filepath.Dir(path)); err != nil {
			log.Warn("watching transforms dir; falling back to polling", "error", err)
		}
		defer func() { _ = watcher.Close() }()
	} else {
		log.Warn("fsnotify unavailable for transforms; polling only", "error", err)
	}

	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	registerReloadGauge.Do(func() {
		obs.RegisterTransformReloadFailing(func() float64 { return float64(reloadsFailing.Load()) })
	})
	r := &reloader{w: w, path: path, log: log}
	defer r.setFailing(false)
	if current := w.Active(); current != nil {
		r.currentHash = current.Hash
	}
	apply := r.apply

	var events chan fsnotify.Event
	// errs must be drained too: fsnotify's reader goroutine SENDS on Errors, so an
	// undrained channel silently stops file events.
	var errs chan error
	if watcher != nil {
		events, errs = watcher.Events, watcher.Errors
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			apply()
		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			log.Warn("transforms watch error; falling back to polling", "path", path, "error", err)
		case _, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			// Debounce selectably, so a shutdown inside the window does not wait it out
			// and reload.
			t := time.NewTimer(debounce)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			drainEvents(events)
			apply()
		}
	}
}

// reloader is Reload's per-file state, separate so a test can drive the dedupe.
type reloader struct {
	w    *Wrapper
	path string
	log  *slog.Logger
	// currentHash is the active program's content hash, and failedHash that of the last
	// file that would NOT compile. Failures are deduped by CONTENT: re-reading the same
	// broken bytes every poll must be silent, while a new broken edit is reported at
	// once.
	currentHash string
	failedHash  string
	// failing is this reloader's share of reloadsFailing. Unlike the report it is not
	// deduped.
	failing bool
}

func (r *reloader) setFailing(broken bool) {
	if broken == r.failing {
		return
	}
	r.failing = broken
	if broken {
		reloadsFailing.Add(1)
	} else {
		reloadsFailing.Add(-1)
	}
}

// fail reports a reload failure once per distinct cause, and marks the file broken
// every time.
func (r *reloader) fail(hash, msg string, err error) {
	r.setFailing(true)
	if hash == r.failedHash {
		return
	}
	r.failedHash = hash
	obs.TransformReloads.WithLabelValues("failed").Inc()
	r.log.Warn(msg, "path", r.path, "active", r.currentHash, "error", err)
}

func (r *reloader) apply() {
	raw, err := os.ReadFile(r.path)
	if err != nil {
		// With no bytes to hash, the error text is the identity.
		r.fail(contentHash([]byte("read:"+err.Error())), "transforms file unreadable; keeping the last good program", err)
		return
	}
	// Hash FIRST: compiling runs each section's module top level, so recompiling
	// unchanged content would repeat its print() on every poll. A hash equal to
	// failedHash is still recompiled, because a module can fail on the clock alone on a
	// starved node and this is its only retry.
	h := contentHash(raw)
	if h == r.currentHash {
		r.failedHash = ""
		r.setFailing(false) // the active program compiles
		return
	}
	p, err := Compile(raw)
	if err != nil {
		r.fail(h, "transforms reload failed; keeping the last good program", err)
		return
	}
	r.failedHash = ""
	r.setFailing(false)
	r.w.Swap(p)
	r.currentHash = p.Hash
	obs.TransformReloads.WithLabelValues("applied").Inc()
	r.log.Info("transforms reloaded", "path", r.path, "hash", p.Hash)
}

func drainEvents(events chan fsnotify.Event) {
	for {
		select {
		case <-events:
		default:
			return
		}
	}
}
