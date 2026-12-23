// SPDX-License-Identifier: MIT

// Package logdedupe throttles log lines about a persisting condition, which would
// otherwise repeat every cycle for every target on every node.
//
// Throttle is for one keyless condition, Table for one that varies by key, and
// Outage for a run of failures that opens loud, is restated on a schedule and says
// when it ended. Each decides; the caller logs.
//
// A full Table suppresses new keys and never clears: clearing at the cap would log
// every key on every cycle.
package logdedupe

import (
	"sync"
	"sync/atomic"
	"time"
)

// Throttle gates a keyless repeating warning to at most once per interval across
// concurrent callers, without a mutex. The zero value is ready and fires at once.
//
// The interval is measured on the monotonic clock. Wall-clock stamps would silence
// every fired throttle after a backwards clock step.
type Throttle struct {
	// last is the claiming call's offset from epoch plus one; zero means "never
	// fired".
	last atomic.Int64
}

// epoch is the origin Throttle measures from. It carries a monotonic reading, so
// time.Since(epoch) is immune to wall-clock steps.
var epoch = time.Now()

// Allow reports whether the caller may log now, and claims the slot if so.
func (t *Throttle) Allow(interval time.Duration) bool {
	now := int64(time.Since(epoch)) + 1
	return t.claim(t.last.Load(), now, interval)
}

// AllowAt is Allow on a clock the caller read, for a holder with an injectable
// clock. A time.Now() reading keeps the monotonic clock. Do not mix it with Allow
// on one Throttle under a test clock.
func (t *Throttle) AllowAt(now time.Time, interval time.Duration) bool {
	return t.claim(t.last.Load(), int64(now.Sub(epoch))+1, interval)
}

// stampAt records a fire at now without asking, for a caller that logs whatever
// the throttle says. It overwrites rather than racing for the slot, so the holder
// must serialise its callers.
func (t *Throttle) stampAt(now time.Time) { t.last.Store(int64(now.Sub(epoch)) + 1) }

// claim is Allow with the clock reading and the observed last passed in. The
// last == 0 arm is needed because now counts from process start. A caller whose
// swap fails raced a winner that is about to log the same condition, so it stays
// silent.
func (t *Throttle) claim(last, now int64, interval time.Duration) bool {
	if last != 0 && now-last < int64(interval) {
		return false
	}
	return t.last.CompareAndSwap(last, now)
}

// Outage decides how to report a run of failures. The first failure of a run is
// always loud, repeats are loud at most once per interval, and the recovery is
// reported once. A Throttle alone would open a second run quietly when it starts
// within the interval of the previous run's last line.
//
// The caller logs; the conventional keys are `failures` (Failures) and `outage`
// (Lasted).
//
// It is not safe for concurrent use: a shared holder guards it with its own mutex,
// and logs after releasing it. The zero value is ready.
type Outage struct {
	failures int
	since    time.Time
	warn     Throttle
}

// Fail records one failure at now. first is true on the failure that opens a run;
// loud is true on that one and then at most once per every. every == 0 makes every
// failure loud, for a producer whose back-off already spaces its attempts.
func (o *Outage) Fail(now time.Time, every time.Duration) (first, loud bool) {
	o.failures++
	if o.failures == 1 {
		// Claim the slot unconditionally, so repeats are measured from this line
		// and not from the previous run's.
		o.since = now
		o.warn.stampAt(now)
		return true, true
	}
	return false, o.warn.AllowAt(now, every)
}

// Recover ends the open run at now. ok is true once per run, with its failure
// count and duration; outside a run it is false and nothing changes.
//
// The throttle is not reset: its claim bounds a flapping condition's repeats.
func (o *Outage) Recover(now time.Time) (failures int, lasted time.Duration, ok bool) {
	if o.failures == 0 {
		return 0, 0, false
	}
	failures, lasted = o.failures, o.Lasted(now)
	o.failures, o.since = 0, time.Time{}
	return failures, lasted, true
}

// Failing reports whether a run is open.
func (o *Outage) Failing() bool { return o.failures > 0 }

// Failures is how many failures the open run has had, 0 outside a run.
func (o *Outage) Failures() int { return o.failures }

// Lasted is how long the open run has lasted at now, rounded to a second, and 0
// outside a run.
func (o *Outage) Lasted(now time.Time) time.Duration {
	if o.failures == 0 {
		return 0
	}
	return now.Sub(o.since).Round(time.Second)
}

// Table is a bounded per-key log throttle. The zero value is not usable; call
// New. It is safe for concurrent use.
type Table struct {
	mu        sync.Mutex
	seen      map[string]time.Time
	saturated bool
	// reclaimAt is the earliest instant at which sweeping a full table can free
	// a slot, or zero for "unknown, sweep". Without it every refused new key
	// would walk the whole map under the lock.
	//
	// It is never late: only the sweep deletes, later inserts are stamped at or
	// after it, and a refresh only moves an expiry later.
	reclaimAt time.Time
	// sweeps counts reclaim sweeps (tests).
	sweeps int

	max    int
	window time.Duration
	now    func() time.Time
}

// New creates a table holding at most limit keys.
//
// window is how long a key stays suppressed after it logs. Zero means once per
// process, for a complaint about static configuration. A positive window re-warns
// at that cadence, for a condition an operator may fix out of band.
func New(limit int, window time.Duration) *Table {
	if limit < 1 {
		limit = 1
	}
	return &Table{seen: make(map[string]time.Time), max: limit, window: window, now: time.Now}
}

// Allow reports whether key may log now, and records that it did.
//
// saturated is true on the one call that discovers the table is full, so the
// caller can log once that further warnings are suppressed. It is never true again
// for the life of the table, even if a sweep frees slots and it refills.
func (t *Table) Allow(key string) (allow, saturated bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Read under the lock: reclaimAt relies on stamps being non-decreasing in
	// lock order.
	now := t.now()

	if last, ok := t.seen[key]; ok {
		// Before the cap check, so a full table never stops an existing key from
		// re-warning.
		if t.window <= 0 || now.Sub(last) < t.window {
			return false, false
		}
		t.seen[key] = now
		return true, false
	}

	if len(t.seen) >= t.max {
		// An expired entry would have been allowed to log anyway, so dropping it
		// is safe. Sweep only when something can have expired (reclaimAt).
		if t.window > 0 && !now.Before(t.reclaimAt) {
			t.reclaimLocked(now)
		}
		if len(t.seen) >= t.max {
			// Suppress: do not insert and do not clear.
			first := !t.saturated
			t.saturated = true
			return false, first
		}
	}
	t.seen[key] = now
	return true, false
}

// reclaimLocked deletes every entry past its window and records when the
// oldest survivor will be (reclaimAt). t.mu must be held.
func (t *Table) reclaimLocked(now time.Time) {
	t.sweeps++
	var oldest time.Time
	for k, at := range t.seen {
		if now.Sub(at) >= t.window {
			delete(t.seen, k)
			continue
		}
		if oldest.IsZero() || at.Before(oldest) {
			oldest = at
		}
	}
	t.reclaimAt = time.Time{}
	if !oldest.IsZero() {
		t.reclaimAt = oldest.Add(t.window)
	}
}

// Len reports how many keys are currently held (tests).
func (t *Table) Len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.seen)
}
