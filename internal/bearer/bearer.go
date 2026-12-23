// SPDX-License-Identifier: MIT

// Package bearer reads a bearer token from a mounted file that rotates.
//
// A failed re-read keeps the last good value and warns; a failure with no last
// good value is an error.
//
// A rotation puts the two ends out of step both ways. A client still presenting
// the old token is covered by DefaultGrace. A client that re-read first presents
// a token no grace can cover, so a receiver re-reads every
// DefaultRefreshInterval. What remains is projection skew: the two ends read
// different mounts, and a receiver rejects the new token until its kubelet has
// updated its own.
//
// A receiver's initial read is fatal (NewRotating), since an empty accept set
// refuses every caller. A client fails only the request it could not
// authenticate, so NewFile does not read.
//
// Not for azurediag's credentials: its Entra token is refreshed against the
// issuer's expiry, not a file, and its connection string is read once per SASL
// session, so there is no last good value to keep.
package bearer

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// reWarnInterval is how often a persisting read failure re-warns; repeats between
// are Debug. The first failure of each run always warns.
const reWarnInterval = 5 * time.Minute

// Roles reported on kubescrape_bearer_token_read_errors_total.
const (
	roleClient   = "client"
	roleReceiver = "receiver"
)

const (
	// DefaultReadInterval bounds how often a client re-reads the token it
	// presents, and how long a receiver backs off once a read failure persists.
	// It must stay well inside DefaultGrace, or a rotated-away token is refused
	// before its clients have re-read.
	DefaultReadInterval = time.Minute

	// DefaultRefreshInterval bounds how often a receiver re-reads its accept
	// set. The receiver's lag is a hard 401 for every client that rotated first,
	// so it must stay short.
	DefaultRefreshInterval = time.Second

	// DefaultGrace keeps the previous token accepted after a rotation, for
	// clients that have not re-read yet.
	DefaultGrace = 5 * time.Minute
)

// refreshWait bounds how long the caller that claims a due re-read waits for it.
// A healthy mount answers well within it, so the claimer sees the rotated token.
// On a wedged mount (open(2) never returns) the caller must not block with the
// read: it may be a gRPC tap holding a transport mutex, or the tailer's only sweep
// goroutine.
const refreshWait = 100 * time.Millisecond

// flight is the single-flight claim on a re-read that runs with its owner's
// mutex dropped, guarded by that mutex.
//
// The claim is a flag, never a deadline: a deadline expires while a read is still
// blocked, so a wedged mount would start another blocking read, and pin another
// OS thread, every interval.
type flight struct {
	reading bool
	// gen numbers the claims, so a claimer that stopped waiting can tell its
	// read from a later one.
	gen uint64
	// stalled is set when the in-flight read outlived refreshWait and that was
	// reported; loud says it was at Warn, so its completion matches.
	stalled, loud bool
	// warn throttles the stall report: a slow mount would otherwise log on
	// every read.
	warn logdedupe.Throttle
	// done is closed when the in-flight read returns. It is made by the first
	// caller that waits (returned), so an unwaited claim allocates nothing.
	done chan struct{}
}

// claim takes the read slot, or reports that another caller holds it.
func (c *flight) claim() (gen uint64, ok bool) {
	if c.reading {
		return 0, false
	}
	c.reading = true
	c.gen++
	return c.gen, true
}

// returned is closed when the in-flight read returns. Call it only while a read
// is in flight, under the owner's mutex.
func (c *flight) returned() <-chan struct{} {
	if c.done == nil {
		c.done = make(chan struct{})
	}
	return c.done
}

// release ends the claim when its read returns, reporting whether that read had
// been reported as stalled and at which level.
func (c *flight) release() (stalled, loud bool) {
	stalled, loud = c.stalled, c.loud
	c.reading, c.stalled, c.loud = false, false, false
	if c.done != nil {
		close(c.done)
		c.done = nil
	}
	return stalled, loud
}

// stall records that the claimer holding gen stopped waiting. report is false
// when that read already returned or a later claim replaced it.
func (c *flight) stall(gen uint64) (report, loud bool) {
	if !c.reading || c.gen != gen || c.stalled {
		return false, false
	}
	c.stalled, c.loud = true, c.warn.Allow(reWarnInterval)
	return true, c.loud
}

// await runs read on its own goroutine and waits at most wait for it, reporting
// whether it finished. read must publish and report its own outcome, since the
// caller may have stopped waiting.
func await(wait time.Duration, read func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		read()
	}()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// logStall and logResumed must run off the claimer's goroutine: it may hold a
// transport mutex (see refreshWait), and a log write can block.
func logStall(log *slog.Logger, loud bool, msg, path string, wait time.Duration) {
	level := slog.LevelDebug
	if loud {
		level = slog.LevelWarn
	}
	log.Log(context.Background(), level, msg, "tokenFile", path, "wait", wait)
}

func logResumed(log *slog.Logger, loud bool, path string) {
	level := slog.LevelDebug
	if loud {
		level = slog.LevelInfo
	}
	log.Log(context.Background(), level, "the stalled bearer token file read returned; re-reading resumes", "tokenFile", path)
}

// ErrNoPath reports an empty token-file path. Callers name their own flag in the
// wrapping message.
var ErrNoPath = errors.New("no token file configured")

// Option tunes a File or a Rotating, mostly so tests can drive the clock.
type Option func(*settings)

type settings struct {
	interval time.Duration
	refresh  time.Duration
	grace    time.Duration
	// wait is refreshWait, except in tests.
	wait time.Duration
	now  func() time.Time
}

func resolve(opts []Option) settings {
	s := settings{interval: DefaultReadInterval, refresh: DefaultRefreshInterval, grace: DefaultGrace, wait: refreshWait, now: time.Now}
	for _, o := range opts {
		o(&s)
	}
	// A caller that shortens the interval wants to notice a rotation sooner; a
	// longer refresh would overrule it.
	if s.refresh > s.interval {
		s.refresh = s.interval
	}
	return s
}

// WithInterval overrides the periodic re-read interval: a client's cadence, and a
// receiver's back-off once a read failure persists. A shorter one also lowers the
// receiver's refresh cadence to match.
func WithInterval(d time.Duration) Option {
	return func(s *settings) {
		if d > 0 {
			s.interval = d
		}
	}
}

// WithGrace overrides how long a rotated-away token stays accepted (Rotating
// only).
func WithGrace(d time.Duration) Option {
	return func(s *settings) {
		if d > 0 {
			s.grace = d
		}
	}
}

// WithClock injects the clock.
func WithClock(now func() time.Time) Option {
	return func(s *settings) {
		if now != nil {
			s.now = now
		}
	}
}

// readFile reads and trims a token file: a Secret made with echo carries a
// trailing newline, and clients send the trimmed value. An empty file is an error,
// so a swap cannot install a credential that authenticates nothing.
func readFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("token file %s is empty", path)
	}
	return tok, nil
}

// File is the client half: the token this process presents, re-read at most once
// per interval, with the last good value kept across a failed re-read.
//
// The zero value is not usable; call NewFile.
type File struct {
	path string
	log  *slog.Logger
	set  settings

	mu      sync.Mutex
	token   string
	fetched time.Time
	loaded  bool
	// firstErr is the most recent failed read's error while nothing has ever
	// loaded, for callers that waited for that read (awaitFirstRead).
	firstErr error
	// outage is the run of failed re-reads.
	outage logdedupe.Outage
	flight flight
}

// errReadPending is the answer when there is no token to present and the read
// that could produce one has not returned within refreshWait.
var errReadPending = errors.New("the token file read has not returned yet, and no token has ever been read")

// NewFile returns a token file reader without reading. Callers that want a fatal
// read at startup call Read.
func NewFile(path string, log *slog.Logger, opts ...Option) *File {
	if log == nil {
		log = slog.Default()
	}
	return &File{path: path, log: log, set: resolve(opts)}
}

// Read reads the file now, bypassing the interval, and caches the result.
func (f *File) Read() (string, error) {
	tok, err := readFile(f.path)
	if err != nil {
		return "", err
	}
	f.mu.Lock()
	changed, recovered := f.storeLocked(tok)
	f.mu.Unlock()
	f.reportStored(tok, changed, recovered)
	return tok, nil
}

// storeLocked publishes a successfully read token. f.mu must be held.
func (f *File) storeLocked(tok string) (changed, recovered bool) {
	now := f.set.now()
	changed = f.loaded && tok != f.token
	_, _, recovered = f.outage.Recover(now)
	f.token, f.fetched, f.loaded, f.firstErr = tok, now, true, nil
	return changed, recovered
}

// reportStored reports what storeLocked decided, with the lock released. The
// token itself is never logged, only its length, which tells a real credential
// from a truncated one.
func (f *File) reportStored(tok string, changed, recovered bool) {
	if changed {
		f.log.Info("bearer token file changed; presenting the new token", "tokenFile", f.path, "bytes", len(tok))
	}
	if recovered {
		f.log.Info("re-reading the bearer token file succeeded again", "tokenFile", f.path)
	}
}

// Token returns the current token, re-reading the file when the cached value is
// stale. A failed re-read returns the last good token and warns; with none, it is
// an error.
//
// At most one re-read is in flight (flight). Its claimer waits for it at most
// refreshWait; other callers answer from the last good token at once. Before any
// token has been read they wait just as long for the in-flight read, so concurrent
// first uses all get the token.
func (f *File) Token() (string, error) {
	f.mu.Lock()
	tok, loaded := f.token, f.loaded
	if loaded && f.set.now().Sub(f.fetched) < f.set.interval {
		f.mu.Unlock()
		return tok, nil
	}
	gen, claimed := f.flight.claim()
	var pending <-chan struct{}
	if !claimed && !loaded {
		pending = f.flight.returned()
	}
	f.mu.Unlock()
	if pending != nil {
		return f.awaitFirstRead(pending)
	}
	if !claimed {
		return f.lastGood(tok, loaded)
	}
	var (
		next string
		err  error
	)
	// next and err may be read only when await reports the read finished: an
	// unfinished read can still write them.
	if await(f.set.wait, func() { next, err = f.refresh() }) {
		return next, err
	}
	f.mu.Lock()
	report, loud := f.flight.stall(gen)
	tok, loaded = f.token, f.loaded
	f.mu.Unlock()
	if report {
		msg := "re-reading the bearer token file has not returned; presenting the last good token, and no further read starts until this one returns"
		if !loaded {
			msg = "reading the bearer token file has not returned and no token has ever been read; every request that needs it fails until a read succeeds"
		}
		go logStall(f.log, loud, msg, f.path, f.set.wait)
	}
	return f.lastGood(tok, loaded)
}

// lastGood is the answer while a re-read is in flight: the cached token, or an
// error when nothing was ever read.
func (f *File) lastGood(tok string, loaded bool) (string, error) {
	if loaded {
		return tok, nil
	}
	return "", fmt.Errorf("bearer token file %s: %w", f.path, errReadPending)
}

// awaitFirstRead waits at most refreshWait for the first read, already in flight,
// and answers with what it found.
func (f *File) awaitFirstRead(returned <-chan struct{}) (string, error) {
	timer := time.NewTimer(f.set.wait)
	defer timer.Stop()
	select {
	case <-returned:
	case <-timer.C:
		return f.lastGood("", false)
	}
	f.mu.Lock()
	tok, loaded, err := f.token, f.loaded, f.firstErr
	f.mu.Unlock()
	if !loaded && err != nil {
		return "", err
	}
	return f.lastGood(tok, loaded)
}

// refresh is a claimed re-read, run by await on its own goroutine. It owns the
// whole outcome, because its claimer may have stopped waiting.
func (f *File) refresh() (string, error) {
	tok, err := readFile(f.path)
	f.mu.Lock()
	stalled, loud := f.flight.release()
	if err == nil {
		changed, recovered := f.storeLocked(tok)
		f.mu.Unlock()
		if stalled {
			logResumed(f.log, loud, f.path)
		}
		f.reportStored(tok, changed, recovered)
		return tok, nil
	}
	last, loaded := f.token, f.loaded
	now := f.set.now()
	_, warn := f.outage.Fail(now, reWarnInterval)
	if loaded {
		// Do not retry on every call while the file is broken.
		f.fetched = now
	} else {
		f.firstErr = err
	}
	f.mu.Unlock()
	if stalled {
		logResumed(f.log, loud, f.path)
	}
	obs.BearerTokenReadErrors.WithLabelValues(roleClient).Inc()
	if !loaded {
		// Callers report this as their own failure (an export, a scrape); only
		// this line names the credential file as the cause.
		f.noteFailure("no bearer token has ever been read; every request that needs it fails until the file is readable", err, warn)
		return "", err
	}
	f.noteFailure("re-reading the bearer token file failed; keeping the last good token", err, warn)
	return last, nil
}

func (f *File) noteFailure(msg string, err error, warn bool) {
	if warn {
		f.log.Warn(msg, "tokenFile", f.path, "error", err)
		return
	}
	f.log.Debug(msg, "tokenFile", f.path, "error", err)
}

// Get is Token with the error dropped. "" means nothing has ever been read, and
// the request it feeds will fail unauthenticated.
func (f *File) Get() string {
	tok, _ := f.Token()
	return tok
}

// Rotating is the server half: the tokens a receiver accepts, which are the
// current file contents and, for the grace window after a change, the previous
// ones.
type Rotating struct {
	path string
	log  *slog.Logger
	set  settings

	mu        sync.Mutex
	cur, prev string
	prevUntil time.Time
	// nextRead is the earliest time the file may be read again: refresh after a
	// good read or the first failure of a run, the longer interval once a
	// failure persists.
	nextRead time.Time
	flight   flight
	// outage is the run of failed reads.
	outage logdedupe.Outage
}

// NewRotating reads the token file once, fatally: a missing path, an unreadable
// file and an empty one all fail here.
func NewRotating(path string, log *slog.Logger, opts ...Option) (*Rotating, error) {
	if strings.TrimSpace(path) == "" {
		return nil, ErrNoPath
	}
	if log == nil {
		log = slog.Default()
	}
	r := &Rotating{path: path, log: log, set: resolve(opts)}
	tok, err := readFile(path)
	if err != nil {
		return nil, err
	}
	r.cur, r.nextRead = tok, r.set.now().Add(r.set.refresh)
	return r, nil
}

// Run re-reads the file every refresh interval until ctx is done. Every receiver
// must run it: Tokens re-reads only when called and starts the grace window then,
// so on a quiet listener a revoked token would stay accepted far past its window.
// It is also what keeps Cached current.
func (r *Rotating) Run(ctx context.Context) {
	ticker := time.NewTicker(r.set.refresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.Tokens()
		}
	}
}

// Tokens returns the accepted set, re-reading the file when it is older than the
// refresh interval. A failed re-read keeps the last good value, so a Secret swap
// does not 401 the whole fleet.
//
// The caller that claims a due re-read waits for it at most refreshWait; others
// answer from the last good set at once. A caller that must not wait even that
// long uses Cached.
func (r *Rotating) Tokens() []string {
	r.mu.Lock()
	now := r.set.now()
	if !now.Before(r.nextRead) {
		if gen, ok := r.flight.claim(); ok {
			// Read with the lock dropped: every authenticated request comes through
			// here, and a slow Secret mount would serialise them all.
			r.nextRead = now.Add(r.set.refresh)
			r.mu.Unlock()
			finished := await(r.set.wait, r.refresh)
			r.mu.Lock()
			if !finished {
				if report, loud := r.flight.stall(gen); report {
					go logStall(r.log, loud,
						"re-reading the bearer token file has not returned; still accepting the last good token, and no further read starts until this one returns",
						r.path, r.set.wait)
				}
			}
			now = r.set.now()
		}
	}
	if r.prev != "" && !now.Before(r.prevUntil) {
		// Past the grace the predecessor is a revoked credential: do not keep
		// it in memory.
		r.prev, r.prevUntil = "", time.Time{}
	}
	out := []string{r.cur}
	if r.prev != "" {
		out = append(out, r.prev)
	}
	r.mu.Unlock()
	return out
}

// refresh is a claimed re-read, run by await on its own goroutine. It owns the
// whole outcome, because its claimer may have stopped waiting.
func (r *Rotating) refresh() {
	path := r.path // immutable after construction
	next, err := readFile(path)
	var (
		warn      bool
		recovered bool
		rotated   bool
		newBytes  int
	)
	r.mu.Lock()
	stalled, loud := r.flight.release()
	now := r.set.now()
	if err != nil {
		// Back off only once the failure persists. The first may be the transient
		// read of a Secret swap, and backing off from it would 401 every client
		// that already holds the new token for a whole read interval.
		if r.outage.Failing() {
			r.nextRead = now.Add(r.set.interval)
		} else {
			r.nextRead = now.Add(r.set.refresh)
		}
		_, warn = r.outage.Fail(now, reWarnInterval)
	} else {
		_, _, recovered = r.outage.Recover(now)
		if next != r.cur {
			r.prev, r.prevUntil = r.cur, now.Add(r.set.grace)
			r.cur = next
			rotated, newBytes = true, len(next)
		}
	}
	r.mu.Unlock()

	// Report with the lock released: a log write blocks when nothing drains
	// stderr, and under r.mu that would park every concurrent auth check.
	if stalled {
		logResumed(r.log, loud, path)
	}
	if err != nil {
		obs.BearerTokenReadErrors.WithLabelValues(roleReceiver).Inc()
		if warn {
			r.log.Warn("re-reading the bearer token file failed; still accepting the last good token, so a rotation will 401 every caller", "tokenFile", path, "error", err)
		} else {
			r.log.Debug("re-reading the bearer token file failed; still accepting the last good token", "tokenFile", path, "error", err)
		}
	}
	if recovered {
		r.log.Info("re-reading the bearer token file succeeded again", "tokenFile", path)
	}
	if rotated {
		r.log.Info("bearer token rotated; the previous token stays accepted for the grace window",
			"tokenFile", path, "grace", r.set.grace, "bytes", newBytes)
	}
}

// Cached returns the accepted set without ever reading the file or logging, for a
// caller that must not block: a gRPC InTapHandle runs on the connection's
// frame-read goroutine with the transport's mutex held. A receiver that uses it
// must run Run, or the set never moves. It applies the grace expiry as Tokens does.
func (r *Rotating) Cached() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.prev != "" && !r.set.now().Before(r.prevUntil) {
		r.prev, r.prevUntil = "", time.Time{}
	}
	out := []string{r.cur}
	if r.prev != "" {
		out = append(out, r.prev)
	}
	return out
}

// Authorized reports whether an `Authorization: Bearer <token>` header carries one
// of the accepted tokens.
//
// The compare is constant time and tries every candidate without an early exit, so
// timing reveals neither the token nor which of a rotation pair matched.
// ConstantTimeCompare does leak the token's length, which is accepted. An empty
// candidate never authorizes.
func Authorized(header string, tokens []string) bool {
	got, ok := parseHeader(header)
	if !ok {
		return false
	}
	matched := 0
	for _, tok := range tokens {
		if tok == "" {
			continue
		}
		matched |= subtle.ConstantTimeCompare([]byte(got), []byte(tok))
	}
	return matched == 1
}

// parseHeader extracts the credentials of an `Authorization: Bearer <token>`
// header. The scheme is case-insensitive (RFC 9110 §11.1); an all-whitespace token
// is not a credential.
func parseHeader(header string) (string, bool) {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", false
	}
	return token, true
}
