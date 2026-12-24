// SPDX-License-Identifier: MIT

package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// store.WaiterCostBytes is the budget the blocked-lookup cap spends per waiter.
// The cost is a parked net/http handler, which the store cannot measure, so it
// is checked here through the real serving path, in two halves that need no
// guessed attack:
//
// FuzzParkedLookupRetainsNothingButItsValidator checks that a parked request
// retains only a floor plus its If-None-Match validator. The wire is bounded by
// maxAdmittedHead, past which net/http answers 431.
//
// This test is the end-to-end half. It also sees the request line, which
// http.conn.lastMethod keeps alive and no handler can release, so each shape's
// ceiling is computed from its own wire (hostileShape.keeps).
//
// The floor is measured next to each shape, in the same warm process, because a
// floor from a cold process moves by more than the slack. All assertions but
// plausibleParkedHeap are ceilings, which pass when the measurement breaks;
// that floor and the goroutine count guard against it.
func TestParkedLookupCostFitsItsBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("memory measurement is meaningless under -race")
	}
	// Enough lookups to clear the test binary's noise, few enough not to
	// exhaust a modest ulimit at two file descriptors each.
	const n = 200

	// RSS, which is what evicts a pod, is 1.20-1.25x the measured heap plus the
	// stack allowance. 1.15 is deliberately below that: it only refuses a budget
	// with no headroom.
	const marginNum, marginDen = 115, 100

	poll := hostileShape{block: ordinaryPollHeaders}

	// The first round in a process reads high (first touch of pages, spans and
	// the dial path), so it is discarded.
	parkAndMeasure(t, n, poll)

	base := parkAndMeasure(t, n, poll)
	t.Logf("an agent's poll: %d B of retained heap per parked lookup, plus %d B allowed for its stack, "+
		"budget %d B", base, parkedStackAllowance, store.WaiterCostBytes)

	// The worst parked lookup is an ordinary poll plus one whole head, since
	// the request line and the validator share it; this covers shapes nobody
	// listed. It uses expectedAdmittedHead, not the measurement, so the budget
	// covers the widest head any supported net/http admits.
	//
	// The sum is ~14.5 KB of heap, 16 KiB of stack and ~16 KB of head: the 47 KB
	// store.WaiterCostBytes is derived from, or ~55 KB with the margin.
	if want := (base + parkedStackAllowance + expectedAdmittedHead) * marginNum / marginDen; want > store.WaiterCostBytes {
		t.Fatalf("an ordinary agent poll parks at %d B of heap, and with %d B of stack and one whole %d-byte "+
			"admissible head it needs %d B of budget once the margin is applied, against the %d B "+
			"store.WaiterCostBytes carries: the cap has no headroom left for what a sender can add to a poll",
			base, parkedStackAllowance, expectedAdmittedHead, want, store.WaiterCostBytes)
	}

	for _, shape := range hostileShapes(t) {
		t.Run(shape.name, func(t *testing.T) {
			// Measured next to the shape, in the same warm process.
			base := parkAndMeasure(t, n, poll)
			cost := parkAndMeasure(t, n, shape)
			t.Logf("%d parked lookups, %d B of retained heap each, against a ceiling of %d B (an ordinary "+
				"poll measured alongside at %d B, the %d wire bytes this shape may keep, and %d B of slack); "+
				"stack allowance %d B, budget %d B\n  (%s)",
				n, cost, base+shape.keeps()+costSlack, base, shape.keeps(), costSlack,
				parkedStackAllowance, store.WaiterCostBytes, shape.source)

			// An ordinary poll plus the wire bytes this shape may retain;
			// everything else in the head must cost nothing.
			if want := base + shape.keeps() + costSlack; cost > want {
				t.Fatalf("a parked lookup in this shape retains %d B of heap against %d B for an ordinary poll "+
					"measured beside it, over the %d B ceiling (the poll, plus the %d wire bytes this shape may "+
					"leave retained: its request line, which the CONNECTION pins, and its If-None-Match "+
					"validator, which releaseParkedHead keeps on purpose): something else in the head is "+
					"surviving the park, so the waiter cap is spending a number the sender chooses",
					cost, base, want, shape.keeps())
			}

			// The stack is charged at an allowance above any honest reading, so
			// this can only be stricter than the truth.
			total := cost + parkedStackAllowance
			if total > store.WaiterCostBytes {
				t.Fatalf("a parked lookup costs %d B in this shape (%d B of retained heap and %d B allowed "+
					"for its stack), over the %d B store.WaiterCostBytes budgets for it: a saturated cap holds "+
					"%d MiB rather than the %d MiB the cap was derived from, so the count bounds a number and "+
					"not the process",
					total, cost, parkedStackAllowance, store.WaiterCostBytes,
					(int64(total)*int64(store.DefaultMaxWaiters))>>20, int64(store.WaiterBudgetBytes)>>20)
			}
			// It must also fit with the margin.
			if want := total * marginNum / marginDen; want > store.WaiterCostBytes {
				t.Fatalf("a parked lookup costs %d B, which needs %d B of budget once the margin is applied, "+
					"but store.WaiterCostBytes is %d B: the cap is derived from a cost with no room for the "+
					"run-to-run variance and the RSS overhead that were measured alongside it",
					total, want, store.WaiterCostBytes)
			}
		})
	}
}

// costSlack is how far a measurement may exceed an ordinary poll plus keeps().
// It covers a whole size-class step (up to 2048 B above 8 KiB) and the noise
// (under 1 KB), and is far below the smallest regression, ~16 KB, of a head
// held across the park.
const costSlack = 4096

// parkedStackAllowance is charged for a parked lookup's goroutine stacks, which
// cannot be measured per round (see retainedHeap). 16 KiB is the next power of
// two above every honest reading (8.2-13.3 KB).
const parkedStackAllowance = 16 << 10

// parkedStackGoroutines is the number of goroutines per parked lookup that
// parkedStackAllowance covers: net/http's conn goroutine and its background
// read. parkAndMeasure counts them, because a third would cost ~8 KiB a waiter
// that the heap figure does not show.
//
// It is an upper bound only: a request with an unread body defers the
// background read, so it parks one.
const parkedStackGoroutines = 2

// goroutineSlack tolerates goroutines that are not per waiter, such as one the
// runtime starts between the two reads. One extra per waiter would add 200.
const goroutineSlack = 16

// A parked request may retain a small floor plus at most twice its
// If-None-Match validator, and nothing else that scales with what was sent.
// releaseParkedHead keeps the validator on purpose: dropping it would turn
// every 304 into a full document.
//
// The target is fuzzed as well as the headers, through the real mux and
// handler, because parsing and ServeMux's r.matches each keep copies of the
// path. Heap only: stacks and connection buffers do not depend on the sender,
// and the end-to-end test counts them.
func FuzzParkedLookupRetainsNothingButItsValidator(f *testing.F) {
	const id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	f.Add("/v1/containers/"+id+"?wait=600s", ordinaryPollHeaders)
	for _, s := range hostileShapes(f) {
		f.Add(s.target(id), s.block)
	}
	f.Add("/v1/containers/"+id, "")
	f.Add("/v1/containers/containerd%3A%2F%2F"+id, "")                                 // an escaped runtime prefix
	f.Add("/v1/containers/"+strings.Repeat("a/", 2000)+":"+id, "")                     // many segments
	f.Add("/v1/containers/"+id, "X-A: v\r\n"+strings.Repeat(" c\r\n", 200))            // folded continuations
	f.Add("/v1/containers/"+id, "Transfer-Encoding: chunked\r\nContent-Length: 5\r\n") // conflicting framing
	f.Add("/v1/containers/"+id, strings.Repeat("Cookie: a=b\r\n", 200))                // an interned key
	f.Add("/v1/containers/"+id, "Trailer: "+commaKeyList(2048)+"\r\n")                 // a trailer list, no chunking
	f.Add("/v1/containers/"+id, strings.Repeat("X-A: \xff\xfe\r\n", 200))              // non-UTF-8 values
	f.Add("/v1/containers/"+id, "X-A:"+strings.Repeat(" ", 2048)+"v\r\n")              // a value net/textproto trims

	f.Fuzz(func(t *testing.T, target, block string) {
		if testrace.Enabled {
			t.Skip("memory measurement is meaningless under -race")
		}
		head := "GET " + target + " HTTP/1.1\r\nHost: h\r\n" + block + "\r\n"
		if len(head) > maxAdmittedHead(t) {
			// Over the byte bound net/http answers 431 and nothing parks.
			t.Skip("over the byte bound")
		}
		got, validator, ok := retainedWhileParked(t, head, 64)
		if !ok {
			// A head net/http rejects, an unmatched route, a bad id or a zero
			// wait: nothing is held.
			t.Skip("this request does not park")
		}
		// The Request, the URL, the clipped strings, the response writer and
		// allocator rounding measure 1.2-2.3 KB; 4096 leaves room for a Go
		// release, not for a new retained container.
		const floor = 4096
		if want := floor + 2*len(validator); got > want {
			// A fuzz failure writes the whole input to testdata/fuzz, so the
			// message only identifies it.
			t.Fatalf("a parked lookup retains %d B for a %d-byte request whose validator is %d B, over the "+
				"%d B a floor plus twice that validator allows: something in the parse is still held across "+
				"the park and it scales with what the sender sent, which is what makes the blocked-lookup cap "+
				"bound a count instead of the process\ntarget starts: %q\nblock starts: %q",
				got, len(head), len(validator), want,
				target[:min(len(target), 160)], block[:min(len(block), 160)])
		}
	})
}

const ordinaryPollHeaders = "User-Agent: kubescrape-agent/1.0\r\n" +
	"Accept-Encoding: gzip\r\nIf-None-Match: \"0123456789abcdef\"\r\n"

// keepAlivePrelude is sent first on every connection, in the same write as the
// measured request, which leaves part of that request in the connection's bufio
// reader (see expectedAdmittedHead). /healthz neither parks nor touches the
// store.
const keepAlivePrelude = "GET /healthz HTTP/1.1\r\nHost: h\r\n\r\n"

// expectedAdmittedHead is the largest head Go 1.26's net/http admits behind
// keepAlivePrelude. Its terms:
//
// maxHeaderBytes (8192); the 4096 bytes initialReadLimitSize adds; and what the
// previous request left in the connection's 4096-byte bufio reader, less the
// prelude (4062). The read limit is reset after that last part was read, so it
// is never charged, and a fresh connection does not show it.
//
// The last byte is a race with connReader's background read, so a head one byte
// larger is sometimes admitted. Go 1.27 charges the buffered part and admits
// one buffer less.
//
// The budget is derived from this arithmetic and the shapes from the measured
// maxAdmittedHead; TestTheHarnessMeasuresEveryHeadTheServerAdmits holds the two
// together.
const expectedAdmittedHead = maxHeaderBytes + 4096 + 4096 - len(keepAlivePrelude)

// One measurement per test binary: every shape and fuzz seed is sized from it.
var (
	admissionOnce sync.Once
	admissionSize int
)

// maxAdmittedHead is the largest head the real listener admits behind
// keepAlivePrelude. It is measured, so the shapes follow a Go release that
// changes the limit instead of becoming 431s that park nothing.
func maxAdmittedHead(t testing.TB) int {
	t.Helper()
	admissionOnce.Do(func() { admissionSize = measureAdmittedHead(t) })
	return admissionSize
}

func measureAdmittedHead(t testing.TB) int {
	t.Helper()
	admitted, stop := admissionProbe(t)
	defer stop()
	if admitted(expectedAdmittedHead) {
		return expectedAdmittedHead
	}
	// Search for the largest admitted head: lo is admitted, hi refused.
	lo, hi := maxHeaderBytes-4096, expectedAdmittedHead
	if !admitted(lo) {
		t.Fatalf("a %d-byte head behind a %d-byte prelude is refused, under the %d maxHeaderBytes this "+
			"server is configured to admit", lo, len(keepAlivePrelude), maxHeaderBytes)
	}
	for hi-lo > 1 {
		if mid := (lo + hi) / 2; admitted(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	// The last byte is a race (see expectedAdmittedHead), so back off to a size
	// that is always admitted.
	return lo - 2
}

// refusedHead is refused however the reads land. The uncharged bytes are at
// most one background-read byte and one whole bufio buffer, prelude included,
// since net/http refills a nearly empty buffer between requests while the limit
// is off. So no connection admits more than maxHeaderBytes+4096+4096+1.
const refusedHead = expectedAdmittedHead + 4096

// A bound below the real admission would hide a class of request from both
// halves of the argument; one above it would turn every shape into a 431. The
// high side is probed at refusedHead, because the last admitted byte is a race.
func TestTheHarnessMeasuresEveryHeadTheServerAdmits(t *testing.T) {
	admitted, stop := admissionProbe(t)
	defer stop()

	measured := maxAdmittedHead(t)
	if measured < maxHeaderBytes {
		t.Fatalf("this server admits at most %d bytes of head behind a %d-byte prelude, under the %d "+
			"maxHeaderBytes it is configured to admit", measured, len(keepAlivePrelude), maxHeaderBytes)
	}
	if !admitted(measured) {
		t.Fatalf("a %d-byte head behind a %d-byte prelude is refused, so the shapes measured here are "+
			"sized ABOVE what this server admits: they 431 instead of parking and the cost measurement is "+
			"of nothing", measured, len(keepAlivePrelude))
	}
	if admitted(refusedHead) {
		// Find the real admission, so the failure reports the number to use.
		// The upper end must itself be refused, so it is searched for.
		lo, hi := refusedHead, refusedHead+4096 // lo admitted, hi to be refused
		for admitted(hi) {
			if hi > 1<<20 {
				t.Fatalf("this server admits a head of %d bytes behind a %d-byte prelude: the read limit "+
					"net/http applies to a request head is not bounding it at all, so neither is "+
					"maxHeaderBytes", hi, len(keepAlivePrelude))
			}
			lo, hi = hi, hi*2
		}
		for hi-lo > 1 {
			if mid := (lo + hi) / 2; admitted(mid) {
				lo = mid
			} else {
				hi = mid
			}
		}
		// "At least", because the last byte is a race.
		t.Fatalf("this server admits a head of at least %d bytes behind a %d-byte prelude, %d over the %d "+
			"expectedAdmittedHead is sized for: the waiter budget is derived from that arithmetic, so a "+
			"whole class of admissible request — the widest one there is — is covered by neither half of "+
			"this argument", lo, len(keepAlivePrelude), lo-expectedAdmittedHead, expectedAdmittedHead)
	}
	if measured < expectedAdmittedHead {
		t.Logf("this server admits %d-byte heads behind a %d-byte prelude, %d under the %d the arithmetic "+
			"at expectedAdmittedHead describes: a Go release moved net/http's uncharged buffer, and the "+
			"shapes are sized from the measurement rather than the arithmetic",
			measured, len(keepAlivePrelude), expectedAdmittedHead-measured, expectedAdmittedHead)
	}
}

// admissionProbe starts a listener and returns a probe reporting whether a head
// of n bytes reaches a handler behind keepAlivePrelude, plus a stop function.
func admissionProbe(t testing.TB) (admitted func(n int) bool, stop func()) {
	t.Helper()
	srv := newAPI(store.New(time.Minute), time.Second).HTTPServer(":0")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()

	// A head of exactly n bytes, for an id answered 404 without parking.
	head := func(n int) string {
		req := fmt.Sprintf("GET /v1/containers/%064x?wait=0 HTTP/1.1\r\nHost: h\r\nX-P: \r\n\r\n", 1)
		if n < len(req) {
			t.Fatalf("cannot build a %d-byte head; the shortest is %d", n, len(req))
		}
		return strings.Replace(req, "X-P: ", "X-P: "+strings.Repeat("p", n-len(req)), 1)
	}
	dialer := &retryingDialer{t: t, addr: ln.Addr().String(), need: 1}
	admitted = func(n int) bool {
		c := dialer.dial()
		defer func() { _ = c.Close() }()
		// An RST teardown, as in parkAndMeasure.
		if tcp, ok := c.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = c.SetDeadline(time.Now().Add(30 * time.Second))
		if _, err := c.Write([]byte(keepAlivePrelude + head(n))); err != nil {
			t.Fatalf("write: %v", err)
		}
		br := bufio.NewReader(c)
		first, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("the prelude was not answered: %v", err)
		}
		_ = first.Body.Close()
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("no response to the %d-byte head behind the prelude: %v", n, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge
	}
	stop = func() {
		dialer.report()
		_ = srv.Close()
	}
	return admitted, stop
}

// retryingDialer waits out other tests' socket churn. Tests such as
// TestServerConcurrentLoad can leave the ephemeral range full of TIME_WAIT
// sockets, so a dial fails with nothing wrong here. Skipping would silently
// drop the only end-to-end measurement, so it retries for a whole TIME_WAIT
// generation (60 s on Linux) and then fails. Retries are logged.
type retryingDialer struct {
	t    testing.TB
	addr string
	// need is the number of connections the caller will ask for, used only in
	// the failure message.
	need    int
	retries int
	waited  time.Duration
}

// dial returns a connection, or fails the test after a whole TIME_WAIT
// generation.
func (d *retryingDialer) dial() net.Conn {
	d.t.Helper()
	// One TIME_WAIT generation plus a little, and still within `go test`'s own
	// timeout.
	const budget = 75 * time.Second
	start := time.Now()
	deadline := start.Add(budget)
	delay := time.Millisecond
	for attempt := 1; ; attempt++ {
		c, err := net.Dial("tcp", d.addr)
		if err == nil {
			if attempt > 1 {
				d.retries++
				d.waited += time.Since(start)
			}
			return c
		}
		if time.Now().After(deadline) {
			d.t.Fatalf("no connection to %s after %d attempts over %v: %v\n"+
				"this is the end-to-end measurement of what a parked lookup costs, and it needs its "+
				"connections: the failure is reported rather than skipped because a skip here is "+
				"indistinguishable from a run that measured everything. An ephemeral range exhausted by a "+
				"sibling test's TIME_WAIT sockets recycles inside %v and is already waited out, so this is "+
				"a file-descriptor limit, a listener that is not there, or a range far smaller than the "+
				"%d connections this caller opens",
				d.addr, attempt, time.Since(start).Round(time.Millisecond), err, budget, d.need)
		}
		time.Sleep(delay)
		if delay < 250*time.Millisecond {
			delay *= 2
		}
	}
}

// report logs what the retries cost, so a slowed run is not read as noise.
func (d *retryingDialer) report() {
	d.t.Helper()
	if d.retries > 0 {
		d.t.Logf("%d dials did not connect first time and %v was spent waiting for the ephemeral range to "+
			"recycle: a neighbour's TIME_WAIT sockets, survived rather than skipped on",
			d.retries, d.waited.Round(time.Millisecond))
	}
}

// hostileShape is a request made expensive to parse: path text before the
// container id, extra query and extra header lines.
type hostileShape struct {
	name string
	// prefix goes before the container id. NormalizeContainerID takes what
	// follows the last colon, so the path can be arbitrarily long while the id
	// still parks.
	prefix string
	query  string
	block  string
	source string
}

func (s hostileShape) target(id string) string {
	return "/v1/containers/" + s.prefix + id + "?wait=600s" + s.query
}

// keeps is how many of the sender's bytes may stay retained while parked. It is
// computed, because a hand-typed allowance could excuse a regression:
//
// the whole request line, since r.Method is a slice of it that
// http.conn.lastMethod holds for the connection's life; and the validator,
// which releaseParkedHead keeps on purpose. Everything else must cost nothing.
func (s hostileShape) keeps() int {
	line := len("GET " + s.target(strings.Repeat("0", 64)) + " HTTP/1.1")
	return line + len(headerValue(s.block, "If-None-Match"))
}

func headerValue(block, key string) string {
	for line := range strings.SplitSeq(block, "\r\n") {
		if v, ok := strings.CutPrefix(line, key+": "); ok {
			return v
		}
	}
	return ""
}

func hostileShapes(t testing.TB) []hostileShape {
	// The largest admissible head, less the request line and framing every
	// shape carries.
	room := maxAdmittedHead(t) - 300

	return []hostileShape{{
		name:   "widest distinct-key block",
		block:  widestHeaderBlock(room),
		source: "the shape a byte bound alone does not bound: 2903 minimal header lines, 266 KB of retained heap when the head is HELD",
	}, {
		name:   "one key repeated",
		block:  strings.Repeat("x:\r\n", 1024),
		source: "len(r.Header) reports 1. 4 KiB of wire, 137 KB of retained heap when the head is HELD: net/textproto pre-sizes the map from the LINE count",
	}, {
		name:   "trailer list",
		block:  "Transfer-Encoding: chunked\r\nTrailer: " + commaKeyList(room) + "\r\n",
		source: "net/http DELETES Trailer and Transfer-Encoding from r.Header, so a two-line block counts as ZERO and retains 433 KB of heap when the head is HELD",
	}, {
		name:   "trailer lines, one key",
		block:  "Transfer-Encoding: chunked\r\n" + strings.Repeat("Trailer: a\r\n", 1000),
		source: "nothing at all left to price — one trailer key, no header keys — and 36 KB of retained heap when the head is HELD, all of it the map capacity the deleted lines paid for",
	}, {
		name:   "fat single value",
		block:  "X-P: " + strings.Repeat("v", room) + "\r\n",
		source: "one line, all bytes: the shape a LINE count would wave through",
	}, {
		// NormalizeContainerID takes what follows the last colon, so
		// MaxContainerIDLen does not bound the path, and the escape makes
		// url.setPath and ServeMux each keep another copy of it.
		name:   "escaped path, id after the last colon",
		prefix: strings.Repeat("A", room/3*3-64) + "%41:",
		source: "a 16 KiB path with one %-escape, retaining 63 KB of heap — over the whole budget once its stack is counted — before the URI was released",
	}, {
		name:   "plain path, id after the last colon",
		prefix: strings.Repeat("A", room-64) + ":",
		source: "the same without the escape: one copy of the line, which the connection pins in lastMethod and no handler can release",
	}, {
		name:   "escaped query",
		query:  "&" + strings.Repeat("%41", (room-64)/3),
		source: "the query half of the same trick, kept in full until the URI was released, since net/http and any logging middleware read the URL",
	}, {
		name:   "half path, half validator",
		prefix: strings.Repeat("A", room/2) + ":",
		block:  "If-None-Match: " + strings.Repeat("e", room/2-100) + "\r\n",
		source: "the two surviving terms at once: they share one wire bound, so spending it twice is not possible",
	}, {
		name:   "fat validator",
		block:  "If-None-Match: " + strings.Repeat("e", room) + "\r\n",
		source: "kept on purpose: dropping it would turn every agent's 304 into a full document",
	}}
}

// parkAndMeasure parks n lookups of the given shape on n open connections and
// returns the heap bytes each retains.
//
// Each arrives pipelined behind keepAlivePrelude, the only way the server
// admits a head of maxAdmittedHead. It measures heap after a GC, not RSS, which
// also moves with the allocator's slack and the scavenger.
//
// It releases everything and waits for the goroutines to exit before returning.
// Goroutines still unwinding would free memory inside the next round's window
// and lower its reading.
func parkAndMeasure(t *testing.T, n int, shape hostileShape) (perWaiter int) {
	t.Helper()

	st := store.New(time.Minute, store.WithMaxWaiters(n+10))
	// Far longer than the test, so nothing unparks during the measurement.
	api := newAPI(st, 10*time.Minute)
	srv := api.HTTPServer(":0")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()

	conns := make([]net.Conn, 0, n)
	// Taken after the Serve goroutine exists, so the join below can use <=.
	quiescent := runtime.NumGoroutine()
	defer func() {
		// Drain before closing: a request with an unread body has no background
		// read to notice the close, so its handler would stay parked for the
		// whole wait.
		api.Drain()
		for _, c := range conns {
			_ = c.Close()
		}
		_ = srv.Close()
		deadline := time.Now().Add(30 * time.Second)
		for st.BlockedLookups() > 0 || runtime.NumGoroutine() > quiescent {
			if time.Now().After(deadline) {
				// Errorf, not Fatalf: this is deferred, possibly after a failed
				// assertion.
				t.Errorf("this measurement did not give its goroutines back: %d lookups still parked, %d "+
					"goroutines against %d before it ran — the next measurement's baseline would be taken "+
					"while these unwind, which is the noise this harness exists to keep out",
					st.BlockedLookups(), runtime.NumGoroutine(), quiescent)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	dialer := &retryingDialer{t: t, addr: ln.Addr().String(), need: n}
	defer dialer.report()

	baseHeap := retainedHeap()
	for i := range n {
		c := dialer.dial()
		// Close with an RST: with a FIN, the hundreds of connections per round
		// would fill the ephemeral port range with TIME_WAIT sockets and fail
		// other tests' dials.
		if tcp, ok := c.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		conns = append(conns, c)
		// The store parks per id, and an over-length id would not block.
		req := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: h\r\n%s\r\n",
			shape.target(fmt.Sprintf("%064x", i)), shape.block)
		if limit := maxAdmittedHead(t); len(req) > limit {
			t.Fatalf("this shape's head is %d bytes, over the %d this server admits behind a %d-byte "+
				"prelude: it would be answered with a 431 and never park, so the measurement would be "+
				"of nothing", len(req), limit, len(keepAlivePrelude))
		}
		// One write, so part of the second head is already in the connection's
		// bufio reader, uncharged against the read limit.
		if _, err := c.Write([]byte(keepAlivePrelude + req)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	// All must be parked before the snapshot, or the delta is divided by the
	// wrong count.
	//
	// A 431 for the whole shape is not a failure: a refused head costs nothing.
	// Go 1.27 charges each header field and refuses some many-line shapes,
	// which are then skipped by name. The probe runs early, so a refused shape
	// does not wait out the deadline, and keeps the bytes it reads, so one that
	// ran too soon loses nothing.
	var answered []byte
	firstConnSays := func() string {
		// The prelude's 200 comes first; anything after it means the lookup was
		// answered.
		_ = conns[0].SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		more, _ := io.ReadAll(conns[0]) // to EOF (a refusal closes) or the deadline
		answered = append(answered, more...)
		br := bufio.NewReader(bytes.NewReader(answered))
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			return ""
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		rest, _ := io.ReadAll(br)
		return string(rest[:min(len(rest), 256)])
	}
	deadline := time.Now().Add(30 * time.Second)
	probeAt := time.Now().Add(100 * time.Millisecond)
	probed := ""
	for st.BlockedLookups() < n {
		now := time.Now()
		if probed == "" && st.BlockedLookups() == 0 && now.After(probeAt) {
			if probed = firstConnSays(); strings.HasPrefix(probed, "HTTP/1.1 431 ") {
				t.Skipf("this net/http refuses the shape outright (431 before any handler runs), so it cannot "+
					"cost a parked lookup anything and there is nothing to measure; the first connection says %q",
					probed)
			}
		}
		if now.After(deadline) {
			if probed == "" {
				probed = firstConnSays()
			}
			t.Fatalf("only %d of %d requests parked; after the prelude's response the first connection "+
				"says %q", st.BlockedLookups(), n, probed)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// parkedStackAllowance pays for parkedStackGoroutines per waiter, so count
	// them at the snapshot.
	if got, want := runtime.NumGoroutine()-quiescent, parkedStackGoroutines*n+goroutineSlack; got > want {
		t.Fatalf("%d parked lookups are holding %d goroutines over the %d this process had before they were "+
			"dialled, which is %.2f each against the %d parkedStackAllowance is sized for: the stack half of "+
			"the cost is the half this test ALLOWS FOR instead of measuring (retainedHeap says why), so an "+
			"extra goroutine per waiter adds ~8 KiB to a parked lookup and moves none of the numbers below",
			n, got, quiescent, float64(got)/float64(n), parkedStackGoroutines)
	}

	perWaiter = int((retainedHeap() - baseHeap) / int64(n))

	// The only lower bound here: every other assertion passes if the
	// measurement collapses toward zero, and the BlockedLookups gate only
	// proves that the requests parked.
	//
	// Every connection holds a 4096-byte bufio.Reader and a 4096-byte
	// bufio.Writer while its handler is parked, so 8 KiB cannot be argued down.
	// Honest readings start at ~13.7 KB.
	if perWaiter < plausibleParkedHeap {
		t.Fatalf("%d parked lookups retained %d B each, under the %d B a parked connection cannot help "+
			"holding (two 4 KiB bufio buffers): every other assertion in this file is an upper bound, so a "+
			"figure this small is not a cost that improved, it is a measurement that stopped measuring — "+
			"and it would pass every budget check below",
			n, perWaiter, plausibleParkedHeap)
	}
	return perWaiter
}

// plausibleParkedHeap is the floor a measurement must clear; parkAndMeasure
// derives it.
const plausibleParkedHeap = 8 << 10

// retainedWhileParked parks n copies of head in the real handler and returns
// the heap bytes each retains and the head's validator. ok is false when the
// request does not park.
//
// No listener, which isolates what the sender controls. The mux is required:
// r.matches, one of the copies of the path, exists only for a routed request.
func retainedWhileParked(t measureT, head string, n int) (perRequest int, validator string, ok bool) {
	t.Helper()
	st := store.New(time.Minute, store.WithMaxWaiters(n*measureAttempts+8))
	// Every attempt parks another batch, and the pilot holds one slot.
	h := newAPI(st, 10*time.Minute).Handler()

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	quiescent := runtime.NumGoroutine()
	// Cancel and wait for the goroutines to exit. wg.Wait returns before they
	// do, and until then their stacks keep this case's requests reachable, to
	// be freed inside the next case's window and lower its reading.
	//
	// Best effort: a fuzz target must not fail on a slow scheduler. The
	// repeated readings below are what guarantee the result.
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		deadline := time.Now().Add(10 * time.Second)
		for runtime.NumGoroutine() > quiescent && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	})

	parse := func() *http.Request {
		r, err := http.ReadRequest(bufio.NewReader(strings.NewReader(head)))
		if err != nil {
			return nil
		}
		// The body wraps this function's own bufio reader, which is the
		// harness's memory, not the request's.
		r.Body = http.NoBody
		return r.WithContext(ctx)
	}
	serve := func(r *http.Request) (done chan struct{}) {
		done = make(chan struct{})
		wg.Go(func() {
			defer close(done)
			h.ServeHTTP(&discardWriter{}, r)
		})
		return done
	}
	parked := func(want int) bool {
		deadline := time.Now().Add(10 * time.Second)
		for st.BlockedLookups() < want {
			if time.Now().After(deadline) {
				return false
			}
			time.Sleep(time.Millisecond)
		}
		return true
	}

	// One pilot request through the real handler decides whether this head
	// parks. It waits for one of the two outcomes, never a timeout: most fuzz
	// inputs do not park, and a worker that waits a second per skip is declared
	// hung.
	pilot := parse()
	if pilot == nil {
		return 0, "", false
	}
	validator = pilot.Header.Get("If-None-Match")
	answered := serve(pilot)
	spin := time.Now().Add(30 * time.Second)
	for st.BlockedLookups() == 0 {
		select {
		case <-answered:
			return 0, "", false // answered instead of parking
		default:
		}
		if time.Now().After(spin) {
			t.Fatal("the pilot request neither parked nor returned: a container lookup has exactly " +
				"two outcomes here, so a third one is a handler that can hold a connection with nothing " +
				"bounding it")
		}
		runtime.Gosched()
	}

	// Each attempt parks another batch over a fresh baseline, and the floor
	// fails only if every attempt reads low. A one-off heap release does not
	// repeat; a broken measurement does. Only the floor is retried, never the
	// ceiling: that is the property under test.
	parkedSoFar := 1 // the pilot
	readings := make([]int, 0, measureAttempts)
	for range measureAttempts {
		baseHeap := retainedHeap()
		if heapChurn != nil {
			heapChurn()
		}
		for range n {
			r := parse()
			if r == nil {
				return 0, "", false
			}
			_ = serve(r)
		}
		parkedSoFar += n
		if !parked(parkedSoFar) {
			t.Fatalf("only %d of %d requests parked after the pilot did", st.BlockedLookups()-1, parkedSoFar-1)
		}
		// Do not clamp a negative delta to zero: every other assertion is an
		// upper bound, so zero would pass them all.
		perRequest = int((retainedHeap() - baseHeap) / int64(n))
		readings = append(readings, perRequest)
		if perRequest >= plausibleRequestHeap {
			return perRequest, validator, true
		}
	}
	t.Fatalf("%d parked requests retained %v B each over %d independent attempts, every one of them under "+
		"the %d B a parked request cannot help holding (its Request, URL, context and response writer): a "+
		"single low reading is noise — some other part of the process freeing memory inside the window — but "+
		"a low reading that REPEATS is a measurement that stopped measuring, and it would pass the upper "+
		"bound above",
		n, readings, measureAttempts, plausibleRequestHeap)
	return 0, "", false
}

// measureAttempts is how many readings the floor gets. The noise is a one-off,
// and each attempt costs another n parked requests.
const measureAttempts = 3

// heapChurn, when set, runs just after a measurement takes its baseline. Tests
// use it to release heap inside the window.
var heapChurn func()

// plausibleRequestHeap is the floor for a measurement without a listener, where
// the connection buffers do not apply. A parked request measures 1.2-2.3 KB, so
// 512 is clear of any real reading.
const plausibleRequestHeap = 512

type discardWriter struct{ h http.Header }

func (w *discardWriter) Header() http.Header {
	if w.h == nil {
		w.h = http.Header{}
	}
	return w.h
}
func (w *discardWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *discardWriter) WriteHeader(int)             {}

// retainedHeap returns heap-in-use once two readings agree: how many GC cycles
// that takes is the runtime's business.
//
// Stacks are excluded because StackInuse counts spans and the runtime pools
// freed stacks, so new goroutines may not show in it. They are charged at
// parkedStackAllowance instead, and parkAndMeasure checks their number.
func retainedHeap() int64 {
	var ms runtime.MemStats
	var prev int64
	for i := range 8 {
		runtime.GC()
		runtime.ReadMemStats(&ms)
		h := int64(ms.HeapAlloc)
		if i > 0 && h == prev {
			return h
		}
		prev = h
	}
	return prev
}

// widestHeaderBlock fits the most distinct minimal header lines into budget
// bytes. Keys are lowercase, because net/textproto canonicalises case.
func widestHeaderBlock(budget int) string {
	var sb strings.Builder
	eachKey(budget, 3, func(key string) bool {
		if sb.Len()+len(key)+3 > budget {
			return false
		}
		sb.WriteString(key)
		sb.WriteString(":\r\n")
		return true
	})
	return sb.String()
}

// commaKeyList is one header line of distinct keys, which net/http expands into
// a map entry each.
func commaKeyList(budget int) string {
	var sb strings.Builder
	eachKey(budget, 3, func(key string) bool {
		if sb.Len()+len(key)+1 > budget {
			return false
		}
		if sb.Len() > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(key)
		return true
	})
	return sb.String()
}

func eachKey(budget, maxWidth int, fn func(string) bool) {
	const alpha = "abcdefghijklmnopqrstuvwxyz0123456789"
	key := make([]byte, 0, maxWidth)
	for width := 1; width <= maxWidth; width++ {
		n := 1
		for range width {
			n *= len(alpha)
		}
		for i := range n {
			key = key[:0]
			for d, v := 0, i; d < width; d, v = d+1, v/len(alpha) {
				key = append(key, alpha[v%len(alpha)])
			}
			if !fn(string(key)) {
				return
			}
		}
	}
}
