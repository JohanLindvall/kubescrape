// SPDX-License-Identifier: MIT

package servicegraph

import (
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// The pairing store holds half-edges: one side of a request waiting for the other.
// The model is Tempo's: one Wait per half, complete on the second arrival, expire
// or promote after that. Keys, expiry order and entry reuse are shaped so that a
// steady stream of paired requests allocates nothing.
//
// Every method takes the store's own mutex. The sink is called with that mutex
// held, so it must never call back into the processor.

// edgeKey is the trace id plus the client's span id, which the server span carries
// as its parent. A fixed-size array, because Tempo's hex string key would allocate
// per span.
type edgeKey [24]byte

func makeEdgeKey(tid pcommon.TraceID, sid pcommon.SpanID) edgeKey {
	var k edgeKey
	copy(k[:len(tid)], tid[:])
	copy(k[len(tid):], sid[:])
	return k
}

// edgeSide names which half of a request a span is. A producer counts as a client
// and a consumer as a server.
type edgeSide uint8

const (
	sideClient edgeSide = iota
	sideServer
)

// Virtual-node marker values: the side that was synthesized, not the one observed.
const (
	virtualNodeServer = "server"
	virtualNodeClient = "client"
)

// halfSpan is one side of a request, passed by value. The dimensions must stay a
// separate parameter of upsert: escape analysis judges a parameter as a whole, and
// the strings here escape, which would put the caller's scratch on the heap.
type halfSpan struct {
	service string
	seconds float64
	failed  bool
	// connection is the classification this side implies; merge decides between
	// two.
	connection ConnectionType
	// peer names the far side, for when this half expires unpaired. It arrives
	// uncut; insert cuts it only when the entry keeps this half.
	peer string
	// For exemplars; spanID is this half's own.
	traceID pcommon.TraceID
	spanID  pcommon.SpanID
}

// pendingEdge is a half-edge awaiting its partner. Either side may arrive first.
type pendingEdge struct {
	key                          edgeKey
	clientService, serverService string
	clientSeconds, serverSeconds float64
	haveClient, haveServer       bool
	failed                       bool
	connection                   ConnectionType
	peer                         string
	traceID                      pcommon.TraceID
	clientSpanID, serverSpanID   pcommon.SpanID
	// dims holds the dimensions of the one side recorded so far. The completing
	// side's are joined onto the outgoing Edge (joinDims), never stored.
	dims []EdgeDimension
	// expiresAt is stamped at insert and must not be refreshed: equal waits make
	// insertion order expiry order. Batches read the clock outside the mutex, so
	// two entries can be out of order by microseconds; an already due entry then
	// waits for the next pass.
	expiresAt time.Time
	// prev/next thread the expiry FIFO while the entry is live, and the free list
	// once it is retired.
	prev, next *pendingEdge
}

// Stats are the pairing store's counters, snapshotted under its mutex.
// cmd/kubescrape-agent publishes Items, Completed, VirtualNode and Unkeyable.
// Dropped and Unpaired mirror process-wide counters the store bumps itself, so a
// test can assert one store's behaviour.
type Stats struct {
	// Items is the number of half-edges currently awaiting a partner.
	Items int
	// Completed counts edges whose two halves both arrived within Wait.
	Completed uint64
	// VirtualNode counts half-edges that expired unpaired but were promoted by a
	// peer attribute.
	VirtualNode uint64
	// Unpaired counts half-edges that expired with nothing to promote them.
	Unpaired uint64
	// Dropped counts spans refused because the store was at MaxItems (they are
	// still forwarded; only their pairing is lost).
	Dropped uint64
	// Unkeyable counts spans with no trace id, and client/producer spans with no
	// span id of their own.
	Unkeyable uint64
}

type edgeStore struct {
	wait     time.Duration
	maxItems int
	// onEdge receives each finished edge with the pairing pass's clock.
	onEdge func(Edge, time.Time)

	mu         sync.Mutex
	items      map[edgeKey]*pendingEdge
	head, tail *pendingEdge // expiry FIFO, oldest first
	free       *pendingEdge // retired entries, reused by newEntry
	counts     Stats
	// dimBuf is the scratch joinDims fills, guarded by mu like the sink call that
	// reads it.
	dimBuf []EdgeDimension

	// Throttled: once the cap binds, every span is refused.
	log      *slog.Logger
	fullWarn logdedupe.Throttle
}

// storeFullWarnEvery re-warns while the pairing store is refusing spans.
const storeFullWarnEvery = time.Minute

// newEdgeStore builds the store from the already defaulted bounds.
func newEdgeStore(maxItems int, wait time.Duration, onEdge func(Edge, time.Time), log *slog.Logger) *edgeStore {
	if log == nil {
		log = slog.Default()
	}
	return &edgeStore{
		log:      log,
		wait:     wait,
		maxItems: maxItems,
		onEdge:   onEdge,
		items:    make(map[edgeKey]*pendingEdge),
	}
}

// upsert records one half of a request under k, handing the edge to onEdge when it
// completes. Its own counters are bumped outside the pairing mutex, because a
// counter takes the metric store's lock and would stall every concurrent Consume.
// The sink does run under it, so cumagg's cap refusal is counted there.
func (s *edgeStore) upsert(now time.Time, k edgeKey, side edgeSide, h halfSpan, dims []EdgeDimension) {
	if s.insert(now, k, side, h, dims) {
		obs.ServiceGraphStoreFull.Inc()
		if s.fullWarn.Allow(storeFullWarnEvery) {
			s.log.Warn("the service-graph pairing store is full, so spans are refused and their requests will be missing from the graph entirely; raise serviceGraph.maxItems or shorten serviceGraph.wait",
				"maxItems", s.maxItems, "wait", s.wait)
		}
	}
}

// insert is upsert under the mutex; it reports whether the span was refused
// because the store is full.
func (s *edgeStore) insert(now time.Time, k edgeKey, side edgeSide, h halfSpan, dims []EdgeDimension) (refused bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.items[k]
	if !ok {
		// Refuse the insert rather than evict a live half, whose partner may be one
		// span away: that would trade a counted loss for an uncounted one.
		if len(s.items) >= s.maxItems {
			s.counts.Dropped++
			return true
		}
		e = s.newEntry()
		e.key = k
		e.expiresAt = now.Add(s.wait)
		s.items[k] = e
		s.pushBack(e)
	}
	e.merge(side, h)
	if e.haveClient && e.haveServer {
		edge := e.edge(s.joinDims(side, e.dims, dims))
		s.counts.Completed++
		// The sink must run before retirement: the Edge's Dimensions alias buffers
		// that retirement clears and hands to the next request.
		s.onEdge(edge, now)
		s.dimBuf = clearDims(s.dimBuf)
		s.retire(e)
	} else {
		// Held for up to a Wait, so cut with a copy here (cumagg.Retain), or it
		// would pin the sender's string. The completing half is never cut: that
		// would allocate per span for values dropped at once.
		e.peer = cumagg.Retain(e.peer)
		e.setDims(dims)
	}
	return false
}

// expire retires at most budget half-edges whose Wait has elapsed, and returns how
// many. A promoted one reaches the sink as a virtual-node edge. The budget bounds
// the hold of the mutex every concurrent Consume needs. The list is in expiry
// order, so nothing due costs one comparison.
func (s *edgeStore) expire(now time.Time, budget int) int {
	n := s.sweep(now, budget)
	if n > 0 {
		// Promoted halves count too: their partner never arrived either.
		obs.ServiceGraphExpired.Add(float64(n))
	}
	return n
}

// expireInPasses spends up to total retirements in passes of at most
// expirePerHold, releasing the pairing mutex between them. It must stop at the
// first short pass (nothing more is due), or every Consume would take the mutex up
// to 16 times for nothing.
func (s *edgeStore) expireInPasses(now time.Time, total int) {
	for total > 0 {
		n := min(total, expirePerHold)
		if s.expire(now, n) < n {
			return
		}
		total -= n
	}
}

// sweep is expire under the mutex.
func (s *edgeStore) sweep(now time.Time, budget int) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for n < budget {
		e := s.head
		if e == nil || now.Before(e.expiresAt) {
			break
		}
		edge, promoted := e.promote()
		if promoted {
			s.counts.VirtualNode++
			// Before retirement, as in insert: Dimensions alias the entry's buffer.
			s.onEdge(edge, now)
		} else {
			s.counts.Unpaired++
		}
		s.retire(e)
		n++
	}
	return n
}

// countUnkeyable counts a span that could not be keyed.
func (s *edgeStore) countUnkeyable() {
	s.mu.Lock()
	s.counts.Unkeyable++
	s.mu.Unlock()
}

func (s *edgeStore) stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.counts
	st.Items = len(s.items)
	return st
}

// merge folds one arriving half into the entry, except its dimensions (see setDims
// and joinDims).
func (e *pendingEdge) merge(side edgeSide, h halfSpan) {
	// Database beats messaging_system beats unknown, whichever half arrived
	// first: a db.* producer and its consumer disagree, and first-wins would split
	// one edge across two connection_type series. A plain half never clears a
	// classification.
	if h.connection == ConnectionDatabase || e.connection == ConnectionUnknown {
		e.connection = h.connection
	}
	e.failed = e.failed || h.failed
	if e.peer == "" {
		e.peer = h.peer
	}
	if e.traceID.IsEmpty() {
		e.traceID = h.traceID
	}
	switch side {
	case sideClient:
		e.clientService, e.clientSeconds, e.haveClient = h.service, h.seconds, true
		e.clientSpanID = h.spanID
	default:
		e.serverService, e.serverSeconds, e.haveServer = h.service, h.seconds, true
		e.serverSpanID = h.spanID
	}
}

// setDims records the dimensions of the one side this entry holds. It must replace,
// not append: the same half can arrive twice (a duplicate push), and repeated
// dimensions would mint a second series with the same label set.
func (e *pendingEdge) setDims(in []EdgeDimension) {
	if len(in) == 0 && len(e.dims) == 0 {
		return
	}
	was := len(e.dims)
	// Copied, never aliased: in is the caller's stack scratch.
	e.dims = append(e.dims[:0], in...)
	for i := range e.dims {
		e.dims[i].Value = cumagg.Retain(e.dims[i].Value)
	}
	if was > len(e.dims) {
		// Or the tail would keep the sender's strings alive for a whole Wait.
		clear(e.dims[len(e.dims):was])
	}
}

// joinDims lays out a completing request's dimensions as the client half's followed
// by the server half's. The order must not depend on which half arrived first: the
// metric layer keys a series on it, and two orders would be two series with the
// same label set.
//
// The result is the store's scratch, valid until the sink returns. arriving must be
// copied: letting the caller's stack scratch reach the sink would heap-allocate it
// per span.
func (s *edgeStore) joinDims(side edgeSide, held, arriving []EdgeDimension) []EdgeDimension {
	if len(held) == 0 && len(arriving) == 0 {
		return nil
	}
	out := s.dimBuf[:0]
	if side == sideClient { // the arriving half is the client's
		out = append(out, arriving...)
		out = append(out, held...)
	} else {
		out = append(out, held...)
		out = append(out, arriving...)
	}
	s.dimBuf = out
	return out
}

// clearDims empties a dimension scratch for reuse. Truncating alone would keep its
// strings, and the OTLP payload they point into, alive.
func clearDims(d []EdgeDimension) []EdgeDimension {
	clear(d)
	return d[:0]
}

// edge materializes the Edge for the sink. It borrows dims; see Edge.Dimensions.
func (e *pendingEdge) edge(dims []EdgeDimension) Edge {
	out := Edge{
		ClientService: e.clientService,
		ServerService: e.serverService,
		Connection:    e.connection,
		ClientSeconds: e.clientSeconds,
		ServerSeconds: e.serverSeconds,
		HaveClient:    e.haveClient,
		HaveServer:    e.haveServer,
		Failed:        e.failed,
		Dimensions:    dims,
		TraceID:       e.traceID,
		ClientSpanID:  e.clientSpanID,
		ServerSpanID:  e.serverSpanID,
	}
	return out
}

// promote turns an expiring half-edge into a virtual-node edge when a peer
// attribute named the side that never arrived.
func (e *pendingEdge) promote() (Edge, bool) {
	// Unlike Tempo, which names a missing caller "user", an unnamed side makes no edge.
	if e.peer == "" || e.haveClient == e.haveServer {
		return Edge{}, false
	}
	out := e.edge(e.dims)
	if e.haveClient {
		out.ServerService = e.peer
		out.VirtualNode = virtualNodeServer
	} else {
		out.ClientService = e.peer
		out.VirtualNode = virtualNodeClient
	}
	// Unlike Tempo, a classification the spans carried survives: every edge to a
	// managed database is virtual, so overwriting would remove database from the
	// graph. The virtual_node label already says the side was synthesized.
	if out.Connection == ConnectionUnknown {
		out.Connection = ConnectionVirtualNode
	}
	return out, true
}

// --- entry lifecycle: intrusive FIFO + free list ---

// newEntry reuses a retired entry when there is one: entries turn over once per
// request. The free list is bounded by the peak live count, so by MaxItems.
func (s *edgeStore) newEntry() *pendingEdge {
	e := s.free
	if e == nil {
		return &pendingEdge{}
	}
	s.free = e.next
	e.next = nil
	return e
}

func (s *edgeStore) pushBack(e *pendingEdge) {
	e.prev, e.next = s.tail, nil
	if s.tail != nil {
		s.tail.next = e
	} else {
		s.head = e
	}
	s.tail = e
}

// retire unlinks the entry, drops it from the index and recycles it.
func (s *edgeStore) retire(e *pendingEdge) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	delete(s.items, e.key)

	// clearDims, or the free list would pin the sender's payloads.
	*e = pendingEdge{dims: clearDims(e.dims)}
	e.next = s.free
	s.free = e
}
