// SPDX-License-Identifier: MIT

package servicegraph

import (
	"maps"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// The store takes `now` as an argument, so every expiry is driven from this clock.
var t0 = time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

func traceID(n byte) pcommon.TraceID {
	var id pcommon.TraceID
	id[15] = n
	return id
}

func spanID(n byte) pcommon.SpanID {
	var id pcommon.SpanID
	id[7] = n
	return id
}

// newTestStore returns a store with cfg's defaults filled in and a slice
// collecting every emitted edge.
func newTestStore(t *testing.T, cfg Config) (*edgeStore, *[]Edge) {
	t.Helper()
	var got []Edge
	wait, err := cfg.wait()
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	st := newEdgeStore(cfg.withDefaults().MaxItems, wait, func(e Edge, _ time.Time) { got = append(got, cloneEdge(e)) }, nil)
	return st, &got
}

// cloneEdge lets a test sink retain an Edge: the store recycles its dimension
// buffer as soon as Record returns.
func cloneEdge(e Edge) Edge {
	e.Dimensions = append([]EdgeDimension(nil), e.Dimensions...)
	return e
}

// dimsOf ignores order, which TestStoreDimensionOrderIsArrivalIndependent pins.
func dimsOf(e Edge) map[string]string {
	if len(e.Dimensions) == 0 {
		return nil
	}
	m := make(map[string]string, len(e.Dimensions))
	for _, d := range e.Dimensions {
		m[d.Name] = d.Value
	}
	return m
}

func TestStoreKeyIsTraceAndSpan(t *testing.T) {
	k := makeEdgeKey(traceID(7), spanID(9))
	if k[15] != 7 || k[23] != 9 {
		t.Fatalf("key = %v, want trace id in [0:16) and span id in [16:24)", k)
	}
	if k == makeEdgeKey(traceID(7), spanID(8)) {
		t.Fatal("keys differing in the span id collided")
	}
	if k == makeEdgeKey(traceID(6), spanID(9)) {
		t.Fatal("keys differing in the trace id collided")
	}
}

// A server span arriving first is ordinary reordering, and the completed edge must
// be identical either way.
func TestStorePairsInEitherOrder(t *testing.T) {
	client := halfSpan{service: "checkout", seconds: 0.30}
	server := halfSpan{service: "orders", seconds: 0.25}

	for _, tc := range []struct {
		name  string
		first edgeSide
	}{
		{"client first", sideClient},
		{"server first", sideServer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, got := newTestStore(t, Config{})
			k := makeEdgeKey(traceID(1), spanID(1))
			if tc.first == sideClient {
				st.upsert(t0, k, sideClient, client, nil)
				st.upsert(t0, k, sideServer, server, nil)
			} else {
				st.upsert(t0, k, sideServer, server, nil)
				st.upsert(t0, k, sideClient, client, nil)
			}
			if len(*got) != 1 {
				t.Fatalf("edges = %d, want 1", len(*got))
			}
			e := (*got)[0]
			if e.ClientService != "checkout" || e.ServerService != "orders" {
				t.Fatalf("services = %q -> %q", e.ClientService, e.ServerService)
			}
			if !e.HaveClient || !e.HaveServer {
				t.Fatalf("have flags = %v/%v, want both", e.HaveClient, e.HaveServer)
			}
			if e.ClientSeconds != 0.30 || e.ServerSeconds != 0.25 {
				t.Fatalf("durations = %v/%v, want each side's own", e.ClientSeconds, e.ServerSeconds)
			}
			if e.Connection != ConnectionUnknown || e.VirtualNode != "" {
				t.Fatalf("connection = %q, virtual node = %q, want a plain edge", e.Connection, e.VirtualNode)
			}
			// An entry left behind would expire later and emit a second, half-empty
			// edge.
			if st.stats().Items != 0 {
				t.Fatalf("items = %d after completion, want 0", st.stats().Items)
			}
			if st.stats().Completed != 1 {
				t.Fatalf("completed = %d, want 1", st.stats().Completed)
			}
		})
	}
}

// The key is per (trace, span), so two calls in one trace are two edges.
func TestStorePairsIndependentKeys(t *testing.T) {
	st, got := newTestStore(t, Config{})
	k1 := makeEdgeKey(traceID(1), spanID(1))
	k2 := makeEdgeKey(traceID(1), spanID(2))
	st.upsert(t0, k1, sideClient, halfSpan{service: "a"}, nil)
	st.upsert(t0, k2, sideClient, halfSpan{service: "b"}, nil)
	if st.stats().Items != 2 {
		t.Fatalf("items = %d, want 2", st.stats().Items)
	}
	st.upsert(t0, k2, sideServer, halfSpan{service: "b2"}, nil)
	if len(*got) != 1 || (*got)[0].ClientService != "b" || (*got)[0].ServerService != "b2" {
		t.Fatalf("edges = %+v, want only k2 completed", *got)
	}
	if st.stats().Items != 1 {
		t.Fatalf("items = %d, want the k1 half still pending", st.stats().Items)
	}
}

func TestStoreFailedFromEitherSide(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		clientBad, serverBad bool
		want                 bool
	}{
		{"neither", false, false, false},
		{"client errored", true, false, true},
		{"server errored", false, true, true},
		{"both errored", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, got := newTestStore(t, Config{})
			k := makeEdgeKey(traceID(1), spanID(1))
			st.upsert(t0, k, sideClient, halfSpan{service: "a", failed: tc.clientBad}, nil)
			st.upsert(t0, k, sideServer, halfSpan{service: "b", failed: tc.serverBad}, nil)
			if len(*got) != 1 {
				t.Fatalf("edges = %d, want 1", len(*got))
			}
			if (*got)[0].Failed != tc.want {
				t.Fatalf("Failed = %v, want %v", (*got)[0].Failed, tc.want)
			}
		})
	}
}

// A plain server half must not clear its partner's type, and database beats the
// kind-derived messaging_system. Both arrival orders: an answer that depended on it
// would split one edge across two connection_type series.
func TestStoreConnectionTypeSticks(t *testing.T) {
	for _, tc := range []struct {
		name           string
		client, server ConnectionType
		want           ConnectionType
	}{
		{"neither classifies", ConnectionUnknown, ConnectionUnknown, ConnectionUnknown},
		{"client classifies", ConnectionMessagingSystem, ConnectionUnknown, ConnectionMessagingSystem},
		{"server classifies", ConnectionUnknown, ConnectionMessagingSystem, ConnectionMessagingSystem},
		{"both classify", ConnectionDatabase, ConnectionDatabase, ConnectionDatabase},
		// A producer carrying db.* paired with its consumer.
		{"database beats messaging", ConnectionDatabase, ConnectionMessagingSystem, ConnectionDatabase},
		{"database beats unknown", ConnectionDatabase, ConnectionUnknown, ConnectionDatabase},
	} {
		for _, serverFirst := range []bool{false, true} {
			order := "client first"
			if serverFirst {
				order = "server first"
			}
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				st, got := newTestStore(t, Config{})
				k := makeEdgeKey(traceID(1), spanID(1))
				client := func() { st.upsert(t0, k, sideClient, halfSpan{service: "a", connection: tc.client}, nil) }
				server := func() { st.upsert(t0, k, sideServer, halfSpan{service: "b", connection: tc.server}, nil) }
				if serverFirst {
					server()
					client()
				} else {
					client()
					server()
				}
				if (*got)[0].Connection != tc.want {
					t.Fatalf("connection = %q, want %q", (*got)[0].Connection, tc.want)
				}
			})
		}
	}
}

// The names arrive already prefixed, so both sides' copies of one key coexist.
func TestStoreDimensionsMergeFromBothSides(t *testing.T) {
	st, got := newTestStore(t, Config{})
	k := makeEdgeKey(traceID(1), spanID(1))
	st.upsert(t0, k, sideClient, halfSpan{service: "a"}, []EdgeDimension{{"client_http.method", "GET"}})
	st.upsert(t0, k, sideServer, halfSpan{service: "b"}, []EdgeDimension{{"server_http.route", "/orders"}})
	e := (*got)[0]
	want := map[string]string{"client_http.method": "GET", "server_http.route": "/orders"}
	if d := dimsOf(e); !maps.Equal(d, want) {
		t.Fatalf("dimensions = %v, want %v", d, want)
	}
}

// The metric layer keys a series on the dimension sequence, so an arrival-ordered
// one would give an edge two series with identical label sets.
func TestStoreDimensionOrderIsArrivalIndependent(t *testing.T) {
	client := []EdgeDimension{{"client_http.method", "GET"}, {"client_http.route", "/orders"}}
	server := []EdgeDimension{{"server_http.method", "GET"}}

	var orders [][]EdgeDimension
	for _, serverFirst := range []bool{false, true} {
		st, got := newTestStore(t, Config{})
		k := makeEdgeKey(traceID(1), spanID(1))
		if serverFirst {
			st.upsert(t0, k, sideServer, halfSpan{service: "b"}, server)
			st.upsert(t0, k, sideClient, halfSpan{service: "a"}, client)
		} else {
			st.upsert(t0, k, sideClient, halfSpan{service: "a"}, client)
			st.upsert(t0, k, sideServer, halfSpan{service: "b"}, server)
		}
		if len(*got) != 1 {
			t.Fatalf("edges = %d, want 1", len(*got))
		}
		orders = append(orders, (*got)[0].Dimensions)
	}
	if !slices.Equal(orders[0], orders[1]) {
		t.Fatalf("client-first order %v != server-first order %v", orders[0], orders[1])
	}
	// The client half's dimensions in configured order, then the server half's.
	want := []EdgeDimension{{"client_http.method", "GET"}, {"client_http.route", "/orders"}, {"server_http.method", "GET"}}
	if !slices.Equal(orders[0], want) {
		t.Fatalf("order = %v, want %v", orders[0], want)
	}
}

// Appending a repeated half's dimensions would change the sequence, which is the
// series key, and mint a second series with the same labels.
func TestStoreDuplicateHalfReplacesDimensions(t *testing.T) {
	st, got := newTestStore(t, Config{})
	k := makeEdgeKey(traceID(1), spanID(1))
	dims := []EdgeDimension{{"client_http.method", "GET"}, {"client_http.route", "/orders"}}
	st.upsert(t0, k, sideClient, halfSpan{service: "a"}, dims)
	st.upsert(t0, k, sideClient, halfSpan{service: "a"}, dims) // a re-pushed batch
	st.upsert(t0, k, sideServer, halfSpan{service: "b"}, nil)

	e := (*got)[0]
	if !slices.Equal(e.Dimensions, dims) {
		t.Fatalf("dimensions = %v, want %v (the repeat replaced, not appended)", e.Dimensions, dims)
	}
	// A shorter replacement must not leave the dropped strings reachable: they
	// point into an OTLP payload the entry would pin for a whole Wait.
	st2, _ := newTestStore(t, Config{})
	st2.upsert(t0, k, sideClient, halfSpan{service: "a"}, dims)
	st2.upsert(t0, k, sideClient, halfSpan{service: "a"}, dims[:1])
	held := st2.items[k].dims
	if tail := held[:cap(held)][1]; tail != (EdgeDimension{}) {
		t.Fatalf("dropped dimension still referenced: %v", tail)
	}
}

func TestStoreDimensionlessEdgeCarriesNoSlice(t *testing.T) {
	st, got := newTestStore(t, Config{})
	k := makeEdgeKey(traceID(1), spanID(1))
	st.upsert(t0, k, sideClient, halfSpan{service: "a"}, nil)
	st.upsert(t0, k, sideServer, halfSpan{service: "b"}, nil)
	// No dimensions is the default, so the join must not touch its scratch.
	if (*got)[0].Dimensions != nil {
		t.Fatalf("Dimensions = %v, want nil when no dimensions were carried", (*got)[0].Dimensions)
	}
}

// The Edge borrows the store's buffers, so they may only be cleared after Record
// returns. This sink deliberately does not clone the Edge.
func TestStoreDimensionsAreLiveDuringRecord(t *testing.T) {
	var seen []EdgeDimension
	st := newEdgeStore(Config{}.withDefaults().MaxItems, time.Second, func(e Edge, _ time.Time) {
		seen = append(seen, e.Dimensions...) // copies during the call, as a sink must
	}, nil)
	k := makeEdgeKey(traceID(1), spanID(1))
	st.upsert(t0, k, sideClient, halfSpan{service: "a"}, []EdgeDimension{{"client_http.method", "GET"}})
	st.upsert(t0, k, sideServer, halfSpan{service: "b"}, []EdgeDimension{{"server_http.route", "/orders"}})

	// The promotion path's Edge borrows the entry's own buffer.
	k2 := makeEdgeKey(traceID(2), spanID(2))
	st.upsert(t0, k2, sideClient, halfSpan{service: "a", peer: "db"}, []EdgeDimension{{"client_db.system", "postgresql"}})
	st.expire(t0.Add(time.Second), 10)

	want := []EdgeDimension{{"client_http.method", "GET"}, {"server_http.route", "/orders"}, {"client_db.system", "postgresql"}}
	if !slices.Equal(seen, want) {
		t.Fatalf("sink saw %v, want %v", seen, want)
	}
}

// The join scratch must not keep the payload's strings alive after the sink returns.
func TestStoreJoinScratchIsCleared(t *testing.T) {
	st, _ := newTestStore(t, Config{})
	k := makeEdgeKey(traceID(1), spanID(1))
	st.upsert(t0, k, sideClient, halfSpan{service: "a"}, []EdgeDimension{{"client_http.method", "GET"}})
	st.upsert(t0, k, sideServer, halfSpan{service: "b"}, []EdgeDimension{{"server_http.route", "/orders"}})
	buf := st.dimBuf
	if len(buf) != 0 {
		t.Fatalf("join scratch len = %d, want it emptied after the sink returned", len(buf))
	}
	for i, d := range buf[:cap(buf)] {
		if d != (EdgeDimension{}) {
			t.Fatalf("join scratch still references %v at %d", d, i)
		}
	}
}

func TestStoreExpiryUnpaired(t *testing.T) {
	st, got := newTestStore(t, Config{Wait: "10s"})
	k := makeEdgeKey(traceID(1), spanID(1))
	st.upsert(t0, k, sideClient, halfSpan{service: "checkout"}, nil)

	if n := st.expire(t0.Add(9*time.Second), 10); n != 0 {
		t.Fatalf("expired %d before Wait elapsed", n)
	}
	if st.stats().Items != 1 {
		t.Fatalf("items = %d, want the half still pending", st.stats().Items)
	}
	if n := st.expire(t0.Add(10*time.Second), 10); n != 1 {
		t.Fatalf("expired %d at Wait, want 1", n)
	}
	if len(*got) != 0 {
		t.Fatalf("edges = %+v, want none: nothing named the far side", *got)
	}
	s := st.stats()
	if s.Unpaired != 1 || s.VirtualNode != 0 || s.Items != 0 {
		t.Fatalf("stats = %+v, want one unpaired half retired", s)
	}
}

func TestStoreExpiryPromotesVirtualNode(t *testing.T) {
	for _, tc := range []struct {
		name       string
		side       edgeSide
		conn       ConnectionType
		wantClient string
		wantServer string
		wantVirt   string
		wantConn   ConnectionType
	}{
		{
			name: "client half names the callee", side: sideClient, conn: ConnectionUnknown,
			wantClient: "checkout", wantServer: "payments-api", wantVirt: virtualNodeServer,
			wantConn: ConnectionVirtualNode,
		},
		{
			// The observed half is the server; the peer names the missing caller.
			name: "server half names the caller", side: sideServer, conn: ConnectionUnknown,
			wantClient: "checkout", wantServer: "payments-api", wantVirt: virtualNodeClient,
			wantConn: ConnectionVirtualNode,
		},
		{
			// A database edge is virtual by nature, since the datastore emits no
			// span, so promotion keeps the classification the span carried. Tempo
			// overwrites it.
			name: "database classification survives promotion", side: sideClient, conn: ConnectionDatabase,
			wantClient: "checkout", wantServer: "payments-api", wantVirt: virtualNodeServer,
			wantConn: ConnectionDatabase,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, got := newTestStore(t, Config{Wait: "1s"})
			k := makeEdgeKey(traceID(1), spanID(1))
			svc := "checkout"
			if tc.side == sideServer {
				svc = "payments-api"
			}
			peer := "payments-api" // the callee the client half never heard from
			if tc.side == sideServer {
				peer = "checkout" // the caller the server half never heard from
			}
			st.upsert(t0, k, tc.side, halfSpan{service: svc, seconds: 0.5, peer: peer, connection: tc.conn}, nil)
			st.expire(t0.Add(time.Second), 10)

			if len(*got) != 1 {
				t.Fatalf("edges = %d, want the promoted one", len(*got))
			}
			e := (*got)[0]
			if e.ClientService != tc.wantClient || e.ServerService != tc.wantServer {
				t.Fatalf("services = %q -> %q, want %q -> %q", e.ClientService, e.ServerService, tc.wantClient, tc.wantServer)
			}
			if e.VirtualNode != tc.wantVirt {
				t.Fatalf("VirtualNode = %q, want %q", e.VirtualNode, tc.wantVirt)
			}
			if e.Connection != tc.wantConn {
				t.Fatalf("Connection = %q, want %q", e.Connection, tc.wantConn)
			}
			// The synthesized node measured nothing, and a zero observation would
			// drag its histogram down.
			if tc.side == sideClient && (!e.HaveClient || e.HaveServer) {
				t.Fatalf("have flags = %v/%v, want client only", e.HaveClient, e.HaveServer)
			}
			if tc.side == sideServer && (e.HaveClient || !e.HaveServer) {
				t.Fatalf("have flags = %v/%v, want server only", e.HaveClient, e.HaveServer)
			}
			if s := st.stats(); s.VirtualNode != 1 || s.Unpaired != 0 {
				t.Fatalf("stats = %+v, want one promotion", s)
			}
		})
	}
}

func TestStoreExpiresInInsertionOrder(t *testing.T) {
	st, got := newTestStore(t, Config{Wait: "10s"})
	for i := byte(1); i <= 3; i++ {
		st.upsert(t0.Add(time.Duration(i)*time.Second), makeEdgeKey(traceID(1), spanID(i)),
			sideClient, halfSpan{service: "a", peer: string(rune('a' + i - 1))}, nil)
	}
	if n := st.expire(t0.Add(11*time.Second), 10); n != 1 {
		t.Fatalf("expired %d, want 1", n)
	}
	if len(*got) != 1 || (*got)[0].ServerService != "a" {
		t.Fatalf("edges = %+v, want the oldest half first", *got)
	}
	if n := st.expire(t0.Add(13*time.Second), 10); n != 2 {
		t.Fatalf("expired %d, want the remaining 2", n)
	}
}

func TestStoreExpireIsBounded(t *testing.T) {
	st, got := newTestStore(t, Config{Wait: "1s", MaxItems: 1000})
	for i := range 100 {
		st.upsert(t0, makeEdgeKey(traceID(byte(i/10)), spanID(byte(i%10))), sideClient, halfSpan{service: "a"}, nil)
	}
	if st.stats().Items != 100 {
		t.Fatalf("items = %d, want 100", st.stats().Items)
	}
	now := t0.Add(time.Second)
	if n := st.expire(now, 30); n != 30 {
		t.Fatalf("expired %d with a budget of 30", n)
	}
	if got := st.stats().Items; got != 70 {
		t.Fatalf("items = %d after a bounded sweep, want 70", got)
	}
	if n := st.expire(now, 1000); n != 70 {
		t.Fatalf("expired %d, want the remaining 70", n)
	}
	if len(*got) != 0 {
		t.Fatalf("edges = %d, want none (no peer attributes)", len(*got))
	}
}

// At MaxItems an existing half must still be able to complete, or a full store
// becomes permanent loss rather than back-pressure.
func TestStoreMaxItemsRefusesNewKeysOnly(t *testing.T) {
	st, got := newTestStore(t, Config{MaxItems: 2})
	k1 := makeEdgeKey(traceID(1), spanID(1))
	k2 := makeEdgeKey(traceID(1), spanID(2))
	k3 := makeEdgeKey(traceID(1), spanID(3))
	st.upsert(t0, k1, sideClient, halfSpan{service: "a"}, nil)
	st.upsert(t0, k2, sideClient, halfSpan{service: "b"}, nil)

	st.upsert(t0, k3, sideClient, halfSpan{service: "c"}, nil)
	if s := st.stats(); s.Dropped != 1 || s.Items != 2 {
		t.Fatalf("stats = %+v, want the third refused and counted", s)
	}
	if _, ok := st.items[k1]; !ok {
		t.Fatal("k1 was evicted to make room; a half about to complete must never be sacrificed")
	}
	st.upsert(t0, k1, sideServer, halfSpan{service: "a2"}, nil)
	if len(*got) != 1 || (*got)[0].ServerService != "a2" {
		t.Fatalf("edges = %+v, want k1 to complete while at the cap", *got)
	}
	st.upsert(t0, k3, sideClient, halfSpan{service: "c"}, nil)
	if s := st.stats(); s.Dropped != 1 || s.Items != 2 {
		t.Fatalf("stats = %+v, want k3 admitted after k1 retired", s)
	}
}

// A field leaked through a recycled entry would attribute one request's service or
// dimensions to the next.
func TestStoreRecyclesEntries(t *testing.T) {
	st, got := newTestStore(t, Config{})
	k1 := makeEdgeKey(traceID(1), spanID(1))
	k2 := makeEdgeKey(traceID(1), spanID(2))

	st.upsert(t0, k1, sideClient, halfSpan{service: "a", failed: true, peer: "p",
		connection: ConnectionDatabase}, []EdgeDimension{{"client_x", "1"}})
	first := st.items[k1]
	st.upsert(t0, k1, sideServer, halfSpan{service: "b"}, nil)
	if st.free != first {
		t.Fatal("completed entry was not recycled")
	}
	// Nor may it pin the strings it carried: they point into an OTLP payload.
	if cap(first.dims) > 0 && first.dims[:1][0] != (EdgeDimension{}) {
		t.Fatalf("recycled entry still references %v", first.dims[:1][0])
	}

	st.upsert(t0, k2, sideClient, halfSpan{service: "c"}, nil)
	if st.items[k2] != first {
		t.Fatal("free entry was not reused for the next insert")
	}
	st.upsert(t0, k2, sideServer, halfSpan{service: "d"}, nil)
	e := (*got)[1]
	if e.ClientService != "c" || e.ServerService != "d" || e.Failed || e.Connection != ConnectionUnknown || e.Dimensions != nil {
		t.Fatalf("recycled entry leaked state into %+v", e)
	}
}

// These counters are how an operator learns the graph is incomplete and which
// bound caused it.
func TestStoreCountersReachObs(t *testing.T) {
	fullBefore := obs.ServiceGraphStoreFull.Value()
	expiredBefore := obs.ServiceGraphExpired.Value()

	st, _ := newTestStore(t, Config{Wait: "1s", MaxItems: 1})
	st.upsert(t0, makeEdgeKey(traceID(1), spanID(1)), sideClient, halfSpan{service: "a"}, nil)
	st.upsert(t0, makeEdgeKey(traceID(1), spanID(2)), sideClient, halfSpan{service: "b"}, nil)
	if got := obs.ServiceGraphStoreFull.Value() - fullBefore; got != 1 {
		t.Fatalf("store-full counter moved by %v, want 1", got)
	}

	// Both kinds of expiry count: promoted and not.
	st.expire(t0.Add(time.Second), 10)
	st.upsert(t0.Add(time.Second), makeEdgeKey(traceID(1), spanID(3)), sideClient,
		halfSpan{service: "c", peer: "stripe-api"}, nil)
	st.expire(t0.Add(2*time.Second), 10)
	if got := obs.ServiceGraphExpired.Value() - expiredBefore; got != 2 {
		t.Fatalf("expired counter moved by %v, want 2", got)
	}
	if s := st.stats(); s.Unpaired != 1 || s.VirtualNode != 1 {
		t.Fatalf("stats = %+v, want one of each shape", s)
	}
}

func TestStoreCountsUnkeyable(t *testing.T) {
	st, _ := newTestStore(t, Config{})
	st.countUnkeyable()
	if st.stats().Unkeyable != 1 {
		t.Fatalf("stats = %+v, want one unkeyable span", st.stats())
	}
}
