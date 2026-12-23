// SPDX-License-Identifier: MIT

// Package servicegraph derives service-graph edge metrics from ingested trace
// spans: one series per call from a client service to a server service, with both
// sides' latency, the error count and the connection type.
//
// An edge needs both halves of a request, which two pods usually emit on different
// nodes, so it cannot be derived in the per-node DaemonSet. A separate, opt-in
// tier (-service-graph) receives application traces. The shard that receives a
// push enriches it, since only it sees the sender's peer address, and re-shards
// each span by trace id (reshard.go). The shard owning the trace then pairs edges
// here, derives span metrics, samples and exports.
//
// The model is Grafana Tempo's metrics-generator, and the emitted metrics must
// stay wire-compatible with Tempo's: Grafana's Service Graph view queries those
// exact names and labels (metrics.go). ring.go differs from Tempo in how a shard
// gets its tokens.
package servicegraph

import (
	"errors"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/config"
)

// Defaults mirror Tempo's service-graphs processor.
const (
	DefaultWait           = 10 * time.Second
	DefaultMaxItems       = 10_000
	DefaultMaxCardinality = 20_000
	DefaultStaleAfter     = 15 * time.Minute
	defaultBucketStart    = 0.1
	defaultBucketFactor   = 2
	defaultBucketCount    = 8
)

// Config is the `serviceGraph` section of the agent config file. Every bound in it
// has a counter that moves when it binds.
type Config struct {
	// Wait is how long a half-edge waits for its partner (a Go duration; empty =
	// 10s). An expired half with a peer attribute becomes an edge against a virtual
	// node: a client half names its callee (virtual_node="server"), a server half
	// its caller (virtual_node="client"). One without is counted as unpaired.
	//
	// A string because the config decoder cannot parse "10s" into a time.Duration.
	Wait string `json:"wait,omitempty"`
	// MaxItems bounds the pairing store. Over it, spans are refused and counted;
	// they are still forwarded, but their request's edge is lost.
	MaxItems int `json:"maxItems,omitempty"`
	// MaxCardinality bounds the number of distinct edge series. A new edge over
	// the cap is dropped and counted; existing edges keep reporting.
	MaxCardinality int `json:"maxCardinality,omitempty"`
	// StaleAfter evicts an edge series not observed for this long (a Go duration;
	// empty = 15m, "0" disables eviction). Without eviction, one burst of
	// short-lived services would fill the cardinality cap for good.
	StaleAfter string `json:"staleAfter,omitempty"`
	// HistogramBuckets are the latency buckets, in SECONDS, for both the
	// client and server duration histograms. Empty uses Tempo's default.
	HistogramBuckets []float64 `json:"histogramBuckets,omitempty"`
	// Exemplars attaches a trace/span-id exemplar to both duration histograms: one
	// per latency bucket, reset after each delivered export. nil means true. Only a
	// trace the head sampler keeps anchors one (Registry.SetExemplarKeep).
	Exemplars *bool `json:"exemplars,omitempty"`
	// Dimensions are extra span/resource attribute keys lifted onto the edge
	// series, as client_<dim> and server_<dim> depending on the side that carried
	// them.
	Dimensions []string `json:"dimensions,omitempty"`
	// VirtualNodePeerAttributes name the far side of an unpaired half (see Wait),
	// in precedence order. A db.* key never names a caller from a server half: a
	// server span carrying db.* talks to a database. An empty list disables
	// virtual nodes; nil takes DefaultPeerAttributes.
	VirtualNodePeerAttributes []string `json:"virtualNodePeerAttributes,omitempty"`
}

// wait parses Wait. Empty takes the default and an explicit zero is refused. The
// default is also returned with an error, so the constructor can fall back.
func (c Config) wait() (time.Duration, error) {
	d, err := config.Duration("serviceGraph.wait", c.Wait, DefaultWait,
		config.Positive("a zero pairing window would expire every half-edge before its partner arrives"))
	if err != nil {
		return DefaultWait, err
	}
	return d, nil
}

// staleAfter parses StaleAfter: empty means the default, zero disables eviction, a
// negative value is an error.
func (c Config) staleAfter() (time.Duration, error) {
	return cumagg.ParseStaleAfter(staleAfterField, c.StaleAfter, DefaultStaleAfter)
}

// staleAfterField is StaleAfter's config path, for messages.
const staleAfterField = "serviceGraph.staleAfter"

// dimensionsField is Dimensions' config path, for messages.
const dimensionsField = "serviceGraph.dimensions"

// DimensionWarnings is one sentence per configured dimension NewProcessor will drop
// (an empty entry, a repeat). configWarnings in cmd/kubescrape-agent emits these;
// NewProcessor logs drops only at Debug, or a start would print each twice.
func (c *Config) DimensionWarnings() []string {
	if c == nil {
		return nil
	}
	return noBuiltins.DimensionWarnings(dimensionsField, c.Dimensions)
}

// noBuiltins has no reserved names: the client_/server_ prefix rules out a
// collision with the built-in labels.
var noBuiltins cumagg.Builtins

// Validate checks the section without acquiring anything, so -check-config can run
// it.
func (c *Config) Validate() error {
	if c == nil {
		return nil
	}
	if _, err := c.wait(); err != nil {
		return err
	}
	if _, err := c.staleAfter(); err != nil {
		return err
	}
	if c.MaxItems < 0 || c.MaxCardinality < 0 {
		return errors.New("maxItems and maxCardinality must not be negative")
	}
	return cumagg.ValidateBuckets("histogramBuckets", c.HistogramBuckets)
}

// withDefaults fills in Tempo's defaults, except for the durations: wait() and
// staleAfter() own those, and "0" must not gain a second meaning here.
func (c Config) withDefaults() Config {
	if c.MaxItems == 0 {
		c.MaxItems = DefaultMaxItems
	}
	if c.MaxCardinality == 0 {
		c.MaxCardinality = DefaultMaxCardinality
	}
	if len(c.HistogramBuckets) == 0 {
		c.HistogramBuckets = defaultBuckets()
	}
	if c.VirtualNodePeerAttributes == nil {
		c.VirtualNodePeerAttributes = DefaultPeerAttributes()
	}
	return c
}

// defaultBuckets is Tempo's prometheus.ExponentialBuckets(0.1, 2, 8), in
// seconds: 0.1 0.2 0.4 0.8 1.6 3.2 6.4 12.8.
func defaultBuckets() []float64 {
	out := make([]float64, defaultBucketCount)
	v := defaultBucketStart
	for i := range out {
		out[i] = v
		v *= defaultBucketFactor
	}
	return out
}

// DefaultPeerAttributes is Tempo's default list, in precedence order. It decides
// the virtual node's name, and so the `server` label dashboards select on; do not
// widen it to match databaseAttrs, which only classifies connection_type.
//
// All three keys are deprecated in current semconv, so a client using only the new
// ones gets no virtual node until the operator extends
// serviceGraph.virtualNodePeerAttributes:
//
//	[peer.service, service.peer.name, db.name, db.system, db.namespace, db.system.name]
func DefaultPeerAttributes() []string {
	return []string{"peer.service", "db.name", "db.system"}
}

// ConnectionType classifies an edge. The values are Tempo's verbatim: Grafana's
// Service Graph view matches on them.
type ConnectionType string

const (
	// ConnectionUnknown is a plain service-to-service call.
	ConnectionUnknown ConnectionType = ""
	// ConnectionMessagingSystem is a producer/consumer pair.
	ConnectionMessagingSystem ConnectionType = "messaging_system"
	// ConnectionDatabase is a client span naming a database.
	ConnectionDatabase ConnectionType = "database"
	// ConnectionVirtualNode is an otherwise unclassified edge whose far side was
	// named from a peer attribute.
	ConnectionVirtualNode ConnectionType = "virtual_node"
)

// Edge is one completed (or expired and promoted) call between two services.
type Edge struct {
	ClientService string
	ServerService string
	Connection    ConnectionType
	// ClientSeconds and ServerSeconds are each side's own measured duration, kept
	// apart because two processes with unsynchronised clocks measured them. A side
	// that never arrived is zero and must not be observed.
	ClientSeconds, ServerSeconds float64
	HaveClient, HaveServer       bool
	// Failed is true when either side reported an error status.
	Failed bool
	// Dimensions are the configured extra labels, already prefixed client_ /
	// server_. Values may be uncut: a sink must apply cumagg.Trunc to what it keys
	// and cumagg.Retain to what it keeps.
	//
	// The order depends only on the set of dimensions (see joinDims), so a series
	// can be keyed on it without sorting.
	//
	// The slice is borrowed: the pairing store recycles its buffer when the sink
	// returns, so a sink must copy what it keeps.
	Dimensions []EdgeDimension
	// VirtualNode is "client" or "server" when that side was synthesized, else
	// empty.
	VirtualNode string

	// TraceID is the trace both halves belong to, for exemplars. The trace may
	// still be dropped by a sampler below; see Registry.SetExemplarKeep.
	TraceID pcommon.TraceID
	// ClientSpanID and ServerSpanID are each half's own span id, for its own
	// histogram's exemplar. Zero for a side that never arrived.
	ClientSpanID, ServerSpanID pcommon.SpanID
}

// EdgeDimension is one configured extra label. The name is already prefixed
// client_ / server_; see Edge.Dimensions on the value.
type EdgeDimension struct{ Name, Value string }
