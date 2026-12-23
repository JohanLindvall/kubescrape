// SPDX-License-Identifier: MIT

package servicegraph

import (
	"slices"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/yaml"
)

// The documented `wait: 10s` / `staleAfter: 15m` spellings must decode: a
// time.Duration field would accept only nanosecond integers, and the config is
// decoded strictly, so a failure here rejects the whole file.
func TestConfigDecodesFromYAML(t *testing.T) {
	const doc = `
wait: 10s
maxItems: 10000
maxCardinality: 20000
staleAfter: 15m
histogramBuckets: [0.1, 0.2, 0.4]
exemplars: true
dimensions: [http.route]
virtualNodePeerAttributes: [peer.service, db.name, db.system]
`
	var cfg Config
	if err := yaml.UnmarshalStrict([]byte(doc), &cfg); err != nil {
		t.Fatalf("the documented serviceGraph YAML does not decode: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate rejected the documented config: %v", err)
	}
	wait, err := cfg.wait()
	if err != nil || wait != 10*time.Second {
		t.Errorf("wait = %v, %v; want 10s", wait, err)
	}
	stale, err := cfg.staleAfter()
	if err != nil || stale != 15*time.Minute {
		t.Errorf("staleAfter = %v, %v; want 15m", stale, err)
	}
}

// Empty takes the default, "0" disables staleAfter, and an unparseable or
// negative value is a Validate error naming the field and the value.
func TestConfigDurationSemantics(t *testing.T) {
	if got, err := (Config{}).wait(); err != nil || got != DefaultWait {
		t.Errorf("empty wait = %v, %v; want %v", got, err, DefaultWait)
	}
	if got, err := (Config{}).staleAfter(); err != nil || got != DefaultStaleAfter {
		t.Errorf("empty staleAfter = %v, %v; want %v", got, err, DefaultStaleAfter)
	}
	if got, err := (Config{StaleAfter: "0"}).staleAfter(); err != nil || got != 0 {
		t.Errorf(`staleAfter "0" = %v, %v; want 0 (eviction disabled)`, got, err)
	}
	if got, err := (Config{StaleAfter: "0s"}).staleAfter(); err != nil || got != 0 {
		t.Errorf(`staleAfter "0s" = %v, %v; want 0 (eviction disabled)`, got, err)
	}
	// A zero wait would expire every half-edge before its partner could arrive,
	// so it is refused. The default rides along for the constructor to fall back to.
	if got, err := (Config{Wait: "0"}).wait(); err == nil || got != DefaultWait {
		t.Errorf(`wait "0" = %v, %v; want an error carrying the default %v`, got, err, DefaultWait)
	}

	for _, tc := range []struct {
		name string
		cfg  Config
		want []string
	}{
		{"unparseable wait", Config{Wait: "ten seconds"}, []string{"wait", "ten seconds"}},
		{"unparseable staleAfter", Config{StaleAfter: "quarter hour"}, []string{"staleAfter", "quarter hour"}},
		{"negative wait", Config{Wait: "-1s"}, []string{"wait"}},
		{"negative staleAfter", Config{StaleAfter: "-1m"}, []string{"staleAfter"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if err == nil {
				t.Fatalf("Validate accepted %+v", tc.cfg)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not name %q", err, w)
				}
			}
		})
	}

	// The constructors fall back to the default; Validate reports the bad value.
	if got := NewProcessor(Config{Wait: "nonsense"}, nil, discardLog()).Wait(); got != DefaultWait {
		t.Errorf("a bad wait fell back to %v, want %v", got, DefaultWait)
	}
	if got := NewRegistry(Config{StaleAfter: "nonsense"}, nil).store.StaleAfter(); got != DefaultStaleAfter {
		t.Errorf("a bad staleAfter fell back to %v, want %v", got, DefaultStaleAfter)
	}
}

func TestStaleAfterZeroDisablesEviction(t *testing.T) {
	r := NewRegistry(Config{StaleAfter: "0"}, nil)
	if got := r.store.StaleAfter(); got != 0 {
		t.Fatalf("staleAfter = %v, want 0", got)
	}
	now := t0
	fixedClock(r, &now)
	r.Record(edge("checkout", "orders"))

	exp := &capExporter{}
	export(t, r, exp) // renders, then marks the values delivered
	// Far past any plausible staleAfter: eviction would fire here if enabled.
	now = now.Add(24 * time.Hour)
	export(t, r, exp)
	if r.store.Len() != 1 {
		t.Fatalf("series = %d after 24h with staleAfter disabled, want 1", r.store.Len())
	}
}

// A wire contract: this list names the virtual node, i.e. the `server` label
// that Grafana's Service Graph view and dashboards ported from Tempo select on,
// so changing it silently renames nodes. It stays on Tempo's spellings although
// semconv deprecates all three; operators override it with
// serviceGraph.virtualNodePeerAttributes. databaseAttrs carries both spellings,
// so a client on current semconv classifies as `database` but, deliberately,
// gets no virtual node by default.
func TestDefaultPeerAttributesAreTempoVerbatim(t *testing.T) {
	got := DefaultPeerAttributes()
	want := []string{"peer.service", "db.name", "db.system"}
	if len(got) != len(want) {
		t.Fatalf("DefaultPeerAttributes() = %v, want Tempo's verbatim %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("DefaultPeerAttributes()[%d] = %q, want %q (precedence order is part of the contract)", i, got[i], want[i])
		}
	}

	// databaseAttrs may carry more spellings than this list, never fewer.
	for _, k := range got[1:] {
		if !slices.Contains(databaseAttrs, k) {
			t.Errorf("%q names a virtual node but no longer classifies connection_type", k)
		}
	}
}
