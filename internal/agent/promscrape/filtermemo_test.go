// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"strings"
	"testing"
	"time"
)

// retainedMemoBytes is what the session's memos hold, counted off the maps and mask slice
// and not off the session's own accounting, since a broken charge would agree with itself.
func retainedMemoBytes(s *filterSession) int {
	n := 0
	for k := range s.offsets {
		n += len(k)
	}
	for k := range s.lblMatch {
		n += len(k.value)
	}
	n += len(s.maskWords) * 8
	return n
}

// The per-scrape memos are keyed by text the TARGET chooses, so an entry cap alone bounds
// nothing: 100k names of 16 KiB gzip to a few MiB and retain 1.6 GB.
//
// Exhausting the memo must also not change a single VERDICT.
func TestFilterSessionMemoIsBoundedByBytes(t *testing.T) {
	// Two rules so BOTH memos fill: the first exercises the name-mask memo; the second has
	// no `metrics`, so every call resolves a label value through the (matcher, value) memo.
	filter, err := newMetricFilter([]FilterRule{
		{Action: "keep", Metrics: "spared_.*"},
		{Action: "drop", Labels: map[string]string{"zone": "eu.*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := filter.session()

	const (
		names   = 4000
		nameLen = 1000
	)
	for i := range names {
		name := strings.Repeat("n", nameLen-8) + pad8Scrape(i)
		value := strings.Repeat("v", nameLen-8) + pad8Scrape(i)
		if !s.Keep(name, []Label{{Name: "zone", Value: value}}) {
			t.Fatalf("series %d was dropped by a filter that only drops zone=eu.*", i)
		}
	}
	if retained := retainedMemoBytes(s); retained > maxMemoBytes {
		t.Fatalf("filter session memos retain %d bytes of target-chosen key text, want <= %d "+
			"(%d names + %d label values of %d bytes; the entry caps bound the COUNT, which is not a memory bound)",
			retained, maxMemoBytes, names, names, nameLen)
	}
	if len(s.offsets) < 10 {
		t.Fatalf("only %d names memoized: the byte bound must stop the memo GROWING, not disable it", len(s.offsets))
	}

	// Past the budget, verdicts are identical to the unmemoized filter's.
	long := strings.Repeat("x", nameLen)
	for _, tc := range []struct {
		name   string
		labels []Label
		want   bool
	}{
		{"anything_" + long, []Label{{Name: "zone", Value: "eu-west"}}, false},
		{"anything_" + long, []Label{{Name: "zone", Value: "us-east"}}, true},
		{"spared_" + long, []Label{{Name: "zone", Value: "eu-west"}}, true}, // the name rule wins first
	} {
		if got := s.Keep(tc.name, tc.labels); got != tc.want {
			t.Fatalf("with the memo full, Keep(%.10s..., %v) = %v, want %v", tc.name, tc.labels, got, tc.want)
		}
		if got := keepReference(filter, tc.name, tc.labels); got != tc.want {
			t.Fatalf("unmemoized Keep(%.10s..., %v) = %v, want %v", tc.name, tc.labels, got, tc.want)
		}
	}
}

// A memoized name costs its KEY TEXT plus one uint64 of mask per 64 rules, and at a large
// rule count the words dominate. Charging the text alone would let short names fill the
// memo to its entry cap at ~63 MB of masks.
func TestFilterSessionMemoChargesItsMaskWords(t *testing.T) {
	const rules = 5000
	// Label-only rules are in every mask and run no name regex, so only the bookkeeping
	// costs.
	many := make([]FilterRule, rules)
	for i := range many {
		many[i] = FilterRule{Action: "drop", Labels: map[string]string{"zone": "never"}}
	}
	filter, err := newMetricFilter(many)
	if err != nil {
		t.Fatal(err)
	}
	s := filter.session()
	if want := (rules + 63) / 64; s.words != want {
		t.Fatalf("bitset is %d words, want %d", s.words, want)
	}
	const names = 3000 // 3000 x (16 + 632) bytes is ~1.9 MiB, past the budget
	for i := range names {
		mask := s.mask("series__" + pad8Scrape(i))
		if mask[len(mask)-1] == 0 {
			t.Fatalf("name %d: the last word of its mask is empty; every rule applies to every name", i)
		}
	}
	if retained := retainedMemoBytes(s); retained > maxMemoBytes {
		t.Fatalf("filter session memo retains %d bytes (%d names memoized, %d mask words), want <= %d: the mask words must be charged with the name",
			retained, len(s.offsets), len(s.maskWords), maxMemoBytes)
	}
	if len(s.offsets) < 10 {
		t.Fatalf("only %d names memoized: the byte bound must stop the memo GROWING, not disable it", len(s.offsets))
	}
}

// The memo must survive ANY rule count. MetricFilters concatenates the `all` list with the
// pipeline's own, so 64 rules is easily exceeded, and without the memos every regex would
// run per SAMPLE.
func TestFilterSessionMemoSurvivesPastOneBitsetWord(t *testing.T) {
	const rules = 200 // > 64, and not a multiple of it
	many := make([]FilterRule, rules)
	for i := range many {
		many[i] = FilterRule{Action: "drop", Metrics: "rule" + pad8Scrape(i) + "_.+"}
	}
	// A final catch-all keep exercises a mask with a bit set in the LAST word.
	many = append(many, FilterRule{Action: "keep", Metrics: "kept_.+"})
	filter, err := newMetricFilter(many)
	if err != nil {
		t.Fatal(err)
	}
	s := filter.session()
	if s.offsets == nil {
		t.Fatal("no name memo past 64 rules: the cliff is back")
	}
	if want := (len(many) + 63) / 64; s.words != want {
		t.Fatalf("bitset is %d words, want %d for %d rules", s.words, want, len(many))
	}

	// Every rule must still decide, including those past the first word, and the second
	// pass is served from the memo.
	for _, name := range []string{"rule" + pad8Scrape(0) + "_x", "rule" + pad8Scrape(63) + "_x",
		"rule" + pad8Scrape(64) + "_x", "rule" + pad8Scrape(rules-1) + "_x", "kept_x", "unmatched_x"} {
		want := keepReference(filter, name, nil)
		for pass := range 2 {
			if got := s.Keep(name, nil); got != want {
				t.Fatalf("pass %d: memoized Keep(%q) = %v, unmemoized = %v", pass, name, got, want)
			}
		}
	}
	if len(s.offsets) != 6 {
		t.Fatalf("memoized %d names, want 6 — the second pass must be served from the memo", len(s.offsets))
	}
}

// pad8Scrape renders a fixed-width suffix so every generated key is exactly the
// intended length.
func pad8Scrape(i int) string {
	const digits = "0123456789"
	var b [8]byte
	for j := 7; j >= 0; j-- {
		b[j] = digits[i%10]
		i /= 10
	}
	return string(b[:])
}

// retainedSplitMemoBytes is what the split batcher's memos hold, counted off the maps and
// not off the batcher's own accounting, since a broken charge would agree with itself.
func retainedSplitMemoBytes(b *splitBatcher) int {
	n := 0
	for k := range b.ruleMemo {
		n += len(k)
	}
	for k := range b.dropMemo {
		n += len(k.name)
	}
	return n
}

// The split batcher's two memos are keyed by text the TARGET chooses and survive reset(),
// so they accumulate for the whole scrape and need a byte bound. An entry cap does not
// help: names over maxInternedNameLen are never interned, so each is a fresh allocation the
// memo pins.
//
// Exhausting the memo must also not change a single VERDICT.
func TestSplitBatcherMemosAreBoundedByBytes(t *testing.T) {
	sp, err := NewSplitters([]SplitterConfig{{
		Match: SplitterMatch{PodLabels: map[string]string{"app.kubernetes.io/name": "kube-state-metrics"}},
		Rules: []SplitRule{{
			Metrics:    `kube_pod_.+`,
			GroupBy:    map[string]string{"namespace": "k8s.namespace.name", "pod": "k8s.pod.name"},
			DropLabels: `drop_.*`,
		}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	target := testTarget("http://kube-state-metrics.invalid/metrics")
	target.Pod.Labels = map[string]string{"app.kubernetes.io/name": "kube-state-metrics"}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 5 * time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{}, StartTime: time.Now(),
		Splitters: sp, Kubelet: KubeletConfig{Meta: &fakeMetaSource{}},
	})
	b := newSplitBatcher(context.Background(), s, target, sp[0], time.Now())

	labels := []Label{{Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"}}
	_, rule, _ := b.route("kube_pod_info", labels)
	if rule == nil {
		t.Fatal("the splitter did not match its own rule's family")
	}

	// Names matching NO rule are memoized too, so every distinct series name is retained.
	const (
		names   = 4000
		nameLen = 1000
	)
	for i := range names {
		b.route(strings.Repeat("m", nameLen-8)+pad8Scrape(i), labels)
		b.dropped(rule, strings.Repeat("l", nameLen-8)+pad8Scrape(i))
	}
	if retained := retainedSplitMemoBytes(b); retained > maxMemoBytes {
		t.Fatalf("split batcher memos retain %d bytes of target-chosen key text, want <= %d "+
			"(%d series names + %d label names of %d bytes; the entry caps bound the COUNT, which is not a memory bound)",
			retained, maxMemoBytes, names, names, nameLen)
	}
	if len(b.ruleMemo) < 10 || len(b.dropMemo) < 10 {
		t.Fatalf("memo entries after the budget: rule=%d drop=%d — the bound must stop the memos GROWING, not disable them",
			len(b.ruleMemo), len(b.dropMemo))
	}

	// Past the budget, verdicts are identical to the unmemoized ones.
	long := strings.Repeat("x", nameLen)
	if _, got, _ := b.route("kube_pod_"+long, labels); got != sp[0].ruleFor("kube_pod_"+long) || got == nil {
		t.Fatalf("with the memo full, route() no longer matches the rule ruleFor does")
	}
	if _, got, _ := b.route("unmatched_"+long, labels); got != nil {
		t.Fatalf("with the memo full, an unmatched family routed to %v, want the target's own resource", got)
	}
	for _, tc := range []struct {
		label string
		want  bool
	}{{"drop_" + long, true}, {"keep_" + long, false}} {
		if got := b.dropped(rule, tc.label); got != tc.want {
			t.Fatalf("with the memo full, dropped(%.10s...) = %v, want %v", tc.label, got, tc.want)
		}
	}
}
