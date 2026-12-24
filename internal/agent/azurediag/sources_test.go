// SPDX-License-Identifier: MIT

package azurediag

import (
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// Obviously fake, of the right shape; never put a real key in a test file.
const testKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

func entityCS(ns, hub string) string {
	return "Endpoint=sb://" + ns + "/;SharedAccessKeyName=test;SharedAccessKey=" + testKey + ";EntityPath=" + hub
}

func namespaceCS(ns string) string {
	return "Endpoint=sb://" + ns + "/;SharedAccessKeyName=Root;SharedAccessKey=" + testKey
}

// brokersOf renders each resolved consumer as "namespace topics group".
func brokersOf(ks []KafkaConfig) []string {
	out := make([]string, 0, len(ks))
	for _, k := range ks {
		out = append(out, strings.Join(k.Brokers, ",")+" "+strings.Join(k.Topics, ",")+" "+k.Group)
	}
	slices.Sort(out)
	return out
}

// A Kafka connection authenticates with one credential, so N entity-scoped strings are
// N clients. Sharing a namespace, they must land in different consumer groups (see
// disambiguateGroups).
func TestResolveSourcesMultipleEntityConnectionStrings(t *testing.T) {
	const ns = "mydiag-we-0a1b2c3d.servicebus.windows.net"
	spec := SourceSpec{
		Group: "$Default",
		ConnectionStringFiles: []string{
			writeCS(t, entityCS(ns, "azure")),
			writeCS(t, entityCS(ns, "otherhub")),
		},
	}
	got, err := ResolveSources(spec, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("resolved %d consumers, want 2 (one per credential)", len(got))
	}
	want := []string{
		ns + ":9093 azure $Default.azure",
		ns + ":9093 otherhub $Default.otherhub",
	}
	if !slices.Equal(brokersOf(got), want) {
		t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
	}
	for _, k := range got {
		if k.Mechanism == nil || k.Mechanism.Name() != "PLAIN" {
			t.Fatalf("%s: mechanism = %v, want PLAIN", k.SourceName(), k.Mechanism)
		}
	}
}

// Kafka consumer groups are per namespace, so these cannot collide and keep the
// configured group name.
func TestResolveSourcesDistinctNamespacesKeepTheGroup(t *testing.T) {
	spec := SourceSpec{
		Group: "$Default",
		ConnectionStringFiles: []string{
			writeCS(t, entityCS("ns-we.servicebus.windows.net", "azure")),
			writeCS(t, entityCS("ns-ne.servicebus.windows.net", "azure")),
		},
	}
	got, err := ResolveSources(spec, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"ns-ne.servicebus.windows.net:9093 azure $Default",
		"ns-we.servicebus.windows.net:9093 azure $Default",
	}
	if !slices.Equal(brokersOf(got), want) {
		t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
	}
}

// Each namespace is its own client, sharing the topic list: the per-region shape.
func TestResolveSourcesManagedIdentityNamespaceList(t *testing.T) {
	spec := SourceSpec{
		Namespaces: []string{"ns-we.servicebus.windows.net", "ns-ne.servicebus.windows.net"},
		Topics:     []string{"insights-logs-audit", "insights-metrics"},
		Group:      "kubescrape",
	}
	got, err := ResolveSources(spec, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"ns-ne.servicebus.windows.net:9093 insights-logs-audit,insights-metrics kubescrape",
		"ns-we.servicebus.windows.net:9093 insights-logs-audit,insights-metrics kubescrape",
	}
	if !slices.Equal(brokersOf(got), want) {
		t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
	}
	for _, k := range got {
		if k.Mechanism == nil || k.Mechanism.Name() != "OAUTHBEARER" {
			t.Fatalf("%s: mechanism = %v, want OAUTHBEARER", k.SourceName(), k.Mechanism)
		}
	}
}

// One credential consuming several hubs stays one client, with the group name
// unqualified.
func TestResolveSourcesOneCredentialManyTopicsIsOneConsumer(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec SourceSpec
	}{
		{"connection string", SourceSpec{
			Group:                 "$Default",
			Topics:                []string{"a", "b"},
			ConnectionStringFiles: []string{writeCS(t, namespaceCS("ns.servicebus.windows.net"))},
		}},
		{"managed identity", SourceSpec{
			Group:      "$Default",
			Topics:     []string{"a", "b"},
			Namespaces: []string{"ns.servicebus.windows.net"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveSources(tc.spec, discardLog())
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"ns.servicebus.windows.net:9093 a,b $Default"}
			if !slices.Equal(brokersOf(got), want) {
				t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
			}
		})
	}
}

// Two credentials for the same namespace and topics would only split the same
// partitions between two goroutines, and likely mean one string mounted twice. The
// refusal is also what lets disambiguateGroups assume that every consumer in a
// namespace has a different topic set.
func TestResolveSourcesDuplicateCredentialsRefused(t *testing.T) {
	spec := SourceSpec{
		Group:  "$Default",
		Topics: []string{"shared"},
		ConnectionStringFiles: []string{
			writeCS(t, namespaceCS("ns.servicebus.windows.net")),
			writeCS(t, namespaceCS("ns.servicebus.windows.net")+";Extra=1"),
		},
	}
	_, err := ResolveSources(spec, discardLog())
	if err == nil || !strings.Contains(err.Error(), "same namespace") {
		t.Fatalf("err = %v, want a duplicate-source refusal", err)
	}
}

// Different topic sets in one namespace, so both groups are qualified, including the
// regex default's.
func TestResolveSourcesMixedScopesGetDistinctGroups(t *testing.T) {
	const ns = "ns.servicebus.windows.net"
	spec := SourceSpec{
		Group: "g",
		ConnectionStringFiles: []string{
			writeCS(t, entityCS(ns, "azure")),
			writeCS(t, namespaceCS(ns)),
		},
	}
	got, err := ResolveSources(spec, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		ns + ":9093  g.insights", // no topics: the ^insights-.* default
		ns + ":9093 azure g.azure",
	}
	if !slices.Equal(brokersOf(got), want) {
		t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
	}
}

// A namespace-scoped string beside an entity-scoped one for a hub literally named
// `insights` are different subscriptions, not duplicates: the ^insights-.* regex does
// not match that hub. They must get different groups, the explicit hub keeping the
// plain derivation.
func TestResolveSourcesDefaultBesideAHubNamedInsightsIsNotADuplicate(t *testing.T) {
	const ns = "ns.servicebus.windows.net"
	got, err := ResolveSources(SourceSpec{
		Group: "g",
		ConnectionStringFiles: []string{
			writeCS(t, namespaceCS(ns)),
			writeCS(t, entityCS(ns, "insights")),
		},
	}, discardLog())
	if err != nil {
		t.Fatalf("a regex-default consumer and a hub named `insights` were refused: %v", err)
	}
	want := []string{
		ns + ":9093  g." + regexGroupSuffix, // no topics: the ^insights-.* default
		ns + ":9093 insights g.insights",
	}
	if !slices.Equal(brokersOf(got), want) {
		t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
	}
}

// sourceKey is an identity, so it must be injective. topicKey, the readable group
// suffix, may alias.
func TestSourceKeyIsInjective(t *testing.T) {
	b := []string{"ns.servicebus.windows.net:9093"}
	for _, tc := range []struct{ a, c []string }{
		{nil, []string{"insights"}},           // the regex default vs a hub named `insights`
		{[]string{"a_b"}, []string{"a", "b"}}, // a hub with an underscore vs two hubs
		{nil, []string{defaultTopicPattern}},  // the default vs a hub spelled like the pattern
		{[]string{"ab"}, []string{"a", "b"}},  // concatenation
	} {
		ka, kc := KafkaConfig{Brokers: b, Topics: tc.a}, KafkaConfig{Brokers: b, Topics: tc.c}
		if sourceKey(ka) == sourceKey(kc) {
			t.Errorf("sourceKey(%q) == sourceKey(%q): two different subscriptions share an identity", tc.a, tc.c)
		}
	}
	if sourceKey(KafkaConfig{Brokers: b, Topics: []string{"x", "y"}}) != sourceKey(KafkaConfig{Brokers: b, Topics: []string{"y", "x"}}) {
		t.Error("sourceKey depends on topic order; the same set is the same subscription")
	}
}

// A shared group with different subscriptions starves one of them, so colliding
// suffixes must be refused. ResolveSources cannot reach this today, so it is driven
// directly.
func TestDisambiguateGroupsRefusesASharedSuffix(t *testing.T) {
	b := []string{"ns.servicebus.windows.net:9093"}
	ks := []KafkaConfig{
		{Brokers: b, Topics: []string{"a_b"}, Group: "g"},
		{Brokers: b, Topics: []string{"a", "b"}, Group: "g"},
	}
	if err := disambiguateGroups(ks, discardLog()); err == nil || !strings.Contains(err.Error(), "would share the consumer group") {
		t.Fatalf("err = %v, want a refusal naming the shared group", err)
	}
}

// The namespace-scoped regex already reads every insights-* hub, so an entity-scoped
// string for one of them would export every record twice. The refusal names both
// files.
func TestResolveSourcesRefusesAHubTheRegexAlreadyReads(t *testing.T) {
	const ns = "ns.servicebus.windows.net"
	nsFile, entityFile := writeCS(t, namespaceCS(ns)), writeCS(t, entityCS(ns, "insights-logs-audit"))
	_, err := ResolveSources(SourceSpec{
		Group:                 "g",
		ConnectionStringFiles: []string{nsFile, entityFile},
	}, discardLog())
	if err == nil {
		t.Fatal("a hub consumed by both the regex default and an entity-scoped string was accepted")
	}
	for _, want := range []string{"insights-logs-audit", nsFile, entityFile, "exported twice"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not name %q", err, want)
		}
	}
}

// Several namespaces cannot be matched to connection strings without inventing a
// positional rule, so the combination is refused.
func TestResolveSourcesRefusesManyNamespacesWithConnectionStrings(t *testing.T) {
	spec := SourceSpec{
		Namespaces:            []string{"a.servicebus.windows.net", "b.servicebus.windows.net"},
		ConnectionStringFiles: []string{writeCS(t, entityCS("c.servicebus.windows.net", "h"))},
		Group:                 "g",
	}
	_, err := ResolveSources(spec, discardLog())
	if err == nil || !strings.Contains(err.Error(), "at most one namespace") {
		t.Fatalf("err = %v, want a refusal naming the ambiguity", err)
	}
}

// A single namespace alongside connection strings overrides their Endpoint.
func TestResolveSourcesSingleNamespaceOverridesEndpoints(t *testing.T) {
	spec := SourceSpec{
		Namespaces: []string{"override.servicebus.windows.net"},
		Group:      "g",
		ConnectionStringFiles: []string{
			writeCS(t, entityCS("ignored.servicebus.windows.net", "azure")),
		},
	}
	got, err := ResolveSources(spec, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"override.servicebus.windows.net:9093 azure g"}
	if !slices.Equal(brokersOf(got), want) {
		t.Fatalf("resolved:\n  %v\nwant:\n  %v", brokersOf(got), want)
	}
}

// Blank entries come from a trailing comma or an unset chart value.
func TestResolveSourcesIgnoresBlankEntries(t *testing.T) {
	got, err := ResolveSources(SourceSpec{
		Namespaces: []string{"", "ns.servicebus.windows.net", "  "},
		Group:      "g",
	}, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Brokers[0] != "ns.servicebus.windows.net:9093" {
		t.Fatalf("resolved %v, want the one real namespace", brokersOf(got))
	}

	if _, err := ResolveSources(SourceSpec{Namespaces: []string{"", " "}, Group: "g"}, discardLog()); err == nil {
		t.Fatal("an all-blank namespace list resolved to something")
	}
}

// SourceName keys a readiness gate and log lines, so it must name the namespace and
// what is consumed there.
func TestSourceName(t *testing.T) {
	k := KafkaConfig{Brokers: []string{"ns.servicebus.windows.net:9093"}, Topics: []string{"azure"}}
	if got := k.SourceName(); got != "ns.servicebus.windows.net/azure" {
		t.Fatalf("SourceName = %q", got)
	}
	k.Topics = nil
	if got := k.SourceName(); got != "ns.servicebus.windows.net" {
		t.Fatalf("SourceName without topics = %q", got)
	}
}

// One unreadable file must not silently yield fewer consumers than configured.
func TestResolveSourcesUnreadableFileFails(t *testing.T) {
	good := writeCS(t, entityCS("ns.servicebus.windows.net", "azure"))
	_, err := ResolveSources(SourceSpec{
		Group:                 "g",
		ConnectionStringFiles: []string{good, "/nonexistent/connection-string"},
	}, discardLog())
	if err == nil || !strings.Contains(err.Error(), "/nonexistent/connection-string") {
		t.Fatalf("err = %v, want a failure naming the unreadable file", err)
	}
}

func TestResolveSourcesRejectsUnusableNamespace(t *testing.T) {
	// Empty only after trimming; the blank-entry test covers the list form.
	if _, err := ResolveSources(SourceSpec{Namespaces: []string{"\t"}, Group: "g"}, discardLog()); err == nil {
		t.Fatal("a whitespace-only namespace resolved to a consumer")
	}
}

// Both shapes are decidable from the flags alone and would otherwise pass
// -check-config and never connect: kgo refuses an empty group only when the consumer is
// opened, and a namespace pasted as the portal's Endpoint value must be normalised.
func TestResolveSourcesRefusesAnEmptyGroupAndTakesThePortalEndpoint(t *testing.T) {
	for _, group := range []string{"", "  "} {
		_, err := ResolveSources(SourceSpec{Namespaces: []string{"ns.servicebus.windows.net"}, Group: group}, discardLog())
		if err == nil || !strings.Contains(err.Error(), "-azure-eventhub-group") {
			t.Errorf("group %q: err = %v, want a refusal naming -azure-eventhub-group", group, err)
		}
		if ValidateGroup(group) == nil {
			t.Errorf("ValidateGroup(%q) accepted an empty group; -check-config calls it", group)
		}
	}
	if err := ValidateGroup("$Default"); err != nil {
		t.Errorf("ValidateGroup($Default) = %v", err)
	}

	for _, ns := range []string{
		"sb://myns.servicebus.windows.net/",
		"amqps://myns.servicebus.windows.net",
		" myns.servicebus.windows.net/ ",
	} {
		got, err := ResolveSources(SourceSpec{Namespaces: []string{ns}, Group: "g"}, discardLog())
		if err != nil {
			t.Fatalf("%q: %v", ns, err)
		}
		if len(got) != 1 || !slices.Equal(got[0].Brokers, []string{"myns.servicebus.windows.net:9093"}) {
			t.Errorf("%q resolved to %v, want brokers [myns.servicebus.windows.net:9093]", ns, brokersOf(got))
		}
	}
	// And as the override beside a connection string.
	got, err := ResolveSources(SourceSpec{
		Namespaces:            []string{"sb://myns.servicebus.windows.net/"},
		ConnectionStringFiles: []string{writeCS(t, namespaceCS("other.servicebus.windows.net"))},
		Group:                 "g",
	}, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !slices.Equal(got[0].Brokers, []string{"myns.servicebus.windows.net:9093"}) {
		t.Errorf("override resolved to %v, want brokers [myns.servicebus.windows.net:9093]", brokersOf(got))
	}
}

// Every consumer in a namespace is qualified, including the one that could have kept
// the bare name.
func TestResolveSourcesGroupsAreUniqueWithinANamespace(t *testing.T) {
	const ns = "ns.servicebus.windows.net"
	got, err := ResolveSources(SourceSpec{
		Group: "$Default",
		ConnectionStringFiles: []string{
			writeCS(t, entityCS(ns, "a")),
			writeCS(t, entityCS(ns, "b")),
			writeCS(t, entityCS(ns, "c")),
		},
	}, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, k := range got {
		if seen[k.Group] {
			t.Fatalf("two consumers share group %q in one namespace: %v", k.Group, brokersOf(got))
		}
		seen[k.Group] = true
		if k.Group == "$Default" {
			t.Fatalf("consumer %s kept the bare group name alongside siblings", k.SourceName())
		}
	}
}

// An explicit topic list overrides each string's EntityPath and can collapse several
// entity-scoped strings onto one subscription. The message must name that cause rather
// than only report identical sources.
func TestResolveSourcesExplicitTopicsOverridingEntityPathsIsExplained(t *testing.T) {
	const ns = "ns.servicebus.windows.net"
	_, err := ResolveSources(SourceSpec{
		Group:  "g",
		Topics: []string{"azure", "otherhub"},
		ConnectionStringFiles: []string{
			writeCS(t, entityCS(ns, "azure")),
			writeCS(t, entityCS(ns, "otherhub")),
		},
	}, discardLog())
	if err == nil {
		t.Fatal("two entity strings collapsed onto one subscription without complaint")
	}
	if !strings.Contains(err.Error(), "-azure-eventhub-topics") {
		t.Fatalf("err = %v\nwant it to name the topics flag as the cause", err)
	}

	// The same flag across different namespaces is no duplicate, so it must resolve
	// without that hint.
	got, err := ResolveSources(SourceSpec{
		Group:  "g",
		Topics: []string{"insights-logs-audit"},
		ConnectionStringFiles: []string{
			writeCS(t, namespaceCS("ns-we.servicebus.windows.net")),
			writeCS(t, namespaceCS("ns-ne.servicebus.windows.net")),
		},
	}, discardLog())
	if err != nil {
		t.Fatalf("the same flag across two namespaces was refused: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("resolved %d consumers, want 2", len(got))
	}
}
