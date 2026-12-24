// SPDX-License-Identifier: MIT

package azurediag

// Resolving the -azure-eventhub-* flags into consumers. One consumer is one kgo client, and
// a Kafka connection authenticates once: hubs share a consumer when one credential covers
// them, and every further credential needs its own.

import (
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
)

// SourceSpec is the flag-level description of what to consume.
type SourceSpec struct {
	// Namespaces are the Event Hubs namespace hosts. With connection strings
	// at most one may be given, as the override for their Endpoint; on the
	// managed-identity path each becomes its own consumer.
	Namespaces []string
	// Topics are the hubs to consume, shared by every consumer that does not
	// derive its own from an entity-scoped connection string. Empty consumes
	// every hub matching ^insights-.*.
	Topics []string
	// Group is the consumer group; see disambiguateGroups for what happens
	// when several consumers in ONE namespace would share it.
	Group string
	// Start is where a group with no committed offsets begins.
	Start string
	// ConnectionStringFiles select SASL PLAIN — ONE CONSUMER PER FILE, since
	// a connection authenticates with exactly one credential. Empty selects
	// managed identity.
	ConnectionStringFiles []string
	// ClientID / TenantID override the managed-identity environment.
	ClientID, TenantID string
}

// ResolveSources expands the spec into the consumers to run, each fully
// resolved (brokers, TLS, SASL mechanism, topics, group).
func ResolveSources(spec SourceSpec, log *slog.Logger) ([]KafkaConfig, error) {
	if log == nil {
		log = slog.Default()
	}
	if err := ValidateGroup(spec.Group); err != nil {
		return nil, err
	}
	namespaces := nonEmpty(spec.Namespaces)
	files := nonEmpty(spec.ConnectionStringFiles)
	if err := ValidateNamespaces(namespaces, files); err != nil {
		return nil, err
	}

	var out []KafkaConfig
	if len(files) > 0 {
		// One namespace overrides the Endpoint of the strings.
		override := ""
		if len(namespaces) == 1 {
			override = namespaces[0]
		}
		for _, f := range files {
			k := KafkaConfig{
				Namespace:            override,
				Topics:               slices.Clone(spec.Topics),
				Group:                spec.Group,
				Start:                spec.Start,
				ConnectionStringFile: f,
			}
			if err := k.Resolve(log); err != nil {
				return nil, err
			}
			out = append(out, k)
		}
	} else {
		for _, ns := range namespaces {
			k := KafkaConfig{
				Namespace: ns,
				Topics:    slices.Clone(spec.Topics),
				Group:     spec.Group,
				Start:     spec.Start,
				ClientID:  spec.ClientID,
				TenantID:  spec.TenantID,
			}
			if err := k.Resolve(log); err != nil {
				return nil, err
			}
			out = append(out, k)
		}
	}

	// An explicit topic list overrides every EntityPath, which collapses several
	// entity-scoped strings into one subscription. That is the likeliest duplicate, so the
	// refusal names it.
	hint := ""
	if len(files) > 0 && len(spec.Topics) > 0 {
		hint = " — note that -azure-eventhub-topics applies to EVERY connection string and overrides the EntityPath each one names; drop it to let each string consume its own hub"
	}
	if err := rejectDuplicateSources(out, hint); err != nil {
		return nil, err
	}
	if err := rejectRegexOverlap(out); err != nil {
		return nil, err
	}
	if err := disambiguateGroups(out, log); err != nil {
		return nil, err
	}
	return out, nil
}

// ValidateGroup refuses an empty consumer group. kgo refuses it only when the consumer is
// opened, as a pod that never becomes ready. The chart always renders the flag, so an empty
// value reaches here. -check-config calls this too.
func ValidateGroup(group string) error {
	if strings.TrimSpace(group) == "" {
		return errors.New(`-azure-eventhub-group is empty: a consumer group is required (the flag's default "$Default" is the group every Event Hubs namespace is born with)`)
	}
	return nil
}

// ValidateNamespaces refuses namespaces and connection-string files that name no source, a
// namespace without a host (such as "sb://") that no connection string can replace, or
// several namespaces beside connection strings: those cannot be matched to files without
// inventing a positional rule. -check-config calls it too, so it must not read the files.
func ValidateNamespaces(namespaces, files []string) error {
	noHost := func(ns string) bool { return normalizeNamespace(ns) == "" }
	if len(files) == 0 && (len(namespaces) == 0 || slices.ContainsFunc(namespaces, noHost)) {
		return errors.New("azure event hubs: set -azure-eventhub-namespace or -azure-eventhub-connection-string-file")
	}
	if len(files) > 0 && len(namespaces) > 1 {
		return fmt.Errorf("-azure-eventhub-namespace lists %d namespaces alongside %d connection strings: a connection string names its own namespace in its Endpoint, so give at most one namespace (as an override) or none",
			len(namespaces), len(files))
	}
	return nil
}

// SourceName identifies this consumer in a log line or a readiness gate. It must be stable
// across restarts.
func (k *KafkaConfig) SourceName() string {
	ns := "?"
	if len(k.Brokers) > 0 {
		ns = hostOnly(k.Brokers[0])
	}
	if len(k.Topics) == 0 {
		return ns
	}
	return ns + "/" + strings.Join(k.Topics, ",")
}

// nonEmpty drops blank entries, as from a trailing comma or an unset chart value.
func nonEmpty(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// sourceKey identifies what a consumer consumes. It must be injective, which topicKey is
// not: a hub may be named `insights` or contain "_". So the default is its pattern behind a
// discriminator, and topics are NUL-separated, which a hub name cannot contain.
func sourceKey(k KafkaConfig) string {
	var b strings.Builder
	b.WriteString(strings.Join(k.Brokers, ","))
	if len(k.Topics) == 0 {
		b.WriteString("\x00regex\x00")
		b.WriteString(defaultTopicPattern)
		return b.String()
	}
	b.WriteString("\x00topics")
	t := slices.Clone(k.Topics)
	slices.Sort(t)
	for _, topic := range t {
		b.WriteByte(0)
		b.WriteString(topic)
	}
	return b.String()
}

// topicKey is the readable suffix of a consumer's group name. It must not change: the
// group's committed offsets are the resume position. It is not injective, which
// disambiguateGroups resolves.
func topicKey(k KafkaConfig) string {
	if len(k.Topics) == 0 {
		return "insights"
	}
	t := slices.Clone(k.Topics)
	slices.Sort(t)
	return strings.Join(t, "_")
}

// defaultTopicRE is compiled as kgo's ConsumeRegex compiles it.
var defaultTopicRE = regexp.MustCompile(defaultTopicPattern)

// rejectRegexOverlap refuses an explicit hub that a regex-default consumer on the same
// brokers already reads. The two have different keys and groups, so every record of that
// hub would be exported twice.
func rejectRegexOverlap(ks []KafkaConfig) error {
	for _, re := range ks {
		if len(re.Topics) != 0 {
			continue
		}
		brokers := strings.Join(re.Brokers, ",")
		for _, k := range ks {
			if len(k.Topics) == 0 || strings.Join(k.Brokers, ",") != brokers {
				continue
			}
			for _, topic := range k.Topics {
				if defaultTopicRE.MatchString(topic) {
					return fmt.Errorf("azure event hubs: hub %q in %s is consumed twice — by the consumer from %s, which names it, and by the one from %s, which already reads every hub matching %s in that namespace; every record would be exported twice. Remove the redundant entity-scoped connection string: the namespace-scoped one already covers that hub",
						topic, hostOnly(brokers), describeSource(k), describeSource(re), defaultTopicPattern)
				}
			}
		}
	}
	return nil
}

func describeSource(k KafkaConfig) string {
	if k.ConnectionStringFile != "" {
		return k.ConnectionStringFile
	}
	return "the managed identity"
}

// rejectDuplicateSources refuses two consumers with the same brokers and topics; the likely
// cause is one connection string mounted under two keys. hint is appended to the error.
func rejectDuplicateSources(ks []KafkaConfig, hint string) error {
	seen := map[string]bool{}
	for _, k := range ks {
		key := sourceKey(k)
		if seen[key] {
			return fmt.Errorf("azure event hubs: two consumers resolve to the same namespace %v and topics %v — remove the duplicate connection string or namespace%s",
				k.Brokers, k.Topics, hint)
		}
		seen[key] = true
	}
	return nil
}

// disambiguateGroups gives each consumer its own group when several share a namespace. An
// Event Hubs group spans the namespace, and its leader assigns partitions from its own
// metadata: with an entity-scoped credential it cannot see the other members' hubs and
// starves them. That a topic-level key can use another topic's group is a defect Microsoft
// may close (azure-event-hubs-for-kafka#95), so do not rely on a shared group.
//
// A group's offsets are the resume position. The suffix is therefore added only where
// needed, and derived from the topics so that reordering the list keeps it. Growing a
// namespace from one consumer to several still renames the first one's group and restarts
// it per -azure-start.
//
// topicKey is not injective: when an explicit hub is named `insights`, the regex-default
// consumer takes regexGroupSuffix, which no explicit hub can have (rejectRegexOverlap).
func disambiguateGroups(ks []KafkaConfig, log *slog.Logger) error {
	byNamespace := map[string][]int{}
	for i, k := range ks {
		ns := strings.Join(k.Brokers, ",")
		byNamespace[ns] = append(byNamespace[ns], i)
	}
	for ns, idx := range byNamespace {
		if len(idx) < 2 {
			continue
		}
		// rejectDuplicateSources ran first, so every subscription here is different. If
		// that is ever relaxed, consumers of the same subscription must share a group.
		suffix := make(map[int]string, len(idx))
		explicit := map[string]bool{}
		for _, i := range idx {
			suffix[i] = topicKey(ks[i])
			if len(ks[i].Topics) > 0 {
				explicit[suffix[i]] = true
			}
		}
		for _, i := range idx {
			if len(ks[i].Topics) == 0 && explicit[suffix[i]] {
				suffix[i] = regexGroupSuffix
			}
		}
		taken := map[string]int{}
		for _, i := range idx {
			if j, dup := taken[suffix[i]]; dup {
				return fmt.Errorf("azure event hubs: the consumers for %s and %s in %s would share the consumer group %q although they consume different hubs; the group leader would starve one of them — rename a hub or split the namespace",
					ks[j].SourceName(), ks[i].SourceName(), hostOnly(ns), ks[i].Group+"."+suffix[i])
			}
			taken[suffix[i]] = i
		}
		for _, i := range idx {
			base := ks[i].Group
			ks[i].Group = base + "." + suffix[i]
			log.Info("azure event hubs: giving this consumer its own group — several consumers in one namespace consume different hubs, and a shared group would let the group leader starve them",
				"namespace", ns, "topics", ks[i].Topics, "group", ks[i].Group, "configuredGroup", base)
		}
	}
	return nil
}

// regexGroupSuffix replaces "insights" when an explicit hub has that name.
const regexGroupSuffix = "insights-regex"
