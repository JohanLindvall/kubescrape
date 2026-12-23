// SPDX-License-Identifier: MIT

package kubemeta

import (
	"maps"
	"slices"
	"strconv"
	"strings"
)

// refusedAnnotations are the annotation keys that are never served, whatever
// their size. FilterAnnotations and StripDroppedAnnotations must both use this
// list, or a key is refused on read but kept in the cache.
//
//   - Deploy tools' copies of the applied object: the metadata routes are
//     unauthenticated, and such a copy carries anything a user inlined in the
//     spec, such as a token in an env var. Keys that only fingerprint the
//     object are fine.
//   - This API's own note keys: a copy arriving from the cluster would be a
//     forged claim about what was omitted.
var refusedAnnotations = map[string]bool{
	// Deploy-tool copies of the applied object.
	"kubectl.kubernetes.io/last-applied-configuration": true,
	"kapp.k14s.io/original":                            true,
	// This API's reserved note keys.
	OmittedAnnotation:       true,
	LabelsOmittedAnnotation: true,
}

// StripDroppedAnnotations removes the refused keys from m IN PLACE, reporting
// whether it removed any. It is for informer transforms, which own an object
// before it enters the cache: the refused keys can be large and would never be
// read.
func StripDroppedAnnotations(m map[string]string) bool {
	dropped := false
	for k := range refusedAnnotations {
		if _, ok := m[k]; ok {
			delete(m, k)
			dropped = true
		}
	}
	return dropped
}

// CopyOwnerMeta is CopyMeta for an owner named by a pod's ownerReferences,
// whose LABELS are bounded too (MaxOwnerLabelBytes). Nothing selects on an
// owner's labels, and they ride on the document of every pod naming it, so a
// few label-fat owners could push a node-targets response past a client's read
// cap.
//
// Labels over the budget are omitted whole, in lexicographic order so that
// every request serves the same subset, and named in the owner's annotations
// under LabelsOmittedAnnotation.
func CopyOwnerMeta(labels, annotations map[string]string) (map[string]string, map[string]string) {
	outLabels, omitted := budgetOwnerLabels(labels)
	outAnnotations := FilterAnnotations(annotations)
	if len(omitted) > 0 {
		if outAnnotations == nil {
			outAnnotations = make(map[string]string, 1)
		}
		outAnnotations[LabelsOmittedAnnotation] = omittedLabelsNote(omitted)
	}
	return outLabels, outAnnotations
}

// MaxOwnerLabelBytes bounds the key+value bytes of one owner's served labels.
// Far above any legitimate set.
const MaxOwnerLabelBytes = 16 << 10

// LabelsOmittedAnnotation is the key CopyOwnerMeta adds to an owner some of
// whose labels it omitted, naming them. A cluster-supplied copy is stripped.
const LabelsOmittedAnnotation = "kubescrape.io/labels-omitted"

// budgetOwnerLabels copies labels within MaxOwnerLabelBytes. Only an owner over
// the budget pays for the sort.
func budgetOwnerLabels(labels map[string]string) (map[string]string, []string) {
	if len(labels) == 0 {
		return nil, nil
	}
	fast := make(map[string]string, len(labels))
	total := 0
	for k, v := range labels {
		if total += len(k) + len(v); total > MaxOwnerLabelBytes {
			return budgetOwnerLabelsSorted(labels)
		}
		fast[k] = v
	}
	return fast, nil
}

// budgetOwnerLabelsSorted admits labels in lexicographic order and returns the
// refused keys.
func budgetOwnerLabelsSorted(labels map[string]string) (map[string]string, []string) {
	keys := slices.Sorted(maps.Keys(labels))
	out := make(map[string]string)
	var omitted []string
	spent := 0
	for _, k := range keys {
		// Skip rather than stop, so a small label behind a large one is still
		// served.
		if cost := len(k) + len(labels[k]); spent+cost <= MaxOwnerLabelBytes {
			spent += cost
			out[k] = labels[k]
			continue
		}
		omitted = append(omitted, k)
	}
	return out, omitted
}

// omittedLabelsNote renders LabelsOmittedAnnotation's value.
func omittedLabelsNote(keys []string) string {
	var b strings.Builder
	b.WriteString(strconv.Itoa(len(keys)))
	b.WriteString(" label(s) omitted by kubescrape: this owner's ")
	b.WriteString(strconv.Itoa(MaxOwnerLabelBytes))
	b.WriteString("-byte label budget was spent")
	appendNamedKeys(&b, keys)
	return b.String()
}

// LabelsOmitted reports whether some of an owner's labels were omitted, given
// its served annotations.
func LabelsOmitted(annotations map[string]string) bool {
	_, ok := annotations[LabelsOmittedAnnotation]
	return ok
}

// CopyMeta copies an object's labels verbatim and passes its annotations
// through FilterAnnotations, returning nil for either when empty. Every
// labels+annotations pair the API serves must go through here or CopyOwnerMeta;
// a plain copy would serve refused annotations.
//
// Labels are not bounded, because Services and monitors select on them.
func CopyMeta(labels, annotations map[string]string) (map[string]string, map[string]string) {
	return cloneMap(labels), FilterAnnotations(annotations)
}

// cloneMap copies m, returning nil for empty so that omitempty applies.
func cloneMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return maps.Clone(m)
}

// FilterAnnotations copies m without the annotations this API refuses to serve:
// applied-object copies written by deploy tools, the reserved note keys, and
// whatever exceeds MaxAnnotationValueBytes or MaxAnnotationBytes. It returns
// nil for an empty result.
//
// The denylist is fixed rather than configurable, so that whether the endpoint
// is safe to expose does not depend on configuration.
func FilterAnnotations(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	total := 0
	for k, v := range m {
		if refusedAnnotations[k] {
			continue
		}
		if len(v) > MaxAnnotationValueBytes {
			return budgetAnnotations(m)
		}
		if total += len(k) + len(v); total > MaxAnnotationBytes {
			return budgetAnnotations(m)
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// The ceilings on one object's annotations. Kubernetes' own limit is per
// object, but a pod document also carries its namespace's and every resolved
// owner's annotations, so without these a tenant could make it tens of
// megabytes.
//
// MaxAnnotationValueBytes omits a single oversized value whole: a truncated one
// could be mistaken for the real value. MaxAnnotationBytes bounds the sum. Both
// are far above real annotation sets, and OmittedAnnotation names what was
// omitted.
const (
	MaxAnnotationValueBytes = 8 << 10
	MaxAnnotationBytes      = 16 << 10
)

// OmittedAnnotation is the key the filter adds to an object some of whose
// annotations it omitted, naming them. A cluster-supplied copy is stripped, so
// only this service can set it.
const OmittedAnnotation = "kubescrape.io/annotations-omitted"

// maxOmittedNamedBytes bounds the key names in an omission note; the rest
// become a count. The note is added on top of the budget, so that it never
// evicts a real annotation.
const maxOmittedNamedBytes = 512

// preservedAnnotationPrefixes are admitted first when the budget binds, so that
// unrelated annotations cannot stop a pod being scraped or change how its logs
// are collected. Prefixes rather than exact keys, because the keys live in
// internal/, which pkg/ must not import.
var preservedAnnotationPrefixes = []string{"prometheus.io/", "kubescrape.io/"}

func preservedAnnotation(k string) bool {
	for _, p := range preservedAnnotationPrefixes {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// budgetAnnotations is FilterAnnotations' slow path, for an object over a
// ceiling. Admission is preserved prefixes first, then lexicographic. It must
// be deterministic: a varying subset would change the served ETag on every
// request. A key over the budget is skipped, so a small one behind it is still
// served.
//
// The note names the refused keys in the same order, which AnnotationWasOmitted
// depends on.
//
// Keys are partitioned and sorted per group rather than with one comparator,
// because a tenant chooses how many there are and this runs per owner per
// request.
func budgetAnnotations(m map[string]string) map[string]string {
	keys := make([]string, len(m))
	np, nr := 0, len(m)
	var bigPreserved, bigRest []string
	for k, v := range m {
		switch {
		case refusedAnnotations[k]:
		case len(v) > MaxAnnotationValueBytes:
			if preservedAnnotation(k) {
				bigPreserved = append(bigPreserved, k)
			} else {
				bigRest = append(bigRest, k)
			}
		case preservedAnnotation(k):
			keys[np] = k
			np++
		default:
			nr--
			keys[nr] = k
		}
	}
	preserved, rest := keys[:np], keys[nr:]
	slices.Sort(preserved)
	slices.Sort(rest)
	slices.Sort(bigPreserved)
	slices.Sort(bigRest)
	out := make(map[string]string, len(preserved)+len(rest)+1)
	preserved, spent := admitAnnotations(m, preserved, out, 0)
	rest, _ = admitAnnotations(m, rest, out, spent)
	named := make([]string, 0, len(bigPreserved)+len(preserved)+len(bigRest)+len(rest))
	named = appendMerged(named, bigPreserved, preserved)
	named = appendMerged(named, bigRest, rest)
	out[OmittedAnnotation] = omittedNote(named)
	return out
}

// admitAnnotations admits keys into out, in order, while they fit in
// MaxAnnotationBytes after spent. It returns the refused keys, in order and
// compacted into keys' own array, and the new spend.
func admitAnnotations(m map[string]string, keys []string, out map[string]string, spent int) ([]string, int) {
	refused := keys[:0]
	for _, k := range keys {
		if cost := len(k) + len(m[k]); spent+cost <= MaxAnnotationBytes {
			spent += cost
			out[k] = m[k]
			continue
		}
		refused = append(refused, k)
	}
	return refused, spent
}

// appendMerged appends the sorted merge of two sorted, disjoint key lists to
// dst.
func appendMerged(dst, a, b []string) []string {
	for len(a) > 0 && len(b) > 0 {
		if a[0] < b[0] {
			dst, a = append(dst, a[0]), a[1:]
		} else {
			dst, b = append(dst, b[0]), b[1:]
		}
	}
	dst = append(dst, a...)
	return append(dst, b...)
}

// omittedNote renders OmittedAnnotation's value.
func omittedNote(keys []string) string {
	var b strings.Builder
	b.WriteString(strconv.Itoa(len(keys)))
	b.WriteString(" annotation(s) omitted by kubescrape: a value over ")
	b.WriteString(strconv.Itoa(MaxAnnotationValueBytes))
	b.WriteString(" bytes, or this object's ")
	b.WriteString(strconv.Itoa(MaxAnnotationBytes))
	b.WriteString("-byte annotation budget was spent")
	appendNamedKeys(&b, keys)
	return b.String()
}

// The framing of the key list in both notes, which AnnotationWasOmitted parses.
// Annotation keys cannot contain ',' or ';', so a key cannot confuse the parse.
const (
	omittedListPrefix = "; omitted: "
	omittedListSep    = ", "
)

// appendNamedKeys appends "; omitted: a, b, +N more" to a note, naming as many
// keys as maxOmittedNamedBytes affords.
func appendNamedKeys(b *strings.Builder, keys []string) {
	named, spent := 0, 0
	for _, k := range keys {
		if spent+len(k) > maxOmittedNamedBytes {
			break
		}
		if named == 0 {
			b.WriteString(omittedListPrefix)
		} else {
			b.WriteString(omittedListSep)
		}
		b.WriteString(k)
		spent += len(k) + len(omittedListSep)
		named++
	}
	if rest := len(keys) - named; rest > 0 {
		if named == 0 {
			b.WriteString(omittedListPrefix)
		} else {
			b.WriteString(omittedListSep)
		}
		b.WriteString("+")
		b.WriteString(strconv.Itoa(rest))
		b.WriteString(" more")
	}
}

// AnnotationsOmitted reports whether some of an object's annotations were
// omitted for size, given its served annotations.
func AnnotationsOmitted(m map[string]string) bool {
	_, ok := m[OmittedAnnotation]
	return ok
}

// AnnotationWasOmitted reports whether the OmittedAnnotation note in the served
// annotations m names key. It tells "the object has no such annotation" from
// "it has one this API would not serve", which a consumer falling back to a
// default must not confuse.
//
// It is false for a key the note only counts ("+N more"). prometheus.io/* and
// kubescrape.io/* keys are named first, so one of those is only counted when
// the object has very many of them refused.
func AnnotationWasOmitted(m map[string]string, key string) bool {
	note, ok := m[OmittedAnnotation]
	if !ok {
		return false
	}
	_, names, ok := strings.Cut(note, omittedListPrefix)
	if !ok {
		return false
	}
	for name := range strings.SplitSeq(names, omittedListSep) {
		if name == key {
			return true
		}
	}
	return false
}
