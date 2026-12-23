// SPDX-License-Identifier: MIT

package scrape

// These tests hold MergeMonitorEndpoint's hand-written field lists to
// endpointMergeClass in merge.go. A mergeable field the bare gate misses is
// silently dropped on every URL two monitors share.

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Every Endpoint field must be classified, and every classified name must still
// be a field.
func TestEveryEndpointFieldIsClassifiedForTheMerge(t *testing.T) {
	typ := reflect.TypeFor[servicemonitors.Endpoint]()
	fields := map[string]bool{}
	for field := range typ.Fields() {
		name := field.Name
		fields[name] = true
		if _, ok := endpointMergeClass[name]; !ok {
			t.Errorf("Endpoint.%s is not classified in merge.go's endpointMergeClass: add it there — "+
				"inertClass only if two endpoints resolving to ONE URL cannot meaningfully differ on it; "+
				"a mergeable class also needs the bare gate in MergeMonitorEndpoint extended, and auth "+
				"material belongs in kubemeta.ScrapeAuth, which the merge compares and adopts whole", name)
		}
	}
	for name := range endpointMergeClass {
		if !fields[name] {
			t.Errorf("endpointMergeClass names %q, which is not a servicemonitors.Endpoint field (renamed or removed?)", name)
		}
	}
}

// classifiedLeaves is endpointMergeClass with the embedded auth/TLS group
// expanded, so each of its fields is exercised individually.
func classifiedLeaves(t *testing.T) map[string]mergeClass {
	t.Helper()
	out := map[string]mergeClass{}
	for name, class := range endpointMergeClass {
		if name != "ScrapeAuth" {
			out[name] = class
			continue
		}
		if class != authClass {
			t.Fatalf("the embedded ScrapeAuth group is classified %v, want authClass", class)
		}
		for _, f := range reflect.VisibleFields(reflect.TypeFor[kubemeta.ScrapeAuth]()) {
			out[f.Name] = authClass
		}
	}
	if _, ok := out["AuthCredentials"]; !ok {
		t.Fatal("the auth/TLS group was not expanded: endpointMergeClass has no ScrapeAuth entry")
	}
	return out
}

// endpointCarryingOnly returns an endpoint whose only set field is the named
// one.
func endpointCarryingOnly(t *testing.T, field string) *servicemonitors.Endpoint {
	t.Helper()
	ep := &servicemonitors.Endpoint{}
	setEndpointField(t, ep, field, "sentinel-"+field)
	return ep
}

// setEndpointField handles the kinds Endpoint carries; extend it for a field of
// a new kind.
func setEndpointField(t *testing.T, ep *servicemonitors.Endpoint, field, sentinel string) {
	t.Helper()
	v := reflect.ValueOf(ep).Elem().FieldByName(field)
	if !v.IsValid() {
		t.Fatalf("Endpoint has no field %q", field)
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(sentinel)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
	default:
		t.Fatalf("Endpoint.%s has kind %s this guard cannot fabricate a value for: extend setEndpointField", field, v.Kind())
	}
}

// targetCarriesString checks every string on the target, promoted auth/TLS
// fields included.
func targetCarriesString(tgt kubemeta.ScrapeTarget, sentinel string) bool {
	v := reflect.ValueOf(tgt)
	for _, sf := range reflect.VisibleFields(v.Type()) {
		if sf.Anonymous {
			continue
		}
		if f := v.FieldByIndex(sf.Index); f.Kind() == reflect.String && strings.Contains(f.String(), sentinel) {
			return true
		}
	}
	return false
}

// An endpoint carrying only one field must get what its class declares: a
// mergeable field contributes and lands on the target, an inert one leaves the
// holder untouched.
func TestMergeHonoursEveryClassifiedField(t *testing.T) {
	for field, class := range classifiedLeaves(t) {
		t.Run(field, func(t *testing.T) {
			ep := endpointCarryingOnly(t, field)
			held := mergeHeld("ns/a", servicemonitors.Endpoint{})
			if class == inertClass {
				want := held
				rep := MergeMonitorEndpoint(&held, "ns/b", ep, 0)
				adopted, conflict := rep.AuthAdopted, rep.AuthConflict
				if adopted || conflict || held.Monitors != nil || !reflect.DeepEqual(held, want) {
					t.Fatalf("Endpoint.%s is classified inert but the merge acted on it: adopted=%v conflict=%v target=%+v",
						field, adopted, conflict, held)
				}
				return
			}
			if class == authClass && ep.ScrapeAuth == (kubemeta.ScrapeAuth{}) {
				t.Fatalf("Endpoint.%s is classified auth material but is not part of the embedded "+
					"kubemeta.ScrapeAuth: an endpoint carrying only it reads as BARE and the declaration "+
					"is dropped on any shared URL", field)
			}
			rep := MergeMonitorEndpoint(&held, "ns/b", ep, 0)
			adopted, conflict := rep.AuthAdopted, rep.AuthConflict
			if conflict {
				t.Fatalf("Endpoint.%s carried alone conflicted against an empty holder", field)
			}
			if want := []string{"ns/a", "ns/b"}; !slices.Equal(held.Monitors, want) {
				t.Fatalf("Endpoint.%s is classified mergeable but did not contribute (monitors %v): the bare gate "+
					"in MergeMonitorEndpoint cannot see it — add an arm beside the other mergeable classes", field, held.Monitors)
			}
			switch class {
			case relabelClass:
				if len(held.MetricRelabelings) == 0 {
					t.Fatalf("Endpoint.%s did not land on the target's relabel chain", field)
				}
			case cadenceClass:
				if !targetCarriesString(held, "sentinel-"+field) {
					t.Fatalf("Endpoint.%s did not land on the target: %+v", field, held)
				}
			case authClass:
				if !adopted {
					t.Fatalf("Endpoint.%s: one-sided auth material was not reported adopted", field)
				}
				if got, want := held.ScrapeAuth, ep.ScrapeAuth; got != want {
					t.Fatalf("Endpoint.%s was lost in the adopt: got %+v want %+v", field, got, want)
				}
			}
		})
	}
}

// A difference in any one auth/TLS field must conflict and keep the holder's
// group whole, never mixing two monitors' material.
func TestEachDeclaredAuthFieldConflictsWhenDiffering(t *testing.T) {
	for _, f := range reflect.VisibleFields(reflect.TypeFor[kubemeta.ScrapeAuth]()) {
		field := f.Name
		if f.Type.Kind() != reflect.String {
			// A bool cannot express a second, differing one-field endpoint;
			// TestMergeAuthIdenticalKeepsConflictingReports covers
			// InsecureSkipVerify.
			continue
		}
		t.Run(field, func(t *testing.T) {
			ep := endpointCarryingOnly(t, field)
			held := mergeHeld("ns/a", *ep)
			ep2 := &servicemonitors.Endpoint{}
			setEndpointField(t, ep2, field, "sentinel-2-"+field)
			rep := MergeMonitorEndpoint(&held, "ns/b", ep2, 0)
			adopted, conflict := rep.AuthAdopted, rep.AuthConflict
			if adopted || !conflict {
				t.Fatalf("Endpoint.%s differing: adopted=%v conflict=%v, want the conflict reported", field, adopted, conflict)
			}
			if got, want := held.ScrapeAuth, ep.ScrapeAuth; got != want {
				t.Fatalf("Endpoint.%s: the holder's auth group was not kept whole: got %+v want %+v", field, got, want)
			}
		})
	}
}
