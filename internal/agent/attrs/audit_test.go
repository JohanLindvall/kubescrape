// SPDX-License-Identifier: MIT

package attrs

import (
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A key that matches both sets is removed.
func TestAuditFilterOverlapDisableWins(t *testing.T) {
	f, err := NewFilterFromLists([]string{`k8s\..*`}, []string{`k8s\.pod\.label\..*`})
	if err != nil {
		t.Fatal(err)
	}
	if !f.Keep("k8s.pod.name") {
		t.Error("k8s.pod.name should be kept (enable matches, disable does not)")
	}
	if f.Keep("k8s.pod.label.team") {
		t.Error("k8s.pod.label.team matched both sets; disable must win")
	}
	if f.Keep("service.name") {
		t.Error("service.name is outside the enable set; must be dropped")
	}
}

// Filter.Apply runs last in Build, so an enable set that omits the service.* keys strips
// the derived job/instance identity. That is the contract: the filter sees every key.
func TestAuditFilterCanStripIdentity(t *testing.T) {
	f, err := NewFilterFromLists([]string{`k8s\..*`}, nil) // only k8s.* survive
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewBuilder(nil, f)
	if err != nil {
		t.Fatal(err)
	}
	res := pcommon.NewResource()
	b.Build(res, testCtx())
	got := res.Attributes().AsRaw()
	if _, ok := got["service.instance.id"]; ok {
		t.Fatalf("service.instance.id unexpectedly survived enable=k8s.*: %v", got)
	}
	if _, ok := got["service.namespace"]; ok {
		t.Fatalf("service.namespace unexpectedly survived: %v", got)
	}
	t.Log("NOTE: an enable filter excluding service.* strips derived job/instance identity")
}

// A static attribute with an empty value is emitted as "", unlike a template that
// evaluates empty.
func TestAuditStaticEmptyValueEmitted(t *testing.T) {
	got := build(t, &Config{
		Static:     map[string]string{"empty.static": ""},
		Attributes: map[string]string{"empty.tmpl": `{{ index .Pod.Labels "nope" }}`},
	}, nil, testCtx())
	if v, ok := got["empty.static"]; !ok || v.(string) != "" {
		t.Errorf("empty static attribute should be emitted as \"\": %v", got["empty.static"])
	}
	if _, ok := got["empty.tmpl"]; ok {
		t.Errorf("empty template attribute should be omitted: %v", got["empty.tmpl"])
	}
}

// A pod whose only owner is a ReplicaSet falls back to the pod name.
func TestAuditServiceNameBareReplicaSet(t *testing.T) {
	pod := kubemeta.Pod{
		Name:   "web-abc123-xyz",
		Owners: []kubemeta.Owner{{Kind: "ReplicaSet", Name: "web-abc123"}},
	}
	if got := ServiceName(pod); got != "web-abc123-xyz" {
		t.Errorf("ServiceName = %q, want the pod name (bare ReplicaSet is skipped)", got)
	}
	pod.Owners = append(pod.Owners, kubemeta.Owner{Kind: "Deployment", Name: "web"})
	if got := ServiceName(pod); got != "web" {
		t.Errorf("ServiceName = %q, want the Deployment name", got)
	}
}

// A template dereferencing a Context field that is nil for this resource must render as
// omitted, never panic.
func TestAuditTemplateNilContextNoPanic(t *testing.T) {
	got := build(t, &Config{
		Attributes: map[string]string{
			"a": `{{ .Pod.Name }}`,
			"b": `{{ .Node.Name }}`,
			"c": `{{ .Container.ID }}`,
			"d": `{{ .Service.Name }}`,
			"e": `{{ index .Pod.Labels "x" }}`,
		},
	}, nil, Context{})
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		if _, ok := got[k]; ok {
			t.Errorf("attr %q should be omitted on an empty Context: %v", k, got[k])
		}
	}
}

// A top-level base instancePrefix must not strip cadvisor's built-in collision
// protection.
func TestAuditCadvisorDefaultSurvivesTopLevelBase(t *testing.T) {
	base := "globalbase"
	bs, err := NewBuilders(&Config{InstancePrefix: &base}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := instanceOf(t, bs.Cadvisor); got != "cadvisor-cid" {
		t.Errorf("cadvisor instance = %q, want cadvisor-cid (default beats base)", got)
	}
	if got := instanceOf(t, bs.Logs); got != "globalbase-cid" {
		t.Errorf("logs instance = %q, want globalbase-cid (base applies where no default)", got)
	}
}
