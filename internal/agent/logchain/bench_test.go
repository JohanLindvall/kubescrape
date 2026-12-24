// SPDX-License-Identifier: MIT

package logchain

import (
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// One operation resolves one key, named by the rank that answers it.
func BenchmarkResolver(b *testing.B) {
	rec := pcommon.NewMap()
	rec.PutStr("log.file.path", "/var/log/pods/default_web-abc_0/web/0.log")
	rec.PutStr("log.iostream", "stdout")
	rec.PutStr("http.method", "GET")
	rec.PutInt("http.status", 500)
	res := pcommon.NewMap()
	for _, k := range []string{
		"k8s.cluster.name", "k8s.namespace.name", "k8s.pod.name", "k8s.pod.uid", "k8s.node.name",
		"k8s.deployment.name", "container.name", "container.id", "container.image.name", "service.name",
	} {
		res.PutStr(k, "some-value")
	}
	res.PutInt("shard", 3)
	r := New()
	r.Set(rec, res, "error")
	r.SetLifted([]logattrs.Attr{{Key: "tenant", Val: "a"}, {Key: "weight", Val: int64(7)}})

	for _, bc := range []struct{ name, key string }{
		{"record", "http.status"},
		{"lifted", "weight"},
		{"resource", "shard"},
		{"identity", "k8s.pod.name"},
		{"absent", "no.such.key"},
	} {
		b.Run("label/"+bc.name, func(b *testing.B) {
			label := r.LabelFn()
			b.ReportAllocs()
			for b.Loop() {
				label(bc.key)
			}
		})
		b.Run("value/"+bc.name, func(b *testing.B) {
			value := r.ValueFn()
			b.ReportAllocs()
			for b.Loop() {
				value(bc.key)
			}
		})
	}
}

func BenchmarkLowerSeverity(b *testing.B) {
	for _, bc := range []struct{ name, in string }{
		{"constant", "INFO"},
		{"lowercase", "informational"},
		{"mixed", "Information"},
		{"uppercase", "CRITICAL"},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				LowerSeverity(bc.in)
			}
		})
	}
}
