// SPDX-License-Identifier: MIT

package otlpingest

// maxSplitCopyBytes bounds memory, not wire size. pcommon's CopyTo copies
// string headers, so a copy costs a constant per attribute, not the string
// bytes.

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// copyHeapBytes measures what one CopyTo of a costs.
func copyHeapBytes(a pcommon.Map, n int) int {
	dst := make([]pcommon.Map, n)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range dst {
		m := pcommon.NewMap()
		a.CopyTo(m)
		dst[i] = m
	}
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(dst)
	return int(after.TotalAlloc-before.TotalAlloc) / n
}

func TestCopySizeEstimateBoundsRealMemory(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's own bookkeeping distorts the allocation measurement")
	}
	for _, tc := range []struct {
		name string
		fill func(pcommon.Map)
	}{
		{"typical resource", func(a pcommon.Map) {
			a.PutStr("service.name", "checkout")
			a.PutStr("k8s.pod.name", "checkout-7d9f8b6c4d-x2k9p")
			a.PutStr("k8s.namespace.name", "shop")
			a.PutStr("k8s.node.name", "ip-10-0-3-17.eu-north-1.compute.internal")
			a.PutStr("container.id", strings.Repeat("a", 64))
		}},
		{"many short attributes", func(a pcommon.Map) {
			for i := range 200 {
				a.PutStr(fmt.Sprintf("k%d", i), "v")
			}
		}},
		{"many int attributes", func(a pcommon.Map) {
			for i := range 200 {
				a.PutInt(fmt.Sprintf("k%d", i), int64(i))
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := pcommon.NewResource()
			tc.fill(res.Attributes())
			est := resourceCopySize(res, "")
			got := copyHeapBytes(res.Attributes(), 4000)
			// Overshooting is safe, since it binds the ceiling early; the
			// estimate must not understate the real cost.
			if got > 2*est {
				t.Errorf("one copy allocates %d B against an estimate of %d B (%.2fx): maxSplitCopyBytes bounds memory, so the estimate must not trail it",
					got, est, float64(got)/float64(est))
			}
		})
	}
}
