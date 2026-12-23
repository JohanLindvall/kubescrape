// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"sync"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// A Starlark transform may mutate the pushed pdata in place during ExportLogs,
// after applyLogChain bound its resource. If the metric store kept a reference
// into that map, the mutation would race a concurrent render.
func TestLogChainExportVsInPlaceTransformIsRaceFree(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "probe", Type: "counter", Value: "1",
		MatchRegexp: []string{"__line__=x"},
		Labels:      []string{"svc=$service.name"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   &captureExporter{},
		LogMetrics: set,
	})

	var pushers sync.WaitGroup
	stop := make(chan struct{})
	var exporter sync.WaitGroup
	exporter.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				_ = set.Export(context.Background(), &copyMetricsExporter{}, 0)
			}
		}
	})
	for range 4 {
		pushers.Go(func() {
			for range 200 {
				ld := pushLogs(map[string][]string{"web": {"x one", "x two"}})
				if _, forward := s.applyLogChain(ld); !forward {
					t.Error("payload unexpectedly emptied")
					return
				}
				// What an in-place transform does during ExportLogs.
				rl := ld.ResourceLogs().At(0)
				rl.Resource().Attributes().PutStr("service.name", "transformed")
				rl.Resource().Attributes().PutStr("extra", "attr")
			}
		})
	}
	pushers.Wait()
	close(stop)
	exporter.Wait()
}
