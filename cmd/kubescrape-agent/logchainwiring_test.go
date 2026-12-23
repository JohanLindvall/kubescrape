// SPDX-License-Identifier: MIT

package main

import (
	"reflect"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// A logchain.Config field that pipelines.logChain forgets would silently reach
// none of the producers.
func TestLogChainCarriesEveryLever(t *testing.T) {
	old := *enrichOn
	defer func() { *enrichOn = old }()
	*enrichOn = true
	p := &pipelines{
		scrub:      &logscrub.Scrubber{},
		logAttrs:   &logattrs.Extractor{},
		logMetrics: &metrics.DynamicMetricSet{},
		logRules:   &logline.LineFilter{},
	}
	v := reflect.ValueOf(p.logChain())
	for i := range v.NumField() {
		if v.Field(i).IsZero() {
			t.Errorf("pipelines.logChain leaves logchain.Config.%s unset: the tailer, journald, events and "+
				"Azure producers would never see it", v.Type().Field(i).Name)
		}
	}
}
