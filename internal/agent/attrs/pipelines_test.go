// SPDX-License-Identifier: MIT

package attrs

import (
	"reflect"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// A *Builder field missing from pipelineNames or NewBuilders' table stays nil, and Build
// on nil silently means defaults only. Each section carries a static attribute naming it,
// so a swapped assignment fails too.
func TestEveryBuildersFieldIsAssignedItsOwnPipeline(t *testing.T) {
	cfg := &Config{Pipelines: map[string]*Config{}}
	for _, name := range pipelineNames {
		cfg.Pipelines[name] = &Config{Static: map[string]string{"test.pipeline": name}}
	}
	b, err := NewBuilders(cfg, nil)
	if err != nil {
		t.Fatalf("NewBuilders: %v", err)
	}
	v := reflect.ValueOf(b).Elem()
	builderType := reflect.TypeFor[*Builder]()
	fields := 0
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if f.Type != builderType {
			continue
		}
		fields++
		pb := v.Field(i).Interface().(*Builder)
		if pb == nil {
			t.Errorf("Builders.%s is never assigned by NewBuilders: its pipeline would silently build defaults only", f.Name)
			continue
		}
		res := pcommon.NewResource()
		pb.Build(res, Context{})
		got, _ := res.Attributes().Get("test.pipeline")
		if want := strings.ToLower(f.Name); got.Str() != want {
			t.Errorf("Builders.%s builds with the %q pipeline's config, want %q", f.Name, got.Str(), want)
		}
	}
	if fields != len(pipelineNames) {
		t.Errorf("Builders has %d *Builder fields but pipelineNames lists %d pipelines", fields, len(pipelineNames))
	}
}
