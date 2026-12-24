// SPDX-License-Identifier: MIT

package logchain

import (
	"reflect"
	"testing"
)

// The events reader gates its observation proof on CountsRecords: a false "no" re-counts
// every buffered event on each redelivering restart.
//
// A new Config field fails this test until it is classified here; one that counts also
// belongs in Input.Observed's list.
func TestCountsRecordsNamesEveryCountingField(t *testing.T) {
	countsNothing := map[string]bool{
		"LogAttrs": true,
	}
	if (Config{}).CountsRecords() {
		t.Fatal("the zero Config counts records")
	}
	typ := reflect.TypeFor[Config]()
	for i := range typ.NumField() {
		f := typ.Field(i)
		var c Config
		v := reflect.ValueOf(&c).Elem().Field(i)
		switch f.Type.Kind() {
		case reflect.Pointer:
			v.Set(reflect.New(f.Type.Elem()))
		case reflect.Bool:
			v.SetBool(true)
		default:
			t.Fatalf("Config.%s is a %s; teach this test to set it, then decide whether it counts records",
				f.Name, f.Type)
		}
		if got, want := c.CountsRecords(), !countsNothing[f.Name]; got != want {
			t.Errorf("Config{%s} CountsRecords = %v, want %v: a field that moves a per-record counter "+
				"must be named by CountsRecords (and gated by Input.Observed); one that moves none belongs "+
				"in countsNothing", f.Name, got, want)
		}
	}
}
