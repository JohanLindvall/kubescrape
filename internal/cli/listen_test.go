// SPDX-License-Identifier: MIT

package cli

import (
	"strings"
	"testing"
)

// A wildcard host contends with every address on its port, but two different hosts
// on one port do not: refusing those would make the dry run stricter than a real
// start.
func TestSameListenAddr(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{":4317", ":4317", true},
		{":4317", "0.0.0.0:4317", true}, // "" and 0.0.0.0 are one wildcard
		{":9090", "0.0.0.0:9090", true},
		{"0.0.0.0:4317", "[::]:4317", true}, // both wildcards
		{"127.0.0.1:4317", ":4317", true},   // the wildcard covers loopback
		{":04317", ":4317", true},           // one port, two spellings
		{":09090", ":9090", true},
		{"127.0.0.1:4317", "10.0.0.1:4317", false},
		{":4317", ":4318", false},
		{"", ":4317", false},     // empty disables the listener
		{"4317", ":4317", false}, // not host:port: CheckListeners refuses it by name
	} {
		if got := SameListenAddr(tc.a, tc.b); got != tc.want {
			t.Errorf("SameListenAddr(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
		if got := SameListenAddr(tc.b, tc.a); got != tc.want {
			t.Errorf("SameListenAddr(%q, %q) = %v, want %v (it must be symmetric)", tc.b, tc.a, got, tc.want)
		}
	}
}

// The refusal must name the flags, because net.Listen's own error names only the
// address.
func TestCheckListenersRefusesByFlagName(t *testing.T) {
	for _, tc := range []struct {
		name string
		ls   []Listener
		want []string // substrings; nil = accepted
	}{
		{"defaults", []Listener{{Flag: "-listen", Addr: ":8080"}, {Flag: "-metrics-listen", Addr: ":9090"}, {Flag: "-pprof-listen"}}, nil},
		{"all disabled", []Listener{{Flag: "-listen"}, {Flag: "-metrics-listen"}, {Flag: "-pprof-listen"}}, nil},
		{"different hosts, one port", []Listener{{Flag: "-a", Addr: "127.0.0.1:9090"}, {Flag: "-b", Addr: "10.0.0.1:9090"}}, nil},
		{"unparseable", []Listener{{Flag: "-listen", Addr: ":8080"}, {Flag: "-pprof-listen", Addr: "nonsense"}},
			[]string{"-pprof-listen", `"nonsense"`, "not a listen address"}},
		{"leading space", []Listener{{Flag: "-metrics-listen", Addr: " :9090"}}, []string{"-metrics-listen", `" :9090"`, "whitespace"}},
		{"trailing space", []Listener{{Flag: "-metrics-listen", Addr: ":9090 "}}, []string{"-metrics-listen", `":9090 "`, "whitespace"}},
		{"only a space", []Listener{{Flag: "-metrics-listen", Addr: " "}}, []string{"-metrics-listen", `" "`, "whitespace"}},
		{"port out of range", []Listener{{Flag: "-metrics-listen", Addr: ":99999"}}, []string{"-metrics-listen", `":99999"`, "invalid port"}},
		{"negative port", []Listener{{Flag: "-metrics-listen", Addr: ":-1"}}, []string{"-metrics-listen", `":-1"`, "invalid port"}},
		{"unknown port name", []Listener{{Flag: "-metrics-listen", Addr: ":abc"}}, []string{"-metrics-listen", `":abc"`, "unknown port"}},
		{"known port name", []Listener{{Flag: "-metrics-listen", Addr: ":http"}}, nil},
		{"ephemeral port", []Listener{{Flag: "-metrics-listen", Addr: "127.0.0.1:0"}}, nil},
		{"one address twice", []Listener{{Flag: "-metrics-listen", Addr: ":9090"}, {Flag: "-pprof-listen", Addr: ":9090", Note: PprofNote}},
			[]string{"-metrics-listen", "-pprof-listen", `are both ":9090"`, "address already in use", "goroutine stacks"}},
		{"one socket spelled two ways", []Listener{{Flag: "-listen", Addr: ":9090"}, {Flag: "-metrics-listen", Addr: "0.0.0.0:9090"}},
			[]string{"-listen", "-metrics-listen", `":9090"`, `"0.0.0.0:9090"`, "one socket"}},
		{"zero-padded port", []Listener{{Flag: "-metrics-listen", Addr: ":09090"}, {Flag: "-pprof-listen", Addr: ":9090"}},
			[]string{"-metrics-listen", "-pprof-listen"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckListeners(tc.ls)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("accepted a layout the bind refuses")
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not name %q", err, w)
				}
			}
		})
	}
}
