// SPDX-License-Identifier: MIT

package scrape

// appendTargetURL restates net.JoinHostPort to avoid its allocation. The URL is
// a target's identity, so any difference would split one target in two or merge
// two into one.

import (
	"net"
	"strconv"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func TestTargetURLMatchesNetJoinHostPort(t *testing.T) {
	ips := []string{
		"10.1.2.3",
		"0.0.0.0",
		"255.255.255.255",
		"", // an unscheduled pod: no IP yet
		"fd00::7",
		"::1",
		"::",
		"2001:db8:85a3::8a2e:370:7334",
		"fe80::1%eth0",    // a zoned literal still contains ':' and brackets
		"::ffff:10.1.2.3", // IPv4-mapped
		"not-an-ip",       // whatever the kubelet reported
		"host.with.dots",  //
	}
	ports := []int32{0, 1, 80, 9090, 8443, 65535, -1}
	paths := []string{"/metrics", "", "/", "/a/very/long/path/that/pushes/past/the/stack/scratch/buffer/" +
		"0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789"}
	schemes := []string{"http", "https"}

	for _, ip := range ips {
		for _, port := range ports {
			for _, path := range paths {
				for _, scheme := range schemes {
					want := scheme + "://" + net.JoinHostPort(ip, strconv.Itoa(int(port))) + path
					pod := kubemeta.Pod{PodIP: ip}
					if got := targetURL(pod, scheme, path, port); got != want {
						t.Fatalf("targetURL(%q, %q, %q, %d) = %q, want %q", ip, scheme, path, port, got, want)
					}
					tgt := makeTarget(pod, scheme, path, port)
					if tgt.URL != want {
						t.Fatalf("makeTarget URL = %q, want %q", tgt.URL, want)
					}
					if wantAddr := net.JoinHostPort(ip, strconv.Itoa(int(port))); tgt.Address != wantAddr {
						t.Fatalf("makeTarget(%q, %d).Address = %q, want %q", ip, port, tgt.Address, wantAddr)
					}
				}
			}
		}
	}
}

// The URL is rendered for every monitor endpoint resolving to a pod, before any
// target is built, so it may allocate only the returned string.
func TestTargetURLIsOneAllocation(t *testing.T) {
	if testrace.Enabled {
		t.Skip("allocation budgets are meaningless under -race")
	}
	pod := kubemeta.Pod{PodIP: "10.244.3.17"}
	if got := testing.AllocsPerRun(200, func() {
		urlSink = targetURL(pod, "http", "/metrics", 9090)
	}); got != 1 {
		t.Errorf("targetURL allocations = %v, want 1.\n"+
			"net.JoinHostPort + strconv.Itoa + concatenation is three; an alloc profile of a "+
			"colliding-monitor derivation found those at 78%% of every object it allocated.", got)
	}
	// An IPv6 literal takes the bracketing branch.
	pod6 := kubemeta.Pod{PodIP: "fd00::7"}
	if got := testing.AllocsPerRun(200, func() {
		urlSink = targetURL(pod6, "https", "/metrics", 8443)
	}); got != 1 {
		t.Errorf("targetURL allocations for an IPv6 pod = %v, want 1", got)
	}
}

var urlSink string
