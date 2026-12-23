// SPDX-License-Identifier: MIT

package peerip

import (
	"net/http"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func TestPeerIPCanonicalises(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ addr, want string }{
		{"10.0.0.1:34512", "10.0.0.1"},
		{"[fd00::1]:34512", "fd00::1"},
		{"[fe80::1%eth0]:34512", "fe80::1"},       // zone stripped: the store keys bare IPs
		{"[::ffff:10.1.2.3]:34512", "10.1.2.3"},   // 4-in-6 unmapped to the form status.podIP reports
		{"[2001:0db8::0:1]:34512", "2001:db8::1"}, // canonicalised, as the API server reports it
		{"10.0.0.1", "10.0.0.1"},                  // no port
		{"", ""},
		{"not-an-ip:80", ""},
		{"kubescrape.monitoring:80", ""},
	} {
		if got := From(tc.addr); got != tc.want {
			t.Errorf("From(%q) = %q, want %q", tc.addr, got, tc.want)
		}
	}
}

// The `peer` log value is the index key, so a grep for one sender matches every
// line about it; the raw address appears, clipped, only when there is no IP.
func TestForLogRendersTheCanonicalIPOrTheClippedRawAddress(t *testing.T) {
	t.Parallel()
	long := "@" + strings.Repeat("x", 200)
	for _, tc := range []struct{ addr, want string }{
		{"10.0.0.1:34512", "10.0.0.1"},
		{"10.0.0.1", "10.0.0.1"},
		{"[FD00::0:7%eth0]:34512", "fd00::7"},
		{"[::ffff:10.1.2.3]:1", "10.1.2.3"},
		{"@", "@"}, // a Unix-socket peer: raw
		{"", ""},
		{long, long[:maxLogPeerBytes] + "…"},
	} {
		if got := ForLog(tc.addr); got != tc.want {
			t.Errorf("ForLog(%q) = %q, want %q", tc.addr, got, tc.want)
		}
	}
}

func TestCanonical(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ ip, want string }{
		{"10.1.2.3", "10.1.2.3"},
		{"::ffff:10.1.2.3", "10.1.2.3"},
		{"FD00::7", "fd00::7"},
		{"fd00:0:0:0:0:0:0:7", "fd00::7"},
		{"fe80::1%eth0", "fe80::1"},
		{"", ""},
		{"not-an-ip", "not-an-ip"},
	} {
		if got := Canonical(tc.ip); got != tc.want {
			t.Errorf("Canonical(%q) = %q, want %q", tc.ip, got, tc.want)
		}
	}

	// From must return the key Canonical made, or a lookup misses the index.
	if got, want := From("[::ffff:10.1.2.3]:34512"), Canonical("::ffff:10.1.2.3"); got != want {
		t.Errorf("From = %q but the index key is %q", got, want)
	}
}

// Canonical runs twice per pod upsert under the store's exclusive write lock,
// so it must not allocate for a canonical address or an empty one. Not
// t.Parallel: AllocsPerRun must not run beside another test.
func TestCanonicalIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	for _, ip := range []string{"10.1.2.3", "fd00::7", "", "2001:db8::1"} {
		got := testing.AllocsPerRun(200, func() {
			sink = Canonical(ip)
		})
		if got != 0 {
			t.Errorf("Canonical(%q) allocates %v times per call, want 0", ip, got)
		}
	}
}

// sink keeps the result live, so the call is not eliminated.
var sink string

// ForwardingHeader indexes the header map directly, so a name not in net/http's
// canonical form would never match.
func TestForwardingHeaderNamesAreCanonical(t *testing.T) {
	t.Parallel()
	names := ForwardingHeaders()
	if len(names) == 0 {
		t.Fatal("no forwarding headers: every refusal built on them passes vacuously")
	}
	for _, h := range names {
		if got := http.CanonicalHeaderKey(h); got != h {
			t.Errorf("forwarding header %q is stored by net/http as %q: the refusal never fires for it", h, got)
		}
	}
}

// An empty value is still a hop that declared itself, and must be refused.
func TestForwardingHeaderIsDecidedByPresence(t *testing.T) {
	t.Parallel()
	if got := ForwardingHeader(http.Header{"Accept": {"*/*"}}); got != "" {
		t.Errorf("ForwardingHeader(no forwarding header) = %q, want \"\"", got)
	}
	for _, h := range ForwardingHeaders() {
		for _, v := range []string{"10.0.0.9", ""} {
			hdr := http.Header{}
			hdr.Set(h, v)
			if got := ForwardingHeader(hdr); got != h {
				t.Errorf("ForwardingHeader(%s: %q) = %q, want %q", h, v, got, h)
			}
		}
	}
}
