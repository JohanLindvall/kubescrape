// SPDX-License-Identifier: MIT

// Package peerip canonicalises a connection's remote address into the form the
// store's pod-IP index is keyed by. The store keys that index through Canonical
// and both the /v1/self lookup and the agent's peer-IP ingest fallback go
// through From, so index and lookup agree byte for byte.
//
// It also owns the forwarding headers a re-originating hop declares itself with
// (ForwardingHeader).
package peerip

import (
	"net"
	"net/netip"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/clip"
)

// From extracts the bare, canonical IP (see Canonical) from a connection's
// remote address ("10.0.0.1:34512", "[fe80::1%eth0]:34512", or a bare address),
// returning "" when it does not hold one.
func From(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr // no port (a unix socket peer will not parse anyway)
	}
	ip, ok := canonical(host)
	if !ok {
		return ""
	}
	return ip
}

// maxLogPeerBytes bounds a raw, unparseable peer address in a log line.
const maxLogPeerBytes = 96

// ForLog renders a remote address as the value of the `peer` log key: the bare
// canonical IP, without the ephemeral port, so one grep for a sender finds its
// lines from every listener. An address that does not parse is logged raw and
// clipped: it is then the only evidence of who connected.
func ForLog(remoteAddr string) string {
	if ip := From(remoteAddr); ip != "" {
		return ip
	}
	return clip.Ellipsis(remoteAddr, maxLogPeerBytes)
}

// Canonical applies the same normalisation to a bare address: the zone is
// dropped, an IPv4-mapped IPv6 address is unmapped, and an IPv6 address is
// lower-cased and compressed. An address that does not parse is returned
// unchanged: it is still a key, and index and lookup must agree on it too.
func Canonical(ip string) string {
	if c, ok := canonical(ip); ok {
		return c
	}
	return ip
}

// addrTextMax exceeds the longest address text netip renders (39 bytes, the
// zone being stripped first), so the stack buffer never spills to the heap.
const addrTextMax = 48

func canonical(host string) (string, bool) {
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	if host == "" {
		// ParseAddr would allocate an error, and pods with no HostIP take this
		// path under the store's write lock.
		return "", false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return "", false
	}
	// Return the original string when it is already canonical, the common
	// case: Addr.String would allocate, and this comparison does not copy.
	var buf [addrTextMax]byte
	rendered := addr.Unmap().AppendTo(buf[:0])
	if string(rendered) == host {
		return host, true
	}
	return string(rendered), true
}
