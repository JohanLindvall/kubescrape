// SPDX-License-Identifier: MIT

package cli

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// Listener is one address a process will bind and the flag that named it, spelled
// with its dash. Note, when set, is appended to a collision message.
type Listener struct {
	Flag string
	Addr string
	Note string
}

// PprofNote is the Note for -pprof-listen.
const PprofNote = " -pprof-listen is its own port on purpose: profiles expose goroutine stacks and heap contents, so it is the port to firewall or bind to localhost."

// CheckListeners refuses, by flag name, a non-empty address that is not host:port
// with a valid port, and two listeners that would contend for one socket. An address
// that parses can still fail at bind, whose error does not name the flag. An empty
// address disables its listener; whether that is legal for a flag is the caller's to
// decide.
func CheckListeners(ls []Listener) error {
	for _, l := range ls {
		if l.Addr == "" {
			continue
		}
		// The bind uses the address as given, so trimming here would hide the failure.
		if strings.TrimSpace(l.Addr) != l.Addr {
			return fmt.Errorf("%s %q is not a listen address: remove the surrounding whitespace", l.Flag, l.Addr)
		}
		_, port, err := net.SplitHostPort(l.Addr)
		if err == nil {
			// net.Listen's own lookup, so a named port such as ":http" stays legal.
			_, err = net.LookupPort("tcp", port)
		}
		if err != nil {
			return fmt.Errorf("%s %q is not a listen address: %w (want host:port, or :port for every interface)", l.Flag, l.Addr, err)
		}
	}
	for i := range ls {
		for _, other := range ls[i+1:] {
			if !SameListenAddr(ls[i].Addr, other.Addr) {
				continue
			}
			note := ls[i].Note
			if other.Note != note {
				note += other.Note
			}
			both := fmt.Sprintf("are both %q", ls[i].Addr)
			if ls[i].Addr != other.Addr {
				both = fmt.Sprintf("(%q and %q) name one socket", ls[i].Addr, other.Addr)
			}
			return fmt.Errorf("%s and %s %s: whichever binds second fails with `address already in use` and takes the process down.%s",
				ls[i].Flag, other.Flag, both, note)
		}
	}
	return nil
}

// SameListenAddr reports whether two listen addresses would contend for one
// socket: the same port, and equal hosts or one a wildcard. An empty or invalid
// address collides with nothing.
func SameListenAddr(a, b string) bool {
	ha, pa, ok := splitListen(a)
	if !ok {
		return false
	}
	hb, pb, ok := splitListen(b)
	if !ok || pa != pb {
		return false
	}
	return ha == hb || wildcardHost(ha) || wildcardHost(hb)
}

// splitListen splits a listen address into host and normalised port.
func splitListen(addr string) (host, port string, ok bool) {
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", "", false
	}
	// ":04317" and ":4317" are one port; a named port is compared as written.
	if n, err := strconv.Atoi(p); err == nil {
		p = strconv.Itoa(n)
	}
	return h, p, true
}

// wildcardHost reports whether a listen host covers every local address.
func wildcardHost(h string) bool {
	switch h {
	case "", "0.0.0.0", "::":
		return true
	}
	return false
}
