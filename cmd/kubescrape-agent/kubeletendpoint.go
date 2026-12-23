// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// kubeletBase normalises -kubelet-endpoint into a base URL net/http accepts, or
// reports why it cannot. Empty stays empty: the kubelet scrapes are not scheduled.
//
// It brackets a bare IPv6 host, which `https://$(NODE_IP):10250` expands to on an
// IPv6 node and net/url refuses. The manifests cannot do it: brackets around an
// IPv4 address are refused too.
func kubeletBase(ep string) (string, error) {
	// Never trimmed: reading whitespace as "not configured" would silently disable
	// the kubelet scrapes.
	if ep == "" {
		return "", nil
	}
	u, err := url.Parse(ep)
	if err == nil && u.Host != "" {
		// `//node:10250` and `ftp://node` parse with a host too, but http.Client
		// refuses them.
		if err = kubeletScheme(u.Scheme); err == nil {
			return ep, nil
		}
	} else if fixed, ok := bracketIPLiteralHost(ep); ok {
		// Re-parsed, so that the repair cannot merely move the failure.
		if v, verr := url.Parse(fixed); verr == nil && v.Host != "" {
			if serr := kubeletScheme(v.Scheme); serr != nil {
				err = serr
			} else {
				return fixed, nil
			}
		}
	}
	if err == nil {
		// A scheme-less `10.0.0.5:10250` parses without an authority.
		err = errors.New("no scheme://host — a bare host:port is read as a URL scheme, not an address")
	}
	return "", fmt.Errorf("-kubelet-endpoint=%q is not a base URL the agent can request (%v): all three kubelet scrapes build every request from it, so each would fail before it is issued. "+
		"Write it as scheme://host[:port] — an IPv6 host may be bare (https://fd00:10::5:10250, which is what $(NODE_IP) expands to on an IPv6 node) or bracketed; an IPv4 host or a name must NOT be bracketed", ep, err)
}

// kubeletScheme refuses a scheme http.Client cannot request. url.Parse has
// already lowercased it.
func kubeletScheme(scheme string) error {
	switch scheme {
	case "http", "https":
		return nil
	case "":
		return errors.New("no scheme — a //host:port endpoint names no protocol for the request to use")
	default:
		return fmt.Errorf("scheme %q is not http or https", scheme)
	}
}

// bracketIPLiteralHost re-forms scheme://host[:port] with the host bracketed when
// it is an unbracketed IPv6 literal, returning false for everything else.
//
// Try host-plus-port first: `fd00::1:8443` is also a valid address, and reading it
// as one swallows the port, so every scrape dials a wrong host.
func bracketIPLiteralHost(ep string) (string, bool) {
	scheme, rest, ok := strings.Cut(ep, "://")
	if !ok {
		return "", false
	}
	authority, tail := rest, ""
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		authority, tail = rest[:i], rest[i:]
	}
	// Userinfo would make the split ambiguous. An IPv4 or DNS authority has at most
	// one colon and must not be bracketed.
	if strings.Contains(authority, "@") || strings.Count(authority, ":") < 2 {
		return "", false
	}
	if i := strings.LastIndex(authority, ":"); i >= 0 {
		if host, port := authority[:i], authority[i+1:]; allDigits(port) && net.ParseIP(host) != nil {
			return scheme + "://" + net.JoinHostPort(host, port) + tail, true
		}
	}
	if ip := net.ParseIP(authority); ip != nil {
		return scheme + "://[" + authority + "]" + tail, true
	}
	return "", false
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
