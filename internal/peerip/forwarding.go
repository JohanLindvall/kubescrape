// SPDX-License-Identifier: MIT

package peerip

import (
	"net/http"
	"slices"
)

// forwardingHeaders are the headers a hop sets when it re-originates a request:
// any one present means the connection's address is not the caller's. The
// metadata service's /v1/self and the agent's debug guard must refuse on the
// same evidence. Via is the one RFC 9110 §7.6.3 requires a proxy to add.
//
// Names must be in net/http's canonical form: ForwardingHeader indexes the
// header map directly.
var forwardingHeaders = []string{"Forwarded", "Via", "X-Forwarded-For", "X-Real-Ip"}

// ForwardingHeaders returns a copy of the header names ForwardingHeader tests
// for, in its order.
func ForwardingHeaders() []string { return slices.Clone(forwardingHeaders) }

// ForwardingHeader names the first forwarding header h carries, or "".
//
// Presence, not value: an empty X-Forwarded-For still declares a hop. The value
// is never read for an address, so a caller can only refuse itself with one.
func ForwardingHeader(h http.Header) string {
	for _, name := range forwardingHeaders {
		if _, ok := h[name]; ok {
			return name
		}
	}
	return ""
}
