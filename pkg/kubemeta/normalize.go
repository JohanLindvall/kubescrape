// SPDX-License-Identifier: MIT

package kubemeta

import (
	"strings"
	"unicode"
)

// MaxContainerIDLen bounds a container-ID string accepted from a caller. Real
// runtime IDs are 64 hex characters; holding anything much longer would only
// serve memory amplification.
const MaxContainerIDLen = 256

// NormalizeContainerID strips the runtime scheme prefix from a container ID, so
// "containerd://abc", "docker://abc" and "abc" all normalize to "abc". It also
// tolerates a collapsed "containerd:/abc" form, as produced by HTTP path
// cleaning.
//
// It is idempotent, since an ID may be normalized again on another path. Hence
// the cut at the LAST colon and the space trim after the slashes.
func NormalizeContainerID(id string) string {
	id = strings.TrimSpace(id)
	if i := strings.LastIndexByte(id, ':'); i >= 0 {
		id = strings.TrimLeftFunc(id[i+1:], func(r rune) bool { return r == '/' || unicode.IsSpace(r) })
	}
	return id
}
