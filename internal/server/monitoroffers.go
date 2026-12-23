// SPDX-License-Identifier: MIT

package server

import "github.com/JohanLindvall/kubescrape/internal/servicemonitors"

// monitorOffers records which monitor endpoint declarations were already
// offered to which URL for one pod. Each must be offered once, because
// scrape.MergeMonitorEndpoint is a fold that cannot detect a repeat, and the sweep
// reaches an endpoint once per matched Service.
//
// The endpoint is keyed by its pointer into the indexed monitor, which is the same for
// every Service the monitor selects, so callers must not pass a copy. The key holds the
// URL too because one endpoint may resolve to different URLs through
// two Services, and those are two targets.
type monitorOffers struct {
	seen map[monitorOfferKey]struct{}
}

type monitorOfferKey struct {
	url string
	ep  *servicemonitors.Endpoint
}

// reset must be called per pod: two hostNetwork pods can share a node IP and so
// every URL on it, and a set carried across pods would suppress the second
// pod's first offer.
func (o *monitorOffers) reset() {
	clear(o.seen)
}

// first reports whether this is the first offer of this declaration to this URL
// for the current pod, and records it. On false the caller must skip the
// endpoint entirely.
func (o *monitorOffers) first(url string, ep *servicemonitors.Endpoint) bool {
	if o.seen == nil {
		o.seen = make(map[monitorOfferKey]struct{}, 4)
	}
	k := monitorOfferKey{url: url, ep: ep}
	if _, dup := o.seen[k]; dup {
		return false
	}
	o.seen[k] = struct{}{}
	return true
}
