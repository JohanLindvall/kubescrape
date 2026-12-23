// SPDX-License-Identifier: MIT

package server

import "github.com/JohanLindvall/kubescrape/internal/servicemonitors"

// monitorOffers records which monitor endpoint declarations were already
// offered to which URL for one pod, so each is offered exactly once.
//
// The sweep walks monitor endpoints once per matched Service, and
// scrape.MergeMonitorEndpoint is a fold: a second offer of the same declaration
// would append its relabel chain and count its auth conflict again. The merge
// cannot detect a repeat itself, since a target does not record fold
// boundaries.
//
// The key is the endpoint's pointer into the indexed monitor (the same for every
// Service that monitor selects) plus the URL: one endpoint may resolve to
// different URLs through two Services, and those are two targets.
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
