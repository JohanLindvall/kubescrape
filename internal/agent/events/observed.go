// SPDX-License-Identifier: MIT

package events

// obsKey identifies one occurrence of an event, so that a re-delivery after a watch restart
// is not counted again (logchain.Input.Observed). A repeat is the same object under a new
// resourceVersion, and so a new key.
//
// An entry with neither half claims nothing: claiming too little counts twice, but claiming
// too much destroys observations invisibly.
type obsKey struct {
	uid string
	rv  string
}

func (k obsKey) valid() bool { return k.uid != "" || k.rv != "" }

// tracksObservation reports whether the chain counts anything per record; if not, the set
// is not maintained. Scrub counts too: ingest reads the set.
func (r *Reader) tracksObservation() bool {
	return r.cfg.Chain.CountsRecords()
}

// wasObserved reports whether the per-record chain already ran over this occurrence.
func (r *Reader) wasObserved(k obsKey) bool {
	if !k.valid() {
		return false
	}
	_, ok := r.observed[k]
	return ok
}

// markObserved records that the chain has run over these entries. Call it after the whole
// render: marking one by one would suppress a second entry with the same key.
//
// Past the cap the set is cleared. What exceeds it belongs to entries that were never
// delivered again, and clearing costs at most one repeated observation.
func (r *Reader) markObserved(entries []entry) {
	if !r.tracksObservation() {
		return
	}
	if r.observed == nil {
		r.observed = make(map[obsKey]struct{}, len(entries))
	} else if len(r.observed)+len(entries) > r.retainCap() {
		clear(r.observed)
	}
	for i := range entries {
		if k := entries[i].okey; k.valid() {
			r.observed[k] = struct{}{}
		}
	}
}

// forgetObserved drops the keys of entries that settled or were shed, which also bounds the
// set. A later relist is a new delivery and is observed again. Do not call it when a stream
// restart clears the batch: those same entries come back.
func (r *Reader) forgetObserved(entries []entry) {
	if len(r.observed) == 0 {
		return
	}
	for i := range entries {
		delete(r.observed, entries[i].okey)
	}
}
