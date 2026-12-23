// SPDX-License-Identifier: MIT

package store

// The pod-IP index and the precedence rule between pods claiming one address.

import (
	"slices"

	"github.com/JohanLindvall/kubescrape/internal/peerip"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// claimPodIPLocked updates the live-pod IP index for one upsert: it claims
// every address the pod may hold and releases the ones it no longer reports.
// noEvidence marks a claim that does not show when the address was acquired;
// see claimOneIPLocked.
func (s *Store) claimPodIPLocked(rec *record, pod kubemeta.Pod, oldIPs []string, noEvidence bool) {
	// Every address: on a dual-stack cluster a connection can arrive from the
	// family status.podIP does not carry.
	addrs := podAddresses(pod)
	for _, ip := range addrs {
		s.claimOneIPLocked(rec, ip, oldIPs, noEvidence)
	}
	for _, old := range oldIPs {
		if old == "" || slices.Contains(addrs, old) {
			continue
		}
		s.releaseIPLocked(rec, old)
	}
}

// rawIPs lists the canonical forms of the addresses a pod's status reports. The
// claim and release paths must both use this list, or a claimed address is
// never released. The keys are canonical because lookups arrive in peerip's
// form; the served model keeps the original spelling.
//
// It copies only when a spelling changes, since it runs under the store's
// exclusive lock. The result may ALIAS pod.PodIPs: read-only.
func rawIPs(pod kubemeta.Pod) []string {
	ips := pod.PodIPs
	if len(ips) == 0 && pod.PodIP != "" {
		ips = []string{pod.PodIP}
	}
	for i, ip := range ips {
		c := peerip.Canonical(ip)
		if c == ip {
			continue
		}
		out := make([]string, len(ips))
		copy(out, ips[:i])
		out[i] = c
		for j := i + 1; j < len(ips); j++ {
			out[j] = peerip.Canonical(ips[j])
		}
		return out
	}
	return ips
}

// podAddresses returns the addresses a pod may claim, or nil for a hostNetwork
// or finished pod. Like rawIPs, the result may alias pod.PodIPs.
func podAddresses(pod kubemeta.Pod) []string {
	if pod.HostNetwork || kubemeta.FinishedPhase(pod.Phase) {
		return nil
	}
	ips := rawIPs(pod)
	// Canonical, to compare equal to the pod addresses.
	host := peerip.Canonical(pod.HostIP)
	// Copy only when an address has to go; see rawIPs.
	for i, ip := range ips {
		// A hostNetwork pod whose status.hostIP is not populated yet would
		// otherwise claim the node address.
		if ip != "" && ip != host {
			continue
		}
		out := make([]string, 0, len(ips)-1)
		out = append(out, ips[:i]...)
		for _, ip := range ips[i+1:] {
			if ip != "" && ip != host {
				out = append(out, ip)
			}
		}
		return out
	}
	return ips
}

// recordAddresses returns every address a record may have claimed, including
// for a pod that has since finished: its claims still need releasing.
func recordAddresses(rec *record) []string {
	return rawIPs(rec.pod)
}

// releaseIPLocked drops rec's claim on one address and promotes a survivor,
// which would otherwise stay unresolvable until its next real upsert.
func (s *Store) releaseIPLocked(rec *record, ip string) {
	s.dropClaimantLocked(ip, rec)
	if s.byPodIP[ip] == rec {
		delete(s.byPodIP, ip)
		s.promoteIPClaimantLocked(ip, rec)
	}
}

// claimOneIPLocked applies the claim rules for one of a pod's addresses. The
// LATER ACQUIRER holds it (ipSeq): pod IPs are recycled, and a stale pod's
// status updates keep reporting an address already handed to another pod.
//
// A terminating pod gets no lower precedence, because it holds its address
// until its sandbox is torn down; its deletion releases the address and
// promotes a survivor. Preferring the live pod would let a stale one take the
// address back from a later acquirer that is draining.
//
// ipSeq is evidence only of transitions this store observed. A pod first seen
// ALREADY DRAINING (after a restart, in list order) sets noEvidence and gets no
// sequence, so it never displaces another claimant. Two LIVE pods first seen
// with one address are ordered by delivery, so after a restart the wrong one may
// win; noteContested counts them.
//
// An address that leaves a pod's status and returns counts as a new
// acquisition; the status cannot tell the two apart
// (TestAnAddressReportedAgainIsANewAcquisition).
func (s *Store) claimOneIPLocked(rec *record, ip string, oldIPs []string, noEvidence bool) {
	s.addClaimantLocked(ip, rec)
	if !noEvidence && !slices.Contains(oldIPs, ip) {
		s.ipSeq++
		rec.ipSeq = s.ipSeq
	}
	cur := s.byPodIP[ip]
	switch {
	case cur == nil || cur == rec:
		s.byPodIP[ip] = rec
	case beatsClaimant(cur, rec):
		s.noteContested(rec, cur)
		s.byPodIP[ip] = rec
	default:
		// rec only re-asserts an address that a later pod took. Letting the
		// last write win would mis-attribute peer-IP lookups after any status
		// update of a stale pod.
		s.noteContested(rec, cur)
	}
}

// promoteIPClaimantLocked points byPodIP[ip] at the best surviving claimant
// after the holder released the address, by the same eligibility and precedence
// as a claim.
//
// skip is the record that released the address and must never win it back: a
// pod being deleted still looks live here, and would then resolve by IP
// forever. The caller has already dropped it from ipClaimants, but this must
// not depend on call order
// (TestPromotionNeverReturnsTheAddressToTheRecordThatReleasedIt).
func (s *Store) promoteIPClaimantLocked(ip string, skip *record) {
	var pick *record
	for _, r := range s.ipClaimants[ip] {
		if r == skip { // released the IP; never a candidate to re-take it
			continue
		}
		if !r.expireAt.IsZero() { // tombstoned: not live
			continue
		}
		if !slices.Contains(podAddresses(r.pod), ip) {
			continue
		}
		if pick == nil || beatsClaimant(pick, r) {
			pick = r
		}
	}
	if pick != nil {
		s.byPodIP[ip] = pick
	}
}

// beatsClaimant reports whether candidate should displace cur for an address:
// the later acquisition wins. Claim and promotion must share this rule.
func beatsClaimant(cur, candidate *record) bool {
	return candidate.ipSeq > cur.ipSeq
}

// addClaimantLocked records that rec currently reports ip.
func (s *Store) addClaimantLocked(ip string, rec *record) {
	m := s.ipClaimants[ip]
	if m == nil {
		m = make(map[string]*record, 1)
		s.ipClaimants[ip] = m
	}
	m[rec.pod.UID] = rec
}

// dropClaimantLocked forgets rec's claim on ip, removing the entry once nobody
// reports it, so that recycled IPs do not grow the map.
func (s *Store) dropClaimantLocked(ip string, rec *record) {
	m := s.ipClaimants[ip]
	if m == nil {
		return
	}
	if cur, ok := m[rec.pod.UID]; ok && cur == rec {
		delete(m, rec.pod.UID)
	}
	if len(m) == 0 {
		delete(s.ipClaimants, ip)
	}
}

// noteContested counts an address claimed by two LIVE pods, when a lookup may
// have answered with the wrong one. Hand-offs from a terminating pod are the
// ordinary release and are not counted.
func (s *Store) noteContested(rec, cur *record) {
	if rec.terminating || cur.terminating {
		return
	}
	s.ipContested.Add(1)
}

// ContestedPodIPs counts pod-IP claims decided between two live pods. Published
// through obs.RegisterStoreAnomalies.
func (s *Store) ContestedPodIPs() int64 { return s.ipContested.Load() }
