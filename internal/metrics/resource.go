// SPDX-License-Identifier: MIT

package metrics

import (
	"github.com/JohanLindvall/haste/xxh3"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/clip"
)

// A resource's IDENTITY is the label set resourceIdentity builds. resourceString
// renders it and resAccum folds it, and the two must agree: a series hashed as one
// identity and rendered as another exports duplicate points, and nothing reports it.
//
// The rules (drop empties, truncate values, last value wins) live in labels.set; do not
// restate them in a separate fold. Values are cut with a reslice, not set()'s copy,
// because this label set does not outlive the call.
func resourceIdentity(res pcommon.Map, into labels) labels {
	ls := into
	res.Range(func(k string, v pcommon.Value) bool {
		s := v.AsString()
		ls = ls.set(k, clip.Label(s))
		return true
	})
	return ls
}

// resAccum folds a resource's identity into an accumulator in the resource hash domain
// (combineResHash).
func (l labels) resAccum() xxh3.Uint128 {
	var rk xxh3.Uint128
	for _, e := range l {
		rk = xor128(rk, combineResHash(strHash(e.key), strHash(e.value)))
	}
	return rk
}

// resourceIdentityAttrs bounds resourceAccum's fast path, which proves key uniqueness
// with a stack table. Wider resources take the materializing path, which is correct for
// any input but quadratic, with one allocation. That is a performance bound, not a limit
// on what is accepted: a script's emit_metric can bring up to 1024 attributes. A larger
// table would cost every fold a longer frame clear.
const resourceIdentityAttrs = 64

// resourceAccum is the order-independent hash accumulator of a resource's attributes. It
// always equals the resAccum of the identity the resource RENDERS.
//
// XOR cancels a pair folded twice, and a wire resource may legally repeat a key; one
// reaches here through EmitDirect, where nothing has deduplicated it. So the one-pass
// fold is used only while it proves the keys unique, and otherwise the identity is
// materialized. A hash collision or a wide resource merely takes that slower path.
func resourceAccum(res pcommon.Map) xxh3.Uint128 {
	var seen [resourceIdentityAttrs]xxh3.Uint128
	n := 0
	unique := true
	var rk xxh3.Uint128
	res.Range(func(k string, v pcommon.Value) bool {
		s := v.AsString()
		if k == "" || s == "" {
			// set() drops these, so the hash must too.
			return true
		}
		hk := strHash(k)
		for i := 0; i < n; i++ {
			if seen[i] == hk {
				unique = false
				return false
			}
		}
		if n == len(seen) {
			unique = false // too wide to prove
			return false
		}
		seen[n] = hk
		n++
		// Hash the TRUNCATED value, as set() keeps it.
		rk = xor128(rk, combineResHash(hk, strHash(clip.Label(s))))
		return true
	})
	if !unique {
		return resourceIdentity(res, make(labels, 0, res.Len())).resAccum()
	}
	return rk
}

// resourceFold is a resource with what an observation derives from it, resolved once
// per resource (Bind).
//
// ident is only a hint: left nil, it costs time but keys the same series. It is
// READ-ONLY and shared, so never set() into it: an append into its spare capacity would
// rewrite the identity under other observations.
type resourceFold struct {
	res   pcommon.Map
	accum xxh3.Uint128
	ident labels
}

// identity is the resource's last-wins label set, computed here if Bind did not.
func (r resourceFold) identity() labels {
	if r.ident != nil {
		return r.ident
	}
	return resourceIdentity(r.res, make(labels, 0, r.res.Len()))
}

// resLabelsAccum folds the extra resource labels with resourceString's override
// semantics: a label replacing a resource key also cancels the replaced pair, so the
// hash keys the MERGED set.
//
// It must cancel the value the resource RENDERS, so it reads the identity. A
// pcommon.Map.Get returns the FIRST of a repeated key where the render keeps the last.
// Both sets were built through set(), so keys are unique and values truncated.
func resLabelsAccum(ident, extra labels) xxh3.Uint128 {
	var rk xxh3.Uint128
	for _, e := range extra {
		if e.key == "" || e.value == "" {
			continue
		}
		hk := strHash(e.key)
		if s, _ := ident.get(e.key); s != "" {
			rk = xor128(rk, combineResHash(hk, strHash(s))) // self-inverse: folds the replaced pair back OUT
		}
		rk = xor128(rk, combineResHash(hk, strHash(e.value)))
	}
	return rk
}

// resourceString serializes a resource plus any extra resource labels into the sorted
// label string carried by a sample. For a series' cold path only.
func resourceString(res pcommon.Map, extra labels) string {
	ls := resourceIdentity(res, make(labels, 0, res.Len()+len(extra)))
	for _, e := range extra {
		ls = ls.set(e.key, e.value)
	}
	return ls.String()
}
