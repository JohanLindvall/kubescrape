// SPDX-License-Identifier: MIT

package promscrape

import "github.com/JohanLindvall/kubescrape/pkg/promparse"

// The exposition parser is pkg/promparse; these aliases let the scrape pipeline
// use its types unqualified.
type (
	Sample     = promparse.Sample
	SampleRole = promparse.SampleRole
	Label      = promparse.Label
	Exemplar   = promparse.Exemplar
)

const (
	RoleGauge           = promparse.RoleGauge
	RoleCounter         = promparse.RoleCounter
	RoleHistogramBucket = promparse.RoleHistogramBucket
	RoleHistogramSum    = promparse.RoleHistogramSum
	RoleHistogramCount  = promparse.RoleHistogramCount
	RoleSummaryQuantile = promparse.RoleSummaryQuantile
	RoleSummarySum      = promparse.RoleSummarySum
	RoleSummaryCount    = promparse.RoleSummaryCount

	// Bounds for the per-scrape memos in filter.go.
	maxTrackedFamilies = promparse.MaxTrackedFamilies
	maxInternedValues  = promparse.MaxInternedValues

	// Both fronts bound the same quadratic dedupe scan by this.
	maxLabelsPerSample = promparse.MaxLabelsPerSample

	// The protobuf front applies the text parser's exemplar bound and HELP/UNIT
	// budget, so both fronts describe the same families (see protoMetaBudget).
	maxExemplarLabelSetRunes = promparse.MaxExemplarLabelSetRunes
	maxMetaBytes             = promparse.MaxMetaBytes
	invalidUTF8Replacement   = promparse.InvalidUTF8Replacement
)

// ErrTooManySamples is returned when a scrape exceeds its sample budget.
var ErrTooManySamples = promparse.ErrTooManySamples

var copyExemplar = promparse.CopyExemplar
