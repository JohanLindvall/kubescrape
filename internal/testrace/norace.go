// SPDX-License-Identifier: MIT

//go:build !race

// Package testrace reports whether the binary was built with the race detector.
// Import it only from tests: the detector adds allocations, so allocation budgets
// skip under it rather than being widened.
package testrace

const Enabled = false
