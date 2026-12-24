// SPDX-License-Identifier: MIT

package config

import "path"

// Glob validates a path.Match pattern at parse time.
//
// path.Match reports ErrBadPattern only when matching, where the callers read it as
// "no match", so an unvalidated bad pattern silently selects nothing. Matching
// against "" still parses the whole pattern.
func Glob(pattern string) error {
	_, err := path.Match(pattern, "")
	return err
}
