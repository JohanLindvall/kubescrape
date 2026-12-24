// SPDX-License-Identifier: MIT

//go:build !linux

package cgroupstats

import "os"

// dirBufBytes is unused off Linux.
const dirBufBytes = 4096

// subdirs is the portable form, so that the package builds and its tests run off
// Linux.
func subdirs(dir string, _ []byte) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	return out, nil
}
