// SPDX-License-Identifier: MIT

//go:build linux

package cgroupstats

import "syscall"

// fsMagic returns the filesystem magic of the mount holding path. The field's
// width varies by architecture, hence the conversion.
func fsMagic(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	return int64(st.Type), nil
}
