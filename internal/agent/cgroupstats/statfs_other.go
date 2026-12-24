// SPDX-License-Identifier: MIT

//go:build !linux

package cgroupstats

import "errors"

// fsMagic has no meaning off Linux; checkCgroup2 falls back to the
// cgroup.controllers probe, which keeps the package's tests runnable.
func fsMagic(string) (int64, error) { return 0, errors.ErrUnsupported }
