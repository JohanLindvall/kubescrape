// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"syscall"
)

const (
	fileCPUStat    = "cpu.stat"
	fileMemCurrent = "memory.current"
	fileMemStat    = "memory.stat"

	// keyUsageUsec is cpu.stat's cumulative CPU time in microseconds. Looked up by
	// key, not position: the field list varies by kernel version.
	keyUsageUsec = "usage_usec"
	// keyInactiveFile is the term cadvisor subtracts from memory.current to get the
	// working set.
	keyInactiveFile = "inactive_file"
)

// readBufBytes is the size of the shared pread scratch. One page covers every
// field read here in one syscall, and it bounds the read: a file without the key
// in this many bytes is a counted error.
const readBufBytes = 4096

var (
	errFieldMissing = errors.New("cgroupstats: field not present in the file")
	errFieldTooFar  = fmt.Errorf("cgroupstats: field not within the first %d bytes of the file", readBufBytes)
	errNotANumber   = errors.New("cgroupstats: value is not an unsigned integer")
	errValueTooLong = fmt.Errorf("cgroupstats: whole-file value not terminated within the first %d bytes", readBufBytes)
)

// cgroupFDs are one container's three open descriptors, held for its lifetime so
// that sampling neither builds paths nor allocates. A pread at offset 0 restarts a
// kernfs seq_file, so each one is a fresh snapshot.
type cgroupFDs struct {
	cpuStat    int
	memCurrent int
	memStat    int
}

// openCgroupFDs opens the three files of one container cgroup directory, or none:
// a partial failure closes what was opened.
func openCgroupFDs(dir string) (cgroupFDs, error) {
	var fds cgroupFDs
	var err error
	if fds.cpuStat, err = openRO(filepath.Join(dir, fileCPUStat)); err != nil {
		return cgroupFDs{}, err
	}
	if fds.memCurrent, err = openRO(filepath.Join(dir, fileMemCurrent)); err != nil {
		_ = syscall.Close(fds.cpuStat)
		return cgroupFDs{}, err
	}
	if fds.memStat, err = openRO(filepath.Join(dir, fileMemStat)); err != nil {
		_ = syscall.Close(fds.cpuStat)
		_ = syscall.Close(fds.memCurrent)
		return cgroupFDs{}, err
	}
	return fds, nil
}

func (f cgroupFDs) close() {
	_ = syscall.Close(f.cpuStat)
	_ = syscall.Close(f.memCurrent)
	_ = syscall.Close(f.memStat)
}

// openRO opens one cgroup file read-only. syscall.Open returns a bare Errno, so
// the error is wrapped to name the path.
func openRO(path string) (int, error) {
	for {
		fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return -1, &os.PathError{Op: "open", Path: path, Err: err}
		}
		return fd, nil
	}
}

// readValue preads a whole-file integer (memory.current) from offset 0. A pread may
// return fewer bytes than are available, so a value is accepted only once its line
// terminator or EOF has been seen: a prefix would parse as a wrong number.
func readValue(fd int, buf []byte) (uint64, error) {
	n := 0
	for {
		r, err := pread(fd, buf[n:], int64(n))
		if err != nil {
			return 0, err
		}
		if r == 0 {
			break // EOF
		}
		n += r
		if bytes.IndexByte(buf[:n], '\n') >= 0 {
			break
		}
		if n == len(buf) {
			return 0, errValueTooLong
		}
	}
	v, ok := parseUint(buf[:n])
	if !ok {
		return 0, errNotANumber
	}
	return v, nil
}

// readField preads fd from offset 0 and returns the integer following key on its
// own line. An unterminated line is refused until EOF, so a short read never
// parses a prefix of a number.
func readField(fd int, buf []byte, key string) (uint64, error) {
	n := 0
	for {
		r, err := pread(fd, buf[n:], int64(n))
		if err != nil {
			return 0, err
		}
		if r == 0 {
			// EOF: the last line may be unterminated.
			if v, ok := scanField(buf[:n], key, true); ok {
				return v, nil
			}
			return 0, errFieldMissing
		}
		n += r
		if v, ok := scanField(buf[:n], key, false); ok {
			return v, nil
		}
		if n == len(buf) {
			return 0, errFieldTooFar
		}
	}
}

// pread is syscall.Pread with EINTR retried.
func pread(fd int, p []byte, off int64) (int, error) {
	for {
		n, err := syscall.Pread(fd, p, off)
		if err == syscall.EINTR {
			continue
		}
		if n < 0 {
			n = 0
		}
		return n, err
	}
}

// scanField finds "<key> <uint>" on a line of b. complete says b is the whole
// file, the only case in which an unterminated final line may be read.
func scanField(b []byte, key string, complete bool) (uint64, bool) {
	for len(b) > 0 {
		var line []byte
		if i := bytes.IndexByte(b, '\n'); i >= 0 {
			line, b = b[:i], b[i+1:]
		} else {
			if !complete {
				return 0, false
			}
			line, b = b, nil
		}
		// This string conversion does not allocate.
		if len(line) <= len(key) || line[len(key)] != ' ' || string(line[:len(key)]) != key {
			continue
		}
		return parseUint(line[len(key)+1:])
	}
	return 0, false
}

// parseUint reads a leading unsigned decimal, ignoring surrounding blanks and
// trailing bytes, without the string copy strconv would need. Overflow is refused:
// a wrapped usage_usec would be mistaken for a counter reset.
func parseUint(b []byte) (uint64, bool) {
	i := 0
	for i < len(b) && (b[i] == ' ' || b[i] == '\t') {
		i++
	}
	start := i
	var v uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			break
		}
		d := uint64(c - '0')
		if v > (math.MaxUint64-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	if i == start {
		return 0, false
	}
	return v, true
}
