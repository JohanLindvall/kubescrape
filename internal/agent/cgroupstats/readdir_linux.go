// SPDX-License-Identifier: MIT

//go:build linux

package cgroupstats

// Lists a cgroup directory's SUBDIRECTORIES with getdents64, whose entry type lets
// the ~45 control files per directory be skipped before anything is allocated.
// os.ReadDir allocates an entry for each and dominated the pipeline's garbage.
//
// The record is linux_dirent64, identical on every Linux architecture:
//
//	u64 d_ino; s64 d_off; u16 d_reclen; u8 d_type; char d_name[];
//
// TestSubdirsMatchesReadDir holds this to os.ReadDir.

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"syscall"
)

// Offsets into one linux_dirent64 record.
const (
	direntReclenOff   = 16
	direntTypeOff     = 18
	direntNameOff     = 19
	direntHeaderBytes = direntNameOff
)

// dirBufBytes is the getdents64 buffer; one page holds a cgroup directory's
// records in a single syscall.
const dirBufBytes = 4096

// subdirs returns the names of dir's immediate subdirectories, using buf as
// scratch. A symlink is not a subdirectory, as with os.ReadDir: following one could
// lead the walk out of its tree.
func subdirs(dir string, buf []byte) ([]string, error) {
	fd, err := openDirRO(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = syscall.Close(fd) }()

	var out []string
	for {
		n, err := readDirent(fd, buf)
		if err != nil {
			return nil, &os.PathError{Op: "getdents", Path: dir, Err: err}
		}
		if n <= 0 {
			return out, nil
		}
		out, err = appendDirents(out, buf[:n], dir)
		if err != nil {
			return nil, &os.PathError{Op: "getdents", Path: dir, Err: err}
		}
	}
}

func appendDirents(out []string, b []byte, dir string) ([]string, error) {
	for off := 0; off < len(b); {
		if off+direntHeaderBytes > len(b) {
			return out, syscall.EIO
		}
		reclen := int(binary.NativeEndian.Uint16(b[off+direntReclenOff:]))
		// Not a dirent stream: continuing would read at an arbitrary offset and
		// invent entries.
		if reclen < direntHeaderBytes || off+reclen > len(b) {
			return out, syscall.EIO
		}
		typ := b[off+direntTypeOff]
		name := b[off+direntNameOff : off+reclen]
		if i := bytes.IndexByte(name, 0); i >= 0 {
			name = name[:i]
		}
		off += reclen
		// This string conversion does not allocate.
		if len(name) == 0 || string(name) == "." || string(name) == ".." {
			continue
		}
		switch typ {
		case syscall.DT_DIR:
		case syscall.DT_UNKNOWN:
			// cgroupfs fills d_type, but a mis-pointed -cgroup-stats-root may not.
			// Skipping the entry would find no containers and report no error.
			fi, err := os.Lstat(filepath.Join(dir, string(name)))
			if err != nil || !fi.IsDir() {
				continue
			}
		default:
			continue
		}
		out = append(out, string(name))
	}
	return out, nil
}

// openDirRO opens a directory for reading, retrying EINTR.
func openDirRO(dir string) (int, error) {
	for {
		fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return -1, &os.PathError{Op: "open", Path: dir, Err: err}
		}
		return fd, nil
	}
}

// readDirent is getdents64 with EINTR retried.
func readDirent(fd int, buf []byte) (int, error) {
	for {
		n, err := syscall.ReadDirent(fd, buf)
		if err == syscall.EINTR {
			continue
		}
		if n < 0 {
			n = 0
		}
		return n, err
	}
}
