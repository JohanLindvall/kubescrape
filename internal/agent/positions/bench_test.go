// SPDX-License-Identifier: MIT

package positions

import (
	"fmt"
	"maps"
	"path/filepath"
	"strconv"
	"testing"
)

// Saves run on the tailer's one sweep goroutine, so a save stalls log reading for the
// whole node.
//
// Run without -race and quote allocation counts: two fsyncs dominate the wall clock.

// containerd paths are long, and a file mid-rotation carries a Pending segment.
func benchLogs(n int) map[string]LogPos {
	m := make(map[string]LogPos, n)
	for i := range n {
		p := fmt.Sprintf("/var/log/containers/some-workload-%d-7c9f8b6d54-abcde_production-namespace_container-name-%016x.log", i, i)
		lp := LogPos{Offset: int64(i) * 4096, Inode: uint64(i) + 100000, FingerprintLen: 256, FingerprintHash: uint64(i) * 2654435761}
		if i%10 == 0 {
			lp.Pending = []Prefix{{Inode: uint64(i) + 90000, FingerprintLen: 256, FingerprintHash: uint64(i), From: 1024, To: 65536}}
		}
		m[p] = lp
	}
	return m
}

func benchStore(b *testing.B, n int) (*Store, map[string]LogPos, string) {
	b.Helper()
	s, err := Open(filepath.Join(b.TempDir(), "positions.json"))
	if err != nil {
		b.Fatal(err)
	}
	m := benchLogs(n)
	var key string
	for k := range m {
		key = k
		break
	}
	return s, m, key
}

// BenchmarkSetLogs saves a changed document: one file's offset advanced.
func BenchmarkSetLogs(b *testing.B) {
	for _, n := range []int{100, 1000, 3000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			s, m, key := benchStore(b, n)
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				i++
				cur := maps.Clone(m)
				cur[key] = LogPos{Offset: int64(i)}
				if err := s.SetLogs(cur); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkSetLogsOwned is the same save through the tailer's ownership transfer. Both
// build the caller's map, so the difference is the copy SetLogs makes.
func BenchmarkSetLogsOwned(b *testing.B) {
	for _, n := range []int{100, 1000, 3000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			s, m, key := benchStore(b, n)
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				i++
				cur := maps.Clone(m)
				cur[key] = LogPos{Offset: int64(i)}
				if err := s.SetLogsOwned(cur); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkSetLogsUnchanged saves an unchanged document: the write is skipped, leaving the
// marshal and the hash.
func BenchmarkSetLogsUnchanged(b *testing.B) {
	for _, n := range []int{100, 3000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			s, m, _ := benchStore(b, n)
			if err := s.SetLogs(m); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := s.SetLogs(m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMarshal isolates the encode from the I/O: logs-changed is a tailer save,
// cursor-only a journald commit reusing the cached log section.
func BenchmarkMarshal(b *testing.B) {
	for _, n := range []int{100, 3000} {
		for _, logsChanged := range []bool{true, false} {
			name := strconv.Itoa(n) + "/cursor-only"
			if logsChanged {
				name = strconv.Itoa(n) + "/logs-changed"
			}
			b.Run(name, func(b *testing.B) {
				s, m, _ := benchStore(b, n)
				if err := s.SetLogs(m); err != nil {
					b.Fatal(err)
				}
				s.doc.JournalCursor = "s=0123456789abcdef;i=42"
				b.ReportAllocs()
				for b.Loop() {
					s.logsDirty = logsChanged
					if _, err := s.encode(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkSetJournalCursor commits a changed cursor beside a tailer's log positions.
func BenchmarkSetJournalCursor(b *testing.B) {
	for _, n := range []int{100, 3000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			s, m, _ := benchStore(b, n)
			if err := s.SetLogs(m); err != nil {
				b.Fatal(err)
			}
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				i++
				if err := s.SetJournalCursor("s=0123456789abcdef;i=" + strconv.Itoa(i)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLogs(b *testing.B) {
	s, m, _ := benchStore(b, 3000)
	if err := s.SetLogs(m); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = s.Logs()
	}
}
