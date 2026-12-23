// SPDX-License-Identifier: MIT

package otlpexport

import (
	"bytes"
	"io"
	"runtime"
	"testing"
)

// The cost of a pool miss.
func BenchmarkGzipNewWriter(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = newGzipWriter(-1)
	}
}

// The gRPC codec's compress path when every iteration finds a pooled writer.
func BenchmarkGzipCompressWarm(b *testing.B) {
	c := &gzipCodec{}
	body := benchBody()
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		w, err := c.Compress(io.Discard)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.Write(body); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// The same path with a GC between exports, as in a live agent, which collects
// about as often as it flushes logs.
func BenchmarkGzipCompressGCBetween(b *testing.B) {
	c := &gzipCodec{}
	body := benchBody()
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		runtime.GC()
		runtime.GC() // two, to clear the victim cache as well
		b.StartTimer()
		w, err := c.Compress(io.Discard)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.Write(body); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// The reader half: an ExportResponse decompressed with a collection between
// messages.
func BenchmarkGzipDecompressResponseGCBetween(b *testing.B) {
	c := &gzipCodec{}
	gz := gzipTestBytes(b, []byte{0x0a, 0x00}, nil)
	src := bytes.NewReader(nil)
	var sink [64]byte
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		runtime.GC()
		runtime.GC()
		b.StartTimer()
		src.Reset(gz)
		r, err := c.Decompress(src)
		if err != nil {
			b.Fatal(err)
		}
		for {
			if _, err := r.Read(sink[:]); err != nil {
				break
			}
		}
		_ = r.(io.Closer).Close()
	}
}
