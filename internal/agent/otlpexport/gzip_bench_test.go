// SPDX-License-Identifier: MIT

package otlpexport

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
)

// benchBody is repetitive structure with unique values per record, like real
// telemetry.
func benchBody() []byte {
	var sb strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&sb,
			`{"resource":{"k8s.pod.name":"payments-6f7b9c%03d","k8s.namespace.name":"prod"},"body":"2026-07-13T10:%02d:%02d.%06dZ INFO handled request path=/api/v1/orders/%d trace=%016x status=200 latency=%dms","severity":"info"}`,
			i%40, i/60%60, i%60, i*7919%1000000, i, uint64(i)*0x9e3779b97f4a7c15, i%250)
	}
	return []byte(sb.String())
}

// The gRPC codec's receive path for a large pushed body. The one allocation is
// the per-message wrapper; TestGzipDecompressAllocationBudget enforces it.
func BenchmarkGzipDecompressPush(b *testing.B) {
	c := &gzipCodec{}
	gz := gzipTestBytes(b, benchBody(), nil)
	src := bytes.NewReader(nil)
	sink := make([]byte, 32*1024)
	b.SetBytes(int64(len(gz)))
	b.ReportAllocs()
	for b.Loop() {
		src.Reset(gz)
		r, err := c.Decompress(src)
		if err != nil {
			b.Fatal(err)
		}
		for {
			if _, err := r.Read(sink); err != nil {
				break
			}
		}
		_ = r.(io.Closer).Close()
	}
}

// A two-byte OTLP ExportResponse. grpc-go compresses responses too, so every
// export pays this.
func BenchmarkGzipDecompressResponse(b *testing.B) {
	c := &gzipCodec{}
	gz := gzipTestBytes(b, []byte{0x0a, 0x00}, nil)
	src := bytes.NewReader(nil)
	var sink [64]byte
	b.ReportAllocs()
	for b.Loop() {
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

func BenchmarkGzipBody(b *testing.B) {
	body := benchBody()
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		buf, err := gzipBody(body, effectiveGzipLevel(0))
		if err != nil {
			b.Fatal(err)
		}
		buf.Release()
	}
}
