// SPDX-License-Identifier: MIT

package otlpingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// hopBubble is a receiver served from memory, for tests in a synctest bubble.
type hopBubble struct {
	r   *InternalReceiver
	log *testsupport.LogBuffer
	// push sends a message of size bytes as body yields them, without a deadline. By hand
	// on gRPC too, because a grpc-go client only sends whole messages.
	push map[string]func(ctx context.Context, body io.Reader, size int) hopAnswer
}

func newHopBubble(t *testing.T, consume func(context.Context) error) *hopBubble {
	b := &hopBubble{log: &testsupport.LogBuffer{}}
	b.r = NewInternalReceiver(InternalConfig{
		MaxRecvBytes: 17 << 20, Tokens: testTokens, Logger: slog.New(slog.NewTextHandler(b.log, nil)),
		Consume: func(ctx context.Context, _ ptrace.Traces) error { return consume(ctx) },
	})
	client := func(h2 bool) (*http.Client, net.Listener) {
		lis := bufconn.Listen(1 << 20)
		tr := &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return lis.DialContext(ctx) },
			Protocols:   &http.Protocols{},
		}
		tr.Protocols.SetHTTP1(!h2)
		tr.Protocols.SetUnencryptedHTTP2(h2)
		t.Cleanup(tr.CloseIdleConnections)
		return &http.Client{Transport: tr}, lis
	}
	hc, hl := client(false)
	gc, gl := client(true)
	hs, gs := b.r.httpServer(), b.r.grpcServer()
	go func() { _ = hs.Serve(hl) }()
	go func() { _ = gs.Serve(gl) }()
	t.Cleanup(func() {
		_ = hs.Close()
		gs.Stop()
		time.Sleep(time.Second) // net/http lingers on a connection it closes
	})
	b.push = map[string]func(context.Context, io.Reader, int) hopAnswer{
		"http": func(ctx context.Context, body io.Reader, _ int) hopAnswer {
			a := httpHopPush(hc, "hop")(ctx, body)
			// 503 is retryable to a sibling too, which passes it on as such.
			a.retryable = a.retryable || strings.HasPrefix(a.detail, "503 ")
			return a
		},
		"grpc": func(ctx context.Context, body io.Reader, size int) hopAnswer {
			prefix := binary.BigEndian.AppendUint32([]byte{0}, uint32(size))
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://hop"+traceExportMethod, io.MultiReader(bytes.NewReader(prefix), body))
			if err != nil {
				return hopAnswer{detail: err.Error()}
			}
			req.Header.Set("Content-Type", "application/grpc")
			req.Header.Set("Te", "trailers")
			req.Header.Set("Authorization", "Bearer s3cr3t")
			resp, err := gc.Do(req)
			if err != nil {
				return hopAnswer{detail: err.Error()}
			}
			defer func() { _ = resp.Body.Close() }()
			_, _ = io.ReadAll(resp.Body)
			code, err := strconv.Atoi(resp.Trailer.Get("Grpc-Status") + resp.Header.Get("Grpc-Status")) // in the header if there is no body
			if err != nil {
				return hopAnswer{detail: err.Error()}
			}
			// As the application reads what the entry shard makes of it.
			app := status.Convert(redactedForwardStatus(status.Error(codes.Code(code), "hop"), "app"))
			return hopAnswer{ok: code == 0, retryable: code != 0 && otlpexport.RetryableStatus(app), detail: "grpc-status " + strconv.Itoa(code)}
		},
	}
	return b
}

// idle fails unless the receiver holds nothing.
func (b *hopBubble) idle(t *testing.T) {
	t.Helper()
	synctest.Wait()
	if n := len(b.r.hop.receiving); n != 0 {
		t.Errorf("%d receive slots are still taken", n)
	}
	if n := b.r.hop.budget.used.Load(); n != 0 {
		t.Errorf("%d bytes are still charged", n)
	}
}

// stalled is an upload that never gets beyond its first byte.
type stalled struct {
	ctx   context.Context
	began bool
}

func (s *stalled) Read(p []byte) (int, error) {
	if !s.began {
		s.began = true
		return copy(p, "\n"), nil
	}
	<-s.ctx.Done()
	return 0, s.ctx.Err()
}

// paced yields body evenly over the time given.
type paced struct {
	body  []byte
	pause time.Duration // before each chunk
	chunk int
}

func pacedOver(body []byte, took time.Duration) *paced {
	const chunk = 4 << 10
	n := (len(body) + chunk - 1) / chunk
	return &paced{body, took / time.Duration(n), chunk}
}

func (p *paced) Read(b []byte) (int, error) {
	if len(p.body) == 0 {
		return 0, io.EOF
	}
	time.Sleep(p.pause)
	n := copy(b, p.body[:min(p.chunk, len(p.body))])
	p.body = p.body[n:]
	return n, nil
}

func ack(ctx context.Context) error { return ctx.Err() }

func receiveExpired(reason string) float64 {
	return obs.ServiceGraphReceiveExpired.WithLabelValues(reason).Value()
}

// Senders that stop mid-upload, without a deadline of their own, must not keep the
// others out: a sibling gives up after -otlp-timeout, 15s by default.
func TestInternalHopReclaimsTheSlotOfAStalledUpload(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newHopBubble(t, ack)
				before := receiveExpired(hopExpiredUpload)
				slots := cap(b.r.hop.receiving)
				answers := make(chan hopAnswer, slots)
				for range slots {
					go func() { answers <- b.push[transport](t.Context(), &stalled{ctx: t.Context()}, 1000) }()
				}
				synctest.Wait()
				if n := len(b.r.hop.receiving); n != slots {
					t.Fatalf("%d of %d slots are taken", n, slots)
				}
				small := marshalTraces(t, oneTrace())
				start := time.Now()
				if a := b.push[transport](t.Context(), bytes.NewReader(small), len(small)); !a.ok {
					t.Errorf("a push beside stalled ones = %s", a.detail)
				}
				if took := time.Since(start); took > 5*time.Second {
					t.Errorf("a push beside stalled ones took %v", took)
				}
				for range slots {
					if a := <-answers; !a.retryable {
						t.Errorf("a stalled push = %s, want a retryable refusal", a.detail)
					}
				}
				if d := receiveExpired(hopExpiredUpload) - before; d != float64(slots) {
					t.Errorf("counted %v expired uploads, want %d", d, slots)
				}
				if n := strings.Count(b.log.String(), "level=WARN"); n != 1 {
					t.Errorf("logged %d warnings, want 1:\n%s", n, b.log)
				}
				b.idle(t)
			})
		})
	}
}

// With more stalled uploads than slots, a push is refused in time for its sender to hear
// of it, and nothing is left of the pushes whose senders have gone.
func TestInternalHopBoundsTheWaitForASlot(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newHopBubble(t, ack)
				uploads, waits := receiveExpired(hopExpiredUpload), receiveExpired(hopExpiredWait)
				slots := cap(b.r.hop.receiving)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ahead := make(chan hopAnswer, 4*slots)
				for range 4 * slots {
					go func() { ahead <- b.push[transport](ctx, &stalled{ctx: ctx}, 1000) }()
				}
				synctest.Wait()
				small := marshalTraces(t, oneTrace())
				start := time.Now()
				a := b.push[transport](t.Context(), bytes.NewReader(small), len(small))
				if !a.retryable {
					t.Errorf("a push behind too many stalled ones = %s, want a retryable refusal", a.detail)
				}
				if took := time.Since(start); took != 10*time.Second {
					t.Errorf("the refusal took %v, want 10s", took)
				}
				cancel()
				b.idle(t)
				if up, w := receiveExpired(hopExpiredUpload)-uploads, receiveExpired(hopExpiredWait)-waits; w < 1 || up < float64(2*slots) {
					t.Errorf("counted %v expired uploads and %v expired waits", up, w)
				}
				if !strings.Contains(b.log.String(), "reason=wait") {
					t.Errorf("the refused wait was not logged:\n%s", b.log)
				}
			})
		})
	}
}

// Full-size uploads on every slot at 40 Mbit/s each are honest, and a collector may take
// longer than an upload may.
func TestInternalHopAcceptsSlowFullSizeUploads(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newHopBubble(t, func(ctx context.Context) error {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(14 * time.Second):
						return nil
					}
				})
				slots := cap(b.r.hop.receiving)
				full := bigName(17<<20 - 100)
				answers := make(chan hopAnswer, slots)
				for range slots {
					go func() {
						answers <- b.push[transport](t.Context(), pacedOver(full, 3500*time.Millisecond), len(full))
					}()
				}
				for range slots {
					if a := <-answers; !a.ok {
						t.Errorf("a slow full-size push = %s", a.detail)
					}
				}
				b.idle(t)
			})
		})
	}
}

// An upload that completes at the instant it expires is acked or refused, never both, and
// holds nothing afterwards.
func TestInternalHopExpiryRacesWithACompletedUpload(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			var acked, refused int
			for range 200 {
				synctest.Test(t, func(t *testing.T) {
					b := newHopBubble(t, ack)
					before := receiveExpired(hopExpiredUpload)
					body := marshalTraces(t, oneTrace())
					a := b.push[transport](t.Context(), pacedOver(body, hopReceiveMin), len(body))
					synctest.Wait() // the answer can overtake the count
					expired := receiveExpired(hopExpiredUpload) - before
					switch {
					case a.ok && expired == 0:
						acked++
					case a.retryable && expired == 1:
						refused++
					default:
						t.Errorf("the push = %s, with %v expired uploads", a.detail, expired)
					}
					b.idle(t)
				})
			}
			t.Logf("%d acked, %d refused", acked, refused)
		})
	}
}

// The race above for HTTP, pinned: net/http cancels a request whose deadline passes once
// its body is read, so a push admitted then would be refused without being counted.
func TestInternalHopCountsAnHTTPUploadThatEndsAsItExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHopAdmission(17<<20, slog.New(slog.DiscardHandler))
		before := receiveExpired(hopExpiredUpload)
		body := marshalTraces(t, oneTrace())
		w := httptest.NewRecorder()
		decode := func([]byte) error { t.Error("the push was decoded"); return nil }
		if _, ok := h.receiveHTTP(w, tracesPush(t.Context(), "hop", pacedOver(body, h.receiveLimit)), newBodyReader(17<<20), decode); ok {
			t.Error("the push was admitted")
		}
		if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
			t.Errorf("the answer = %d, want a retryable 429", w.Code)
		}
		if d := receiveExpired(hopExpiredUpload) - before; d != 1 {
			t.Errorf("counted %v expired uploads, want 1", d)
		}
		if n, held := len(h.receiving), h.budget.used.Load(); n != 0 || held != 0 {
			t.Errorf("%d slots and %d bytes are still held", n, held)
		}
	})
}

// A larger cap takes longer to upload, but a push must still be answered before its
// sender gives up.
func TestInternalHopUploadLimitScalesWithTheCap(t *testing.T) {
	for limit, want := range map[int]time.Duration{
		0: 5 * time.Second, 1 << 20: 5 * time.Second, 17 << 20: 5 * time.Second,
		28 << 20: 8 * time.Second, 64 << 20: 10 * time.Second, 1<<31 - 1: 10 * time.Second,
	} {
		if got := newHopAdmission(limit, slog.New(slog.DiscardHandler)).receiveLimit; got != want {
			t.Errorf("a cap of %d bytes gives an upload %v, want %v", limit, got, want)
		}
	}
}
