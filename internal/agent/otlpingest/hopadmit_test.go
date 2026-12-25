// SPDX-License-Identifier: MIT

package otlpingest

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// spanOfEmptyAttrs is a span with n empty attributes: two wire bytes each, about 64 decoded.
func spanOfEmptyAttrs(n int) []byte {
	span := bytes.Repeat([]byte{9<<3 | 2, 0}, n)
	return protoField(nil, 1, protoField(nil, 2, protoField(nil, 2, span)))
}

// bigName is a span whose name is n bytes, which the structure estimate ignores.
func bigName(n int) []byte {
	span := protoField(nil, 5, bytes.Repeat([]byte("n"), n))
	return protoField(nil, 1, protoField(nil, 2, protoField(nil, 2, span)))
}

// hopAnswer is one push's outcome in either transport's terms.
type hopAnswer struct {
	ok, retryable bool
	detail        string
}

// hopPusher pushes raw OTLP bytes over one transport.
type hopPusher func(ctx context.Context, body []byte) hopAnswer

func grpcHopPusher(t *testing.T, addr string) hopPusher {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return func(ctx context.Context, body []byte) hopAnswer {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer s3cr3t")
		err := conn.Invoke(ctx, traceExportMethod, &rawProto{b: body}, &rawProto{})
		st := status.Convert(err)
		retry := false
		for _, d := range st.Details() {
			if _, ok := d.(*errdetails.RetryInfo); ok {
				retry = true
			}
		}
		return hopAnswer{ok: err == nil, retryable: st.Code() == codes.ResourceExhausted && retry, detail: st.String()}
	}
}

func httpHopPush(client *http.Client, addr string) func(context.Context, io.Reader) hopAnswer {
	return func(ctx context.Context, body io.Reader) hopAnswer {
		resp, err := client.Do(tracesPush(ctx, addr, body))
		if err != nil {
			return hopAnswer{detail: err.Error()}
		}
		defer func() { _ = resp.Body.Close() }()
		text, _ := io.ReadAll(resp.Body)
		return hopAnswer{
			ok:        resp.StatusCode == http.StatusOK,
			retryable: resp.StatusCode == http.StatusTooManyRequests && resp.Header.Get("Retry-After") != "",
			detail:    resp.Status + " " + string(text),
		}
	}
}

// hopFixture is a running receiver whose Consume holds every push until released.
type hopFixture struct {
	r       *InternalReceiver
	push    map[string]hopPusher
	entered chan struct{}
	release chan struct{}
	answers chan hopAnswer
}

func newHopFixture(t *testing.T) *hopFixture {
	t.Helper()
	f := &hopFixture{entered: make(chan struct{}, 100), release: make(chan struct{}), answers: make(chan hopAnswer, 100)}
	grpcAddr, httpAddr := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
	f.r = runInternalReceiver(t, InternalConfig{
		GRPCAddr: grpcAddr, HTTPAddr: httpAddr, MaxRecvBytes: 17 << 20,
		Consume: func(ctx context.Context, _ ptrace.Traces) error {
			f.entered <- struct{}{}
			select {
			case <-f.release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	pushHTTP := httpHopPush(http.DefaultClient, httpAddr)
	f.push = map[string]hopPusher{
		"grpc": grpcHopPusher(t, grpcAddr),
		"http": func(ctx context.Context, body []byte) hopAnswer { return pushHTTP(ctx, bytes.NewReader(body)) },
	}
	return f
}

// hold starts a push and returns once Consume holds it.
func (f *hopFixture) hold(t *testing.T, transport string, body []byte) {
	t.Helper()
	go func() { f.answers <- f.push[transport](t.Context(), body) }()
	select {
	case <-f.entered:
	case a := <-f.answers:
		t.Fatalf("the push was answered instead of consumed: %s", a.detail)
	case <-time.After(10 * time.Second):
		t.Fatal("the push never reached Consume")
	}
}

// answered pushes body and returns its answer. The test fails without one, as when the
// push is admitted and held.
func answered(t *testing.T, push hopPusher, what string, body []byte) hopAnswer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a := push(ctx, body)
	if ctx.Err() != nil {
		t.Fatalf("%s was not answered in time: %s", what, a.detail)
	}
	return a
}

// refused pushes body and fails unless it is refused retryably.
func (f *hopFixture) refused(t *testing.T, transport, what string, body []byte) {
	t.Helper()
	if a := answered(t, f.push[transport], what, body); !a.retryable {
		t.Fatalf("%s = %s, want a retryable refusal", what, a.detail)
	}
}

// finish releases one held push and waits for its ack. Consume cannot tell pushes apart,
// so all of them must be ones that hold started.
func (f *hopFixture) finish(t *testing.T) {
	t.Helper()
	testsupport.WaitFor(t, "a held push to release", func() bool {
		select {
		case f.release <- struct{}{}:
			return true
		default:
			return false
		}
	})
	if a := testsupport.Receive(t, "the released push's answer", f.answers); !a.ok {
		t.Fatalf("a held push failed: %s", a.detail)
	}
}

// halfBudget is a push that fits the budget once and not twice.
func halfBudget() []byte { return spanOfEmptyAttrs(internalBudgetBytes * 6 / 10 / 66) }

func TestInternalHopRefusesOverBudgetRetryablyAndRecovers(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			f := newHopFixture(t)
			body := halfBudget()
			f.hold(t, transport, body)
			before, ingest := obs.ServiceGraphOverBudget.Value(), obs.IngestRejected.WithLabelValues(shedDecoded).Value()
			f.refused(t, transport, "a push over the budget", body)
			if d := obs.ServiceGraphOverBudget.Value() - before; d != 1 {
				t.Errorf("counted %v refusals, want 1", d)
			}
			if d := obs.IngestRejected.WithLabelValues(shedDecoded).Value() - ingest; d != 0 {
				t.Errorf("the refusal moved the application receiver's counter by %v", d)
			}
			f.finish(t)
			f.hold(t, transport, body)
			f.finish(t)
		})
	}
}

// The structure estimate ignores strings, so without the wire size a push of one long
// string would be free.
func TestInternalHopChargesContent(t *testing.T) {
	f := newHopFixture(t)
	body := bigName(16 << 20)
	const fit = internalBudgetBytes/(16<<20) - 1
	for range fit {
		f.hold(t, "grpc", body)
	}
	f.refused(t, "grpc", "one 16 MiB push too many", body)
	for range fit {
		f.finish(t)
	}
}

// A push larger than the whole budget would otherwise be refused on every retry.
func TestInternalHopAdmitsAnOversizedPushAlone(t *testing.T) {
	for _, transport := range []string{"grpc", "http"} {
		t.Run(transport, func(t *testing.T) {
			f := newHopFixture(t)
			over := spanOfEmptyAttrs(internalBudgetBytes / 60)
			small := marshalTraces(t, oneTrace())

			f.hold(t, transport, small)
			f.refused(t, transport, "an oversized push beside another", over)
			f.finish(t)

			f.hold(t, transport, over)
			f.refused(t, transport, "a push beside an oversized one", small)
			f.finish(t)

			f.hold(t, transport, small)
			f.finish(t)
		})
	}
}

// Each of these ends without Consume, so nothing but the receiver returns its charge.
func TestInternalHopReturnsTheChargeOfAPushItNeverConsumes(t *testing.T) {
	malformed := append(halfBudget(), 0x0a, 0x05)
	for _, transport := range []string{"grpc", "http"} {
		t.Run("malformed/"+transport, func(t *testing.T) {
			f := newHopFixture(t)
			if a := answered(t, f.push[transport], "a malformed push", malformed); a.ok || a.retryable {
				t.Fatalf("a malformed push = %s, want a permanent refusal", a.detail)
			}
			f.hold(t, transport, halfBudget())
			f.finish(t)
		})
	}
	// The token leaves the accept set between the tap and the interceptor.
	t.Run("unauthorized after decode", func(t *testing.T) {
		addr := testsupport.FreeAddr(t)
		r := runInternalReceiver(t, InternalConfig{
			GRPCAddr: addr, MaxRecvBytes: 17 << 20,
			Tokens: tokenSet{cached: []string{"s3cr3t"}, tokens: []string{"rotated"}},
		})
		if a := answered(t, grpcHopPusher(t, addr), "a push with a rotated-out token", halfBudget()); a.ok {
			t.Fatal("a push with a rotated-out token was accepted")
		}
		// The answer can overtake the RPC's End event.
		testsupport.WaitFor(t, "the charge to be returned", func() bool { return r.hop.budget.used.Load() == 0 })
	})
}
