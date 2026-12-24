// SPDX-License-Identifier: MIT

package server

// The Secret read runs apart from the request that asked for it: a caller that
// leaves is not an outage, and an API server that hangs is one.

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// secretsFunc is a SecretReader over the token a monitor references.
type secretsFunc func(ctx context.Context) (string, error)

func (f secretsFunc) Get(ctx context.Context, _, _, _ string) (string, error) { return f(ctx) }

func hangingSecrets(ctx context.Context) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

const authRefPath = "/v1/scrape-auth/monitoring/tok/token"

// askAs requests path on behalf of a caller that lives as long as ctx.
func askAs(ctx context.Context, h http.Handler, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func upstreamFailures() float64 {
	return obs.ScrapeAuthFailures.WithLabelValues("upstream").Value()
}

// refreshBudget is what an agent allows one refresh at the default 15s
// -scrape-timeout.
const refreshBudget = 7500 * time.Millisecond

func TestScrapeAuthCancelledCallerIsNotAnUpstreamFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int64
		var readErr error
		api, h := authServer(secretsFunc(func(ctx context.Context) (string, error) {
			if reads.Add(1) > 1 {
				return "", errors.New("connection refused")
			}
			select {
			case <-time.After(2 * time.Second):
			case <-ctx.Done():
			}
			readErr = ctx.Err()
			return "v", readErr
		}), tokenMonitors(t))
		before := upstreamFailures()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		rec := askAs(ctx, api.Handler(), authRefPath, testScrapeToken)
		if rec.Code != statusCallerLeft {
			t.Errorf("status = %d, want %d", rec.Code, statusCallerLeft)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if readErr != nil {
			t.Errorf("the read ended with its caller: %v", readErr)
		}
		if moved := upstreamFailures() - before; moved != 0 {
			t.Errorf("upstream moved by %v for a caller that left, want 0", moved)
		}
		if lines := h.matching("resolving scrape-auth secret"); len(lines) != 0 {
			t.Errorf("a caller that left was warned about: %v", lines)
		}

		// The ref's warning slot must still be free for a real failure.
		if rec := askAs(t.Context(), api.Handler(), authRefPath, testScrapeToken); rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502", rec.Code)
		}
		if moved := upstreamFailures() - before; moved != 1 {
			t.Errorf("upstream moved by %v for one real failure, want 1", moved)
		}
		if lines := h.matching("resolving scrape-auth secret"); len(lines) != 1 {
			t.Errorf("want one warning for the real failure, got %v", lines)
		}
	})
}

func TestScrapeAuthHungAPIServerIsAnUpstreamFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget time.Duration
		status int
	}{
		{"answered within a refresh's budget", refreshBudget, http.StatusBadGateway},
		// A short -scrape-timeout ends every request before the read does.
		{"counted although its caller gave up first", time.Second, statusCallerLeft},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api, h := authServer(secretsFunc(hangingSecrets), tokenMonitors(t))
				before := upstreamFailures()

				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				rec := askAs(ctx, api.Handler(), authRefPath, testScrapeToken)
				if rec.Code != tc.status {
					t.Errorf("status = %d, want %d", rec.Code, tc.status)
				}
				time.Sleep(refreshBudget)
				synctest.Wait()
				if moved := upstreamFailures() - before; moved != 1 {
					t.Errorf("upstream moved by %v, want 1", moved)
				}
				if lines := h.matching("resolving scrape-auth secret"); len(lines) != 1 {
					t.Errorf("want one warning, got %v", lines)
				}
			})
		})
	}
}

func TestScrapeAuthConcurrentCallersShareOneRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int64
		api, _ := authServer(secretsFunc(func(ctx context.Context) (string, error) {
			reads.Add(1)
			select {
			case <-time.After(2 * time.Second):
				return "the-value", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}), tokenMonitors(t))
		h := api.Handler()

		// The caller that started the read is the one that leaves.
		var wg sync.WaitGroup
		codes := make([]int, 20)
		for i := range codes {
			patience := time.Minute
			if i == 0 {
				patience = time.Second
			}
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), patience)
				defer cancel()
				codes[i] = askAs(ctx, h, authRefPath, testScrapeToken).Code
			})
			synctest.Wait()
		}

		// A read in flight must not serve anyone the checks refuse.
		if rec := askAs(t.Context(), h, authRefPath, "wrong"); rec.Code != http.StatusUnauthorized {
			t.Errorf("wrong token while a read runs: status = %d, want 401", rec.Code)
		}
		if rec := askAs(t.Context(), h, "/v1/scrape-auth/monitoring/tok/other", testScrapeToken); rec.Code != http.StatusForbidden {
			t.Errorf("unreferenced key while a read runs: status = %d, want 403", rec.Code)
		}

		wg.Wait()
		for i, code := range codes {
			want := http.StatusOK
			if i == 0 {
				want = statusCallerLeft
			}
			if code != want {
				t.Errorf("caller %d: status = %d, want %d", i, code, want)
			}
		}
		if n := reads.Load(); n != 1 {
			t.Errorf("reads = %d for %d concurrent callers, want 1", n, len(codes))
		}
	})
}

func TestStopSecretReadsEndsTheReadsAndRefusesLaterOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var running, reads atomic.Int64
		api, h := authServer(secretsFunc(func(ctx context.Context) (string, error) {
			reads.Add(1)
			running.Add(1)
			defer running.Add(-1)
			return hangingSecrets(ctx)
		}), tokenMonitors(t))
		before := upstreamFailures()

		waiting := make(chan int, 1)
		go func() { waiting <- askAs(t.Context(), api.Handler(), authRefPath, testScrapeToken).Code }()
		synctest.Wait()
		stopped := time.Now()
		api.StopSecretReads()
		if code := <-waiting; code != http.StatusServiceUnavailable {
			t.Errorf("waiting caller: status = %d, want 503", code)
		}
		synctest.Wait()
		if took := time.Since(stopped); running.Load() != 0 || took != 0 {
			t.Errorf("%d reads still running %v after the stop", running.Load(), took)
		}

		if rec := askAs(t.Context(), api.Handler(), authRefPath, testScrapeToken); rec.Code != http.StatusServiceUnavailable {
			t.Errorf("later caller: status = %d, want 503", rec.Code)
		}
		if n := reads.Load(); n != 1 {
			t.Errorf("reads = %d, want 1: the stop did not refuse a later one", n)
		}
		if moved := upstreamFailures() - before; moved != 0 {
			t.Errorf("upstream moved by %v for a shutdown, want 0", moved)
		}
		if lines := h.matching("resolving scrape-auth secret"); len(lines) != 0 {
			t.Errorf("a shutdown was reported as an outage: %v", lines)
		}
	})
}
