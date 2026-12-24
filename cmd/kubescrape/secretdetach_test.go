// SPDX-License-Identifier: MIT

package main

// /v1/scrape-auth over the real Secret client: what outlives the caller that asked.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/JohanLindvall/kubescrape/internal/server"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// slowAPI answers a Secret read after delay, unless the request ends first.
type slowAPI struct {
	delay time.Duration
	reads atomic.Int64
}

func (a *slowAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	a.reads.Add(1)
	select {
	case <-req.Context().Done():
		return nil, req.Context().Err()
	case <-time.After(a.delay):
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(
			`{"kind":"Secret","apiVersion":"v1","metadata":{"namespace":"ns","name":"tok"},"data":{"token":"djE="}}`)),
		Request: req,
	}, nil
}

// scrapeAuthOver returns an ask for ns/tok/token by a caller that waits patience.
func scrapeAuthOver(t *testing.T, api *slowAPI) func(patience time.Duration) *httptest.ResponseRecorder {
	t.Helper()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: "http://api.invalid", Transport: api})
	if err != nil {
		t.Fatal(err)
	}
	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "web"},
		"spec": map[string]any{
			"selector": map[string]any{},
			"endpoints": []any{map[string]any{
				"port":              "http",
				"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	close(ready)
	h := server.New(server.Config{
		Store:            store.New(time.Minute),
		Monitors:         monitors,
		Ready:            ready,
		Secrets:          &k8sSecretReader{client: client},
		ScrapeAuthTokens: func() []string { return []string{"shared"} },
	}).Handler()
	return func(patience time.Duration) *httptest.ResponseRecorder {
		ctx, cancel := context.WithTimeout(t.Context(), patience)
		defer cancel()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/scrape-auth/ns/tok/token", nil)
		req.Header.Set("Authorization", "Bearer shared")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
}

func TestScrapeAuthReadFillsTheCacheAfterItsCallerLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := &slowAPI{delay: 2 * time.Second}
		ask := scrapeAuthOver(t, api)
		ask(time.Second)
		time.Sleep(2 * time.Second)

		rec := ask(time.Millisecond)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"v1"`) {
			t.Errorf("answer = %d %s, want the value the first read fetched", rec.Code, rec.Body)
		}
		if n := api.reads.Load(); n != 1 {
			t.Errorf("API server reads = %d, want 1", n)
		}
	})
}

func TestScrapeAuthCachesAHungAPIServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := &slowAPI{delay: time.Hour}
		ask := scrapeAuthOver(t, api)
		const refreshBudget = 7500 * time.Millisecond // half the default -scrape-timeout
		if rec := ask(refreshBudget); rec.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want 502 within a refresh's budget", rec.Code)
		}
		if rec := ask(time.Millisecond); rec.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want the cached 502", rec.Code)
		}
		if n := api.reads.Load(); n != 1 {
			t.Errorf("API server reads = %d, want 1: the timeout was not cached", n)
		}
	})
}
