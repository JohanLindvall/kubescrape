// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/server"
)

// k8sSecretReader resolves Secret keys on demand with a short cache, so that
// per-scrape-cycle lookups do not hammer the API server.
type k8sSecretReader struct {
	client kubernetes.Interface
	mu     sync.Mutex
	cache  map[string]secretCacheEntry
}

type secretCacheEntry struct {
	value   string
	err     error
	fetched time.Time
}

// secretCacheTTL bounds how long a resolved Secret value is reused. Expired
// entries are dropped (evictExpiredLocked), or every secret ever resolved would
// stay in this process's heap.
const secretCacheTTL = time.Minute

// secretFailureTTL bounds how long a failed resolution is remembered. Without it,
// a monitor naming a missing key costs one API read per agent per scrape cycle.
// Short, because a cached failure delays recovery once the operator fixes it.
const secretFailureTTL = 10 * time.Second

// secretCacheKey is NUL-separated because the parts cannot contain a NUL: joined
// with "/", two distinct triples could share one cached value.
func secretCacheKey(namespace, name, key string) string {
	return namespace + "\x00" + name + "\x00" + key
}

func (r *k8sSecretReader) Get(ctx context.Context, namespace, name, key string) (string, error) {
	ck := secretCacheKey(namespace, name, key)
	r.mu.Lock()
	if e, ok := r.cache[ck]; ok && time.Since(e.fetched) < e.ttl() {
		r.mu.Unlock()
		return e.value, e.err
	}
	r.evictExpiredLocked()
	r.mu.Unlock()
	sec, err := r.client.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		// A cancellation says nothing about the cluster. A deadline does: it is
		// server.SecretReader's own, and a hung API server must cost one read per
		// failure TTL, not one per agent.
		if !errors.Is(ctx.Err(), context.Canceled) {
			r.remember(ck, secretCacheEntry{err: err, fetched: time.Now()})
		}
		return "", err
	}
	val, ok := sec.Data[key]
	if !ok {
		// handleScrapeAuth maps this to a 404, and any other failure to a
		// retryable 502.
		err := fmt.Errorf("%w: %q", server.ErrSecretKeyNotFound, key)
		r.remember(ck, secretCacheEntry{err: err, fetched: time.Now()})
		return "", err
	}
	r.remember(ck, secretCacheEntry{value: string(val), fetched: time.Now()})
	return string(val), nil
}

func (e secretCacheEntry) ttl() time.Duration {
	if e.err != nil {
		return secretFailureTTL
	}
	return secretCacheTTL
}

func (r *k8sSecretReader) remember(ck string, e secretCacheEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		r.cache = map[string]secretCacheEntry{}
	}
	// A failure never displaces a live success: of two concurrent misses the slower
	// may fail, and storing it would serve 502s for a credential already in hand.
	if cur, ok := r.cache[ck]; ok && e.err != nil && cur.err == nil && time.Since(cur.fetched) < cur.ttl() {
		return
	}
	r.cache[ck] = e
}

// evictExpiredLocked drops every entry past its TTL. It runs on the miss path only,
// where an API round-trip is already being paid.
func (r *k8sSecretReader) evictExpiredLocked() {
	for k, e := range r.cache {
		if time.Since(e.fetched) >= e.ttl() {
			delete(r.cache, k)
		}
	}
}

// newScrapeAuthTokens opens the shared bearer token guarding /v1/scrape-auth.
// Every failure is fatal: the route serves every Secret key a monitor references
// and must never be open to the cluster.
//
// This receiver re-reads the file about every second, the agents every minute. An
// agent that rotated first gets a 401 until this copy catches up, which no grace can
// cover; one still presenting the old token is covered by bearer.DefaultGrace.
func newScrapeAuthTokens(path string, log *slog.Logger) (*bearer.Rotating, error) {
	rt, err := bearer.NewRotating(path, log)
	switch {
	case errors.Is(err, bearer.ErrNoPath):
		return nil, errors.New("-scrape-auth-secrets requires -scrape-auth-token-file: " +
			"/v1/scrape-auth serves monitor Secret keys and must not be reachable unauthenticated")
	case err != nil:
		return nil, fmt.Errorf("reading -scrape-auth-token-file: %w", err)
	}
	return rt, nil
}
