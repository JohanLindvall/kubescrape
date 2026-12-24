// SPDX-License-Identifier: MIT

package main

// The failure cache is shared by the whole fleet, but Get runs on one request's
// context. Only failures that describe the cluster may be cached.

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/JohanLindvall/kubescrape/internal/server"
)

func countingClient(t *testing.T, calls *int, react func() (runtime.Object, error)) *fake.Clientset {
	t.Helper()
	c := fake.NewSimpleClientset()
	c.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		*calls++
		obj, err := react()
		return true, obj, err
	})
	return c
}

func secret(ns, name string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Data: data}
}

// Without this, one misconfigured monitor costs an API-server GET per agent per
// scrape cycle.
func TestSecretReaderCachesClusterFailures(t *testing.T) {
	var calls int
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "tok", errors.New("nope"))
	r := &k8sSecretReader{client: countingClient(t, &calls, func() (runtime.Object, error) {
		return nil, forbidden
	})}
	for range 5 {
		if _, err := r.Get(context.Background(), "ns", "tok", "token"); err == nil {
			t.Fatal("want an error")
		}
	}
	if calls != 1 {
		t.Errorf("API-server GETs = %d, want 1 (the failure must be cached)", calls)
	}
}

// A disconnecting agent cancels its request. Caching that would break the
// credential for every other agent until the entry expired.
func TestSecretReaderDoesNotCacheCallerCancellation(t *testing.T) {
	var calls int
	r := &k8sSecretReader{client: countingClient(t, &calls, func() (runtime.Object, error) {
		return nil, context.Canceled
	})}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.Get(cancelled, "ns", "tok", "token"); err == nil {
		t.Fatal("want an error from the cancelled request")
	}

	r.client = countingClient(t, &calls, func() (runtime.Object, error) {
		return secret("ns", "tok", map[string][]byte{"token": []byte("v")}), nil
	})
	val, err := r.Get(context.Background(), "ns", "tok", "token")
	if err != nil {
		t.Fatalf("healthy caller inherited the cancelled caller's error: %v", err)
	}
	if val != "v" {
		t.Errorf("value = %q, want v", val)
	}
}

// A failure is held more briefly, so a fixed RBAC grant takes effect in seconds.
func TestSecretReaderTTLsDiffer(t *testing.T) {
	if secretFailureTTL >= secretCacheTTL {
		t.Fatalf("failure TTL %v must be shorter than the success TTL %v", secretFailureTTL, secretCacheTTL)
	}
	ok := secretCacheEntry{value: "v", fetched: time.Now()}
	bad := secretCacheEntry{err: errors.New("x"), fetched: time.Now()}
	if ok.ttl() != secretCacheTTL || bad.ttl() != secretFailureTTL {
		t.Errorf("ttl() = %v / %v, want %v / %v", ok.ttl(), bad.ttl(), secretCacheTTL, secretFailureTTL)
	}
}

// Get releases the lock during the API call, so two misses can race. A slower
// failure must not replace a credential that already arrived.
func TestSecretReaderFailureDoesNotOverwriteALiveSuccess(t *testing.T) {
	r := &k8sSecretReader{}
	now := time.Now()
	r.remember(secretCacheKey("ns", "tok", "token"), secretCacheEntry{value: "v", fetched: now})
	r.remember(secretCacheKey("ns", "tok", "token"), secretCacheEntry{err: errors.New("transient"), fetched: now.Add(time.Second)})

	val, err := r.Get(context.Background(), "ns", "tok", "token")
	if err != nil {
		t.Fatalf("a resolved credential was replaced by a slower failure: %v", err)
	}
	if val != "v" {
		t.Errorf("value = %q, want v", val)
	}

	r = &k8sSecretReader{}
	r.remember(secretCacheKey("ns", "tok", "token"), secretCacheEntry{err: errors.New("transient"), fetched: now})
	r.remember(secretCacheKey("ns", "tok", "token"), secretCacheEntry{value: "v", fetched: now})
	if val, err := r.Get(context.Background(), "ns", "tok", "token"); err != nil || val != "v" {
		t.Fatalf("Get = %q, %v; a success must displace a cached failure", val, err)
	}
}

// A cached missing-key error must still match errors.Is: handleScrapeAuth answers
// 404 for it and 502 for a cluster failure.
func TestSecretReaderCachedKeyMissStaysMatchable(t *testing.T) {
	var calls int
	r := &k8sSecretReader{client: countingClient(t, &calls, func() (runtime.Object, error) {
		return secret("ns", "tok", map[string][]byte{"other": []byte("v")}), nil
	})}
	for range 3 {
		_, err := r.Get(context.Background(), "ns", "tok", "token")
		if !errors.Is(err, server.ErrSecretKeyNotFound) {
			t.Fatalf("err = %v, want it to wrap ErrSecretKeyNotFound (a cached error must stay matchable)", err)
		}
	}
	if calls != 1 {
		t.Errorf("API-server GETs = %d, want 1", calls)
	}
}

// If two references shared a cache key, one monitor would get another's
// credential, so a plain "/" join is not enough.
func TestSecretCacheKeyIsUnambiguous(t *testing.T) {
	for _, pair := range [][2][3]string{
		{{"a/b", "c", "d"}, {"a", "b/c", "d"}},
		{{"ns", "tok/x", "y"}, {"ns", "tok", "x/y"}},
	} {
		if k1, k2 := secretCacheKey(pair[0][0], pair[0][1], pair[0][2]),
			secretCacheKey(pair[1][0], pair[1][1], pair[1][2]); k1 == k2 {
			t.Errorf("%v and %v share the cache key %q", pair[0], pair[1], k1)
		}
	}
}

func TestSecretReaderRefetchesAnExpiredValue(t *testing.T) {
	var calls int
	value := "old"
	r := &k8sSecretReader{client: countingClient(t, &calls, func() (runtime.Object, error) {
		return secret("ns", "tok", map[string][]byte{"token": []byte(value)}), nil
	})}
	get := func(want string, wantCalls int) {
		t.Helper()
		got, err := r.Get(context.Background(), "ns", "tok", "token")
		if err != nil || got != want || calls != wantCalls {
			t.Fatalf("Get = %q, %v after %d API reads; want %q after %d", got, err, calls, want, wantCalls)
		}
	}
	get("old", 1)
	value = "rotated"
	get("old", 1)

	ck := secretCacheKey("ns", "tok", "token")
	e := r.cache[ck]
	e.fetched = e.fetched.Add(-secretCacheTTL)
	r.cache[ck] = e
	get("rotated", 2)
}
