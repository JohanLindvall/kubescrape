// SPDX-License-Identifier: MIT

package promscrape

// Per-target authentication and TLS. Every credential, CA and client certificate
// arrives as a "namespace/name/key" secret ref resolved through /v1/scrape-auth,
// which the metadata service serves only with -scrape-auth-secrets.

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// applyAuth sets the request's Authorization header from the target's
// bearerTokenSecret, authorization or basicAuth, in that order.
func (s *Scraper) applyAuth(ctx context.Context, req *http.Request, t kubemeta.ScrapeTarget) error {
	switch {
	case t.AuthSecret != "":
		token, err := s.authToken(ctx, t.AuthSecret)
		if err != nil {
			return fmt.Errorf("scrape auth %s: %w", t.AuthSecret, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
	case t.AuthCredentials != "":
		cred, err := s.authToken(ctx, t.AuthCredentials)
		if err != nil {
			return fmt.Errorf("scrape auth %s: %w", t.AuthCredentials, err)
		}
		typ := t.AuthType
		if typ == "" {
			typ = "Bearer" // prometheus-operator's default
		}
		req.Header.Set("Authorization", typ+" "+cred)
	case t.BasicAuthUser != "" || t.BasicAuthPass != "":
		var user, pass string
		var err error
		if t.BasicAuthUser != "" {
			if user, err = s.authToken(ctx, t.BasicAuthUser); err != nil {
				return fmt.Errorf("scrape basic-auth user %s: %w", t.BasicAuthUser, err)
			}
		}
		if t.BasicAuthPass != "" {
			if pass, err = s.authToken(ctx, t.BasicAuthPass); err != nil {
				return fmt.Errorf("scrape basic-auth password %s: %w", t.BasicAuthPass, err)
			}
		}
		req.Header.Set("Authorization", "Basic "+
			base64.StdEncoding.EncodeToString([]byte(user+":"+pass)))
	}
	return nil
}

// authCacheTTL is how long a resolved secret is served without asking the metadata
// service again.
const authCacheTTL = time.Minute

// authIdleRelease is how long an entry nothing asks for survives. It must exceed
// authCacheTTL: a target scraped once a minute asks again about 60s after its last
// use, and a shorter release would race that and throw away authToken's fallback.
const authIdleRelease = 2 * authCacheTTL

// authStaleGrace bounds how long a value past authCacheTTL may still be served when
// its refresh fails without a verdict (see authToken). It outlasts an ordinary
// rollout or API-server outage while bounding how long a credential revoked during
// one can be presented.
const authStaleGrace = 10 * time.Minute

const authStaleWarnEvery = 5 * time.Minute

type authCacheEntry struct {
	token string
	// fetched is when the metadata service last served the value; it decides
	// freshness and the grace. used is when a scrape last asked for it; it
	// decides release.
	fetched, used time.Time
}

// authToken resolves a secret ref via the metadata service, cached for
// authCacheTTL.
//
// When a refresh fails without a verdict (transport error, timeout, 5xx) the
// retained value is served for up to authStaleGrace. When the service answers with
// a refusal the value is dropped, so revocation takes effect at once.
func (s *Scraper) authToken(ctx context.Context, ref string) (string, error) {
	now := s.authNow()
	s.authMu.Lock()
	s.sweepAuthCacheLocked(now)
	retained, have := s.authCache[ref]
	if have {
		retained.used = now
		s.authCache[ref] = retained
		if now.Sub(retained.fetched) < authCacheTTL {
			s.authMu.Unlock()
			return retained.token, nil
		}
	}
	s.authMu.Unlock()
	if s.cfg.Auth == nil {
		return "", errors.New("no auth source configured")
	}
	fetchCtx := ctx
	if have {
		// With a fallback, the refresh may not spend the whole scrape: a hung
		// metadata service would leave no time to use the retained value.
		if dl, ok := ctx.Deadline(); ok {
			var cancel context.CancelFunc
			fetchCtx, cancel = context.WithTimeout(ctx, time.Until(dl)/2)
			defer cancel()
		}
	}
	token, err := s.cfg.Auth.ScrapeAuth(fetchCtx, ref)
	if err != nil {
		if !have || ctx.Err() != nil {
			// Nothing to fall back on, or the scrape's own context is gone and the
			// metadata service is not to blame.
			return "", err
		}
		if definitiveAuthRefusal(err) {
			s.authMu.Lock()
			if cur, ok := s.authCache[ref]; ok && cur.fetched.Equal(retained.fetched) && cur.token == retained.token {
				delete(s.authCache, ref)
			}
			s.authMu.Unlock()
			return "", err
		}
		// Re-read the cache: the grace may have run out, or another request may
		// have revoked or replaced the credential, while this one was in flight.
		s.authMu.Lock()
		now = s.authNow()
		s.sweepAuthCacheLocked(now)
		retained, have = s.authCache[ref]
		s.authMu.Unlock()
		if !have {
			return "", err
		}
		if s.authStaleWarn.Allow(authStaleWarnEvery) {
			s.log.Warn("could not refresh a scrape credential; serving the value last resolved until the metadata service answers",
				"key", ref, "error", err, "outage", now.Sub(retained.fetched).Round(time.Second), "grace", authStaleGrace)
		}
		return retained.token, nil
	}
	s.authMu.Lock()
	now = s.authNow()
	s.sweepAuthCacheLocked(now)
	// Expiry alone does not bound ref churn within one TTL window.
	for k := range s.authCache {
		if len(s.authCache) < maxAuthCacheEntries {
			break
		}
		delete(s.authCache, k)
	}
	s.authCache[ref] = authCacheEntry{token: token, fetched: now, used: now}
	s.authMu.Unlock()
	return token, nil
}

// definitiveAuthRefusal reports whether a failed secret lookup is the metadata
// service's verdict (a status below 500). Only the absence of one may be bridged
// with a retained value.
func definitiveAuthRefusal(err error) bool {
	se, ok := errors.AsType[*metaclient.StatusError](err)
	return ok && se.Code < 500
}

// maxAuthCacheEntries bounds the resolved-secret cache against ref churn. One
// monitor endpoint can name up to six refs.
const maxAuthCacheEntries = 256

// sweepAuthCacheLocked drops entries idle for authIdleRelease or fetched longer ago
// than authStaleGrace. Caller holds authMu.
//
// The entries hold bearer tokens and client PRIVATE KEYS, so it must run on every
// path into the cache and on every cycle: a sweep only on insert never reaches a
// ref whose monitor was deleted.
func (s *Scraper) sweepAuthCacheLocked(now time.Time) {
	for k, e := range s.authCache {
		if now.Sub(e.used) >= authIdleRelease || now.Sub(e.fetched) >= authStaleGrace {
			delete(s.authCache, k)
		}
	}
}

// sweepAuthCache releases aged-out secrets even when nothing asks for a token.
func (s *Scraper) sweepAuthCache() {
	s.authMu.Lock()
	s.sweepAuthCacheLocked(s.authNow())
	s.authMu.Unlock()
}

// needsTLSClient reports whether the target needs its own transport.
func needsTLSClient(t kubemeta.ScrapeTarget) bool {
	return t.TLSCA != "" || t.TLSCert != "" || t.TLSKey != "" || t.TLSServerName != ""
}

// noRedirect refuses to follow redirects on a scrape. Go strips Authorization only
// across a hostname change, so a same-host https->http redirect would send a bearer
// token in cleartext, and a per-target client would present its certificate to
// whatever host a redirect names.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// scrapeMaxIdlePerHost is the idle-connection pool per target host.
const scrapeMaxIdlePerHost = 2

// newScrapeClient builds a scrape HTTP client. Every scrape client must come from
// here, so that none follows redirects.
//
// It sets no Timeout: the request context carries the per-target budget, and a
// fixed one would cap targets that asked for longer.
func newScrapeClient(tlsCfg *tls.Config, maxIdlePerHost int) *http.Client {
	return &http.Client{
		CheckRedirect: noRedirect,
		Transport: &http.Transport{
			TLSClientConfig:     tlsCfg,
			MaxIdleConnsPerHost: maxIdlePerHost,
			IdleConnTimeout:     90 * time.Second,
		},
	}
}

// resolveTLSRef resolves one of the target's tlsConfig refs; an unset ref is "".
//
// A set ref that resolves to "" must be refused before the client cache is
// consulted: its key would equal that of a target declaring no such ref, and
// the scrape would run without the declared CA or client certificate.
//
// A ref that will not resolve is reason=auth, as a bearer ref is: the remedy is
// -scrape-auth-secrets, not the target's certificate. An empty one keeps the
// caller's reason=tls.
func (s *Scraper) resolveTLSRef(ctx context.Context, t kubemeta.ScrapeTarget, field, ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	val, err := s.authToken(ctx, ref)
	if err != nil {
		return "", classify(reasonAuth, fmt.Errorf("scrape tls %s %s: %w", field, ref, err))
	}
	if val == "" {
		// Filling in the lone half of a pair would not make it usable.
		if err := checkClientCertPair(t); err != nil {
			return "", err
		}
		return "", fmt.Errorf("scrape tls %s %s: empty", field, ref)
	}
	return val, nil
}

// checkClientCertPair refuses a tlsConfig naming only one half of a client
// certificate; X509KeyPair's own error names neither the missing field nor the
// monitor's ref.
func checkClientCertPair(t kubemeta.ScrapeTarget) error {
	if (t.TLSCert == "") == (t.TLSKey == "") {
		return nil
	}
	have, missing, ref := "cert", "keySecret", t.TLSCert
	if t.TLSCert == "" {
		have, missing, ref = "keySecret", "cert", t.TLSKey
	}
	return fmt.Errorf("scrape tls: tlsConfig.%s %s has no tlsConfig.%s; a client certificate needs both", have, ref, missing)
}

// clientFor returns the HTTP client for a target: the shared default, the shared
// skip-verify one, or a cached per-target client.
func (s *Scraper) clientFor(ctx context.Context, t kubemeta.ScrapeTarget) (*http.Client, error) {
	if !needsTLSClient(t) {
		if t.InsecureSkipVerify {
			return s.insecureHTTP, nil
		}
		return s.http, nil
	}

	caPEM, err := s.resolveTLSRef(ctx, t, "ca", t.TLSCA)
	if err != nil {
		return nil, err
	}
	certPEM, err := s.resolveTLSRef(ctx, t, "cert", t.TLSCert)
	if err != nil {
		return nil, err
	}
	keyPEM, err := s.resolveTLSRef(ctx, t, "key", t.TLSKey)
	if err != nil {
		return nil, err
	}
	// Keyed by the resolved material, so a rotated secret yields a new client.
	// Not by the target's timeout, which would only split the connection pools.
	key := lp(t.TLSServerName) + lp(caPEM) + lp(certPEM) + lp(keyPEM) +
		lp(strconv.FormatBool(t.InsecureSkipVerify))

	s.tlsMu.Lock()
	if e, ok := s.tlsClients[key]; ok {
		e.used = time.Now()
		s.tlsClients[key] = e
		s.tlsMu.Unlock()
		return e.client, nil
	}
	s.tlsMu.Unlock()

	cfg, err := tlsConfigFromPEM(t, caPEM, certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	client := newScrapeClient(cfg, scrapeMaxIdlePerHost)

	s.tlsMu.Lock()
	// Re-check: another goroutine may have built one meanwhile. Overwriting it
	// would orphan a transport in use, whose pooled connections nothing closes.
	if e, ok := s.tlsClients[key]; ok {
		e.used = time.Now()
		s.tlsClients[key] = e
		s.tlsMu.Unlock()
		return e.client, nil
	}
	now := time.Now()
	retired := s.retireIdleTLSClientsLocked(now)
	// The key includes secret bytes, so rotation can outpace the idle TTL. Evict
	// one entry rather than clearing: above the cap, clearing would rebuild every
	// transport each cycle.
	capped := false
	if len(s.tlsClients) >= maxTLSClients {
		for k, victim := range s.tlsClients {
			retired = append(retired, victim.client)
			delete(s.tlsClients, k)
			capped = true
			break
		}
	}
	s.tlsClients[key] = tlsClientEntry{client: client, used: now}
	s.tlsMu.Unlock()
	// With tlsMu dropped: both walk connection pools or do I/O, and every scrape
	// goroutine contends for the lock.
	closeRetiredTLSClients(retired)
	if capped {
		s.warnCacheEviction(&s.tlsEvictWarn, "per-target TLS clients", maxTLSClients,
			"more than the cache holds are in use: targets are rotating their CA or client certificate, or too many distinct tlsConfigs are in play")
	}
	return client, nil
}

// retireIdleTLSClientsLocked removes the clients no scrape has selected in
// tlsClientIdleTTL and returns them for closeRetiredTLSClients. By last use, not
// age: a rotated-away entry holds the previous client PRIVATE KEY, while one used
// every cycle must not be rebuilt. Caller holds tlsMu.
func (s *Scraper) retireIdleTLSClientsLocked(now time.Time) []*http.Client {
	var retired []*http.Client
	for k, e := range s.tlsClients {
		if now.Sub(e.used) >= tlsClientIdleTTL {
			retired = append(retired, e.client)
			delete(s.tlsClients, k)
		}
	}
	return retired
}

// sweepTLSClients retires idle per-target clients. It must run every cycle: after
// a rotation nothing new is inserted, so retiring only on insert would keep the old
// private key resident.
func (s *Scraper) sweepTLSClients() {
	s.tlsMu.Lock()
	retired := s.retireIdleTLSClientsLocked(time.Now())
	s.tlsMu.Unlock()
	closeRetiredTLSClients(retired)
}

// closeRetiredTLSClients closes the idle connections of clients already removed
// from the cache. Call it with tlsMu dropped. A scrape still holding a victim keeps
// its live connections.
func closeRetiredTLSClients(retired []*http.Client) {
	for _, victim := range retired {
		if tr, ok := victim.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
	}
}

// maxTLSClients bounds the per-target transport cache.
const maxTLSClients = 64

// tlsClientEntry is a cached per-target client and when a scrape last selected it.
type tlsClientEntry struct {
	client *http.Client
	used   time.Time
}

// tlsClientIdleTTL is how long an unselected client is kept. Above the transport's
// 90s IdleConnTimeout, so retiring one closes no connection that would be reused.
const tlsClientIdleTTL = 5 * time.Minute

// tlsConfigFromPEM builds a target's TLS config from material resolveTLSRef
// returned, so an empty PEM means the target declares no such ref.
//
// Not shared with otlpexport's client TLS, which reads file paths for the
// agent's own collector; this one names the monitor's refs in its errors.
func tlsConfigFromPEM(t kubemeta.ScrapeTarget, caPEM, certPEM, keyPEM string) (*tls.Config, error) {
	cfg := &tls.Config{
		InsecureSkipVerify: t.InsecureSkipVerify, //nolint:gosec // explicit per-endpoint opt-in
		ServerName:         t.TLSServerName,
	}
	if err := checkClientCertPair(t); err != nil {
		return nil, err
	}
	if caPEM != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(caPEM)) {
			return nil, fmt.Errorf("scrape tls ca %s: no certificates found", t.TLSCA)
		}
		cfg.RootCAs = pool
	}
	if certPEM != "" || keyPEM != "" {
		pair, err := tls.X509KeyPair([]byte(certPEM), []byte(keyPEM))
		if err != nil {
			return nil, fmt.Errorf("scrape tls client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

// lp is the string form of appendLP.
func lp(s string) string { return string(appendLP(nil, s)) }
