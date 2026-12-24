// SPDX-License-Identifier: MIT

package azurediag

// Event Hubs authentication: a connection string (SASL PLAIN), or managed identity
// (OAUTHBEARER) through workload identity when configured, else IMDS. The two token
// exchanges are implemented directly: the Azure SDK is a heavy dependency for two requests.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

const (
	defaultAuthority = "https://login.microsoftonline.com"
	imdsEndpoint     = "http://169.254.169.254"
	// refreshMargin is how long before expiry a cached token is renewed.
	refreshMargin = 5 * time.Minute
	// tokenRetryBackoff is how long a failed fetch suppresses the next one. Without it an
	// unreachable token endpoint puts a 10s round trip in front of every new Kafka
	// connection.
	tokenRetryBackoff = 30 * time.Second
	// tokenWarnEvery re-warns while the token endpoint keeps failing.
	tokenWarnEvery = time.Minute
)

// connectionStringMechanism authenticates with the connection string as the SASL PLAIN
// password. The file is re-read per session, so rotation needs no restart.
//
// The string is sent verbatim, EntityPath included: stripping it cannot widen access, and
// the service may need it to resolve an entity-level rule name.
func connectionStringMechanism(path string) sasl.Mechanism {
	return plain.Plain(func(context.Context) (plain.Auth, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return plain.Auth{}, fmt.Errorf("reading the event hubs connection string: %w", err)
		}
		return plain.Auth{User: "$ConnectionString", Pass: strings.TrimSpace(string(b))}, nil
	})
}

// connString holds the two fields this consumer routes on. The credential fields are never
// extracted: that would only add places for the secret to be logged from.
type connString struct {
	// Namespace is the host from Endpoint=sb://host/ — "" when absent.
	Namespace string
	// EntityPath is the one hub an entity-scoped string names; "" when namespace-scoped.
	EntityPath string
}

// parseConnectionString splits the `Key=Value;...` form. Each part is cut at its first '=',
// because values such as base64 keys contain more. Keys are case-insensitive, as in the
// Azure SDKs.
func parseConnectionString(cs string) connString {
	var out connString
	for part := range strings.SplitSeq(cs, ";") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		v = strings.TrimSpace(v)
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "endpoint":
			out.Namespace = normalizeNamespace(v)
		case "entitypath":
			out.EntityPath = strings.Trim(v, "/")
		}
	}
	return out
}

// normalizeNamespace reduces a namespace to host[:port]. The portal and connection strings
// give it as sb://host/, whose ':' would suppress the default port, so the consumer would
// never connect.
func normalizeNamespace(v string) string {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "sb://")
	v = strings.TrimPrefix(v, "amqps://")
	return strings.Trim(v, "/")
}

// tokenSource caches one Entra token and refreshes it ahead of expiry. get
// is called from franz-go's per-connection SASL sessions, hence the mutex.
type tokenSource struct {
	mu    sync.Mutex
	fetch func(ctx context.Context) (string, time.Duration, error)
	now   func() time.Time
	log   *slog.Logger
	// what names the protocol in the log lines: the two fail for different reasons.
	what string

	token  string
	expiry time.Time
	// The negative cache (tokenRetryBackoff). lastErr is the real cause, which callers
	// without a usable token are given until nextRetry.
	nextRetry time.Time
	lastErr   error
	// failing latches that a failure has been reported, so that recovery is logged too.
	failing bool

	// Separate throttles: the two conditions co-occur, and one gate would let whichever
	// fired first silence the other.
	staleWarn logdedupe.Throttle
	failWarn  logdedupe.Throttle
}

// get serves the cached token, refreshing it ahead of expiry. The fetch runs under the
// mutex so that a burst of SASL sessions asks once; the negative cache keeps sessions
// queued behind a failing fetch from repeating it.
func (t *tokenSource) get(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.now == nil {
		t.now = time.Now
	}
	now := t.now()
	if t.token != "" && now.Before(t.expiry.Add(-refreshMargin)) {
		return t.token, nil
	}
	if t.lastErr != nil && now.Before(t.nextRetry) {
		// Backing off: the same two answers as the failure arm below.
		if t.token != "" && now.Before(t.expiry) {
			return t.token, nil
		}
		return "", t.lastErr
	}
	tok, ttl, err := t.fetch(ctx)
	if err != nil {
		// The request may have consumed the token's remaining lifetime. Check
		// expiry and start the retry backoff when it finishes, not when it began.
		now = t.now()
		obs.AzureTokenRefreshes.WithLabelValues("error").Inc()
		// The failure that opens a run always logs: the throttle may still be closed from
		// the previous run. The throttle is asked first, so that this line claims its slot.
		first := !t.failing
		t.lastErr, t.nextRetry, t.failing = err, t.retryAt(now), true
		if t.token != "" && now.Before(t.expiry) {
			// A transient failure must not fail every new Kafka connection while the token
			// still works.
			if t.staleWarn.AllowAt(now, tokenWarnEvery) || first {
				t.logger().Warn("refreshing the event hubs entra token failed; serving the last good token until it expires",
					"error", err, "source", t.what, "expiry", t.expiry.UTC().Format(time.RFC3339))
			}
			return t.token, nil
		}
		// Every new Kafka connection now fails SASL, which kgo retries internally.
		if t.failWarn.AllowAt(now, tokenWarnEvery) || first {
			t.logger().Warn("acquiring an entra token for event hubs failed; the consumer cannot authenticate",
				"error", err, "source", t.what)
		}
		return "", err
	}
	obs.AzureTokenRefreshes.WithLabelValues("ok").Inc()
	switch {
	case t.token == "":
		// The first token is a lifecycle event; later refreshes are routine.
		t.logger().Info("acquired an entra token for event hubs", "source", t.what, "ttl", ttl)
	case t.failing:
		t.logger().Info("refreshing the entra token for event hubs recovered", "source", t.what, "ttl", ttl)
	default:
		t.logger().Debug("refreshed the entra token for event hubs", "source", t.what, "ttl", ttl)
	}
	t.token, t.expiry = tok, now.Add(ttl)
	t.lastErr, t.nextRetry, t.failing = nil, time.Time{}, false
	return t.token, nil
}

// retryAt is when a failed fetch may be attempted again: never past the cached token's
// expiry, because after that there is nothing left to serve meanwhile.
func (t *tokenSource) retryAt(now time.Time) time.Time {
	next := now.Add(tokenRetryBackoff)
	if t.token != "" && t.expiry.After(now) && t.expiry.Before(next) {
		return t.expiry
	}
	return next
}

// invalidate drops the cached token and the back-off, so that a rebuilt consumer
// authenticates afresh. Otherwise it would present the credential the broker just rejected
// until the token expires (about an hour), hiding a fixed role assignment.
func (t *tokenSource) invalidate() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.token, t.expiry = "", time.Time{}
	t.lastErr, t.nextRetry = nil, time.Time{}
}

// NEVER log t.token or a fetched value: an access token is a bearer credential. Only the
// expiry, the TTL and the protocol may be logged.
func (t *tokenSource) logger() *slog.Logger {
	if t.log == nil {
		return slog.Default()
	}
	return t.log
}

func (t *tokenSource) mechanism() sasl.Mechanism {
	return oauth.Oauth(func(ctx context.Context) (oauth.Auth, error) {
		tok, err := t.get(ctx)
		if err != nil {
			return oauth.Auth{}, err
		}
		return oauth.Auth{Token: tok}, nil
	})
}

// managedIdentitySource uses workload identity when the AKS webhook's environment is
// complete (or flags supply the IDs), else IMDS. namespaceHost scopes the token.
func managedIdentitySource(namespaceHost, clientID, tenantID string, hc *http.Client, log *slog.Logger) *tokenSource {
	if clientID == "" {
		clientID = os.Getenv("AZURE_CLIENT_ID")
	}
	if tenantID == "" {
		tenantID = os.Getenv("AZURE_TENANT_ID")
	}
	tokenFile := os.Getenv("AZURE_FEDERATED_TOKEN_FILE")
	authority := os.Getenv("AZURE_AUTHORITY_HOST")
	if authority == "" {
		authority = defaultAuthority
	}
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	var fetch func(ctx context.Context) (string, time.Duration, error)
	what := "imds"
	if tokenFile != "" && tenantID != "" && clientID != "" {
		fetch = workloadIdentityFetch(authority, tenantID, clientID, tokenFile, "https://"+namespaceHost+"/.default", hc)
		what = "workload identity"
	} else {
		fetch = imdsFetch(imdsEndpoint, "https://"+namespaceHost, clientID, hc)
	}
	return &tokenSource{fetch: fetch, log: log, what: what}
}

// workloadIdentityFetch exchanges the projected federated token for an Entra access token.
// The file is read per fetch, because the kubelet rotates it.
func workloadIdentityFetch(authority, tenant, clientID, tokenFile, scope string, hc *http.Client) func(ctx context.Context) (string, time.Duration, error) {
	return func(ctx context.Context) (string, time.Duration, error) {
		assertion, err := os.ReadFile(tokenFile)
		if err != nil {
			return "", 0, fmt.Errorf("reading the federated token: %w", err)
		}
		form := url.Values{
			"grant_type":            {"client_credentials"},
			"client_id":             {clientID},
			"scope":                 {scope},
			"client_assertion_type": {"urn:ietf:params:oauth:client-assertion-type:jwt-bearer"},
			"client_assertion":      {strings.TrimSpace(string(assertion))},
		}
		endpoint := strings.TrimSuffix(authority, "/") + "/" + tenant + "/oauth2/v2.0/token"
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return "", 0, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return roundTripToken(hc, req, "entra token exchange")
	}
}

// imdsFetch asks the instance metadata service for a managed-identity token.
// clientID selects a user-assigned identity; empty uses the system-assigned.
func imdsFetch(endpoint, resource, clientID string, hc *http.Client) func(ctx context.Context) (string, time.Duration, error) {
	return func(ctx context.Context) (string, time.Duration, error) {
		q := url.Values{"api-version": {"2018-02-01"}, "resource": {resource}}
		if clientID != "" {
			q.Set("client_id", clientID)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metadata/identity/oauth2/token?"+q.Encode(), nil)
		if err != nil {
			return "", 0, err
		}
		req.Header.Set("Metadata", "true")
		return roundTripToken(hc, req, "imds token")
	}
}

func roundTripToken(hc *http.Client, req *http.Request, what string) (string, time.Duration, error) {
	// A 307/308 would replay the POST body, with the federated assertion, to the redirect's
	// target. The client is copied so that the caller's is not modified.
	client := *hc
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("%s: %w", what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponseBytes+1))
	if err != nil {
		return "", 0, fmt.Errorf("%s: %w", what, err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("%s: HTTP %d: %s", what, resp.StatusCode, clip.Ellipsis(string(body), 200))
	}
	if len(body) > maxTokenResponseBytes {
		return "", 0, fmt.Errorf("%s: response exceeds %d bytes", what, maxTokenResponseBytes)
	}
	return parseTokenResponse(body, what)
}

const maxTokenResponseBytes = 1 << 20

// parseTokenResponse reads access_token and expires_in, which IMDS returns as a string and
// the token endpoint as a number.
func parseTokenResponse(body []byte, what string) (string, time.Duration, error) {
	var response struct {
		AccessToken string          `json:"access_token"`
		ExpiresIn   json.RawMessage `json:"expires_in"`
	}
	// Decode the whole document, so that a non-string token or trailing data is refused.
	if err := json.Unmarshal(body, &response); err != nil {
		return "", 0, fmt.Errorf("%s: decoding token response: %w", what, err)
	}
	if response.AccessToken == "" {
		return "", 0, fmt.Errorf("%s: response carries no access_token", what)
	}
	ttl := time.Hour // a sane default when expires_in is absent
	if len(response.ExpiresIn) > 0 {
		if s, ok := logline.RawScalarString(response.ExpiresIn); ok {
			// Refuse NaN, infinities and values that overflow time.Duration: the expiry
			// would land in the past and every connection would refresh. The bound is
			// divided as an integer, because float64(math.MaxInt64) rounds up to 2^63.
			const maxTokenTTL = float64(math.MaxInt64 / int64(time.Second))
			if secs, err := strconv.ParseFloat(s, 64); err == nil && secs > 0 && secs <= maxTokenTTL {
				ttl = time.Duration(secs * float64(time.Second))
			}
		}
	}
	return response.AccessToken, ttl, nil
}
