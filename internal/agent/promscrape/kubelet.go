// SPDX-License-Identifier: MIT

package promscrape

// What the three kubelet scrapes share, and the two exposition endpoints:
// /metrics/cadvisor and /metrics. /stats/summary is in summary.go.

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
)

// KubeletConfig configures scraping of the kubelet's metrics endpoints.
type KubeletConfig struct {
	// Endpoint is the kubelet base URL, e.g. "https://10.0.0.5:10250".
	// Empty disables all three kubelet scrapes (cadvisor, /metrics and
	// /stats/summary).
	Endpoint string
	// Cadvisor scrapes <Endpoint>/metrics/cadvisor: per-container cgroup
	// metrics, split into one OTLP resource per pod/container.
	Cadvisor bool
	// NodeMetrics scrapes <Endpoint>/metrics: the kubelet's own metrics,
	// exported under a node-level resource.
	NodeMetrics bool
	// Summary scrapes <Endpoint>/stats/summary: per-pod, per-container,
	// per-volume and per-node gauges cadvisor does not report.
	//
	// Its flag is off by default because the kubelet authorizes /stats/*
	// against nodes/stats, not nodes/metrics: with the binary rolled ahead of
	// the ClusterRole it would 403 on every node.
	Summary bool
	// TokenFile supplies the bearer token (the mounted ServiceAccount token).
	// Empty sends no Authorization. Read through internal/bearer, which keeps
	// the last good value across a failed re-read while kubelet rotates it.
	TokenFile string
	// InsecureTLS skips certificate verification; kubelet serving
	// certificates are typically self-signed.
	InsecureTLS bool
	// DisableRollups drops the hierarchical cgroup aggregates: series for
	// cgroups above pod level (id "/", "/kubepods", QoS and system slices)
	// and pod-level rows of container-scoped families (the pod cgroup rolls
	// its containers up). Genuinely pod-scoped families
	// (container_network_*, which have no per-container breakdown),
	// container-level series and machine_* are kept.
	DisableRollups bool
	// Meta resolves the pod and container metadata referenced by cadvisor
	// series labels.
	Meta MetaSource
}

// The kubelet endpoints' paths, relative to Kubelet.Endpoint.
const (
	cadvisorPath    = "/metrics/cadvisor"
	nodeMetricsPath = "/metrics"
	summaryPath     = "/stats/summary"
)

// kubeletURLs are the kubelet scrape URLs, derived once. A pipeline's `up` and
// its data join on url.full, so both must be stamped from the same string.
type kubeletURLs struct{ cadvisor, node, summary string }

func newKubeletURLs(endpoint string) kubeletURLs {
	base := strings.TrimRight(endpoint, "/")
	return kubeletURLs{cadvisor: base + cadvisorPath, node: base + nodeMetricsPath, summary: base + summaryPath}
}

// statusError is a non-200 from any scrape, carrying the code so failureReason
// can tell 401/403 apart without matching text.
type statusError struct{ code int }

func (e *statusError) Error() string { return "status " + strconv.Itoa(e.code) }

// kubeletGet fetches a kubelet URL with bearer-token authentication. The caller
// must close the response body.
func (s *Scraper) kubeletGet(ctx context.Context, url, accept string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", accept)
	if s.kubeletToken != nil {
		token, err := s.kubeletToken.Token()
		if err != nil {
			// Reached only if the token has never been readable; internal/bearer
			// serves the last good one otherwise. `auth`, not `unauthorized`:
			// nothing was sent. Log the path, never the token.
			s.warnOnce("kubelettoken:"+s.cfg.Kubelet.TokenFile,
				"the kubelet bearer token could not be read; every kubelet scrape on this node will fail",
				"tokenFile", s.cfg.Kubelet.TokenFile, "error", err)
			return nil, classify(reasonAuth, fmt.Errorf("reading token: %w", err))
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := s.kubeletHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		drainClose(resp.Body)
		return nil, &statusError{code: resp.StatusCode}
	}
	return resp, nil
}

// reportKubeletRefusal names the remedy behind a kubelet 401 (the token) or 403
// (a missing ClusterRole rule, which differs per pipeline). Keyed by endpoint,
// pipeline and code, so a 401 after a reported 403 still says so.
func (s *Scraper) reportKubeletRefusal(pipeline, url string, err error) {
	var se *statusError
	if !errors.As(err, &se) || (se.code != http.StatusForbidden && se.code != http.StatusUnauthorized) {
		return
	}
	note := `the agent ClusterRole needs {apiGroups: [""], resources: ["` + kubeletSubresource(pipeline) + `"], verbs: ["get"]}, bound to this agent's ServiceAccount`
	if pipeline == pipelineSummary {
		note += "; the kubelet authorizes /stats/summary against nodes/stats, not the nodes/metrics the cadvisor and node scrapes use"
	}
	if se.code == http.StatusUnauthorized {
		note = "the kubelet did not accept the token at -kubelet-token-file at all: check that the ServiceAccount token is projected and that the kubelet runs with --authentication-token-webhook"
	}
	s.warnOnce("kubeletauth:"+s.cfg.Kubelet.Endpoint+":"+pipeline+":"+strconv.Itoa(se.code),
		"the kubelet refused the scrape",
		"pipeline", pipeline, "url", url, "status", se.code, "tokenFile", s.cfg.Kubelet.TokenFile, "note", note)
}

// kubeletSubresource is the nodes subresource the kubelet authorizes a
// pipeline's endpoint against.
func kubeletSubresource(pipeline string) string {
	if pipeline == pipelineSummary {
		return "nodes/stats"
	}
	return "nodes/metrics"
}

// drainClose drains a bounded remainder of an HTTP body so the keep-alive
// connection can be reused, then closes it.
func drainClose(rc io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(rc, 1<<20))
	_ = rc.Close()
}

// kubeletTimeout is the per-scrape budget for the kubelet endpoints, clamped to
// the scrape interval: cycle() waits for every scrape, so a hung kubelet would
// otherwise stretch the whole node's cadence. exportHealth uses it too.
func (s *Scraper) kubeletTimeout() time.Duration {
	if s.cfg.Interval > 0 {
		return min(s.cfg.Timeout, s.cfg.Interval)
	}
	return s.cfg.Timeout
}

// newKubeletHTTPClient builds the TLS client for the kubelet. It must go through
// newScrapeClient, which refuses redirects: this client carries the node's
// ServiceAccount token, and Go keeps Authorization on a same-host https->http
// redirect.
func newKubeletHTTPClient(cfg KubeletConfig, timeout time.Duration) *http.Client {
	// One idle connection per kubelet scrape that may run at once: this
	// transport speaks HTTP/1.1, and a smaller pool costs a TLS handshake per
	// extra scrape per interval.
	c := newScrapeClient(&tls.Config{InsecureSkipVerify: cfg.InsecureTLS}, len(kubeletDueKeys))
	// A backstop for a request without a deadline; kubeletTimeout() on the
	// request context is the real budget.
	c.Timeout = timeout
	return c
}

// scrapeCadvisor scrapes <kubelet>/metrics/cadvisor into one OTLP resource per
// pod and container.
func (s *Scraper) scrapeCadvisor(ctx context.Context) (int, error) {
	ctx, cancel := s.scrapeContext(ctx, s.kubeletTimeout(), pipelineCadvisor)
	defer cancel()

	url := s.kubeletURLs.cadvisor
	resp, err := s.kubeletGet(ctx, url, acceptExposition)
	if err != nil {
		s.reportKubeletRefusal(pipelineCadvisor, url, err)
		return 0, err
	}
	defer drainClose(resp.Body)

	cb := newCadvisorBatcher(ctx, s, time.Now())
	return s.parseAndExport(ctx, resp.Body, false, false, cb, pipelineCadvisor, url)
}

// scrapeNodeMetrics scrapes <kubelet>/metrics under a node-level resource.
func (s *Scraper) scrapeNodeMetrics(ctx context.Context) (int, error) {
	// No metadata allowance: this pipeline resolves nothing.
	ctx, cancel := context.WithTimeout(ctx, s.kubeletTimeout())
	defer cancel()

	url := s.kubeletURLs.node
	resp, err := s.kubeletGet(ctx, url, acceptExposition)
	if err != nil {
		s.reportKubeletRefusal(pipelineNode, url, err)
		return 0, err
	}
	defer drainClose(resp.Body)

	b := newBatcher(func(res pcommon.Resource) {
		s.fillKubeletResource(res, pipelineNode, url)
	}, s.cfg.StartTime, time.Now())
	return s.parseAndExport(ctx, resp.Body, false, false, b, pipelineNode, url)
}

// fillKubeletResource builds the node-level resource for the kubelet's own
// series and for every kubelet pipeline's health gauges. They share one body
// because `up` describes a pipeline's data only while both resources derive the
// same (job, instance).
func (s *Scraper) fillKubeletResource(res pcommon.Resource, pipeline, url string) {
	a := res.Attributes()
	a.PutStr("service.name", "kubelet")
	a.PutStr("url.full", url)
	s.attrsFor(pipeline).Build(res, attrs.Context{Node: s.nodeInfo()})
}
