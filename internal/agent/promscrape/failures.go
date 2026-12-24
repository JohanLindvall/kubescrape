// SPDX-License-Identifier: MIT

package promscrape

// Why a scrape failed, as a metric label value and a log key. Classification is
// by error TYPE where one exists and by an explicit wrapper where only the site
// knows, never by matching error text: an upstream rewording must not re-bucket
// a fleet's failures.

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Failure reasons. obs.ScrapeFailures' help text defines each for operators;
// TestFailureReasonsAreDocumented holds the two in step.
const (
	reasonDNS          = "dns"
	reasonConnect      = "connect"
	reasonTLS          = "tls"
	reasonTimeout      = "timeout"
	reasonCanceled     = "canceled"
	reasonUnauthorized = "unauthorized"
	reasonStatus       = "status"
	reasonAuth         = "auth"
	reasonRelabel      = "relabel"
	reasonProtoRefused = "proto_refused"
	reasonSampleLimit  = "sample_limit"
	reasonBody         = "body"
	reasonExport       = "export"
	reasonOther        = "other"
)

// classifiedError carries a reason only the failing site knows. It is
// transparent: Error returns the cause verbatim, so no log line changes.
type classifiedError struct {
	reason string
	err    error
}

func (e *classifiedError) Error() string { return e.err.Error() }
func (e *classifiedError) Unwrap() error { return e.err }

// classify tags err with a reason, leaving nil alone. An already classified
// error keeps its reason: the innermost site is the most specific.
func classify(reason string, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*classifiedError](err); ok {
		return err
	}
	return &classifiedError{reason: reason, err: err}
}

// failureReason classifies one scrape failure. Order matters: the explicit
// wrapper first; TLS before the net types, since a handshake failure can arrive
// inside a *net.OpError; timeouts before connect, so a deadline that fires
// during a dial reads as a timeout.
func failureReason(err error) string {
	if err == nil {
		return ""
	}
	if c, ok := errors.AsType[*classifiedError](err); ok {
		return c.reason
	}
	if se, ok := errors.AsType[*statusError](err); ok {
		if se.code == 401 || se.code == 403 {
			return reasonUnauthorized
		}
		return reasonStatus
	}
	if errors.Is(err, ErrTooManySamples) {
		return reasonSampleLimit
	}
	// A plaintext port answering a TLS ClientHello is a RecordHeaderError, which
	// http.Client replaces with ErrSchemeMismatch when the answer is HTTP.
	var cve *tls.CertificateVerificationError
	var rhe tls.RecordHeaderError
	var uae x509.UnknownAuthorityError
	var hne x509.HostnameError
	var cie x509.CertificateInvalidError
	if errors.As(err, &cve) || errors.As(err, &rhe) || errors.Is(err, http.ErrSchemeMismatch) ||
		errors.As(err, &uae) || errors.As(err, &hne) || errors.As(err, &cie) {
		return reasonTLS
	}
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok {
		// A lookup that timed out is a slow network, not a missing record.
		if dnsErr.IsTimeout {
			return reasonTimeout
		}
		return reasonDNS
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return reasonTimeout
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return reasonTimeout
	}
	if errors.Is(err, context.Canceled) {
		return reasonCanceled
	}
	// A body that ended mid-stream. After the context sentinels, so a cut the
	// scrape's own deadline caused still reads as a timeout.
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return reasonBody
	}
	if opErr, ok := errors.AsType[*net.OpError](err); ok {
		// A TLS alert from the peer, typically a refused client certificate.
		// crypto/tls keeps the alert type unexported, so the Op field is the
		// only typed handle on it.
		if opErr.Op == "remote error" {
			return reasonTLS
		}
		return reasonConnect
	}
	return reasonOther
}

// scrapeFailWarnEvery re-warns about a target that keeps failing. Not once per
// process, as warnOnce does: these conditions clear out of band, so the line
// must return while they last. Not per cycle either: the counter has the rate.
const scrapeFailWarnEvery = 5 * time.Minute

// maxScrapeFailKeys bounds the failure-warning table. Keys are configuration
// (warnTarget) and reason, not URL, so a pod restart mints none.
const maxScrapeFailKeys = 1024

// reportScrapeFailure counts a failed scrape and names it, at most once per
// (target, reason, remedy) per scrapeFailWarnEvery, so a failure that changes
// shape, a kubelet 403 turned 401 included, reports at once. shuttingDown forces
// the reason to `canceled`: a target's timeout or reset is then collateral of our
// shutdown, not its fault.
func (s *Scraper) reportScrapeFailure(pipeline, url, warnKey string, err error, shuttingDown bool) {
	reason := failureReason(err)
	if shuttingDown {
		reason = reasonCanceled
	}
	obs.ScrapeFailures.WithLabelValues(pipeline, reason).Inc()
	if reason == reasonCanceled {
		// The counter is the whole record: nobody can act on a line per target
		// during a shutdown.
		return
	}

	note := failureNote(pipeline, reason, err)
	// The key holds the note, not the status: a target chooses its status codes and
	// could fill the shared table with them.
	if !s.allowRepeatingWarn(pipeline + "\x00" + warnKey + "\x00" + reason + "\x00" + note) {
		return
	}
	args := []any{"pipeline", pipeline, "reason", reason, "url", url, "error", err}
	if se, ok := errors.AsType[*statusError](err); ok {
		args = append(args, "status", se.code)
	}
	if note != "" {
		args = append(args, "note", note)
	}
	s.log.Warn("scrape failed", args...)
}

// allowRepeatingWarn gates a complaint about a condition that can clear out of
// band to once per scrapeFailWarnEvery per key. Callers share the table, so each
// must prefix its keys.
func (s *Scraper) allowRepeatingWarn(key string) bool {
	allow, saturated := s.failWarned.Allow(key)
	if saturated {
		s.log.Warn("scrape failure warning table is full; further distinct failures are counted but not logged",
			"keys", maxScrapeFailKeys)
	}
	return allow
}

// failureNote is the remediation hint for reasons whose usual cause is specific
// enough to name, empty for the rest. `auth`, `unauthorized` and `tls` depend on
// the pipeline: the agent's own flags and ServiceAccount token configure a
// kubelet scrape, a monitor and its secret refs any other.
func failureNote(pipeline, reason string, err error) string {
	switch reason {
	case reasonUnauthorized:
		if isKubeletPipeline(pipeline) {
			return kubeletRefusalNote(pipeline, err)
		}
		return "the target refused the credential: a monitor's bearerTokenSecret/basicAuth may be missing or wrong"
	case reasonAuth:
		if isKubeletPipeline(pipeline) {
			return "the kubelet bearer token at -kubelet-token-file has never been readable: check that the agent's pod mounts its ServiceAccount token (automountServiceAccountToken) or that the flag names the projected file"
		}
		return "this agent could not resolve the secret ref: the metadata service must run -scrape-auth-secrets and both sides must share -scrape-auth-token-file"
	case reasonProtoRefused:
		return "pass -scrape-native-histograms to accept the protobuf exposition, or fix the target to honour the Accept header"
	case reasonExport:
		return "the scrape itself succeeded; read kubescrape_export_requests_total and the collector's own logs"
	case reasonTLS:
		if isKubeletPipeline(pipeline) {
			return "check the scheme, host and port of -kubelet-endpoint; with -kubelet-insecure-tls=false the kubelet's serving certificate must also name that host and be signed by a CA in this agent's system trust store"
		}
		return "check the endpoint's scheme, the monitor's tlsConfig.ca and serverName, or set insecureSkipVerify deliberately; a \"remote error\" means the target refused this agent's client certificate (tlsConfig.cert/keySecret)"
	}
	return ""
}

// isKubeletPipeline reports whether pipeline scrapes the node's kubelet.
func isKubeletPipeline(pipeline string) bool {
	switch pipeline {
	case pipelineCadvisor, pipelineNode, pipelineSummary:
		return true
	}
	return false
}
