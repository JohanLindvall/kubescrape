// SPDX-License-Identifier: MIT

package otlpexport

// Per-signal export destinations: the `export` config section overlays per-signal
// endpoint, headers, auth and TLS onto the flag-built base. PerSignal sits UNDER
// Buffered, so each signal's spool drains to that signal's destination.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// ExportOverride is one signal's destination overrides. What an empty field inherits
// depends on whether the override names its own endpoint; see destinationConfig.
// Headers MERGE over the inherited ones per key: replacing them would silently drop a
// base tenancy header.
type ExportOverride struct {
	Endpoint           string            `json:"endpoint,omitempty"`
	Protocol           string            `json:"protocol,omitempty"`
	Headers            map[string]string `json:"headers,omitempty"`
	BearerTokenFile    string            `json:"bearerTokenFile,omitempty"`
	CAFile             string            `json:"caFile,omitempty"`
	Insecure           *bool             `json:"insecure,omitempty"`
	InsecureSkipVerify *bool             `json:"insecureSkipVerify,omitempty"`
	Compression        string            `json:"compression,omitempty"`
	ClientCertFile     string            `json:"clientCertFile,omitempty"`
	ClientKeyFile      string            `json:"clientKeyFile,omitempty"`
}

// ExportConfig is the agent config's `export` section: base additions that flags do not
// carry, plus the per-signal overrides.
type ExportConfig struct {
	// Headers are sent on every export of every signal, e.g. a multi-tenant collector's
	// X-Scope-OrgID.
	Headers map[string]string `json:"headers,omitempty"`
	// ClientCertFile/ClientKeyFile present a client certificate (mTLS) on every signal
	// unless a per-signal override replaces it.
	ClientCertFile string `json:"clientCertFile,omitempty"`
	ClientKeyFile  string `json:"clientKeyFile,omitempty"`

	Logs    *ExportOverride `json:"logs,omitempty"`
	Metrics *ExportOverride `json:"metrics,omitempty"`
	Traces  *ExportOverride `json:"traces,omitempty"`
}

// Validate checks the section's SHAPE without touching the filesystem or the network,
// so -check-config stays a dry run.
//
// It checks only what no merged destination can: ApplyBase takes the section's client
// pair only when its certificate is set, so a lone key never reaches Config.Validate.
// Overrides are validated merged, by ValidateAgainst and New.
func (c *ExportConfig) Validate() error {
	if c == nil {
		return nil
	}
	if (c.ClientCertFile == "") != (c.ClientKeyFile == "") {
		return errors.New("clientCertFile and clientKeyFile must be set together")
	}
	return nil
}

// signalConfig derives one signal's client config from the FLAG base plus this section.
func (c *ExportConfig) signalConfig(o *ExportOverride, flagBase Config) Config {
	return c.destinationConfig(o, flagBase, true)
}

// RouteConfig derives a routing route's client config.
//
// A route with no endpoint, or repeating the flag base's, inherits everything: the flag
// base plus the section's headers and client pair. A route naming its OWN endpoint
// inherits only the transport tuning, protocol included, `export.headers` and the
// plaintext decision; never the base's bearer token, CA bundle or skip-verify, nor,
// unlike a signal, the section's client pair. Fields the route sets win, and no route
// inherits an export.<signal> override. See destinationConfig for why.
func (c *ExportConfig) RouteConfig(o *ExportOverride, flagBase Config) Config {
	return c.destinationConfig(o, flagBase, false)
}

// OwnEndpoint reports whether endpoint names a destination OTHER than the flag base's.
// Every "is this a different host" test must use it, so that repeating -otlp-endpoint
// never loses the credentials issued for it.
func OwnEndpoint(endpoint string, flagBase Config) bool {
	return endpoint != "" && endpoint != flagBase.Endpoint
}

// destinationConfig is the ONE derivation of a destination an override declares, for an
// export.<signal> (signalConfig) or a routing route (RouteConfig).
//
// A destination naming its OWN endpoint does NOT inherit the flag base's bearer token,
// CA bundle or skip-verify: they describe the deployment's own collector, and
// presenting them to another host leaks a credential or skips verifying it. It is
// rebuilt on Config.TransportOnly, with two deliberate carryovers:
//
//   - The section's own additions, which its author declared for every signal.
//     `export.headers` always applies; the section's client pair only with
//     sectionIdentity, never for a route, which usually belongs to another tenant.
//   - Insecure, unless the override sets it. It is transport, not a credential, and
//     defaulting it to TLS would break every own-endpoint destination on a plaintext
//     collector.
//
// An override with no endpoint, or repeating the base's, names the base destination:
// the merged base applies, credentials included, and the override's fields win.
//
// The override's client pair is taken when EITHER half is set, so that Config.Validate
// refuses a half pair instead of the base's pair silently staying in place.
func (c *ExportConfig) destinationConfig(o *ExportOverride, flagBase Config, sectionIdentity bool) Config {
	out := c.ApplyBase(flagBase)
	if o == nil {
		return out
	}
	if OwnEndpoint(o.Endpoint, flagBase) {
		out = c.applyBase(flagBase.TransportOnly(), sectionIdentity)
		out.Insecure = flagBase.Insecure
		out.Endpoint = o.Endpoint
	} else if o.Endpoint != "" {
		out.Endpoint = o.Endpoint
	}
	if o.Protocol != "" {
		out.Protocol = o.Protocol
	}
	out.Headers = MergeHeaders(out.Headers, o.Headers)
	if o.BearerTokenFile != "" {
		out.BearerTokenFile = o.BearerTokenFile
	}
	if o.CAFile != "" {
		out.CAFile = o.CAFile
	}
	if o.Insecure != nil {
		out.Insecure = *o.Insecure
	}
	if o.InsecureSkipVerify != nil {
		out.InsecureSkipVerify = *o.InsecureSkipVerify
	}
	if o.Compression != "" {
		out.Compression = o.Compression
	}
	if o.ClientCertFile != "" || o.ClientKeyFile != "" {
		out.ClientCertFile = o.ClientCertFile
		out.ClientKeyFile = o.ClientKeyFile
	}
	return out
}

// DroppedBaseCredentials names the FLAGS whose values destinationConfig refuses to
// carry to o's own endpoint and that o does not replace, in a fixed order.
func DroppedBaseCredentials(o *ExportOverride, flagBase Config) []string {
	if o == nil || !OwnEndpoint(o.Endpoint, flagBase) {
		return nil
	}
	var dropped []string
	if flagBase.BearerTokenFile != "" && o.BearerTokenFile == "" {
		dropped = append(dropped, "-otlp-bearer-token-file")
	}
	if flagBase.CAFile != "" && o.CAFile == "" {
		dropped = append(dropped, "-otlp-tls-ca-file")
	}
	if flagBase.InsecureSkipVerify && o.InsecureSkipVerify == nil {
		dropped = append(dropped, "-otlp-tls-insecure-skip-verify")
	}
	return dropped
}

// PerSignal routes each signal to its own Client; a nil one falls back to Default.
type PerSignal struct {
	Default               *Client
	Logs, Metrics, Traces *Client
}

// ValidateAgainst checks the section's shape AND every merged per-signal destination,
// exactly the Configs BuildExporter hands to New. Some faults exist only after merging
// (TLS material on inherited plaintext gRPC, the http:// scheme rule for an inherited
// protocol), and -check-config must refuse them before the agent crash-loops. Signals
// are walked in a fixed order, so the same mistake is named on every run.
func (c *ExportConfig) ValidateAgainst(base Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	merged := c.ApplyBase(base)
	if c != nil {
		for _, sig := range c.Overrides() {
			if sig.Override == nil {
				continue
			}
			if err := c.signalConfig(sig.Override, base).Validate(); err != nil {
				return fmt.Errorf("export.%s: %w", sig.Name, err)
			}
			// Warn here, on the path both -check-config and every start take: otherwise
			// the lost credentials surface only as transient export failures. Not a
			// refusal, because dropping them is correct.
			if dropped := DroppedBaseCredentials(sig.Override, base); len(dropped) > 0 {
				slog.Default().Warn("this export destination names its own endpoint, so the flag base's collector credentials are NOT presented to it",
					"signal", sig.Name, "endpoint", sig.Override.Endpoint, "flag", strings.Join(dropped, ","),
					"note", "they authenticate this deployment to ITS collector and this is a different host; set bearerTokenFile / caFile / insecureSkipVerify on the export."+sig.Name+" override itself if this destination needs them")
			}
		}
	}
	// BuildExporter builds the default chain only when a signal falls through to it.
	if c == nil || c.Logs == nil || c.Metrics == nil || c.Traces == nil {
		if err := merged.Validate(); err != nil {
			return fmt.Errorf("otlp flags: %w", err)
		}
	}
	return nil
}

// ApplyBase overlays the section's base additions (headers, client cert) onto a
// flag-derived config.
func (c *ExportConfig) ApplyBase(base Config) Config {
	return c.applyBase(base, true)
}

// applyBase is ApplyBase with the section's client pair optional.
func (c *ExportConfig) applyBase(base Config, identity bool) Config {
	if c == nil {
		return base
	}
	base.Headers = MergeHeaders(base.Headers, c.Headers)
	if identity && c.ClientCertFile != "" {
		base.ClientCertFile = c.ClientCertFile
		base.ClientKeyFile = c.ClientKeyFile
	}
	return base
}

// MergeHeaders overlays over onto base, per key, into a FRESH map: the base is shared
// by every destination derived from it. With nothing to overlay the base is returned as
// is.
//
// Keys match CASE-INSENSITIVELY, because both transports fold them: keeping
// `x-scope-orgid` beside a base `X-Scope-OrgID` would send one header with two values,
// or a random one of them. Two keys differing only in case WITHIN one layer are kept,
// so that Config.Validate can refuse the ambiguity.
func MergeHeaders(base, over map[string]string) map[string]string {
	if len(over) == 0 {
		return base
	}
	merged := make(map[string]string, len(base)+len(over))
	for k, v := range base {
		if !overridden(k, over) {
			merged[k] = v
		}
	}
	maps.Copy(merged, over)
	return merged
}

// overridden reports whether over holds a key naming the same header as k, whatever its
// case.
func overridden(k string, over map[string]string) bool {
	for o := range over {
		if strings.EqualFold(k, o) {
			return true
		}
	}
	return false
}

// SignalOverride pairs a per-signal override with the name the section spells it by.
type SignalOverride struct {
	Name string
	// Override is nil when the section leaves the signal to the flag base.
	Override *ExportOverride
}

// Overrides lists the per-signal overrides in a fixed order (logs, metrics, traces),
// nil entries included; nil for no section.
func (c *ExportConfig) Overrides() []SignalOverride {
	if c == nil {
		return nil
	}
	return []SignalOverride{{"logs", c.Logs}, {"metrics", c.Metrics}, {"traces", c.Traces}}
}

// BaseEndpointUnused reports whether NOTHING dials the flag base endpoint: every signal
// is overridden AND names its own endpoint. An override that sets only headers or TLS
// still reaches the base address.
func (c *ExportConfig) BaseEndpointUnused(flagBase Config) bool {
	if c == nil {
		return false
	}
	for _, s := range c.Overrides() {
		if s.Override == nil || !OwnEndpoint(s.Override.Endpoint, flagBase) {
			return false
		}
	}
	return true
}

// BuildExporter builds the export stack's bottom layer from the flag-derived base plus
// the optional `export` section.
func BuildExporter(base Config, cfg *ExportConfig) (*PerSignal, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	ps := &PerSignal{}
	var err error
	// base must stay the FLAG base: signalConfig has to tell the section's additions
	// from the flag credentials, which ApplyBase fuses.
	build := func(name string, o *ExportOverride) (*Client, error) {
		if o == nil {
			return nil, nil
		}
		c, err := New(cfg.signalConfig(o, base))
		if err != nil {
			return nil, fmt.Errorf("export.%s: %w", name, err)
		}
		return c, nil
	}
	if cfg != nil {
		if ps.Logs, err = build("logs", cfg.Logs); err != nil {
			return nil, err
		}
		if ps.Metrics, err = build("metrics", cfg.Metrics); err != nil {
			ps.closeBuilt()
			return nil, err
		}
		if ps.Traces, err = build("traces", cfg.Traces); err != nil {
			ps.closeBuilt()
			return nil, err
		}
	}
	// Build the default only when a signal can reach it: a collectorless deployment
	// overrides all three, and its unused flag endpoint must not be validated or
	// dialed.
	if ps.Logs == nil || ps.Metrics == nil || ps.Traces == nil {
		if ps.Default, err = New(cfg.ApplyBase(base)); err != nil {
			ps.closeBuilt()
			return nil, err
		}
	}
	return ps, nil
}

// closeBuilt releases the clients built so far when BuildExporter gives up midway.
func (p *PerSignal) closeBuilt() {
	_ = p.Close()
}

// singleAttemptSends implements the drain's singleAttempt seam (buffered.go).
func (p *PerSignal) singleAttemptSends() (func(context.Context, plog.Logs) error, func(context.Context, pmetric.Metrics) error) {
	return p.logsClient().exportLogsCounted, p.metricsClient().exportMetricsCounted
}

func (p *PerSignal) logsClient() *Client {
	if p.Logs != nil {
		return p.Logs
	}
	return p.Default
}

func (p *PerSignal) metricsClient() *Client {
	if p.Metrics != nil {
		return p.Metrics
	}
	return p.Default
}

func (p *PerSignal) tracesClient() *Client {
	if p.Traces != nil {
		return p.Traces
	}
	return p.Default
}

func (p *PerSignal) ExportLogs(ctx context.Context, ld plog.Logs) error {
	return p.logsClient().ExportLogs(ctx, ld)
}

func (p *PerSignal) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	return p.metricsClient().ExportMetrics(ctx, md)
}

func (p *PerSignal) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	return p.tracesClient().ExportTraces(ctx, td)
}

// Close closes every distinct client and returns the first error.
func (p *PerSignal) Close() error {
	var first error
	seen := map[*Client]bool{}
	for _, c := range []*Client{p.Default, p.Logs, p.Metrics, p.Traces} {
		if c == nil || seen[c] {
			continue
		}
		seen[c] = true
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
