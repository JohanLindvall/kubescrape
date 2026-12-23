// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"strings"
)

// Ceilings on the tenant-supplied endpoint strings that scrape copies onto
// EVERY target the endpoint resolves to. A 1 MiB path under a match-everything
// monitor would otherwise make ~220 MiB per /v1/nodes/{node}/targets request on
// a 110-pod node, and scrape.MaxPortsPerPod bounds only the target count. Each
// is far above what the field can legitimately hold (an SNI name is at most 253
// bytes, a "name/key" secret reference 507).
const (
	maxEndpointPathBytes       = 2 << 10
	maxEndpointServerNameBytes = 256
	maxEndpointAuthTypeBytes   = 64
	maxEndpointDurationBytes   = 64
	maxEndpointSecretRefBytes  = 768
)

// cappedSuffix marks a report entry for a list of which only a prefix was kept.
// The endpoint still yields targets, unlike with oversizeSuffix.
const cappedSuffix = "(capped)"

// oversizeSuffix marks a report entry for a field REFUSED for its size.
const oversizeSuffix = "(oversize)"

// boundedField is one tenant-supplied endpoint string and its ceiling.
type boundedField struct {
	name  string
	value *string
	max   int
}

// boundedFields returns a pointer to every endpoint string scrape stamps onto a
// target, with its ceiling. A new such field must be listed here or it is
// unbounded (TestEveryTenantSuppliedEndpointStringIsBounded).
//
// Not listed: Scheme, which maps to one of two constants; Port and TargetPort,
// which are resolution inputs and never reach a target; and MetricRelabelings,
// which has its own ceilings (relabel.go).
func (e *Endpoint) boundedFields() []boundedField {
	return []boundedField{
		{"path", &e.Path, maxEndpointPathBytes},
		{"interval", &e.Interval, maxEndpointDurationBytes},
		{"scrapeTimeout", &e.ScrapeTimeout, maxEndpointDurationBytes},
		{"tlsConfig.serverName", &e.TLSServerName, maxEndpointServerNameBytes},
		{"authorization.type", &e.AuthType, maxEndpointAuthTypeBytes},
		{"authorization.credentials", &e.AuthCredentials, maxEndpointSecretRefBytes},
		{"basicAuth.username", &e.BasicAuthUser, maxEndpointSecretRefBytes},
		{"basicAuth.password", &e.BasicAuthPass, maxEndpointSecretRefBytes},
		{"bearerTokenSecret", &e.AuthSecret, maxEndpointSecretRefBytes},
		{"tlsConfig.ca", &e.TLSCA, maxEndpointSecretRefBytes},
		{"tlsConfig.cert", &e.TLSCert, maxEndpointSecretRefBytes},
		{"tlsConfig.keySecret", &e.TLSKey, maxEndpointSecretRefBytes},
	}
}

// enforceFieldBounds REFUSES the endpoint (no targets at all) when a string is
// over its ceiling. Never truncate or fall back to the default instead: a
// shortened path scrapes another URL, a defaulted one can merge this endpoint's
// relabel chain and auth onto somebody else's /metrics target, and dropping a
// serverName or credential downgrades security. The monitor itself is kept,
// since rejecting it would drop its other endpoints' targets.
//
// Every field is cleared, including Port and TargetPort, so that a caller which
// does not read Refused also resolves no target.
//
// preRefused names refusals decided earlier (the relabel chain's). They are
// already in Ignored; adding them again would double-count
// kubescrape_monitor_fields_ignored_total.
func (e *Endpoint) enforceFieldBounds(preRefused ...string) {
	refused := preRefused
	for _, f := range e.boundedFields() {
		if len(*f.value) > f.max {
			refused = append(refused, f.name)
			e.Ignored = append(e.Ignored, f.name+oversizeSuffix)
		}
	}
	if len(refused) == 0 {
		return
	}
	e.Refused = strings.Join(refused, ",")
	for _, f := range e.boundedFields() {
		*f.value = ""
	}
	e.MetricRelabelings = nil
	e.Port, e.TargetPort = "", nil
}
