// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"encoding/json"
	"strings"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Endpoint is one scrape endpoint declaration of a monitor.
type Endpoint struct {
	// Port is the Service port name (ServiceMonitor) or container port name
	// (PodMonitor).
	Port string
	// TargetPort overrides the pod port directly (number or container port
	// name); nil defers to the service port's targetPort.
	TargetPort *intstr.IntOrString
	Path       string
	Scheme     string
	// ScrapeAuth is the endpoint's auth/TLS group, as a target carries it. Its
	// secret references are "namespace/name/key" with the MONITOR's namespace,
	// resolved by agents through the -scrape-auth-secrets channel.
	kubemeta.ScrapeAuth
	// MetricRelabelings holds the keep/drop subset of the endpoint's
	// metricRelabelings.
	MetricRelabelings []CostedRule
	// Interval and ScrapeTimeout are the endpoint's own cadence, as Go duration
	// strings; empty means the agent's -scrape-interval/-scrape-timeout.
	Interval      string
	ScrapeTimeout string
	// Ignored names what kubescrape parsed but does not apply, so that a
	// partially applied CR is visible.
	Ignored []string
	// Refused names the field(s) that made enforceFieldBounds refuse this
	// endpoint; empty for an ordinary one. A refused endpoint yields NO
	// targets.
	Refused string
}

// RefusalReasons returns the Ignored entries behind Refused, each naming the
// field and why it refused the endpoint (`path(oversize)`,
// `metricRelabelings.regex(invalid)`). Empty when the endpoint is not refused.
func (e Endpoint) RefusalReasons() []string {
	if e.Refused == "" {
		return nil
	}
	var out []string
	for _, f := range e.Ignored {
		if strings.HasSuffix(f, oversizeSuffix) || strings.HasSuffix(f, invalidSuffix) ||
			strings.HasSuffix(f, dependentSuffix) {
			out = append(out, f)
		}
	}
	return out
}

// secretRefs returns pointers to every field of this endpoint that carries a
// secret reference. It is a security boundary: namespaceSecretRefs confines a
// monitor to secrets in its own namespace through it, and AuthSecretRefs builds
// the /v1/scrape-auth allowlist from it. A secret-bearing field missing here
// makes its targets scrape unauthenticated.
//
// tlsConfig's configMap arm is not listed: the agent reads secret keys only, so
// it is reported as ignored.
func (e *Endpoint) secretRefs() []*string {
	return []*string{
		&e.AuthSecret,
		&e.BasicAuthUser,
		&e.BasicAuthPass,
		&e.AuthCredentials,
		&e.TLSCA,
		&e.TLSCert,
		&e.TLSKey,
	}
}

// namespaceSecretRefs prefixes every set secret reference with ns, turning
// "name/key" into "namespace/name/key". Call it exactly once, from
// parseMonitorSpec.
func (e *Endpoint) namespaceSecretRefs(ns string) {
	for _, p := range e.secretRefs() {
		if *p != "" {
			*p = ns + "/" + *p
		}
	}
}

// RelabelRule is the keep/drop subset of a Prometheus relabel_config. It
// aliases the wire type so that the two cannot drift.
type RelabelRule = kubemeta.RelabelRule

// CostedRule is a rule with its kubemeta.RelabelRegexCost, so that a merge can
// sum costs without parsing. Build it with NewCostedRule.
type CostedRule struct {
	RelabelRule
	cost int
}

// NewCostedRule measures rule. It fails for a regex that does not compile or is
// too large (kubemeta.ErrRelabelRegexTooLarge).
func NewCostedRule(rule RelabelRule) (CostedRule, error) {
	cost, err := kubemeta.RelabelRegexCost(rule.Regex)
	if err != nil {
		return CostedRule{}, err
	}
	return CostedRule{RelabelRule: rule, cost: cost}, nil
}

// Cost is the rule's kubemeta.RelabelRegexCost.
func (r CostedRule) Cost() int { return r.cost }

// RelabelCost is the summed cost of the endpoint's chain.
func (e Endpoint) RelabelCost() int {
	total := 0
	for _, r := range e.MetricRelabelings {
		total += r.cost
	}
	return total
}

// endpointSpec is the shared endpoint shape of ServiceMonitor endpoints and
// PodMonitor podMetricsEndpoints.
type endpointSpec struct {
	Port       string              `json:"port"`
	TargetPort *intstr.IntOrString `json:"targetPort"`
	// PortNumber is a PodMonitor-only field, reported as uninterpreted: an
	// endpoint naming only portNumber resolves to no targets.
	PortNumber    *int32 `json:"portNumber"`
	Path          string `json:"path"`
	Scheme        string `json:"scheme"`
	Interval      string `json:"interval"`
	ScrapeTimeout string `json:"scrapeTimeout"`
	TLSConfig     *struct {
		InsecureSkipVerify bool        `json:"insecureSkipVerify"`
		CA                 *secretOrCM `json:"ca"`
		Cert               *secretOrCM `json:"cert"`
		KeySecret          *secretRef  `json:"keySecret"`
		ServerName         string      `json:"serverName"`
		// Parsed only to be reported: the agent does not enforce these TLS
		// version limits, and an operator who set them must be told.
		MinVersion string `json:"minVersion"`
		MaxVersion string `json:"maxVersion"`
		// Parsed only to be reported: these name files on the Prometheus pod,
		// which the agent cannot read. The target falls back to the system
		// trust store.
		CAFile   string `json:"caFile"`
		CertFile string `json:"certFile"`
		KeyFile  string `json:"keyFile"`
	} `json:"tlsConfig"`
	BasicAuth *struct {
		Username *secretRef `json:"username"`
		Password *secretRef `json:"password"`
	} `json:"basicAuth"`
	Authorization *struct {
		Type        string     `json:"type"`
		Credentials *secretRef `json:"credentials"`
	} `json:"authorization"`
	// Parsed only to be reported as uninterpreted.
	OAuth2 json.RawMessage `json:"oauth2"`
	// prometheus-operator's ProxyConfig, parsed only to be reported.
	ProxyURL             string          `json:"proxyUrl"`
	NoProxy              string          `json:"noProxy"`
	ProxyFromEnvironment *bool           `json:"proxyFromEnvironment"`
	ProxyConnectHeader   json.RawMessage `json:"proxyConnectHeader"`
	// Parsed only to be reported as uninterpreted.
	BearerTokenFile string `json:"bearerTokenFile"`
	// filterRunning is an endpoint field on both kinds; the API server prunes
	// it at spec level. Only false is reported: scrape.Scrapeable already
	// excludes finished and terminating pods, the CRD's default behaviour.
	FilterRunning            *bool           `json:"filterRunning"`
	FollowRedirects          *bool           `json:"followRedirects"`
	EnableHTTP2              *bool           `json:"enableHttp2"`
	HonorTimestamps          *bool           `json:"honorTimestamps"`
	TrackTimestampsStaleness *bool           `json:"trackTimestampsStaleness"`
	Params                   json.RawMessage `json:"params"`
	HonorLabels              *bool           `json:"honorLabels"`
	Relabelings              json.RawMessage `json:"relabelings"`
	BearerTokenSecret        *secretRef      `json:"bearerTokenSecret"`
	MetricRelabelings        []struct {
		Action       string   `json:"action"`
		SourceLabels []string `json:"sourceLabels"`
		Regex        string   `json:"regex"`
		// The agent joins sourceLabels with ';', so a rule with another
		// separator and two or more sourceLabels is reported and skipped; see
		// relabelChain.
		Separator string `json:"separator"`
		// The label an unapplied mutating rule would have written, which a
		// later keep/drop may read; see relabelWrites.
		TargetLabel string `json:"targetLabel"`
	} `json:"metricRelabelings"`
}

// secretRef is a SecretKeySelector.
type secretRef struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// ref renders "name/key" (the caller prefixes the namespace); empty when
// incomplete or when either part carries a '/'.
//
// The slash rule is a security property: the result becomes a /v1/scrape-auth
// allowlist key, checked against three URL path segments. The CRD does not
// validate name or key, so a tenant could otherwise mint
// "tenant/victim/creds/token" and request it with namespace "tenant%2Fvictim".
// A refused ref reads as absent, never as another secret.
func (r *secretRef) ref() string {
	if r == nil || r.Name == "" || r.Key == "" {
		return ""
	}
	if strings.Contains(r.Name, "/") || strings.Contains(r.Key, "/") {
		return ""
	}
	return r.Name + "/" + r.Key
}

// secretOrCM is prometheus-operator's SecretOrConfigMap. Only the secret arm is
// resolvable: the agent has no channel for reading configMaps.
type secretOrCM struct {
	Secret    *secretRef `json:"secret"`
	ConfigMap *struct {
		Name string `json:"name"`
		Key  string `json:"key"`
	} `json:"configMap"`
}

func (s *secretOrCM) ref() string {
	if s == nil {
		return ""
	}
	return s.Secret.ref()
}

func (s *secretOrCM) usesConfigMap() bool {
	return s != nil && s.ConfigMap != nil && s.ConfigMap.Name != ""
}

// noPortIgnored is the Ignored entry for an endpoint that names no port at all.
const noPortIgnored = "port(unset)"

// ignoredFields lists the endpoint fields that are set but not interpreted,
// ending with relabelChain's own report.
func (ep endpointSpec) ignoredFields(relabelIgnored []string) []string {
	var out []string
	add := func(name string, set bool) {
		if set {
			out = append(out, name)
		}
	}
	add("oauth2", len(ep.OAuth2) > 0)
	add("bearerTokenFile", ep.BearerTokenFile != "")
	add("followRedirects", ep.FollowRedirects != nil)
	add("enableHttp2", ep.EnableHTTP2 != nil)
	add("honorTimestamps", ep.HonorTimestamps != nil)
	add("trackTimestampsStaleness", ep.TrackTimestampsStaleness != nil)
	add("proxyUrl", ep.ProxyURL != "")
	add("noProxy", ep.NoProxy != "")
	add("proxyFromEnvironment", ep.ProxyFromEnvironment != nil)
	add("proxyConnectHeader", len(ep.ProxyConnectHeader) > 0)
	add("params", len(ep.Params) > 0)
	add("honorLabels", ep.HonorLabels != nil && *ep.HonorLabels)
	add("relabelings", len(ep.Relabelings) > 0)
	add("filterRunning", ep.FilterRunning != nil && !*ep.FilterRunning)
	add("portNumber", ep.PortNumber != nil)
	// The one entry reporting an absence: scrape resolves such an endpoint to
	// no targets, so that "" cannot match a Service's unnamed port. Not
	// reported beside portNumber, which already names the cause.
	add(noPortIgnored, ep.Port == "" && ep.TargetPort == nil && ep.PortNumber == nil)
	if ep.TLSConfig != nil {
		add("tlsConfig.ca.configMap", ep.TLSConfig.CA.usesConfigMap())
		add("tlsConfig.cert.configMap", ep.TLSConfig.Cert.usesConfigMap())
		add("tlsConfig.caFile", ep.TLSConfig.CAFile != "")
		add("tlsConfig.certFile", ep.TLSConfig.CertFile != "")
		add("tlsConfig.keyFile", ep.TLSConfig.KeyFile != "")
		add("tlsConfig.minVersion", ep.TLSConfig.MinVersion != "")
		add("tlsConfig.maxVersion", ep.TLSConfig.MaxVersion != "")
	}
	return append(out, relabelIgnored...)
}

// toEndpoint converts the spec shape. The caller must namespace the secret
// refs.
func (ep endpointSpec) toEndpoint() Endpoint {
	rules, relabelIgnored, refusedByChain := ep.relabelChain()
	out := Endpoint{
		Port: ep.Port, TargetPort: ep.TargetPort, Path: ep.Path,
		Scheme:   canonicalScheme(ep.Scheme),
		Interval: ep.Interval, ScrapeTimeout: ep.ScrapeTimeout,
		Ignored: ep.ignoredFields(relabelIgnored),
	}
	if ep.TLSConfig != nil {
		out.InsecureSkipVerify = ep.TLSConfig.InsecureSkipVerify
		out.TLSServerName = ep.TLSConfig.ServerName
		out.TLSCA = ep.TLSConfig.CA.ref()
		out.TLSCert = ep.TLSConfig.Cert.ref()
		out.TLSKey = ep.TLSConfig.KeySecret.ref()
	}
	if ep.BasicAuth != nil {
		out.BasicAuthUser = ep.BasicAuth.Username.ref()
		out.BasicAuthPass = ep.BasicAuth.Password.ref()
	}
	if ep.Authorization != nil {
		out.AuthType = ep.Authorization.Type
		out.AuthCredentials = ep.Authorization.Credentials.ref()
	}
	out.AuthSecret = ep.BearerTokenSecret.ref()
	out.MetricRelabelings = rules
	var preRefused []string
	if refusedByChain != "" {
		preRefused = []string{refusedByChain}
	}
	// Last: it checks the fields filled in above, including the rendered secret
	// references.
	out.enforceFieldBounds(preRefused...)
	return out
}

// canonicalScheme folds HTTP and HTTPS, which the CRD's enum allows, to the
// lower-case spelling scrape compares against. Unfolded, `HTTPS` would be
// scraped over plain http with its credentials in cleartext. Any other value is
// kept verbatim.
func canonicalScheme(scheme string) string {
	switch {
	case len(scheme) == len("https") && strings.EqualFold(scheme, "https"):
		return "https"
	case len(scheme) == len("http") && strings.EqualFold(scheme, "http"):
		return "http"
	}
	return scheme
}

// isKeepDrop reports whether a relabel action is one kubescrape interprets. The
// CRD's enum allows both `drop` and `Drop`.
func isKeepDrop(action string) bool {
	switch strings.ToLower(action) {
	case "keep", "drop":
		return true
	}
	return false
}
