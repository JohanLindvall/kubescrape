// SPDX-License-Identifier: MIT

package cli

// The flag blocks both binaries share, so that defaults and help cannot drift.

import (
	"flag"
	"time"
)

// OTLPFlags holds the values behind the shared -otlp-* exporter flag block, valid
// after the set is parsed. otlpexport.ConfigFromFlags maps them onto a Config.
type OTLPFlags struct {
	Endpoint           *string
	Protocol           *string
	Compression        *string
	CompressionLevel   *int
	Insecure           *bool
	InsecureSkipVerify *bool
	CAFile             *string
	BearerTokenFile    *string
	Timeout            *time.Duration
}

// RegisterOTLPFlags registers the -otlp-* flags shared by both binaries on fs.
func RegisterOTLPFlags(fs *flag.FlagSet, endpointHelp string) *OTLPFlags {
	return &OTLPFlags{
		Endpoint:           fs.String("otlp-endpoint", "otel-collector.monitoring:4317", endpointHelp),
		Protocol:           fs.String("otlp-protocol", "grpc", "OTLP transport: grpc or http"),
		Compression:        fs.String("otlp-compression", "gzip", "OTLP payload compression: gzip or none"),
		CompressionLevel:   fs.Int("otlp-compression-level", 0, "gzip level 1 (fastest, ~2-3x less CPU for ~10% larger payloads) to 9 (smallest); 0 = library default"),
		Insecure:           fs.Bool("otlp-insecure", true, "use a plaintext gRPC connection (for http, use an http:// endpoint)"),
		InsecureSkipVerify: fs.Bool("otlp-tls-insecure-skip-verify", false, "skip TLS certificate verification towards the collector"),
		CAFile:             fs.String("otlp-tls-ca-file", "", "PEM CA bundle for verifying the collector"),
		BearerTokenFile:    fs.String("otlp-bearer-token-file", "", "file with a bearer token sent on every export (re-read periodically)"),
		Timeout:            fs.Duration("otlp-timeout", 15*time.Second, "per-export-attempt timeout"),
	}
}

// SummaryAttrs is the block as the "effective destinations" startup line reports
// it: every flag, with credentials only as the path they are read from.
func (f *OTLPFlags) SummaryAttrs() []any {
	return []any{
		"otlpEndpoint", *f.Endpoint,
		"otlpProtocol", *f.Protocol,
		"otlpCompression", *f.Compression,
		"otlpCompressionLevel", *f.CompressionLevel,
		"otlpInsecure", *f.Insecure,
		"otlpTLSSkipVerify", *f.InsecureSkipVerify,
		"otlpCAFile", *f.CAFile,
		"otlpBearerTokenFile", *f.BearerTokenFile,
		"otlpTimeout", *f.Timeout,
	}
}

// ObsFlags holds the values behind the shared process-observability flag block.
type ObsFlags struct {
	MetricsListen       *string
	PprofListen         *string
	SelfMetricsInterval *time.Duration
	LogLevel            *string
}

// RegisterObsFlags registers the shared observability flags on fs. binary names
// the process, and listenServes what its -listen port carries, in the help text.
func RegisterObsFlags(fs *flag.FlagSet, binary, listenServes string) *ObsFlags {
	return &ObsFlags{
		MetricsListen: fs.String("metrics-listen", ":9090",
			"listen address for the Prometheus /metrics endpoint (Go runtime and process metrics; with -self-metrics-interval=0 also the kubescrape_* internal metrics, replacing the OTLP push with a scrape; empty disables). Separate from -listen so "+listenServes+" and the scrape target can be exposed independently"),
		PprofListen: fs.String("pprof-listen", "",
			"listen address for net/http/pprof under /debug/pprof, on its own port (empty disables). Off by default and separate from -listen and -metrics-listen: profiles expose goroutine stacks and heap contents, so this is the port to firewall or bind to localhost"),
		SelfMetricsInterval: fs.Duration("self-metrics-interval", time.Minute,
			"export the "+binary+"'s own metrics over OTLP at this interval (0 disables)"),
		LogLevel: fs.String("log-level", "info", "log level: debug, info, warn, error. Output is logfmt (key=value), always — there is no format flag"),
	}
}
