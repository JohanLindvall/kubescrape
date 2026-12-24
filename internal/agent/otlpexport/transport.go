// SPDX-License-Identifier: MIT

package otlpexport

// The transport-vs-destination partition of Config, which every DERIVED client config
// must split the same way:
//
// - TRANSPORT fields describe how this process talks OTLP (compression, timeouts,
//   send-size cap, retries) and may be inherited by a client for another host.
// - DESTINATION fields describe who is talked to and what is presented to them
//   (endpoint, TLS material and trust, headers, bearer token). Inheriting them leaks a
//   credential to a different host.
//
// The derivations are ExportConfig.destinationConfig and
// servicegraph.ReshardConfig.clientConfig. TestConfigFieldsAreClassified forces every
// new Config field onto one side.

// TransportOnly returns the inheritable transport subset of c, with every
// destination-scoped field zeroed.
func (cfg Config) TransportOnly() Config {
	return Config{
		Protocol:         cfg.Protocol,
		Compression:      cfg.Compression,
		CompressionLevel: cfg.CompressionLevel,
		Timeout:          cfg.Timeout,
		RetryAttempts:    cfg.RetryAttempts,
		RetryBackoff:     cfg.RetryBackoff,
		MaxSendBytes:     cfg.MaxSendBytes,
	}
}
