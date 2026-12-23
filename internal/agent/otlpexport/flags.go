// SPDX-License-Identifier: MIT

package otlpexport

import "github.com/JohanLindvall/kubescrape/internal/cli"

// ConfigFromFlags maps the shared exporter flag block (cli.RegisterOTLPFlags) for both
// binaries, so a flag added to the block reaches both exporters.
func ConfigFromFlags(f *cli.OTLPFlags) Config {
	return Config{
		Endpoint:           *f.Endpoint,
		Protocol:           *f.Protocol,
		Compression:        *f.Compression,
		CompressionLevel:   *f.CompressionLevel,
		Insecure:           *f.Insecure,
		InsecureSkipVerify: *f.InsecureSkipVerify,
		CAFile:             *f.CAFile,
		BearerTokenFile:    *f.BearerTokenFile,
		Timeout:            *f.Timeout,
	}
}
