// SPDX-License-Identifier: MIT

package otlpexport

import (
	"strings"
	"testing"
)

// -check-config relies on Validate refusing what New refuses. Half a client
// certificate pair must be refused by both, with the same sentence, or a config
// passes the dry run and then fails at startup.
func TestValidateRefusesHalfAClientCertPair(t *testing.T) {
	// A TLS destination, so that the plaintext-material refusal is not what
	// fails.
	base := Config{Endpoint: "collector.example.com:4317", Protocol: "grpc"}

	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{"cert without key", func() Config { c := base; c.ClientCertFile = "/tls/tls.crt"; return c }()},
		{"key without cert", func() Config { c := base; c.ClientKeyFile = "/tls/tls.key"; return c }()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vErr := tc.cfg.Validate()
			if vErr == nil {
				t.Fatalf("Validate accepted %s: -check-config would exit 0 on a config that aborts the process at startup", tc.name)
			}
			c, nErr := New(tc.cfg)
			if nErr == nil {
				_ = c.Close()
				t.Fatalf("New accepted %s, so the dry run is now stricter than a start", tc.name)
			}
			if vErr.Error() != nErr.Error() {
				t.Fatalf("dry run says %q, the start says %q; one mistake must have one sentence", vErr, nErr)
			}
			if !strings.Contains(vErr.Error(), "clientKeyFile") {
				t.Fatalf("error %q does not name the field that is missing", vErr)
			}
		})
	}

	// A complete pair on the same destination stays accepted.
	cert, key := writeKeyPair(t)
	ok := base
	ok.ClientCertFile, ok.ClientKeyFile = cert, key
	if err := ok.Validate(); err != nil {
		t.Fatalf("a complete client certificate pair was rejected: %v", err)
	}
	c, err := New(ok)
	if err != nil {
		t.Fatalf("New rejected a complete client certificate pair: %v", err)
	}
	_ = c.Close()
}
