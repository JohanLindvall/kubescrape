// SPDX-License-Identifier: MIT

// Package servicemonitors indexes Prometheus-Operator ServiceMonitor and
// PodMonitor custom resources so their targets can be served alongside
// annotation-discovered ones. Only pod-backed Services are supported: targets
// resolve through the selected Services' pod selectors, which keeps scraping
// node-local.
//
// A documented SUBSET of the CRD is interpreted: endpoint port/targetPort/
// path/scheme, per-endpoint interval/scrapeTimeout, basicAuth, authorization,
// bearerTokenSecret, secret-backed tlsConfig (ca/cert/keySecret/serverName and
// insecureSkipVerify), and the keep/drop subset of metricRelabelings.
// Everything else parsed here is only reported as uninterpreted, through
// Endpoint.Ignored, so that a partially applied CR is never silent.
package servicemonitors
