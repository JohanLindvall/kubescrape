// SPDX-License-Identifier: MIT

// Package promscrape is the agent's Prometheus scraper. It fetches the targets
// the metadata service derives for this node, scrapes each on its own cadence,
// converts the exposition (classic and OpenMetrics text, or protobuf for native
// histograms) into OTLP metrics and exports them in size- and count-bounded
// chunks.
//
// The kubelet's endpoints live here too because they share the scrape machinery
// and the identity path (metaresolve.go): /metrics/cadvisor and the JSON
// /stats/summary fill their resources through it, so the two join on
// container.id.
//
// The text parser (pkg/promparse) and the protobuf decoder (protoparse.go) feed
// one converter (convert.go), which hands points to a batcher. The batchers
// differ only in which resource a point lands on; the point writers and the
// size model are shared (otlppoint.go).
package promscrape
