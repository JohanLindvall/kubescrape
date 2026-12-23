// SPDX-License-Identifier: MIT

// Package cli holds the startup helpers both binaries' mains share.
//
// It must not import k8s.io/client-go: an agent built without the `events` tag
// exists to avoid linking it. That is why kubecfg is a subpackage.
//
// # The log format is logfmt, and it is not selectable
//
// One format, so that every consumer parses the same bytes; see logging.go.
//
// # The key vocabulary
//
// The same concept is spelled the same way everywhere, so that `error=` finds
// every failure. New log calls take a key from this list where one fits, and add to
// the list rather than invent a synonym. Keys are lowercase, lowerCamelCase for
// multiword, with no space, '=' or quote.
//
// Identity and objects:
//
//	error        the error. NEVER err, cause, reason or msg
//	path         a filesystem path (a log file, a socket). NEVER file; a
//	             credential file's path is tokenFile
//	dir          a directory
//	url          a full URL that was (or would be) requested
//	endpoint     a configured destination: host:port for gRPC, base URL for HTTP
//	addr         a LISTEN address of this process
//	peer         the remote address of the connection a line is about, as
//	             peerip.ForLog renders it: the bare canonical IP (no port), or
//	             the raw address, clipped, only where it does not parse. NEVER
//	             remoteAddr
//	namespace    a Kubernetes namespace. NEVER ns or podNamespace
//	pod          a pod name (namespace travels in `namespace`)
//	service      a Kubernetes Service name (namespace travels in `namespace`)
//	node         a node name
//	container    a container name
//	uid          a Kubernetes UID. NEVER podUID
//	id           an opaque id that is not a UID (container id, cgroup id)
//	target       a scrape target's identity
//	monitor      a ServiceMonitor/PodMonitor as "namespace/name"
//	kind         the object kind a metric label also carries (servicemonitor, ...)
//	signal       logs, metrics or traces — the same values the metrics label
//	pipeline     a kubescrape pipeline name (logs, cadvisor, journald, ingest, ...)
//	route        a routing route name
//	unit         a systemd unit
//	key          a config/attribute/secret KEY NAME (never its value)
//
// Quantities and time (durations are time.Duration values, so they render
// as 15s / 1m0s and never as a bare number):
//
//	interval     a configured period
//	timeout      a configured per-attempt deadline
//	budget       how much of a deadline this step was given
//	backoff      the delay before the next attempt
//	wait         how long something MAY block: a wait budget or deadline
//	elapsed      how long a finished step took — a blocked lookup, a readiness
//	             wait, a walk, a shutdown. NEVER took or waited
//	grace        a rotation/termination grace window
//	attempts     how many tries were made
//	outage       how long the current run of failures has lasted, beside
//	             failures, how many that run has had (logdedupe.Outage keeps
//	             both: Lasted, Failures)
//	bytes        a size in bytes (maxBytes / limitBytes for a bound)
//	count nouns  plural and bare: records, entries, targets, pods, containers,
//	             routes, shards, waiters, lookups, segments, dropped
//
// Outcomes and hints:
//
//	reason       a classification that matches a metric label value
//	outcome      likewise, where the metric's label is spelled `outcome`
//	flag         the flag an operator would change, spelled with its dash
//	note         a remediation hint, when the message alone cannot carry it
//	version      the build version; built the build timestamp
//	hash         a content hash (transform program, ETag material)
//	tokenFile    the PATH of a credential file — never the credential
//
// Reserved: slog writes these itself and does not dedupe an attribute against
// them (enforced by TestNoLogCallUsesASlogReservedKey):
//
//	time level msg
//
// # Never log a secret
//
// No bearer tokens, passwords, connection strings, Authorization headers or
// secret values, and no full request/response bodies. Log the reference
// (tokenFile, key, "namespace/name/key"), a length, or a count.
package cli

import (
	"strings"
)

// SplitList splits a comma-separated flag value, trimming whitespace around
// each entry and dropping empty ones; an empty or all-blank value yields nil.
func SplitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
