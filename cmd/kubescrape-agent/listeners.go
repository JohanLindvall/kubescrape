// SPDX-License-Identifier: MIT

package main

import (
	"github.com/JohanLindvall/kubescrape/internal/cli"
)

// listenAddr is one address this process will bind.
type listenAddr struct {
	flag string
	// key is the logfmt key on the "effective listeners" line. Not derived from
	// the flag: renaming one breaks what operators grep for.
	key  string
	addr string
	// note is appended to a collision message this listener is part of.
	note string
}

// tierListeners are the addresses this process will bind for the trace tier. The
// application ports only when they are served, or the dry run would refuse a
// collision a start never has.
func tierListeners() []listenAddr {
	const internalNote = " The internal hop and the application ports must be different ports — an internal hop addressed to an application port would also re-enrich and re-shard on every pass."
	out := []listenAddr{
		{flag: "-service-graph-listen", key: "serviceGraphInternalGRPC", addr: *serviceGraphListen, note: internalNote},
		{flag: "-service-graph-http-listen", key: "serviceGraphInternalHTTP", addr: *serviceGraphHTTPListen, note: internalNote},
	}
	if *serviceGraphIngest {
		out = append(out,
			listenAddr{flag: "-service-graph-ingest-grpc", key: "serviceGraphIngestGRPC", addr: *serviceGraphIngestGRPC},
			listenAddr{flag: "-service-graph-ingest-http", key: "serviceGraphIngestHTTP", addr: *serviceGraphIngestHTTP})
	}
	return out
}

// processListeners are all the addresses this process will bind. The collision
// check and the startup summary both range it, so a new listener belongs here.
func processListeners() []listenAddr {
	out := []listenAddr{
		{flag: "-listen", key: "listen", addr: *listen},
		{flag: "-metrics-listen", key: "metricsListen", addr: *metricsListen},
		{flag: "-pprof-listen", key: "pprofListen", addr: *pprofListen, note: cli.PprofNote},
	}
	if *ingestOn {
		out = append(out,
			listenAddr{flag: "-ingest-grpc-endpoint", key: "ingestGRPC", addr: *ingestGRPC},
			listenAddr{flag: "-ingest-http-endpoint", key: "ingestHTTP", addr: *ingestHTTP})
	}
	if *serviceGraphOn {
		out = append(out, tierListeners()...)
	}
	return out
}

// listenersDistinct refuses an address that is not host:port and two listeners on
// one socket. The servers start concurrently, so a collision at the real start
// kills whichever binds second, which varies between restarts.
func listenersDistinct() error {
	ls := processListeners()
	out := make([]cli.Listener, len(ls))
	for i, l := range ls {
		out[i] = cli.Listener{Flag: l.flag, Addr: l.addr, Note: l.note}
	}
	return cli.CheckListeners(out)
}
