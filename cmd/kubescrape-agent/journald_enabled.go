// SPDX-License-Identifier: MIT

//go:build journald

package main

import (
	"github.com/JohanLindvall/kubescrape/internal/agent/journald"
	"github.com/JohanLindvall/kubescrape/internal/cli"
)

// journaldBuilt: see buildtags.go for the pair.
const journaldBuilt = true

func (p *pipelines) startJournald() error {
	if !*journaldOn {
		return nil
	}
	jr := journald.New(journald.Config{
		Dir:           *journaldDir,
		Units:         cli.SplitList(*journaldUnits),
		Positions:     p.posStore,
		BatchSize:     *journaldBatch,
		MaxBatchBytes: *journaldBytes,
		FlushInterval: *journaldFlush,
		MaxEntryBytes: *maxEntryBytes,
		Chain:         p.logChain(),
		Attrs:         p.attrBuilders.Journal,
		NodeInfo:      p.nodeInfo,
		Exporter:      p.out,
		Logger:        p.log,
	})
	p.spawn("journald reader", jr.Run)
	p.log.Info("journald reader started", "dir", *journaldDir, "units", *journaldUnits, "positionsFile", *positionsFile)
	return nil
}
