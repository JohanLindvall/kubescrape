// SPDX-License-Identifier: MIT

package tailer

import (
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

var fileSeeds = flag.String("file-seeds", defaultFileSeeds(),
	"seeds TestRandomFileOperations runs: one (17) or an inclusive range (0-99999)")

// defaultFileSeeds takes about seven seconds, or three with the race detector. The rarer
// defects this test has found each broke one seed in 240 to 400.
func defaultFileSeeds() string {
	if testrace.Enabled {
		return "0-149"
	}
	return "0-2999"
}

// TestRandomFileOperations applies random writer, rotation, collector and agent
// events to one uncompressed log and checks every line, every counted loss and
// every stored position. A seed always replays the same operations, and a
// failing run is reduced before it is printed. After changing ledger, flush,
// rotation or replay code, run many more: -file-seeds=1000-200000.
//
// It drives discovery, sweeps and saves itself, but judges the tailer only by its
// exports, stored positions, metrics and open descriptors, so that it holds for any
// arrangement of the offset state.
func TestRandomFileOperations(t *testing.T) {
	first, last, err := parseSeeds(*fileSeeds)
	if err != nil {
		t.Fatalf("-file-seeds=%s: %v", *fileSeeds, err)
	}
	defaultLog := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler)) // it would bury the operations
	t.Cleanup(func() { slog.SetDefault(defaultLog) })
	parent := memoryDir(t)
	const maxReported = 5
	failed := 0
	for seed := first; seed <= last && failed < maxReported; seed++ {
		plan := newFilePlan(seed)
		run := plan.run(t, parent)
		if len(run.broken) == 0 {
			continue
		}
		failed++
		short := plan.reduce(t, parent, run)
		t.Errorf("rerun with -run %s -file-seeds=%d\n  %s\n%d of %d operations suffice (%s):\n  %s",
			t.Name(), seed, strings.Join(run.broken, "\n  "),
			len(short.plan.ops), len(plan.ops), strings.Join(short.broken, "; "), strings.Join(short.log, "\n  "))
	}
}

type fileOpKind int

const (
	opWrite fileOpKind = iota
	opSweep
	opRename
	opTruncate
	opDeleteLive
	opDeleteRotated
	opFailExports
	opRejectExports
	opSavePositions
	opCrash
	opStop
	opHideRotated
	opWait
	// opFailSaves is not in the deck (newFilePlan).
	opFailSaves
)

// fileOpWeights are how often each operation is drawn.
var fileOpWeights = map[fileOpKind]int{
	opWrite: 12, opSweep: 14, opRename: 5, opTruncate: 2, opDeleteLive: 1,
	opDeleteRotated: 1, opFailExports: 3, opRejectExports: 1, opSavePositions: 2,
	opCrash: 2, opStop: 1, opHideRotated: 1, opWait: 2,
}

// fileOp draws its details from its own seed, so that leaving other operations
// out does not change it.
type fileOp struct {
	kind fileOpKind
	seed uint64
}

// filePlan is everything that decides a run.
type filePlan struct {
	seed           int64
	containerd     bool // CRI lines on several streams, or plain lines
	multiline      bool
	symlinked      bool // as in /var/log/containers
	batchSize      int
	bytesPerSweep  int
	drainCap       int64
	fingerprint    int
	rateLimit      float64
	rateDrop       bool
	pace           time.Duration // between operations
	saveOften      bool          // so that no wrong position goes unseen
	ops            []fileOp
	finishLastLine bool
	failSaves      bool // at times
}

func pick[T any](rnd *rand.Rand, from ...T) T { return from[rnd.IntN(len(from))] }

func newRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 0)) }

func newFilePlan(seed int64) filePlan {
	rnd := newRand(uint64(seed))
	p := filePlan{
		seed:           seed,
		containerd:     rnd.IntN(4) > 0,
		multiline:      rnd.IntN(3) > 0,
		symlinked:      rnd.IntN(2) == 0,
		batchSize:      pick(rnd, 1, 3, 20, 1<<20),
		bytesPerSweep:  pick(rnd, 100, 700, 1<<20),
		drainCap:       pick[int64](rnd, 200, defaultDrainCap, defaultDrainCap),
		fingerprint:    pick(rnd, 64, 1024),
		saveOften:      rnd.IntN(2) == 0,
		finishLastLine: rnd.IntN(2) == 0,
		// The slow pace spreads a group over several times the multi-line timeout.
		pace: pick(rnd, time.Millisecond, 300*time.Millisecond),
	}
	if rnd.IntN(5) == 0 {
		p.rateLimit, p.rateDrop = 5, rnd.IntN(2) == 0
	}
	var deck []fileOpKind
	for kind := opWrite; kind <= opWait; kind++ {
		deck = append(deck, slices.Repeat([]fileOpKind{kind}, fileOpWeights[kind])...)
	}
	for range 10 + rnd.IntN(50) {
		p.ops = append(p.ops, fileOp{pick(rnd, deck...), rnd.Uint64()})
	}
	// From its own source, so that the other seeds keep the operations they had before.
	rnd = newRand(uint64(seed) ^ 1<<63)
	if p.failSaves = rnd.IntN(6) == 0; p.failSaves {
		for range 1 + rnd.IntN(4) {
			p.ops = slices.Insert(p.ops, rnd.IntN(len(p.ops)+1), fileOp{kind: opFailSaves})
		}
	}
	return p
}

func (p filePlan) String() string {
	return fmt.Sprintf("containerd=%v multiline=%v symlinked=%v batch=%d bytes-per-sweep=%d drain-cap=%d fingerprint=%d rate=%v drop=%v pace=%v save-often=%v fail-saves=%v",
		p.containerd, p.multiline, p.symlinked, p.batchSize, p.bytesPerSweep, p.drainCap, p.fingerprint, p.rateLimit, p.rateDrop, p.pace, p.saveOften, p.failSaves)
}

// run executes the plan under a fake clock, so that every timeout is an operation.
func (p filePlan) run(t *testing.T, parent string) (r *fileRun) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r = newFileRun(t, parent, p)
		defer r.close()
		for _, op := range p.ops {
			r.apply(op)
		}
		r.settle()
		r.check()
	})
	return r
}

// reduce leaves out operations for as long as the first broken rule stays
// broken, and returns the shortest run it found.
func (p filePlan) reduce(t *testing.T, parent string, failed *fileRun) *fileRun {
	t.Helper()
	rule, _, _ := strings.Cut(failed.broken[0], ":")
	tries := 400
	for size := len(p.ops) / 2; size > 0; {
		shorter := false
		for at := 0; at < len(failed.plan.ops) && tries > 0; {
			candidate := p
			candidate.ops = slices.Delete(slices.Clone(failed.plan.ops), at, min(at+size, len(failed.plan.ops)))
			tries--
			run := candidate.run(t, parent)
			if slices.ContainsFunc(run.broken, func(b string) bool { return strings.HasPrefix(b, rule+":") }) {
				failed, shorter = run, true
			} else {
				at += size
			}
		}
		if !shorter || size > 1 {
			size /= 2
		}
	}
	return failed
}
