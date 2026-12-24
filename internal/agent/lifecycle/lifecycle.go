// SPDX-License-Identifier: MIT

// Package lifecycle owns how the agent stops: the order in which its parts stop, what
// each may spend on it, and that a failed start takes the same way out as a signal.
//
// Each part is added once, where it is created, under the Stage it stops in. End then
// takes the stages in their order, whatever the order the parts were added in.
//
// It is for the agent only: the metadata service has its own sequence.
package lifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Stage is a step of the shutdown. The parts of one stage stop at the same time, and a
// stage begins once the one before it has ended or used up its limit.
type Stage int

const (
	// Producers take in telemetry, or serve something that ends with the signal. They
	// stop first, because everything below holds or ships what they took in.
	Producers Stage = iota
	// TailBuffer holds spans that were acknowledged and that nothing else has a copy of.
	TailBuffer
	// Aggregators export the metrics derived from what the producers took in.
	Aggregators
	// LogMetrics follows every export above, on which a transform script may emit into it.
	LogMetrics
	// SelfMetrics carries the counters of every stage above.
	SelfMetrics
	// Spool is the disk buffer that the exports above went into.
	Spool
	// Closers release what the stages above exported through.
	Closers
	// Listeners serve metrics and profiles, and stay up so that the rest can be observed.
	Listeners

	stageCount
)

// Budget is the longest the whole shutdown takes. The termination grace period of a pod
// must be longer. The stages up to Spool share what the last two leave of it, so each
// can use its full limit only as long as the earlier ones have not spent the rest.
const Budget = 45*time.Second + reserve

const (
	closersLimit = 5 * time.Second
	reserve      = closersLimit + obs.ListenerShutdownTimeout
)

// stages holds the name and the limit of each Stage.
var stages = [stageCount]struct {
	name  string
	limit time.Duration
}{
	// More than the producers' own limits, of which the longest is
	// logchain.ShutdownFlushBudget.
	Producers:   {"producers", 15 * time.Second},
	TailBuffer:  {"tail buffer", 10 * time.Second},
	Aggregators: {"derived metrics", 10 * time.Second},
	LogMetrics:  {"log metrics", 10 * time.Second},
	SelfMetrics: {"self-metrics", 10 * time.Second},
	Spool:       {"disk buffer", 10 * time.Second},
	Closers:     {"exporters and disk buffers", closersLimit},
	Listeners:   {"metrics and pprof listeners", obs.ListenerShutdownTimeout},
}

// settle is the end of a stage's budget in which the contexts of its parts are already
// done, so that a part that heeds its context still reports and counts its failure
// before the next stage. A stage without budget gets as much.
const settle = 250 * time.Millisecond

// Part is something that must stop in an orderly way.
type Part struct {
	// Name says in the log which part failed or did not stop.
	Name string
	// Run, if set, works until its context ends, which is when the part's stage begins.
	Run func(context.Context)
	// Final, if set, is the last thing the part does, after Run has returned. A Run that
	// does not return in half of the stage's budget is left behind, so Final must be
	// safe beside it.
	//
	// Its context carries the values of the one given to New, and ends with the stage's
	// budget. If that was spent before the stage began, Final is called with a context
	// that is already done.
	Final func(context.Context) error
}

// Lifecycle is the running agent. Add and End are for one goroutine, the main's. Fail is
// safe for concurrent use.
type Lifecycle struct {
	ctx   context.Context
	stop  context.CancelFunc
	log   *slog.Logger
	parts [stageCount][]*part
	fatal atomic.Pointer[error]
}

type part struct {
	Part
	cancel  context.CancelFunc
	stopped chan struct{} // closed once Run has returned
	ended   atomic.Bool   // End has nothing left to wait for
}

// New returns a Lifecycle without parts. The agent runs until ctx ends, which stop must
// bring about.
func New(ctx context.Context, stop context.CancelFunc, log *slog.Logger) *Lifecycle {
	return &Lifecycle{ctx: ctx, stop: stop, log: log}
}

// Add starts p.Run, and registers p to be stopped in stage s.
func (l *Lifecycle) Add(s Stage, p Part) {
	parent := l.ctx
	if s != Producers {
		// The end of l.ctx stops the producers only.
		parent = context.WithoutCancel(l.ctx)
	}
	ctx, cancel := context.WithCancel(parent)
	pt := &part{Part: p, cancel: cancel, stopped: make(chan struct{})}
	l.parts[s] = append(l.parts[s], pt)
	if p.Run == nil {
		close(pt.stopped)
		return
	}
	go func() {
		defer close(pt.stopped)
		p.Run(ctx)
	}()
}

// Fail reports the fatal failure of a part, named by what, and stops the agent, so that
// the process exits non-zero instead of looking healthy.
func (l *Lifecycle) Fail(what string, err error) {
	l.log.Error(what+" failed; shutting down", "error", err)
	ferr := fmt.Errorf("%s: %w", what, err)
	l.fatal.CompareAndSwap(nil, &ferr) // the first one wins
	l.stop()
}

// End waits until the agent is to stop, then stops it, and returns why the process must
// exit non-zero, if it must. startErr is the error of a start that failed, for which
// there is nothing to wait for.
//
// It takes at most Budget from when the agent is to stop. Goroutines that did not stop
// in time may still be running when it returns.
func (l *Lifecycle) End(startErr error) error {
	if startErr != nil {
		// The shutdown can take a while, and the caller reports the error only after it.
		l.log.Error("the start failed; shutting down", "error", startErr)
		l.stop()
	}
	<-l.ctx.Done()
	sh := cli.NewShutdown(Budget, l.log)
	sh.Begin()
	for s := range stageCount {
		l.end(s, sh)
	}
	sh.Complete()
	if startErr != nil {
		return startErr
	}
	if ferr := l.fatal.Load(); ferr != nil {
		return *ferr
	}
	return nil
}

// end stops the parts of one stage, and returns once they have ended or its budget is
// spent.
func (l *Lifecycle) end(s Stage, sh *cli.Shutdown) {
	parts := l.parts[s]
	if len(parts) == 0 {
		return
	}
	keep := time.Duration(0) // what the stages after this one are sure to get
	switch {
	case s < Closers:
		keep = reserve
	case s == Closers:
		keep = obs.ListenerShutdownTimeout
	}
	budget := max(sh.BudgetBefore(stages[s].limit, keep), settle)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), budget-settle)
	defer cancel()

	for _, p := range parts {
		p.cancel()
	}
	ended := make(chan struct{}, len(parts))
	for _, p := range parts {
		go func() {
			l.endPart(ctx, p, budget/2)
			p.ended.Store(true)
			ended <- struct{}{}
		}()
	}
	timeout := time.NewTimer(budget)
	defer timeout.Stop()
	for range parts {
		select {
		case <-ended:
		case <-timeout.C:
			var names []string
			for _, p := range parts {
				if !p.ended.Load() {
					names = append(names, p.Name)
				}
			}
			l.log.Warn("the "+stages[s].name+" did not stop within the shutdown budget; continuing with the next step",
				"pipelines", strings.Join(names, ","), "budget", budget)
			return
		}
	}
}

// endPart waits for the part's Run, at most runBudget if there is a Final to make, and
// makes Final.
func (l *Lifecycle) endPart(ctx context.Context, p *part, runBudget time.Duration) {
	if p.Final == nil {
		<-p.stopped
		return
	}
	giveUp := time.NewTimer(runBudget)
	defer giveUp.Stop()
	select {
	case <-p.stopped:
	case <-giveUp.C:
		l.log.Warn("a pipeline did not stop in time; taking its final shutdown step beside it", "pipeline", p.Name, "budget", runBudget)
	}
	if err := p.Final(ctx); err != nil {
		l.log.Warn("a final shutdown step failed", "pipeline", p.Name, "error", err)
	}
}
