// SPDX-License-Identifier: MIT

package lifecycle_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/lifecycle"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// inOrder lists the stages as the shutdown takes them.
var inOrder = []struct {
	stage lifecycle.Stage
	name  string
}{
	{lifecycle.Producers, "producer"},
	{lifecycle.TailBuffer, "tail"},
	{lifecycle.Aggregators, "aggregator"},
	{lifecycle.LogMetrics, "log-metrics"},
	{lifecycle.SelfMetrics, "self-metrics"},
	{lifecycle.Spool, "spool"},
	{lifecycle.Closers, "closer"},
	{lifecycle.Listeners, "listener"},
}

// agent is a Lifecycle under test. A test that uses one runs in a synctest bubble.
type agent struct {
	*lifecycle.Lifecycle
	stop context.CancelFunc
	log  *testsupport.LogBuffer

	mu     sync.Mutex
	events []string
}

type ctxKey struct{}

func newAgent(t *testing.T) *agent {
	ctx, stop := context.WithCancel(context.WithValue(t.Context(), ctxKey{}, "marker"))
	a := &agent{stop: stop, log: &testsupport.LogBuffer{}}
	a.Lifecycle = lifecycle.New(ctx, stop, slog.New(slog.NewTextHandler(a.log, nil)))
	return a
}

func (a *agent) note(event string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, event)
}

// recorder is a part that takes a second to stop and a second for its final step.
func (a *agent) recorder(name string) lifecycle.Part {
	return lifecycle.Part{
		Name: name,
		Run: func(ctx context.Context) {
			<-ctx.Done()
			a.note(name + " stopping")
			time.Sleep(time.Second)
			a.note(name + " stopped")
		},
		Final: func(context.Context) error {
			time.Sleep(time.Second)
			a.note(name + " finished")
			return nil
		},
	}
}

// Each part keeps running until everything above it has finished, so that it sees what
// they produce while they stop. The order of the Add calls must not matter.
func TestStagesStopInOrder(t *testing.T) {
	failed := errors.New("the start failed")
	for _, tc := range []struct {
		name     string
		startErr error
	}{{"signal", nil}, {"failed start", failed}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := newAgent(t)
				var want []string
				for _, s := range inOrder {
					want = append(want, s.name+" stopping", s.name+" stopped", s.name+" finished")
				}
				for _, s := range slices.Backward(inOrder) {
					a.Add(s.stage, a.recorder(s.name))
				}
				if tc.startErr == nil {
					time.AfterFunc(time.Hour, a.stop)
				}
				if err := a.End(tc.startErr); !errors.Is(err, tc.startErr) {
					t.Errorf("End = %v, want %v", err, tc.startErr)
				}
				if !slices.Equal(a.events, want) {
					t.Errorf("the parts stopped in the order\n%q\nwant\n%q", a.events, want)
				}
				if out := a.log.String(); strings.Contains(out, "level=WARN") || !strings.Contains(out, "shutdown complete") {
					t.Errorf("an orderly shutdown logged:\n%s", out)
				}
			})
		})
	}
}

func TestPartsOfAStageStopTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAgent(t)
		for _, name := range []string{"a", "b", "c"} {
			a.Add(lifecycle.Aggregators, a.recorder(name))
		}
		a.stop()
		start := time.Now()
		if err := a.End(nil); err != nil {
			t.Error(err)
		}
		if took := time.Since(start); took != 2*time.Second {
			t.Errorf("three parts that need 2s each took %v", took)
		}
	})
}

// A failure of a part ends the agent, and the first one is what the process reports.
func TestFailStopsTheAgent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAgent(t)
		bind := errors.New("address already in use")
		a.Add(lifecycle.Producers, lifecycle.Part{Name: "receiver", Run: func(context.Context) {
			time.Sleep(time.Minute)
			a.Fail("receiver", bind)
		}})
		a.Add(lifecycle.Producers, lifecycle.Part{Name: "follower", Run: func(ctx context.Context) {
			<-ctx.Done()
			a.Fail("follower", errors.New("the receiver is gone"))
		}})
		a.Add(lifecycle.Aggregators, a.recorder("aggregator"))
		if err := a.End(nil); !errors.Is(err, bind) || err.Error() != "receiver: address already in use" {
			t.Errorf("End = %v, want the first failure", err)
		}
		if !slices.Contains(a.events, "aggregator finished") {
			t.Error("the shutdown sequence did not run")
		}
	})
}

// A step that fails, or uses all of its time, must not cost the next one its turn, and
// must be reported before it: the self-metrics carry the counters of failed exports.
func TestAFailedStepDoesNotStopTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAgent(t)
		a.Add(lifecycle.TailBuffer, lifecycle.Part{Name: "tail", Final: func(context.Context) error {
			return errors.New("refused")
		}})
		a.Add(lifecycle.Aggregators, lifecycle.Part{Name: "aggregator", Final: func(ctx context.Context) error {
			<-ctx.Done()
			a.note("aggregator gave up")
			return ctx.Err()
		}})
		a.Add(lifecycle.SelfMetrics, a.recorder("self-metrics"))
		a.stop()
		if err := a.End(nil); err != nil {
			t.Errorf("End = %v; a failed step is not a failed agent", err)
		}
		if want := []string{"aggregator gave up", "self-metrics stopping", "self-metrics stopped", "self-metrics finished"}; !slices.Equal(a.events, want) {
			t.Errorf("events = %q, want %q", a.events, want)
		}
		out := a.log.String()
		for _, want := range []string{"pipeline=tail error=refused", `pipeline=aggregator error="context deadline exceeded"`} {
			if !strings.Contains(out, want) {
				t.Errorf("no line has %s:\n%s", want, out)
			}
		}
	})
}

// The markers of otlpexport and transform travel as context values, and a final step
// comes after the signal has ended the context they came on.
func TestFinalStepsKeepTheContextValues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAgent(t)
		for _, s := range inOrder {
			a.Add(s.stage, lifecycle.Part{Name: s.name, Final: func(ctx context.Context) error {
				if ctx.Value(ctxKey{}) != "marker" {
					t.Errorf("%s: the final step lost the context's values", s.name)
				}
				if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
					t.Errorf("%s: the final step got deadline %t and error %v, want a live context with a deadline", s.name, ok, ctx.Err())
				}
				return nil
			}})
		}
		a.stop()
		if err := a.End(nil); err != nil {
			t.Error(err)
		}
	})
}

// A Run that does not stop must leave its own final step time to work in.
func TestAStuckRunStillGetsItsFinalStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAgent(t)
		release := make(chan struct{})
		a.Add(lifecycle.Aggregators, lifecycle.Part{
			Name: "sampler",
			Run:  func(context.Context) { <-release },
			Final: func(ctx context.Context) error {
				deadline, _ := ctx.Deadline()
				if left := time.Until(deadline); left < time.Second {
					t.Errorf("the final step has %v left", left)
				}
				a.note("final")
				return nil
			},
		})
		a.stop()
		if err := a.End(nil); err != nil {
			t.Error(err)
		}
		if !slices.Equal(a.events, []string{"final"}) {
			t.Errorf("events = %q, want the final step", a.events)
		}
		if out := a.log.String(); !strings.Contains(out, "did not stop in time") || !strings.Contains(out, "pipeline=sampler") {
			t.Errorf("the stuck part is not reported:\n%s", out)
		}
		close(release)
	})
}

// With every part stuck, each stage still gets its turn, and the whole fits the budget
// that the termination grace periods are tested against.
func TestStuckPartsDoNotExceedTheBudget(t *testing.T) {
	for _, startErr := range []error{nil, errors.New("the start failed")} {
		synctest.Test(t, func(t *testing.T) {
			a := newAgent(t)
			release := make(chan struct{})
			started := map[string]time.Duration{}
			begin := time.Now()
			for _, s := range inOrder {
				p := lifecycle.Part{Name: s.name, Run: func(context.Context) { <-release }}
				if s.stage != lifecycle.Producers {
					p.Run, p.Final = nil, func(context.Context) error {
						a.mu.Lock()
						started[s.name] = time.Since(begin)
						a.mu.Unlock()
						<-release
						return nil
					}
				}
				a.Add(s.stage, p)
			}
			a.stop()
			if err := a.End(startErr); !errors.Is(err, startErr) {
				t.Errorf("End = %v, want %v", err, startErr)
			}
			if took := time.Since(begin); took > lifecycle.Budget || took < lifecycle.Budget-time.Second {
				t.Errorf("the shutdown took %v, want all of %v and no more", took, lifecycle.Budget)
			}
			a.mu.Lock()
			defer a.mu.Unlock()
			// The signal must leave the last two stages what they were promised.
			for name, latest := range map[string]time.Duration{"closer": 46 * time.Second, "listener": 50 * time.Second} {
				if at, ok := started[name]; !ok || at > latest {
					t.Errorf("the %s stage began after %v, want at most %v", name, at, latest)
				}
			}
			out := a.log.String()
			for _, s := range inOrder {
				if s.stage != lifecycle.Producers && started[s.name] == 0 {
					t.Errorf("the final step of the %s was never made", s.name)
				}
				if !strings.Contains(out, "pipelines="+s.name) {
					t.Errorf("the stuck %s is not reported:\n%s", s.name, out)
				}
			}
			if !strings.Contains(out, "deadlineExceeded=true") {
				t.Errorf("the summary does not say that steps had no budget:\n%s", out)
			}
			close(release)
		})
	}
}
