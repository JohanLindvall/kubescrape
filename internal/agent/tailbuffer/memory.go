// SPDX-License-Identifier: MIT

package tailbuffer

// Sizing maxSpans against the memory that actually exists.
//
// Buffered spans are acked but not durable, and the likeliest hard kill is the OOM this
// buffer itself causes, so raising maxSpans to avoid early decisions raises the odds of
// losing EVERYTHING buffered. Early decisions degrade gracefully; the OOM is the
// failure. The rule:
//
//	maxSpans x 1 KiB must fit in a QUARTER of this container's memory limit.
//
// A quarter, because the process also runs the service-graph store, the span-metrics
// series and the export buffers, and the per-span figure varies by a factor of three.
//
// A default that does not fit is lowered, with a warning. An EXPLICIT setting is never
// changed: it warns above the budget and is REFUSED only when the spans alone would
// need the whole limit.
//
// The lowering has a floor, maxSpansPerTrace, because a trace that cannot be buffered
// whole could never be decided normally. The floor can push the derived ceiling back
// over the budget, so it is judged by the same two guards, naming maxSpansPerTrace as
// the binding field.

import (
	"bufio"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/cli"
)

// spanCostBytes is the memory one buffered span is budgeted at: a measured mid-point,
// not a bound.
const spanCostBytes = 1024

// bufferBudgetShare is the fraction of the memory limit the span buffer may plan to
// occupy.
const bufferBudgetShare = 0.25

// memLimit reports the workload's memory ceiling and where it was read. A var so tests
// can supply one.
var memLimit = detectMemoryLimit

// Vars so a test can drive the fallback order without a cgroup.
var (
	cgroupLimit = cli.CgroupMemoryLimit
	memInfo     = "/proc/meminfo"
)

// detectMemoryLimit reads the container's memory limit, falling back to the machine's
// RAM when the workload is not capped. The source is named in every message.
//
// The cgroup half must be internal/cli's reader, so that this limit and the Go
// runtime's are the same number. Reading only the mount root would miss the limit under
// cgroupns=host and size the buffer against the node.
//
// Returns 0 when neither can be read; nothing is then derived or refused.
func detectMemoryLimit() (int64, string) {
	if v, path, ok := cgroupLimit(); ok {
		return v, "cgroup " + path
	}
	if v, ok := readMemTotal(memInfo); ok {
		return v, "host MemTotal (this workload has no memory limit)"
	}
	return 0, ""
}

// readMemTotal reads MemTotal out of /proc/meminfo, in bytes.
func readMemTotal(path string) (int64, bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		rest, ok := strings.CutPrefix(line, "MemTotal:")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return 0, false
		}
		kb, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || kb <= 0 {
			return 0, false
		}
		return kb * 1024, true
	}
	return 0, false
}

// applyMemoryBudget checks the span ceiling against limit, lowers it where it is a
// DEFAULT, and reports the sizing. explicit says the operator set maxSpans.
func applyMemoryBudget(s *settings, explicit bool, limit int64, source string, log *slog.Logger) error {
	est := int64(s.maxSpans) * spanCostBytes
	if limit <= 0 {
		log.Info("tail-sampling buffer sized without a known memory ceiling",
			"maxSpans", s.maxSpans, "estimatedBytes", est, "bytesPerSpan", spanCostBytes,
			"note", "could not read a cgroup memory limit or MemTotal; keep maxSpans x 1 KiB under a quarter of this pod's memory limit")
		return nil
	}
	affordable := int64(float64(limit)*bufferBudgetShare) / spanCostBytes
	// binding names the field an operator has to change when the ceiling does not fit.
	binding := "tailSampling.maxSpans"
	// The DERIVATION first, then the guards on its result: the floor can raise a
	// derived ceiling back over the budget.
	if !explicit && affordable < int64(s.maxSpans) {
		n := int(affordable)
		msg := "lowering the tail-sampling maxSpans default to fit this workload's memory limit"
		if n < s.maxSpansPerTrace {
			// A single trace must still fit whole, so the floor wins, and the message
			// says that it does not fit.
			n = s.maxSpansPerTrace
			msg = "lowering the tail-sampling maxSpans default as far as maxSpansPerTrace allows, which is still above what this workload's memory limit affords"
			binding = "tailSampling.maxSpansPerTrace"
		}
		log.Warn(msg,
			"maxSpans", n, "default", s.maxSpans, "affordableMaxSpans", affordable,
			"limitBytes", limit, "limitSource", source,
			"bytesPerSpan", spanCostBytes, "budgetShare", bufferBudgetShare,
			"note", "set tailSampling.maxSpans explicitly to override, raise the memory limit, or add shards (the ring divides the span rate)")
		s.maxSpans = n
		est = int64(n) * spanCostBytes
	}
	switch {
	case est >= limit:
		// The spans alone need the whole limit, so an OOM kill comes before the bound.
		return fmt.Errorf("%s %d needs about %d bytes of spans (at ~%d B each), which is at or above this workload's memory limit of %d bytes (%s): it would be OOM-killed before the bound ever bound, losing every buffered span. Lower %s to at most %d, raise the memory limit, or add shards",
			binding, s.maxSpans, est, spanCostBytes, limit, source, binding, affordable)
	case int64(s.maxSpans) > affordable:
		log.Warn("tailSampling.maxSpans is above this workload's memory budget; a hard kill here is an OOM and loses every buffered span",
			"maxSpans", s.maxSpans, "estimatedBytes", est, "affordableMaxSpans", affordable, "binding", binding,
			"limitBytes", limit, "limitSource", source, "bytesPerSpan", spanCostBytes, "budgetShare", bufferBudgetShare)
	default:
		log.Info("tail-sampling buffer sized",
			"maxSpans", s.maxSpans, "estimatedBytes", est, "affordableMaxSpans", affordable,
			"limitBytes", limit, "limitSource", source, "bytesPerSpan", spanCostBytes)
	}
	return nil
}
