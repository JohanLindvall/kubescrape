// SPDX-License-Identifier: MIT

package spanmetrics

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func capturedLog() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

// Each dropped dimension (a built-in's name, an empty entry, a repeat) is a label
// the operator will find missing, so each gets a warning. They come from the pure
// DimensionWarnings so that -check-config reports them too.
func TestDroppedDimensionsAreWarnedAbout(t *testing.T) {
	cfg := Config{Dimensions: []string{"http.method", "span.name", "http.method", "", "le"}}
	warns := cfg.DimensionWarnings()
	if len(warns) != 4 {
		t.Fatalf("want a sentence per dropped dimension (built-in, repeat, empty, le), got %d: %q", len(warns), warns)
	}
	all := strings.Join(warns, "\n")
	for _, want := range []string{
		`traceMetrics.dimensions[1] "span.name"`,
		`traceMetrics.dimensions[2] "http.method" is ignored: it repeats an earlier entry`,
		`traceMetrics.dimensions[3] "" is ignored: it is empty`,
		`traceMetrics.dimensions[4] "le"`,
	} {
		if !strings.Contains(all, want) {
			t.Errorf("the warnings do not name %s:\n%s", want, all)
		}
	}
	// The generator must drop exactly what the warnings describe.
	g := New(cfg)
	if len(g.extra) != 1 || g.extra[0] != "http.method" {
		t.Errorf("extra dimensions = %q, want [http.method]", g.extra)
	}
}

// configWarnings already warns on every start; a Warn from New would print each
// line twice.
func TestNewLogsDroppedDimensionsOnlyAtDebug(t *testing.T) {
	log, dump := capturedLog()
	New(Config{Dimensions: []string{"span.name", ""}, Logger: log})
	out := dump()
	if strings.Contains(out, "level=WARN") {
		t.Errorf("New warned about a dropped dimension; configWarnings owns that line:\n%s", out)
	}
	if strings.Count(out, "level=DEBUG") != 2 {
		t.Errorf("want one Debug line per dropped dimension:\n%s", out)
	}
}

func TestAcceptedDimensionsAreSilent(t *testing.T) {
	log, dump := capturedLog()
	cfg := Config{Dimensions: []string{"http.method", "http.route"}, Logger: log}
	New(cfg)
	if out := dump(); out != "" {
		t.Errorf("an ordinary dimension list logged:\n%s", out)
	}
	if w := cfg.DimensionWarnings(); len(w) != 0 {
		t.Errorf("an ordinary dimension list warned: %q", w)
	}
}

// A start that got past Validate with a bad staleAfter must not apply a different
// eviction policy silently.
func TestUnparseableStaleAfterIsWarnedAbout(t *testing.T) {
	log, dump := capturedLog()
	New(Config{StaleAfter: "fifteen minutes", Logger: log})
	out := dump()
	if !strings.Contains(out, "staleAfter is invalid") {
		t.Errorf("the fallback is silent:\n%s", out)
	}
	if !strings.Contains(out, "staleAfter=15m0s") {
		t.Errorf("the warning does not say what was used instead:\n%s", out)
	}
}
