// SPDX-License-Identifier: MIT

package transform

// The predeclared environment every script compiles against. Every addition must keep
// Starlark hermetic (no I/O, no imports, no clock):
//
// - re.match/find/findall/replace/groups: RE2 over strings, with a bounded
//   compiled-pattern cache.
// - log(msg): a THROTTLED line into the agent log. print() shares its gate.
//
// Plus the bounded shadows of the amplifying universe builtins and the operator guards
// (limits.go, rewrite.go).

import (
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
	"time"

	"go.starlark.net/starlark"
	"go.starlark.net/starlarkstruct"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/pkg/regexcost"
)

// maxCachedPatterns bounds the compiled-regex cache: a script can build patterns from
// data.
const maxCachedPatterns = 1024

// maxPatternBytes bounds ONE pattern's TEXT, since a cached pattern is retained for the
// process' life. It does not bound what the pattern compiles INTO: a counted repeat
// multiplies, so 8 KiB can be a million-instruction program. See maxPatternInsts and
// maxPatternGroups.
const maxPatternBytes = 8 << 10

// maxCachedPatternBytes bounds the pattern strings the cache retains. That holds only
// because a miss stores a COPY, never the caller's view into a larger string. The
// compiled programs are maxCachedInsts' job.
const maxCachedPatternBytes = 1 << 20

// maxPatternInsts bounds ONE pattern's compiled program, ESTIMATED from its parse tree
// before compiling. It bounds the compile, the memory retained, and every MATCH, whose
// cost is proportional to the program. 16Ki is ~8x the largest counted repeat a human
// writes (`.{0,1000}` is 2000).
const maxPatternInsts = 1 << 14

// maxPatternGroups bounds capture groups: the submatch paths copy every slot per
// matcher thread per step, so one call is roughly cubic in the group count (1,200
// groups took 2 s over 1,200 bytes).
const maxPatternGroups = 64

// maxCachedInsts bounds the compiled programs the cache retains, in estimated
// instructions: ~11 MB.
const maxCachedInsts = 1 << 18

type cachedPattern struct {
	re    *regexp.Regexp
	insts int
}

var (
	// reCache maps a pattern to its *cachedPattern. A sync.Map, because every re verb
	// on every export goroutine HITS it and a mutex would serialise them.
	reCache sync.Map
	// reMu serialises insertion and eviction and guards the tallies below, which change
	// only beside the Store/Delete they account for. A load never takes it.
	reMu         sync.Mutex
	reCacheN     int // entries
	reCacheLen   int // sum of the cached patterns' lengths
	reCacheInsts int // sum of their instruction estimates
)

func compiledPattern(pat string) (*regexp.Regexp, error) {
	if len(pat) > maxPatternBytes {
		return nil, fmt.Errorf("pattern of %d bytes is over the %d-byte limit (patterns are cached for the life of the process, so a data-derived one must not be arbitrarily large)",
			len(pat), maxPatternBytes)
	}
	if c, ok := reCache.Load(pat); ok {
		return c.(*cachedPattern).re, nil
	}
	// A MISS compiles OUTSIDE the lock, so it does not block other invocations. A
	// racing duplicate compile is only wasted work.
	tree, insts, err := parsePattern(pat)
	if err != nil {
		return nil, err
	}
	// A COPY, before anything retains it: a data-derived pattern is often a VIEW of
	// something much larger (r.body[0:16]), which the cache would pin while counting
	// only the pattern.
	re, pat, err := regexcost.Compile(strings.Clone(pat), tree)
	if err != nil {
		return nil, err
	}
	reMu.Lock()
	defer reMu.Unlock()
	if c, ok := reCache.Load(pat); ok {
		return c.(*cachedPattern).re, nil // lost the race
	}
	// Evict arbitrarily until every bound holds: scripts use literal patterns, so the
	// working set is tiny, and only cost depends on the cache.
	for reCacheN >= maxCachedPatterns || reCacheLen+len(pat) > maxCachedPatternBytes ||
		reCacheInsts+insts > maxCachedInsts {
		if !evictOnePattern() {
			break
		}
	}
	reCache.Store(pat, &cachedPattern{re: re, insts: insts})
	reCacheN++
	reCacheLen += len(pat)
	reCacheInsts += insts
	return re, nil
}

// evictOnePattern removes an arbitrary entry and its tallies. The caller holds reMu.
func evictOnePattern() bool {
	evicted := false
	reCache.Range(func(k, v any) bool {
		reCache.Delete(k)
		reCacheN--
		reCacheLen -= len(k.(string))
		reCacheInsts -= v.(*cachedPattern).insts
		evicted = true
		return false
	})
	return evicted
}

// parsePattern parses pat and refuses it when parsing would take too long, or when its
// capture groups or ESTIMATED program exceed the bounds above. It must not compile to
// count: that costs as much as the compile it guards.
func parsePattern(pat string) (*syntax.Regexp, int, error) {
	tree, err := regexcost.Parse(pat)
	if syn, ok := errors.AsType[*syntax.Error](err); ok && syn.Code == syntax.ErrLarge {
		return nil, 0, errors.New("pattern is too slow to parse: a counted repeat multiplies what it repeats, each \\p class appends a whole Unicode table, and under (?i) every character of a class range is folded on its own — use fewer repeats and \\p classes, or narrower ranges")
	}
	if err != nil {
		return nil, 0, err
	}
	if g := tree.MaxCap(); g > maxPatternGroups {
		return nil, 0, fmt.Errorf("pattern with %d capture groups is over the %d-group limit (each submatch step copies every group's slots, so the cost grows much faster than the count) — use (?:...) for groups nothing reads",
			g, maxPatternGroups)
	}
	n := regexcost.Insts(tree, maxPatternInsts)
	if n > maxPatternInsts {
		return nil, 0, fmt.Errorf("pattern compiles to more than %d instructions (a counted repeat multiplies what it repeats: x{1000} is a thousand copies of x, and a class such as \\pL counts for its table) — the program is retained in the cache and walked per subject byte, so a data-derived pattern must not be arbitrarily large",
			maxPatternInsts)
	}
	return tree, n, nil
}

// bytesPerMatch is what one re.findall match costs: the []string entry, the boxed
// starlark.String and the list's word. The text is a slice of the subject.
const bytesPerMatch = 3 * bytesPerValue

// replaceSize is an upper bound on what re.replace will build, computed BEFORE it is
// built: an empty pattern matches at every position, and the whole growth happens
// inside ONE interpreter step.
//
// With m matches covering M bytes of s and refs = the number of `$` in repl:
//
//   - the unmatched text is copied once: len(s) - M;
//   - each match writes at most repl's literal bytes: m*len(repl);
//   - each `$` starts at most one reference, which expands to a group INSIDE its own
//     match. Matches do not overlap, so one reference position expands to at most M bytes
//     over ALL matches: refs*M.
//
// If the worst case over m and M fits the ceiling nothing is scanned. Otherwise m and M
// are measured by the match loop ReplaceAllString uses. A looser bound would refuse
// ordinary redactions, and on the tailer a refused batch is rebuilt forever.
func replaceSize(re *regexp.Regexp, repl, s string, limit int64) int64 {
	n, r := int64(len(s)), int64(len(repl))
	refs := int64(strings.Count(repl, "$"))
	worst := satAdd(satMul(n, max(refs, 1)), satMul(n+1, r))
	if worst <= limit || r == 0 {
		return worst // r == 0 means no references either: the output is at most s
	}
	var m, matched int64
	re.ReplaceAllStringFunc(s, func(match string) string {
		m++
		matched += int64(len(match))
		return ""
	})
	return satAdd(satAdd(n-matched, satMul(m, r)), satMul(refs, matched))
}

// rePatternAndString unpacks the (pattern, s) arguments most re functions share, and
// checks the wall clock.
func rePatternAndString(th *starlark.Thread, name string, args starlark.Tuple, kwargs []starlark.Tuple) (*regexp.Regexp, string, error) {
	if err := budgetOf(th).overtime(); err != nil {
		return nil, "", positioned(th, err)
	}
	var pat, s string
	if err := starlark.UnpackPositionalArgs(name, args, kwargs, 2, &pat, &s); err != nil {
		return nil, "", err
	}
	re, err := compiledPattern(pat)
	if err != nil {
		return nil, "", fmt.Errorf("%s: %w", name, err)
	}
	return re, s, nil
}

func reModule() *starlarkstruct.Module {
	return &starlarkstruct.Module{
		Name: "re",
		Members: starlark.StringDict{
			// re.match(pattern, s) -> bool: does the pattern match anywhere
			// (unanchored).
			"match": starlark.NewBuiltin("re.match", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
				re, s, err := rePatternAndString(th, b.Name(), args, kwargs)
				if err != nil {
					return nil, err
				}
				return starlark.Bool(re.MatchString(s)), nil
			}),
			// re.find(pattern, s) -> str | None: the first match.
			"find": starlark.NewBuiltin("re.find", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
				re, s, err := rePatternAndString(th, b.Name(), args, kwargs)
				if err != nil {
					return nil, err
				}
				loc := re.FindStringIndex(s)
				if loc == nil {
					return starlark.None, nil
				}
				return starlark.String(s[loc[0]:loc[1]]), nil
			}),
			// re.findall(pattern, s) -> [str]: every non-overlapping match.
			"findall": starlark.NewBuiltin("re.findall", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
				re, s, err := rePatternAndString(th, b.Name(), args, kwargs)
				if err != nil {
					return nil, err
				}
				// A match list grows with the SUBJECT, so bound the count before the
				// slice exists: ask for one match more than the ceilings can pay for,
				// and refuse when it comes back full.
				bud := budgetOf(th)
				n := min(int64(maxSeqElems), bud.remaining()/bytesPerMatch)
				ms := re.FindAllString(s, int(n)+1)
				if int64(len(ms)) > n {
					return nil, positioned(th, fmt.Errorf("%s: more than %d matches in a %d-byte subject, over the %d-element limit for one value or what is left of the invocation's %d-byte budget — match less per call",
						b.Name(), n, len(s), int64(maxSeqElems), int64(maxAllocBytes)))
				}
				if err := bud.spend(satMul(int64(len(ms)), bytesPerMatch)); err != nil {
					return nil, positioned(th, err)
				}
				out := make([]starlark.Value, len(ms))
				for i, m := range ms {
					out[i] = starlark.String(m)
				}
				return starlark.NewList(out), nil
			}),
			// re.groups(pattern, s) -> [str] | None: the first match's whole text ([0])
			// and capture groups; an unmatched optional group is "".
			"groups": starlark.NewBuiltin("re.groups", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
				re, s, err := rePatternAndString(th, b.Name(), args, kwargs)
				if err != nil {
					return nil, err
				}
				m := re.FindStringSubmatch(s)
				if m == nil {
					return starlark.None, nil
				}
				out := make([]starlark.Value, len(m))
				for i, g := range m {
					out[i] = starlark.String(g)
				}
				return starlark.NewList(out), nil
			}),
			// re.replace(pattern, repl, s) -> str: every match replaced; repl uses Go's
			// $1/${name} group references.
			"replace": starlark.NewBuiltin("re.replace", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
				if err := budgetOf(th).overtime(); err != nil {
					return nil, positioned(th, err)
				}
				var pat, repl, s string
				if err := starlark.UnpackPositionalArgs(b.Name(), args, kwargs, 3, &pat, &repl, &s); err != nil {
					return nil, err
				}
				re, err := compiledPattern(pat)
				if err != nil {
					return nil, fmt.Errorf("%s: %w", b.Name(), err)
				}
				// A subject without a match comes back uncharged: nothing is built, and
				// charging it would make a redaction list over a large batch exceed the
				// budget even when nothing matches.
				if re.FindStringIndex(s) == nil {
					return starlark.String(s), nil
				}
				bud := budgetOf(th)
				if sz := replaceSize(re, repl, s, bud.valueCeiling(0)); sz > maxStringBytes {
					return nil, positioned(th, fmt.Errorf("%s: replacing in a %d-byte subject could build up to %d bytes, over the %d-byte limit for one value — replace less per call",
						b.Name(), len(s), sz, int64(maxStringBytes)))
				} else if err := bud.project(sz); err != nil {
					return nil, positioned(th, err)
				}
				out := re.ReplaceAllString(s, repl)
				if err := bud.spend(int64(len(out))); err != nil {
					return nil, positioned(th, err)
				}
				return starlark.String(out), nil
			}),
		},
	}
}

// scriptLogGates throttle a script's output to one line per second per signal: the
// agent's own log is itself collected, so a flood is also input. A fixed struct,
// because a map lookup would allocate on every suppressed call.
var scriptLogGates struct {
	logs, metrics, traces, ingest, targets, sample, parse logdedupe.Throttle
	// other is for a signal this list does not name.
	other logdedupe.Throttle
}

func scriptLogGate(signal string) *logdedupe.Throttle {
	switch signal {
	case "logs":
		return &scriptLogGates.logs
	case "metrics":
		return &scriptLogGates.metrics
	case "traces":
		return &scriptLogGates.traces
	case "ingest":
		return &scriptLogGates.ingest
	case "targets":
		return &scriptLogGates.targets
	case "sample":
		return &scriptLogGates.sample
	case "parse":
		return &scriptLogGates.parse
	}
	return &scriptLogGates.other
}

// scriptLog is the backstop for Thread.Print; without it starlark-go writes to stderr,
// unthrottled. The attribute is `output` and NOT `msg`, slog's own key for the record's
// message, which a script must not be able to set.
func scriptLog(signal, msg string) {
	if scriptLogAllowed(signal) {
		writeScriptLog(signal, msg)
	}
}

// writeScriptLog writes one already-admitted line. The builtins below take the gate
// BEFORE they render, so they must not pass through scriptLog's gate again. The line is
// clipped, because the throttle bounds how OFTEN a script writes, not how MUCH.
func writeScriptLog(signal, msg string) {
	slog.Info("transform script log", "signal", signal, "output", scriptText(msg))
}

// maxScriptLogBytes bounds any script-authored text this package writes into the
// agent's own log.
const maxScriptLogBytes = 4 << 10

// scriptText clips script-authored text for the agent's log.
func scriptText(s string) string { return clip.Ellipsis(s, maxScriptLogBytes) }

// scriptError is a script failure whose TEXT is clipped while errors.As still finds the
// *starlark.EvalError. The text reaches the agent's logs and an ingest sender's gRPC
// status, and `fail(r.body)` puts the body in it.
type scriptError struct{ err error }

func (e scriptError) Error() string { return scriptText(e.err.Error()) }
func (e scriptError) Unwrap() error { return e.err }

func scriptLogAllowed(signal string) bool {
	return scriptLogGate(signal).Allow(time.Second)
}

// logBuiltin returns the per-signal log(msg) function. The gate is taken BEFORE the
// value is rendered, so a suppressed call does not pay for the render.
func logBuiltin(signal string) *starlark.Builtin {
	return starlark.NewBuiltin("log", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		bud := budgetOf(th)
		if err := bud.overtime(); err != nil {
			return nil, positioned(th, err)
		}
		var msg starlark.Value
		if err := starlark.UnpackPositionalArgs(b.Name(), args, kwargs, 1, &msg); err != nil {
			return nil, err
		}
		if !scriptLogAllowed(signal) {
			return starlark.None, nil
		}
		s, ok := starlark.AsString(msg)
		if !ok {
			sz, deep := renderSize(msg, bud.valueCeiling(0))
			if err := bud.checkRender(sz, deep, 0); err != nil {
				return nil, positioned(th, fmt.Errorf("%s: %w", b.Name(), err))
			}
			s = msg.String()
		}
		writeScriptLog(signal, s)
		return starlark.None, nil
	})
}

// joinedRenderSize projects the message print() and fail() build: prefix, then every
// argument separated by sep. A string (and, for print, bytes) is written as it is. It
// stops once it passes limit.
func joinedRenderSize(prefix string, args starlark.Tuple, sep string, rawBytes bool, limit int64) (int64, bool) {
	total := int64(len(prefix))
	for i := 0; i < len(args) && total <= limit; i++ {
		if i > 0 {
			total = satAdd(total, int64(len(sep)))
		}
		if s, ok := starlark.AsString(args[i]); ok {
			total = satAdd(total, int64(len(s)))
			continue
		}
		if bs, ok := args[i].(starlark.Bytes); ok && rawBytes {
			total = satAdd(total, int64(len(bs)))
			continue
		}
		sz, deep := renderSize(args[i], max(0, limit-total))
		if deep {
			return total, true
		}
		total = satAdd(total, sz)
	}
	return total, false
}

// printBuiltin shadows the universe print(*args, sep=" "), which renders every argument
// BEFORE it calls Thread.Print, so before the throttle, and without a projection.
func printBuiltin(signal string) *starlark.Builtin {
	return starlark.NewBuiltin("print", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		bud := budgetOf(th)
		if err := bud.overtime(); err != nil {
			return nil, positioned(th, err)
		}
		sep := " "
		if err := starlark.UnpackArgs(b.Name(), nil, kwargs, "sep?", &sep); err != nil {
			return nil, err
		}
		if !scriptLogAllowed(signal) {
			return starlark.None, nil
		}
		sz, deep := joinedRenderSize("", args, sep, true, bud.valueCeiling(0))
		if err := bud.checkRender(sz, deep, 0); err != nil {
			return nil, positioned(th, fmt.Errorf("%s: %w", b.Name(), err))
		}
		// Build only what the line can carry: one byte past the clip, so that the clip
		// marks the cut.
		const carry = maxScriptLogBytes + 1
		var buf strings.Builder
		buf.Grow(int(min(sz, carry)))
		for i, v := range args {
			if i > 0 {
				buf.WriteString(sep[:min(len(sep), max(0, carry-buf.Len()))])
			}
			room := carry - buf.Len()
			if room <= 0 {
				break
			}
			s, ok := starlark.AsString(v)
			if !ok {
				if bs, isBytes := v.(starlark.Bytes); isBytes {
					s = string(bs)
				} else {
					s = v.String()
				}
			}
			buf.WriteString(s[:min(len(s), room)])
		}
		writeScriptLog(signal, buf.String())
		return starlark.None, nil
	})
}

// failBuiltin shadows the universe fail(*args, sep=" "), which renders its arguments
// with no projection. The universe builtin still builds the message.
func failBuiltin() *starlark.Builtin {
	inner := starlark.Universe["fail"].(*starlark.Builtin)
	return starlark.NewBuiltin("fail", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		bud := budgetOf(th)
		if err := bud.overtime(); err != nil {
			return nil, positioned(th, err)
		}
		sep := " "
		if err := starlark.UnpackArgs(b.Name(), nil, kwargs, "sep?", &sep); err != nil {
			return nil, err
		}
		sz, deep := joinedRenderSize("fail: ", args, sep, false, bud.valueCeiling(0))
		if err := bud.checkRender(sz, deep, 0); err != nil {
			return nil, positioned(th, fmt.Errorf("%s: %w", b.Name(), err))
		}
		return inner.CallInternal(th, args, kwargs)
	})
}

// predeclared is the environment a signal's script compiles against.
func predeclared(signal string) starlark.StringDict {
	d := starlark.StringDict{
		"re":    reModule(),
		"log":   logBuiltin(signal),
		"print": printBuiltin(signal),
		"fail":  failBuiltin(),
		// The operator rewrite's targets. checkReservedNames keeps a script from
		// binding them.
		mulGuard:  mulBuiltin(),
		addGuard:  addBuiltin(),
		iaddGuard: iaddBuiltin(),

		sliceGuard: sliceBuiltin(sliceGuard, false),
		stepGuard:  sliceBuiltin(stepGuard, true),

		"range": boundedRange(),
		"int":   boundedInt(),
	}
	for _, name := range materialisers {
		d[name] = boundedMaterialiser(name)
	}
	return d
}
