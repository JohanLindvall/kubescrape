// SPDX-License-Identifier: MIT

package chartcheck

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/docscheck"
	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// durationValues is every chart value rendered into a flag.Duration. helm renders
// a value verbatim, so one the flag cannot parse is a CrashLoopBackOff after the
// rollout has started. TestDurationValuesAreSchemaGuarded derives the same set and
// fails if this table misses one.
var durationValues = []struct {
	path    string // dotted path into values.yaml
	flag    string // the flag it renders into
	zeroNum bool   // values.yaml documents "0 disables", so the bare NUMBER 0 is legal
	empty   bool   // the flag is `with`-guarded, so "" renders nothing at all
}{
	{path: "service.selfMetricsInterval", flag: "self-metrics-interval", zeroNum: true},
	{path: "service.waitTimeout", flag: "wait-timeout"},
	{path: "service.cacheTTL", flag: "cache-ttl"},
	{path: "service.otlp.timeout", flag: "otlp-timeout"},
	{path: "agent.selfMetricsInterval", flag: "self-metrics-interval", zeroNum: true},
	{path: "agent.otlp.timeout", flag: "otlp-timeout"},
	{path: "agent.otlp.retryBackoff", flag: "otlp-retry-backoff"},
	{path: "agent.logsIdleClose", flag: "logs-idle-close", zeroNum: true},
	{path: "agent.logsMetrics.interval", flag: "logs-metrics-interval", empty: true},
	{path: "agent.logsPollInterval", flag: "logs-poll-interval"},
	{path: "agent.scrapeInterval", flag: "scrape-interval"},
	{path: "agent.journald.flushInterval", flag: "journald-flush-interval"},
	{path: "agent.cgroupStats.interval", flag: "cgroup-stats-interval"},
	{path: "agent.cgroupStats.discoverInterval", flag: "cgroup-stats-discover-interval"},
	{path: "events.flushInterval", flag: "events-flush-interval"},
	{path: "events.positionInterval", flag: "events-position-interval"},
	{path: "serviceGraph.spanMetricsInterval", flag: "ingest-span-metrics-interval"},
}

// durationRefs are the schema definitions that hold the Go-duration grammar, the
// only place it may be written.
var durationRefs = map[string]bool{
	"#/definitions/duration":        true,
	"#/definitions/durationOrEmpty": true,
	"#/definitions/durationOrZero":  true,
}

var featureFlags = []string{
	"--set", "agent.journald.enabled=true",
	"--set", "agent.cgroupStats.enabled=true",
	"--set", "events.enabled=true",
	"--set", "serviceGraph.enabled=true",
	"--set", "serviceGraph.spanMetrics=true",
	// Not a feature: the trace tier does not render without a token secret.
	"--set", "serviceGraph.tokenSecret.name=kubescrape-service-graph",
}

// renderFeatures renders with every workload enabled whose duration and byte-size
// flags sit behind an `if`.
func renderFeatures(helm string, args ...string) ([]byte, error) {
	return helmTemplate(helm, "monitoring", slices.Concat(args, featureFlags)...)
}

// The set of duration values is derived from the templates and the generated flag
// docs, so a new one cannot miss the schema's duration grammar or the table above.
// It needs no helm.
func TestDurationValuesAreSchemaGuarded(t *testing.T) {
	durFlags := durationFlagsFromDocs(t)
	rendered := chartValuePaths(t)

	// A flag whose documented default is a Go duration is a flag.Duration.
	derived := map[string]string{} // value path -> flag
	for flag, paths := range rendered {
		if !durFlags[flag] {
			continue
		}
		for _, p := range paths {
			if after, ok := strings.CutPrefix(p, unresolved); ok {
				t.Errorf("-%s takes a duration from an expression this scan cannot read (%s); teach chartValuePaths about it rather than leaving the value unguarded", flag, after)
				continue
			}
			derived[p] = flag
		}
	}
	if len(derived) == 0 {
		t.Fatal("derived no duration values at all; the template scan or the docs/FLAGS.md parse is broken, not the chart")
	}

	table := map[string]string{}
	for _, v := range durationValues {
		table[v.path] = v.flag
	}
	for path, flag := range derived {
		if got, ok := table[path]; !ok {
			t.Errorf("%s renders into -%s, a flag.Duration, but is missing from durationValues — add it there and give it a duration $ref in values.schema.json", path, flag)
		} else if got != flag {
			t.Errorf("durationValues says %s renders -%s; the templates render -%s", path, got, flag)
		}
	}
	for path, flag := range table {
		if _, ok := derived[path]; !ok {
			t.Errorf("durationValues lists %s (-%s) but no template renders it into a duration flag; drop the row, or docs/FLAGS.md is stale (regenerate with go test ./cmd/... -update-flags-doc)", path, flag)
		}
	}

	schema := readSchema(t)
	for path := range derived {
		node := schemaNode(t, schema, path)
		if node == nil {
			continue
		}
		ref, _ := node["$ref"].(string)
		if !durationRefs[ref] {
			t.Errorf("values.schema.json %s: $ref is %q, want one of the duration definitions — a bare type/pattern here is a copy that the next fix will miss", path, ref)
		}
	}

	// The grammar stays in one place.
	forEachSchemaProperty(schema, func(path string, node map[string]any) {
		if pat, _ := node["pattern"].(string); strings.Contains(pat, "ns|us") {
			t.Errorf("values.schema.json %s inlines the duration grammar; $ref #/definitions/duration instead", path)
		}
	})
	for _, name := range []string{"duration", "durationOrEmpty", "durationOrZero"} {
		defs, _ := schema["definitions"].(map[string]any)
		if _, ok := defs[name]; !ok {
			t.Errorf("values.schema.json has no #/definitions/%s", name)
		}
	}
}

// Every duration value must be refused by name at template time if the flag cannot
// parse it, however it is set: helm keeps a token it cannot read as an int64 as a
// string, so a numeric bound alone does not see `--set x=0.5` or `x=abc`.
func TestDurationValuesRejectWhatTheFlagCannotParse(t *testing.T) {
	helm := helmBin(t)

	// Distinct durations, because two paths share -otlp-timeout and one of them could
	// render nothing unnoticed.
	var args []string
	set := map[string]string{}
	for i, v := range durationValues {
		set[v.path] = fmt.Sprintf("%dh30m", i+1)
		args = append(args, "--set-string", v.path+"="+set[v.path])
	}
	out, err := renderFeatures(helm, args...)
	if err != nil {
		t.Fatalf("plain durations were refused: %v\n%s", err, out)
	}
	for _, v := range durationValues {
		if want := "- -" + v.flag + "=" + set[v.path] + "\n"; !bytes.Contains(out, []byte(want)) {
			t.Errorf("%s=%s rendered no %q", v.path, set[v.path], strings.TrimSpace(want))
		}
	}

	// The pattern must accept every form the flag does.
	for _, ok := range []string{"500ms", "1.5h", "1h30m", "90s", "0s", "0", "1500us"} {
		var a []string
		for _, v := range durationValues {
			a = append(a, "--set-string", v.path+"="+ok)
		}
		if out, err := renderFeatures(helm, a...); err != nil {
			t.Errorf("--set-string <every duration>=%s was refused; it is a valid Go duration: %s", ok, out)
		}
	}

	// A negative parses, but for these values it would silently mean off or immediate.
	for _, bad := range []struct{ setFlag, value string }{
		{"--set-string", "abc"}, // not a duration at all
		{"--set-string", "60"},  // unitless: the shape an operator reaches for first
		{"--set-string", "0.5"},
		{"--set-string", "-1m"}, // parses, but silently means off or immediate
		{"--set-string", "1d"},  // Go has no day unit
		{"--set-string", "5 s"}, // a space is not a separator
		{"--set", "60"},         // the number branch
		{"--set", "9223372036"}, // a plain count of seconds is not a duration
		{"--set", "0.5"},        // strvals cannot read the last three as int64, so they
		{"--set", "abc"},        // arrive as strings and the numeric bound
		{"--set", "1e1"},        // never sees them
	} {
		var a []string
		var paths []string
		for _, v := range durationValues {
			a = append(a, bad.setFlag, v.path+"="+bad.value)
			paths = append(paths, v.path)
		}
		out, err := renderFeatures(helm, a...)
		if err == nil {
			t.Errorf("%s <every duration>=%q rendered fine; the binary's duration parse would reject it at startup:\n%s", bad.setFlag, bad.value, out)
			continue
		}
		for _, p := range paths {
			if !bytes.Contains(out, []byte(jsonPointer(p))) {
				t.Errorf("%s %s=%q was not refused (the error names every OTHER path): %s", bad.setFlag, p, bad.value, out)
			}
		}
	}

	// An empty value renders `-flag=`, which is invalid unless the template guards the
	// flag using `with`.
	var emptyArgs, emptyPaths []string
	for _, v := range durationValues {
		if v.empty {
			continue
		}
		emptyArgs = append(emptyArgs, "--set-string", v.path+"=")
		emptyPaths = append(emptyPaths, v.path)
	}
	out, err = renderFeatures(helm, emptyArgs...)
	if err == nil {
		t.Errorf("an empty value rendered fine for every path; `-flag=` is `invalid duration \"\"`:\n%s", out)
	} else {
		for _, p := range emptyPaths {
			if !bytes.Contains(out, []byte(jsonPointer(p))) {
				t.Errorf("an empty %s was not refused: %s", p, out)
			}
		}
	}
	for _, v := range durationValues {
		if !v.empty {
			continue
		}
		out, err := renderFeatures(helm, "--set-string", v.path+"=")
		if err != nil {
			t.Errorf("%s is `with`-guarded, so \"\" must stay legal: %v\n%s", v.path, err, out)
		} else if bytes.Contains(out, []byte("- -"+v.flag+"=")) {
			t.Errorf("%s=\"\" rendered a -%s flag anyway", v.path, v.flag)
		}
	}
}

// values.yaml documents "0 disables", and YAML reads a bare 0 as a number. Both
// forms must be legal and render the same pods, but any other bare number has no
// unit and must be refused.
func TestDocumentedZeroRendersTheSameFlagEitherWay(t *testing.T) {
	helm := helmBin(t)
	for _, v := range durationValues {
		t.Run(v.path, func(t *testing.T) {
			if !v.zeroNum {
				// Not documented as zeroable, so the schema refuses it.
				out, err := renderFeatures(helm, "--set", v.path+"=0")
				if err == nil {
					t.Errorf("--set %s=0 rendered fine, but the schema types it as a duration string; either the row needs zeroNum or the schema drifted:\n%s", v.path, out)
				}
				return
			}
			num, err := renderFeatures(helm, "--set", v.path+"=0")
			if err != nil {
				t.Fatalf("--set %s=0 was refused, and values.yaml documents 0: %v\n%s", v.path, err, num)
			}
			str, err := renderFeatures(helm, "--set-string", v.path+"=0")
			if err != nil {
				t.Fatalf("--set-string %s=0 was refused: %v\n%s", v.path, err, str)
			}
			if !bytes.Equal(num, str) {
				t.Errorf("--set %s=0 and --set-string %s=0 render differently:\n%s",
					v.path, v.path, unifiedDiff(t, str, num))
			}
			if !bytes.Contains(num, []byte("- -"+v.flag+"=0\n")) {
				t.Errorf("--set %s=0 rendered no -%s=0 flag", v.path, v.flag)
			}
			if out, err := renderFeatures(helm, "--set", v.path+"=30"); err == nil {
				t.Errorf("--set %s=30 rendered fine; -%s=30 is `invalid duration`:\n%s", v.path, v.flag, out)
			}
		})
	}
}

// byteSizeStringValues are the byte sizes not typed integer, with the pattern that
// guards them. -logs-metrics-max-bytes also has a guard in its template helper
// (TestLogsMetricsMaxBytesRejectsHumanSizes).
var byteSizeStringValues = map[string]string{
	"agent.logsMetrics.maxBytes": "^[0-9]*$",
}

// Integer typing is what makes helm refuse "1GiB". As a string it would reach the
// template, where int64 parses it to 0, which several of these flags read as "no
// bound". A byte size is recognised by the flag's -bytes suffix.
func TestByteSizeValuesAreIntegerTyped(t *testing.T) {
	schema := readSchema(t)
	for _, path := range byteSizeValuePaths(t) {
		node := schemaNode(t, schema, path)
		if node == nil {
			continue
		}
		if pat, ok := byteSizeStringValues[path]; ok {
			if node["type"] != "string" || node["pattern"] != pat {
				t.Errorf("values.schema.json %s: the documented string exception must stay type string + pattern %s, got type %v pattern %v", path, pat, node["type"], node["pattern"])
			}
			continue
		}
		if node["type"] != "integer" {
			t.Errorf("values.schema.json %s: type is %v, want integer — a byte size typed string lets \"3MiB\" through to int64, which renders 0", path, node["type"])
		}
	}
}

// A human-format size must be refused by name. A plain integer must render as
// digits: from a values file every number is a float64, so without the int64 cast
// 2147483648 renders as 2.147483648e+09.
func TestByteSizeValuesRejectHumanFormats(t *testing.T) {
	helm := helmBin(t)
	paths := byteSizeValuePaths(t)
	for _, bad := range []string{"1GiB", "40Mi", "3MB"} {
		for _, setFlag := range []string{"--set", "--set-string"} {
			var a []string
			for _, p := range paths {
				a = append(a, setFlag, p+"="+bad)
			}
			out, err := renderFeatures(helm, a...)
			if err == nil {
				t.Errorf("%s <every byte size>=%s rendered fine; helm's int64 turns it into 0:\n%s", setFlag, bad, out)
				continue
			}
			for _, p := range paths {
				if !bytes.Contains(out, []byte(jsonPointer(p))) {
					t.Errorf("%s %s=%s was not refused: %s", setFlag, p, bad, out)
				}
			}
		}
	}

	// A values file is the float64 route into the templates.
	file := filepath.Join(t.TempDir(), "bytes.yaml")
	values := "agent:\n  bufferDir: /var/lib/kubescrape-agent/buffer\n  bufferMaxBytes: 2147483648\n" +
		"  logsFingerprintBytes: 1048576\n  logsMetrics:\n    maxBytes: \"3145728\"\n" +
		"  otlp:\n    maxSendBytes: 4194304\n  ingest:\n    enabled: true\n    grpcMaxRecvBytes: 41943040\n" +
		"  journald:\n    maxBatchBytes: 2097152\n"
	if err := os.WriteFile(file, []byte(values), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := renderFeatures(helm, "-f", file)
	if err != nil {
		t.Fatalf("byte sizes from a values file were refused: %v\n%s", err, out)
	}
	for _, want := range []string{
		"- -buffer-max-bytes=2147483648\n",
		"- -logs-fingerprint-bytes=1048576\n",
		"- -logs-metrics-max-bytes=3145728\n",
		"- -otlp-max-send-bytes=4194304\n",
		"- -ingest-grpc-max-recv-bytes=41943040\n",
		"- -journald-max-batch-bytes=2097152\n",
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("no %q in the render; a bare number would be 2.147483648e+09 here", strings.TrimSpace(want))
		}
	}
	// Every byte flag must be set in that file.
	for _, p := range paths {
		if !strings.Contains(values, lastKey(p)+":") {
			t.Errorf("%s is a byte size the values-file check above does not set; add it", p)
		}
	}
}

// byteSizeValuePaths derives the values that feed a `-*-bytes` flag from the
// templates.
func byteSizeValuePaths(t *testing.T) []string {
	t.Helper()
	var out []string
	for flag, paths := range chartValuePaths(t) {
		if !strings.HasSuffix(flag, "-bytes") {
			continue
		}
		for _, p := range paths {
			if after, ok := strings.CutPrefix(p, unresolved); ok {
				t.Errorf("-%s takes a byte size from an expression this scan cannot read (%s); teach chartValuePaths about it rather than leaving the value unguarded", flag, after)
				continue
			}
			if !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
	}
	if len(out) == 0 {
		t.Fatal("derived no byte-size values at all; the template scan is broken, not the chart")
	}
	sort.Strings(out)
	return out
}

func lastKey(path string) string {
	i := strings.LastIndex(path, ".")
	return path[i+1:]
}

// jsonPointer renders a dotted values path the way helm's schema errors name it.
func jsonPointer(path string) string {
	return "/" + strings.ReplaceAll(path, ".", "/")
}

// durationFlagsFromDocs returns the flags whose default in the generated
// docs/FLAGS.md is a Go duration. Duration.String always ends in a unit ("0s"),
// which tells it from an int flag that defaults to 0.
func durationFlagsFromDocs(t *testing.T) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(flagsDocPath)
	if err != nil {
		t.Fatalf("reading the generated flag docs: %v", err)
	}
	out := map[string]bool{}
	for _, row := range docscheck.ParseFlagTable(string(b)) {
		def := row.Default
		if def == "" {
			continue
		}
		if c := def[len(def)-1]; c < 'a' || c > 'z' {
			continue
		}
		if _, err := time.ParseDuration(def); err != nil {
			continue
		}
		out[row.Name] = true
	}
	if len(out) == 0 {
		t.Fatal("docs/FLAGS.md yielded no duration flags; the table format changed and this parse needs updating")
	}
	return out
}

var flagsDocPath = filepath.Join("..", "..", "docs", "FLAGS.md")

// flagDefaultFromDocs returns a flag's default from the generated docs/FLAGS.md,
// so a default changed in main.go reaches the guards here. It fails if the two
// binaries document different defaults.
func flagDefaultFromDocs(t *testing.T, flag string) string {
	t.Helper()
	b, err := os.ReadFile(flagsDocPath)
	if err != nil {
		t.Fatalf("reading the generated flag docs: %v", err)
	}
	def, found := "", false
	for _, row := range docscheck.ParseFlagTable(string(b)) {
		if row.Name != flag {
			continue
		}
		if found && row.Default != def {
			t.Fatalf("docs/FLAGS.md documents -%s twice with different defaults (%q and %q)", flag, def, row.Default)
		}
		def, found = row.Default, true
	}
	if !found {
		t.Fatalf("docs/FLAGS.md has no row for -%s; the flag was renamed or removed, or the table format changed", flag)
	}
	if def == "" {
		t.Fatalf("docs/FLAGS.md documents -%s with no default", flag)
	}
	return def
}

// unresolved prefixes a value the scan could not trace to a values key; the guards
// fail on it.
const unresolved = "?"

var (
	tplAction       = regexp.MustCompile(`\{\{-?\s*(.*?)\s*-?\}\}`)
	tplAssign       = regexp.MustCompile(`^\$(\w+)\s*:=\s*(\S+)$`)
	tplCommentStart = regexp.MustCompile(`\{\{-?\s*/\*`)
	tplCommentEnd   = regexp.MustCompile(`\*/\s*-?\}\}`)
)

// chartValuePaths maps each flag the templates render to the values paths feeding
// it. It follows `.Values.a.b`, a `$x := .Values.a` alias, and `.` inside a
// `with`. A value built around an action, such as `{{ .Values.a }}s`, is recorded
// as unresolved and not skipped, so a guard cannot pass on what it did not read.
func chartValuePaths(t *testing.T) map[string][]string {
	t.Helper()
	return chartValuePathsIn(t, filepath.Join(chartDir, "templates"))
}

// chartValuePathsIn takes the directory, so a test can feed it shapes the chart
// does not contain.
func chartValuePathsIn(t *testing.T, dir string) map[string][]string {
	t.Helper()
	files, err := manifestcheck.ManifestFiles(dir)
	if err != nil || len(files) == 0 {
		t.Fatalf("no chart templates found (err=%v)", err)
	}
	// Args that come from a _helpers.tpl define are read where they are included.
	helpers, err := manifestcheck.Helpers(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		lines, err := manifestcheck.ExpandIncludes(f, string(b), helpers)
		if err != nil {
			t.Fatal(err)
		}
		aliases := map[string]string{}
		var withStack []string // "" for if/range, the resolved path for with
		inComment := false
		for _, ln := range lines {
			line := ln.Text
			if inComment {
				if tplCommentEnd.MatchString(line) {
					inComment = false
				}
				continue
			}
			// Template comments only: a YAML `#` line can contain "/*", as in
			// "prometheus.io/*".
			if tplCommentStart.MatchString(line) && !tplCommentEnd.MatchString(line) {
				inComment = true
				continue
			}
			if flag, expr, commented, ok := manifestcheck.ArgEntry(line); ok && !commented {
				unreadable := func() {
					path := unresolved + ln.Where
					if !slices.Contains(out[flag], path) {
						out[flag] = append(out[flag], path)
					}
				}
				if inner := tplAction.FindStringSubmatch(expr); inner != nil && inner[0] != expr {
					// Built from an action, so it is not a path this scan can name.
					unreadable()
				} else if inner != nil {
					// The value is the action's last argument: `int64 $.Values.a.b`, or the `.` of
					// the enclosing `with`.
					fields := strings.Fields(inner[1])
					last := strings.TrimRight(fields[len(fields)-1], ")")
					path, ok := "", false
					if last == "." {
						for _, w := range slices.Backward(withStack) {
							if w != "" {
								path, ok = w, true
								break
							}
						}
					} else {
						path, ok = resolveValuePath(last, aliases)
					}
					if !ok {
						unreadable()
					} else if !slices.Contains(out[flag], path) {
						out[flag] = append(out[flag], path)
					}
				}
			}
			for _, m := range tplAction.FindAllStringSubmatch(line, -1) {
				body := m[1]
				switch {
				case body == "end":
					if len(withStack) == 0 {
						t.Fatalf("%s: unbalanced {{ end }}; this scan no longer understands the templates", ln.Where)
					}
					withStack = withStack[:len(withStack)-1]
				case strings.HasPrefix(body, "with "):
					p, _ := resolveValuePath(strings.TrimPrefix(body, "with "), aliases)
					withStack = append(withStack, p)
				case strings.HasPrefix(body, "if ") || strings.HasPrefix(body, "range ") || strings.HasPrefix(body, "define "):
					withStack = append(withStack, "")
				case tplAssign.MatchString(body):
					a := tplAssign.FindStringSubmatch(body)
					if p, ok := resolveValuePath(a[2], aliases); ok {
						aliases["$"+a[1]] = p
					}
				}
			}
		}
		if len(withStack) != 0 {
			t.Fatalf("%s: %d template blocks left open; this scan no longer understands the templates", f, len(withStack))
		}
	}
	return out
}

// An argument shape the scan misses would leave the duration and byte-size guards
// green without reading that value.
func TestChartValuePathsReadsEveryArgumentShape(t *testing.T) {
	dir := t.TempDir()
	const tpl = `spec:
  containers:
    - args:
        - -plain={{ .Values.a.plain }}
        - --gnu={{ .Values.a.gnu }}
        - "-dquoted={{ .Values.a.dquoted }}"
        - '--squoted={{ .Values.a.squoted }}'
        - -suffixed={{ .Values.a.suffixed }}s
        - -quoted-value="{{ .Values.a.quotedValue }}"
        - -literal=30s
        #- -commented={{ .Values.a.commented }}
        - -bare-flag
        {{- include "t.args" . }}
`
	// An unreadable value from a helper is reported at the helper's line, which is the
	// text to edit.
	const helpers = `{{- define "t.args" }}
        - -helped={{ .Values.a.helped }}
        {{- with .Values.a.withHelped }}
        - -with-helped={{ int64 . }}
        {{- end }}
        - -helped-built={{ .Values.a.built }}s
{{- end }}
`
	for name, text := range map[string]string{"a.yaml": tpl, "_helpers.tpl": helpers} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got := chartValuePathsIn(t, dir)
	want := map[string][]string{
		"plain":   {"a.plain"},
		"gnu":     {"a.gnu"},
		"dquoted": {"a.dquoted"},
		"squoted": {"a.squoted"},
		// file:line, counted in the fixtures above.
		"suffixed":     {unresolved + "a.yaml:8"},
		"quoted-value": {unresolved + "a.yaml:9"},
		"helped":       {"a.helped"},
		"with-helped":  {"a.withHelped"},
		"helped-built": {unresolved + "_helpers.tpl:6"},
	}
	for flag, paths := range want {
		if !slices.Equal(got[flag], paths) {
			t.Errorf("-%s: chartValuePaths = %q, want %q", flag, got[flag], paths)
		}
	}
	if p, ok := got["literal"]; ok {
		t.Errorf("-literal carries no template action, so no values path feeds it; got %q", p)
	}
	for _, flag := range []string{"commented", "bare-flag"} {
		if p, ok := got[flag]; ok {
			t.Errorf("-%s passes no value from the chart; got %q", flag, p)
		}
	}
	if len(got) != len(want) {
		t.Errorf("chartValuePaths = %v, want exactly the flags %v", got, want)
	}
}

func resolveValuePath(expr string, aliases map[string]string) (string, bool) {
	expr = strings.TrimSpace(expr)
	switch {
	case strings.HasPrefix(expr, ".Values."):
		return strings.TrimPrefix(expr, ".Values."), true
	case strings.HasPrefix(expr, "$.Values."):
		return strings.TrimPrefix(expr, "$.Values."), true
	case strings.HasPrefix(expr, "$"):
		name, rest, _ := strings.Cut(expr, ".")
		base, ok := aliases[name]
		if !ok {
			return "", false
		}
		if rest == "" {
			return base, true
		}
		return base + "." + rest, true
	}
	return "", false
}

func readSchema(t *testing.T) map[string]any {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(chartDir, "values.schema.json"))
	if err != nil {
		t.Fatalf("reading values.schema.json: %v", err)
	}
	var s map[string]any
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatalf("values.schema.json is not valid JSON: %v", err)
	}
	return s
}

func schemaNode(t *testing.T, schema map[string]any, path string) map[string]any {
	t.Helper()
	node := schema
	for part := range strings.SplitSeq(path, ".") {
		props, _ := node["properties"].(map[string]any)
		next, ok := props[part].(map[string]any)
		if !ok {
			t.Errorf("values.schema.json describes no %q (additionalProperties:false would refuse it)", path)
			return nil
		}
		node = next
	}
	return node
}

// forEachSchemaProperty visits every node under `properties` in a stable order.
func forEachSchemaProperty(schema map[string]any, fn func(path string, node map[string]any)) {
	var walk func(prefix string, node map[string]any)
	walk = func(prefix string, node map[string]any) {
		props, _ := node["properties"].(map[string]any)
		names := make([]string, 0, len(props))
		for k := range props {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			child, ok := props[k].(map[string]any)
			if !ok {
				continue
			}
			path := k
			if prefix != "" {
				path = prefix + "." + k
			}
			fn(path, child)
			walk(path, child)
		}
	}
	walk("", schema)
}
