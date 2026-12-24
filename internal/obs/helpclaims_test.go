// SPDX-License-Identifier: MIT

package obs

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// A help string that enumerates some values of a label reads as exhaustive, and
// docs/METRICS.md is generated from it, so a value the code emits and the help omits
// is an undocumented series. The rule fires only where the help names at least one
// value of that label.
//
// It does not see a value that reaches the call site through a variable or constant.
func TestHelpEnumeratingLabelValuesNamesThemAll(t *testing.T) {
	docs, err := ParseMetricDocs(".")
	if err != nil {
		t.Fatalf("ParseMetricDocs: %v", err)
	}
	byName := map[string]MetricDoc{}
	for _, d := range docs {
		byName[d.Name] = d
	}
	// Call sites name obs.Ingested, not kubescrape_ingest_resources_total.
	varToMetric, err := registrationVars(".")
	if err != nil {
		t.Fatalf("registrationVars: %v", err)
	}
	if len(varToMetric) == 0 {
		t.Fatal("no registrations found — the extractor is broken, not the help strings")
	}

	// metric var -> argument position -> value -> the file that writes it.
	emitted := map[string]map[int]map[string]string{}
	total := 0

	root := filepath.Join("..", "..")
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			// Dot-directories hold .git and nested worktrees.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			switch d.Name() {
			case "vendor", "bin":
				return filepath.SkipDir
			}
			return nil
		}
		// Tests pass arbitrary values, so only production call sites count.
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		af, perr := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if perr != nil {
			// Another package mid-edit must not fail this test; the check on
			// total below catches a broken scan.
			t.Logf("skipping unparseable %s: %v", path, perr)
			return nil
		}
		ast.Inspect(af, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "WithLabelValues" {
				return true
			}
			recv, ok := sel.X.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := recv.X.(*ast.Ident)
			if !ok || pkg.Name != "obs" {
				return true
			}
			v := recv.Sel.Name
			if _, ok := varToMetric[v]; !ok {
				return true
			}
			for i, a := range call.Args {
				lit, ok := stringLit(a)
				if !ok {
					continue
				}
				if emitted[v] == nil {
					emitted[v] = map[int]map[string]string{}
				}
				if emitted[v][i] == nil {
					emitted[v][i] = map[string]string{}
				}
				emitted[v][i][lit] = filepath.ToSlash(path)
				total++
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walking the repo: %v", err)
	}
	// A search that finds nothing passes, and there are dozens of literal call
	// sites.
	if total < 20 {
		t.Fatalf("found only %d literal label values across the repo — the scan is broken, not the help strings", total)
	}

	for _, v := range sortedKeys(emitted) {
		d, ok := byName[varToMetric[v]]
		if !ok {
			continue
		}
		for _, idx := range sortedIntKeys(emitted[v]) {
			label := "argument " + strconv.Itoa(idx)
			if idx < len(d.Labels) {
				label = d.Labels[idx]
			}
			var named, missing []string
			for _, val := range sortedKeys(emitted[v][idx]) {
				if namesWord(d.Help, val) {
					named = append(named, val)
				} else {
					missing = append(missing, val)
				}
			}
			if len(named) == 0 || len(missing) == 0 {
				continue // enumerates nothing, or enumerates everything
			}
			t.Errorf("%s{%s}: the help enumerates %v but the code also emits %v — a partial enumeration reads "+
				"as complete, so those series are undocumented in docs/METRICS.md, which is generated from this "+
				"string. Name them, or stop naming the others.\n\tfirst seen in: %s",
				d.Name, label, named, missing, emitted[v][idx][missing[0]])
		}
	}
}

// registrationVars maps the identifier a Registry.* registration is assigned to onto
// the metric name, which ParseMetricDocs does not keep.
func registrationVars(path string) (map[string]string, error) {
	files, err := sourceFiles(path)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, filename := range files {
		if err := registrationVarsFile(filename, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func registrationVarsFile(filename string, out map[string]string) error {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, nil, parser.SkipObjectResolution)
	if err != nil {
		return err
	}
	ast.Inspect(f, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok || len(spec.Names) != 1 || len(spec.Values) != 1 {
			return true
		}
		call, ok := spec.Values[0].(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if id, ok := sel.X.(*ast.Ident); !ok || id.Name != "Registry" {
			return true
		}
		if len(call.Args) == 0 {
			return true
		}
		// stringLit is the generator's own literal evaluation (metricdoc.go), so
		// both read names alike.
		if name, ok := stringLit(call.Args[0]); ok && strings.HasPrefix(name, "kubescrape_") {
			out[spec.Names[0].Name] = name
		}
		return true
	})
	return nil
}

// namesWord reports whether help mentions val as a whole token: a substring match
// would find `summary` in "histogram/summary family" and raise a false alarm.
func namesWord(help, val string) bool {
	if val == "" {
		return false
	}
	for i := 0; i <= len(help)-len(val); {
		j := strings.Index(help[i:], val)
		if j < 0 {
			return false
		}
		start := i + j
		if !identByte(help, start-1) && !identByte(help, start+len(val)) {
			return true
		}
		i = start + 1
	}
	return false
}

// identByte reports whether help[i] continues an identifier-like token. `.` and `_`
// count, so `peer_ip` does not match inside `peer_ip_rejected`.
func identByte(help string, i int) bool {
	if i < 0 || i >= len(help) {
		return false
	}
	c := help[i]
	return c == '_' || c == '.' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedIntKeys[V any](m map[int]V) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

// False help claims that nothing structural can catch, so the wrong sentence and a
// fragment of the right one are pinned literally. Prefer a structural check like
// TestHelpEnumeratingLabelValuesNamesThemAll where one is possible.
func TestRetiredHelpClaimsStayRetired(t *testing.T) {
	docs, err := ParseMetricDocs(".")
	if err != nil {
		t.Fatalf("ParseMetricDocs: %v", err)
	}
	byName := map[string]MetricDoc{}
	for _, d := range docs {
		byName[d.Name] = d
	}

	cases := []struct {
		metric  string
		retired string // the claim that was wrong
		why     string // why it was wrong, so a reword does not restore it by accident
		nowSays string // a fragment of what the code actually does
	}{
		{
			metric:  "kubescrape_summary_unresolved_total",
			retired: "the pod resolved, but the summary named a container it does not list",
			why: "that case returns resolved=true from resolveContext and increments NOTHING. The counter " +
				"keys on the ABSENCE of container.id — which is what the join to the cadvisor row is made " +
				"of — and its dominant real cause is a container the pod document lists from the SPEC " +
				"while its status has not reached the API server yet",
			nowSays: "container.id",
		},
		{
			metric:  "kubescrape_ingest_log_chain_skipped_total",
			retired: "line-derived processing (body enrichment, log-metrics observation) was skipped",
			why: "no reason skips both halves. resource_too_wide and resources_capped clear only `observe`, " +
				"so an operator reading this hunted for missing log.template / exception.* / trace linkage " +
				"that was in fact present, while the real symptom — the sender's missing log-metric series " +
				"— was the other half of the same sentence",
			nowSays: "OBSERVATION only",
		},
		{
			metric:  "kubescrape_ingest_resources_total",
			retired: "Distinct pushed identities",
			why: "no path counts identities. The resource path counts one per pushed ResourceLogs/" +
				"ResourceMetrics — five resources naming ONE container id count five, the memo being on the " +
				"lookup and not on the counter — and only the datapoint/split path is once per described " +
				"object, so an attribution ratio built from this read 5x on the default mode",
			nowSays: "one count per PUSHED",
		},
	}

	for _, c := range cases {
		d, ok := byName[c.metric]
		if !ok {
			t.Errorf("%s is not registered any more; if it was renamed, move this pin with it", c.metric)
			continue
		}
		if strings.Contains(d.Help, c.retired) {
			t.Errorf("%s's help says %q again.\n\tIt is wrong because: %s", c.metric, c.retired, c.why)
		}
		if !strings.Contains(d.Help, c.nowSays) {
			t.Errorf("%s's help no longer says %q, which is what it actually does.\n\tThe claim that replaced: %s",
				c.metric, c.nowSays, c.why)
		}
	}
}
