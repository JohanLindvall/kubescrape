// SPDX-License-Identifier: MIT

package debugtap

import (
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// uiHarness is the little of a browser that the page's script uses. It ticks the
// signals named in its arguments, clicks Start, and prints each URL fetched and
// the final status.
const uiHarness = `
const ticked = process.argv.slice(1), els = {};
globalThis.document = {
  getElementById(id) {
    return els[id] ??= {value: "", textContent: "", disabled: false, appendChild() {},
      checked: ticked.includes(id.replace("sig-", ""))};
  },
  createTextNode: (text) => ({textContent: text}),
};
globalThis.fetch = async (url) => {
  console.log("fetch " + url);
  return {ok: true, body: new Response("").body};
};
(0, eval)(require("fs").readFileSync(0, "utf8"));
Promise.resolve(els.start.onclick()).then(() => console.log("status " + els.status.textContent));
`

// startUI clicks Start on the served page with the given signals ticked.
func startUI(t *testing.T, signals ...string) string {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") != "" {
			t.Fatal(err) // a skip there would be read as coverage
		}
		t.Skip("node is not installed, and the page's script needs a JavaScript engine")
	}
	rec := httptest.NewRecorder()
	New(&fakeInner{}).ServeUI(rec, httptest.NewRequest("GET", "/debug/otlp/ui", nil))
	_, script, _ := strings.Cut(rec.Body.String(), "<script>")
	script, _, ok := strings.Cut(script, "</script>")
	if !ok {
		t.Fatal("the page has no script")
	}
	cmd := exec.Command(node, append([]string{"-e", uiHarness, "--"}, signals...)...)
	cmd.Stdin = strings.NewReader(script)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("running the page's script: %v\n%s", err, out)
	}
	return string(out)
}

// The endpoint reads an absent signal parameter as all three, so a page with none
// ticked must not call it.
func TestUIRefusesToStartWithNoSignal(t *testing.T) {
	if got := startUI(t); strings.Contains(got, "fetch ") || !strings.Contains(got, "select at least one signal") {
		t.Errorf("Start with no signal ticked must fetch nothing and say why:\n%s", got)
	}
	if got := startUI(t, "logs", "traces"); !strings.Contains(got, "fetch /debug/otlp?signal=logs&signal=traces&") {
		t.Errorf("Start with two signals ticked did not stream them:\n%s", got)
	}
}
