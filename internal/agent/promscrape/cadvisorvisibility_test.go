// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Unresolved cadvisor rows still export and look healthy, but have lost their owner chain
// and pod labels, so they must be counted and named. `ghost` is the pod the fake metadata
// source does not know.
func TestUnresolvedCadvisorRowsAreCountedAndNamed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/metrics/cadvisor") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(cadvisorBody))
	}))
	defer srv.Close()

	var buf strings.Builder
	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	s.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s.cfg.Kubelet.NodeMetrics = false

	before := obs.CadvisorUnresolved.WithLabelValues("container").Value()
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatalf("scrape: %v", err)
	}
	if got := obs.CadvisorUnresolved.WithLabelValues("container").Value(); got <= before {
		t.Errorf("unresolved containers = %v, want more than %v", got, before)
	}
	got := buf.String()
	if !strings.Contains(got, "did not place a cadvisor row") || !strings.Contains(got, "pod=ghost") {
		t.Errorf("the unresolved row was not named at Debug; log %q", got)
	}
	// The log key is objectLevel, never "level": slog writes level= itself, and a second
	// pair makes a logfmt reader such as Loki take "container" as the severity. The METRIC
	// label stays "level".
	if !strings.Contains(got, "objectLevel=container") {
		t.Errorf("the object level must not collide with slog's level key; log %q", got)
	}
	// Exactly one ` level=` pair (slog's own) per LINE.
	for line := range strings.SplitSeq(strings.TrimSpace(got), "\n") {
		if n := strings.Count(line, " level="); n != 1 {
			t.Errorf("line has %d ` level=` pairs, want exactly 1 (slog's own): %q", n, line)
		}
	}
	// The pause row folds into pod1, and the fold is logged.
	if !strings.Contains(got, "folded a pod sandbox row") {
		t.Errorf("the sandbox fold was not reported; log %q", got)
	}
}

// A refusal on /metrics/cadvisor hits every node at once, and the status alone does not say
// whether the ClusterRole or the token is at fault.
func TestKubeletRefusalNamesTheRemedyAndRepeats(t *testing.T) {
	const url = "https://node1:10250/metrics/cadvisor"
	checkKubeletRefusal(t, pipelineCadvisor, http.StatusForbidden,
		"url="+url, "status=403", "ClusterRole", "nodes/metrics", "ServiceAccount")
	checkKubeletRefusal(t, pipelineCadvisor, http.StatusUnauthorized,
		"url="+url, "status=401", "-kubelet-token-file", "projected", "--authentication-token-webhook")
}

// checkKubeletRefusal runs cycles against a kubelet that answers pipeline with code, and
// checks that one line carries every want, repeats after scrapeFailWarnEvery and not
// before, and that every refusal is counted.
func checkKubeletRefusal(t *testing.T, pipeline string, code int, wants ...string) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		var buf strings.Builder
		s := refusingKubelet(t, pipeline, &buf, func() int { return code })
		failures := obs.ScrapeFailures.WithLabelValues(pipeline, reasonUnauthorized)
		before := failures.Value()
		cycle := func() {
			expireSchedule(s)
			s.cycle(t.Context())
		}

		cycle()
		first := strings.TrimSpace(buf.String())
		if n := strings.Count(first, "\n") + 1; n != 1 {
			t.Fatalf("%s %d: one refusal logged %d lines, want 1:\n%s", pipeline, code, n, first)
		}
		for _, want := range append(wants, "scrape failed", "pipeline="+pipeline) {
			if !strings.Contains(first, want) {
				t.Errorf("%s %d: the line is missing %q: %s", pipeline, code, want, first)
			}
		}

		time.Sleep(scrapeFailWarnEvery - time.Second)
		cycle()
		if n := strings.Count(buf.String(), "scrape failed"); n != 1 {
			t.Errorf("%s %d: logged %d times inside the window, want 1", pipeline, code, n)
		}
		time.Sleep(time.Second)
		cycle()
		if n := strings.Count(buf.String(), "scrape failed"); n != 2 {
			t.Errorf("%s %d: logged %d times, want 2: a lasting refusal must be in recent logs", pipeline, code, n)
		}
		if got := failures.Value() - before; got != 3 {
			t.Errorf("%s %d: counted %v refusals, want 3", pipeline, code, got)
		}
	})
}

// refusingKubelet returns a scraper of one kubelet pipeline whose every scrape is answered
// with code(), without a network, for a synctest bubble.
func refusingKubelet(t *testing.T, pipeline string, buf *strings.Builder, code func() int) *Scraper {
	t.Helper()
	s := newKubeletScraper(t, "https://node1:10250", &fakeMetaSource{}, &captureExporter{}, false)
	s.log = slog.New(slog.NewTextHandler(buf, nil))
	s.cfg.DisableTargets = true
	s.cfg.Kubelet.Cadvisor = pipeline == pipelineCadvisor
	s.cfg.Kubelet.NodeMetrics = pipeline == pipelineNode
	s.cfg.Kubelet.Summary = pipeline == pipelineSummary
	s.kubeletHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: code(), Header: http.Header{}, Request: r, Body: http.NoBody}, nil
	})
	return s
}

// A 401 and a 403 share a reason but not a remedy, so one inside the other's window is
// reported at once.
func TestKubeletRefusalChangingStatusReportsAtOnce(t *testing.T) {
	var buf strings.Builder
	code := http.StatusForbidden
	s := refusingKubelet(t, pipelineCadvisor, &buf, func() int { return code })
	s.cycle(context.Background())
	code = http.StatusUnauthorized
	expireSchedule(s)
	s.cycle(context.Background())
	if !strings.Contains(buf.String(), "status=403") || !strings.Contains(buf.String(), "status=401") {
		t.Errorf("want a line for each status:\n%s", buf.String())
	}
}

// kubescrape_cadvisor_unresolved_total means the metadata service is not answering. A row
// cadvisor itself could not attribute (CRI-O's crio-conmon-<id>.scope, kata's kata_<id>) is
// never looked up, so counting it would alarm on every HEALTHY CRI-O or kata node.
func TestUnresolvedCounterIgnoresRowsCadvisorCouldNotAttribute(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	const head = "# TYPE container_cpu_usage_seconds_total counter\n"
	kataHelper := cadvisorRow("container_cpu_usage_seconds_total", []Label{
		{Name: "id", Value: podSlice + "/kata_" + pauseCID},
		{Name: "name", Value: "kata_" + pauseCID},
	}, 7)
	for _, tc := range []struct{ name, body string }{
		{"crio-conmon", crioCadvisorBody(podSlice)},
		{"kata-helper", head + strings.TrimPrefix(containerdCadvisorBody(podSlice), head) + kataHelper},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := serveBody(t, tc.body)
			var buf strings.Builder
			exp := &captureExporter{}
			meta := &fakeMetaSource{}
			s := newKubeletScraper(t, srv.URL, meta, exp, false)
			s.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

			beforeCtr := obs.CadvisorUnresolved.WithLabelValues("container").Value()
			beforePod := obs.CadvisorUnresolved.WithLabelValues("pod").Value()
			for range 3 {
				if _, err := s.scrapeCadvisor(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			ctr := obs.CadvisorUnresolved.WithLabelValues("container").Value() - beforeCtr
			pod := obs.CadvisorUnresolved.WithLabelValues("pod").Value() - beforePod
			if ctr != 0 || pod != 0 {
				t.Errorf("unresolved moved container=%v pod=%v against a healthy metadata service, want 0: the rows nobody asked about were counted", ctr, pod)
			}
			// The app container still resolves through the service.
			var resolved bool
			for _, md := range exp.batches {
				rms := md.ResourceMetrics()
				for i := 0; i < rms.Len(); i++ {
					res := rms.At(i).Resource()
					if attrStr(res, "container.id") == appCID && attrStr(res, "k8s.deployment.name") == "dep1" {
						resolved = true
					}
				}
			}
			if !resolved {
				t.Error("the app container did not resolve")
			}
			if !strings.Contains(buf.String(), "was not looked up") {
				t.Errorf("the unattributable row was not named at Debug:\n%s", buf.String())
			}
		})
	}
}
