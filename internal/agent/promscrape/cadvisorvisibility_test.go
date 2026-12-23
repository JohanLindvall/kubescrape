// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

// A 403 on /metrics/cadvisor hits every node at once, and "status 403" alone does not say
// whether the ClusterRole or the token is at fault.
func TestKubeletRefusalNamesTheRBACRule(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	var buf strings.Builder
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, &captureExporter{}, false)
	s.log = slog.New(slog.NewTextHandler(&buf, nil))
	if _, err := s.scrapeCadvisor(context.Background()); err == nil {
		t.Fatal("a 403 scrape reported success")
	}
	got := buf.String()
	for _, want := range []string{"kubelet refused the scrape", "pipeline=cadvisor", "status=403", "nodes/metrics"} {
		if !strings.Contains(got, want) {
			t.Errorf("log is missing %q; got %q", want, got)
		}
	}
	// The line is said once per process, since only a ClusterRole edit changes anything,
	// but the counter keeps moving.
	before := obs.ScrapeFailures.WithLabelValues(pipelineCadvisor, reasonUnauthorized).Value()
	_, _ = s.scrapeCadvisor(context.Background())
	s.reportScrapeFailure(pipelineCadvisor, srv.URL, srv.URL, &statusError{code: 403}, false)
	if n := strings.Count(got, "kubelet refused the scrape"); n != 1 {
		t.Errorf("logged %d times, want 1", n)
	}
	if now := obs.ScrapeFailures.WithLabelValues(pipelineCadvisor, reasonUnauthorized).Value(); now <= before {
		t.Errorf("the counter stopped moving with the log line (%v -> %v)", before, now)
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
