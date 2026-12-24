// SPDX-License-Identifier: MIT

package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// idleAgentArgs start an agent that collects and serves nothing and reaches no
// dependency. Append flags to override them: the last value wins.
var idleAgentArgs = []string{
	"-node-name=test-node", "-metadata-endpoint=http://127.0.0.1:1", "-otlp-endpoint=127.0.0.1:1", "-otlp-insecure",
	"-listen=", "-metrics-listen=", "-pprof-listen=", "-logs=false", "-metrics=false", "-self-metrics-interval=0",
}

// agentCommand returns the real run() with args as its command line. It needs a child
// process, since run() parses the real flags. No argument may contain white space.
func agentCommand(args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestAgentChild$")
	cmd.Env = append(os.Environ(), agentArgsEnv+"="+strings.Join(args, " "))
	return cmd
}

const agentArgsEnv = "KUBESCRAPE_TEST_AGENT_ARGS"

// TestAgentChild is the child half of agentCommand.
func TestAgentChild(t *testing.T) {
	argv := os.Getenv(agentArgsEnv)
	if argv == "" {
		t.Skip("child half of agentCommand")
	}
	os.Args = append([]string{"kubescrape-agent"}, strings.Fields(argv)...)
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

// agentProcess is a running agent.
type agentProcess struct {
	cmd *exec.Cmd
	log testsupport.LogBuffer
}

// startAgent starts an agent with args on top of idleAgentArgs and waits until it is
// ready.
func startAgent(t *testing.T, args ...string) *agentProcess {
	t.Helper()
	listen := testsupport.FreeAddr(t)
	a := launchAgent(t, append(args, "-listen="+listen)...)
	testsupport.WaitFor(t, "the agent to be ready", func() bool {
		resp, err := http.Get("http://" + listen + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return a
}

// launchAgent is startAgent without the wait.
func launchAgent(t *testing.T, args ...string) *agentProcess {
	t.Helper()
	a := &agentProcess{cmd: agentCommand(slices.Concat(idleAgentArgs, args)...)}
	a.cmd.Stdout, a.cmd.Stderr = &a.log, &a.log
	if err := a.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = a.cmd.Process.Kill()
		_ = a.cmd.Wait()
		if t.Failed() {
			t.Logf("agent log:\n%s", a.log.String())
		}
	})
	return a
}

// terminate sends SIGTERM and returns how the process exited.
func (a *agentProcess) terminate(t *testing.T) error {
	t.Helper()
	if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	return a.wait()
}

// wait returns how the process exited. It kills an agent that outlives the termination
// grace period of the manifests.
func (a *agentProcess) wait() error {
	kill := time.AfterFunc(60*time.Second, func() { _ = a.cmd.Process.Kill() })
	defer kill.Stop()
	return a.cmd.Wait()
}

// stubCollector accepts every OTLP/HTTP push and keeps the metrics payloads and the
// names of the spans.
type stubCollector struct {
	*httptest.Server

	mu       sync.Mutex
	payloads []pmetric.Metrics
	spans    []string
}

func newStubCollector(t *testing.T) *stubCollector {
	c := &stubCollector{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf") // an empty body is an empty response message
	})
	mux.HandleFunc("POST /v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		req := pmetricotlp.NewExportRequest()
		if !readPush(t, w, r, &req) {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.payloads = append(c.payloads, req.Metrics())
	})
	mux.HandleFunc("POST /v1/traces", func(w http.ResponseWriter, r *http.Request) {
		req := ptraceotlp.NewExportRequest()
		if !readPush(t, w, r, &req) {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, rs := range req.Traces().ResourceSpans().All() {
			for _, ss := range rs.ScopeSpans().All() {
				for _, span := range ss.Spans().All() {
					c.spans = append(c.spans, span.Name())
				}
			}
		}
	})
	c.Server = httptest.NewServer(mux)
	t.Cleanup(c.Close)
	return c
}

// readPush decodes a push into req and starts its response.
func readPush(t *testing.T, w http.ResponseWriter, r *http.Request, req interface{ UnmarshalProto([]byte) error }) bool {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return false // the agent aborted the push, and sends it again
	}
	if err := req.UnmarshalProto(body); err != nil {
		t.Errorf("%s push: %v", r.URL.Path, err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	return true
}

// spanNames returns the name of every span received so far, sorted.
func (c *stubCollector) spanNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(slices.Values(c.spans))
}

// agentArgs point an agent at the collector.
func (c *stubCollector) agentArgs() []string {
	return []string{"-otlp-protocol=http", "-otlp-compression=none", "-otlp-endpoint=" + c.URL}
}

// eachMetric calls fn for every metric received so far, in order of arrival. payload
// numbers the push that carried it.
func (c *stubCollector) eachMetric(fn func(payload int, m pmetric.Metric)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, md := range c.payloads {
		for _, rm := range md.ResourceMetrics().All() {
			for _, sm := range rm.ScopeMetrics().All() {
				for _, m := range sm.Metrics().All() {
					fn(i, m)
				}
			}
		}
	}
}
