// SPDX-License-Identifier: MIT

package main

import (
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/debugtap"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// The shutdown waits for the requests under way, and a debug stream has no end of its
// own.
func TestAnOpenDebugStreamDoesNotHoldUpTheShutdown(t *testing.T) {
	old := *listen
	t.Cleanup(func() { *listen = old })
	*listen = testsupport.FreeAddr(t)

	log := slog.New(slog.DiscardHandler)
	lc, end := testLifecycle(t, log)
	p := &pipelines{lc: lc, log: log, ready: newReadiness(), debugTap: debugtap.New(nopExporter{})}
	guard, err := newDebugGuard(t.Context(), "", log)
	if err != nil {
		t.Fatal(err)
	}
	p.startDebugServer(guard, nil, nil)
	var stream *http.Response
	testsupport.WaitFor(t, "the debug stream", func() bool {
		stream, err = http.Get("http://" + *listen + "/debug/otlp")
		return err == nil
	})
	defer func() { _ = stream.Body.Close() }()
	if stream.StatusCode != http.StatusOK {
		t.Fatalf("/debug/otlp: %s", stream.Status)
	}

	start := time.Now()
	if err := end(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took >= debugShutdownGrace {
		t.Errorf("the shutdown took %v with a debug stream open", took)
	}
	if _, err := io.ReadAll(stream.Body); err != nil {
		t.Errorf("the stream was cut instead of ended: %v", err)
	}
}
