// SPDX-License-Identifier: MIT

package server

import (
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// A collision group has one member per hostNetwork replica per port. The
// throttle bounds how often the line is written, not its size, so the member
// list must be bounded too: two members and a count.
func TestCollisionWarningIsBoundedByMembers(t *testing.T) {
	const replicas = 200
	h := &recordingHandler{}
	st := store.New(time.Minute)
	for i := range replicas {
		st.UpsertPod(replicaPod("web-abc-"+strconv.Itoa(i), "10.0.0.5", "9100", true))
	}
	s := New(Config{
		Store: st, Services: services.NewIndex(), Log: slog.New(h),
		Resolver: deploymentResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})

	targets, _ := s.nodeTargets("node1")
	if len(targets) != replicas {
		t.Fatalf("served %d targets, want one per replica", len(targets))
	}
	lines := h.matching("export the same series identity")
	if len(lines) != 1 {
		t.Fatalf("logged %d collision warnings, want exactly 1", len(lines))
	}
	line := lines[0]
	t.Logf("%d colliding replicas -> %d byte log record", replicas, len(line))
	// The record's static note is ~600 bytes, so 2 KiB leaves room only for a
	// bounded member list.
	if len(line) > 2<<10 {
		t.Errorf("the collision warning is %d bytes for %d colliding targets; the member list must be bounded",
			len(line), replicas)
	}
	// The count tells "these two collide" from "your whole workload does".
	if want := "and " + strconv.Itoa(replicas-2) + " more targets"; !strings.Contains(line, want) {
		t.Errorf("the warning does not say how many members it left out (want %q): %s", want, line)
	}
	if !strings.Contains(line, "on default/web-abc-0") || !strings.Contains(line, "on default/web-abc-1") {
		t.Errorf("the warning no longer names a colliding pair: %s", line)
	}
}
