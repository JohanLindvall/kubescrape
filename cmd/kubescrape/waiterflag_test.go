// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/store"
)

// The cap is a memory budget divided by the measured cost of a waiter. The
// default must stay that derivation, or it drifts when either constant moves.
func TestMaxBlockedLookupsDefaultsToTheDerivedCap(t *testing.T) {
	f := flag.CommandLine.Lookup("max-blocked-lookups")
	if f == nil {
		t.Fatal("-max-blocked-lookups is not registered: the documented knob does not exist")
	}
	want := strconv.Itoa(store.DefaultMaxWaiters)
	if f.DefValue != want {
		t.Fatalf("-max-blocked-lookups default = %s, want store.DefaultMaxWaiters = %s "+
			"(WaiterBudgetBytes/WaiterCostBytes); a default that is not the derivation drifts from it", f.DefValue, want)
	}
	if *maxWaiters != store.DefaultMaxWaiters {
		t.Fatalf("parsed value = %d before any -max-blocked-lookups is passed, want the default %d",
			*maxWaiters, store.DefaultMaxWaiters)
	}
}

func TestCheckWaiterCap(t *testing.T) {
	for _, tc := range []struct {
		name    string
		n       int
		wantErr bool
		wantLog bool
	}{
		// 0 or less would shed every blocking lookup.
		{name: "zero", n: 0, wantErr: true},
		{name: "negative", n: -1, wantErr: true},
		{name: "one", n: 1},
		{name: "the default", n: store.DefaultMaxWaiters},
		// The default is exactly this value, so it must not warn.
		{name: "at the budget", n: store.WaiterBudgetBytes / store.WaiterCostBytes},
		// Allowed, since the pod may have been given more memory, but warned about.
		{name: "over the budget", n: store.WaiterBudgetBytes/store.WaiterCostBytes + 1, wantLog: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, nil))
			err := checkWaiterCap(tc.n, log)
			if (err != nil) != tc.wantErr {
				t.Fatalf("checkWaiterCap(%d) error = %v, want error: %v", tc.n, err, tc.wantErr)
			}
			if err != nil && !strings.Contains(err.Error(), "-max-blocked-lookups") {
				t.Fatalf("error %q does not name the flag an operator has to change", err)
			}
			warned := strings.Contains(buf.String(), "above the memory budget")
			if warned != tc.wantLog {
				t.Fatalf("checkWaiterCap(%d) warned = %v, want %v (log: %s)", tc.n, warned, tc.wantLog, buf.String())
			}
			if tc.wantLog && !strings.Contains(buf.String(), "saturatedMiB") {
				t.Fatalf("the warning does not do the multiplication for the operator: %s", buf.String())
			}
		})
	}
}

// The flag's value must reach the store, not only be parsed.
func TestWaiterCapReachesTheShedDecision(t *testing.T) {
	st := newMetadataStore(time.Minute, 1)

	ctx := t.Context()
	// No upsert supplies this id, so the lookup parks.
	go func() { _, _, _ = st.GetContainer(ctx, strings.Repeat("a", 64)) }()
	deadline := time.Now().Add(10 * time.Second)
	for st.BlockedLookups() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("no lookup parked")
		}
		time.Sleep(time.Millisecond)
	}

	// The second lookup must be shed with a retryable error: a miss would mean that
	// the container does not exist. The deadline makes an ignored cap fail instead of
	// hang.
	shedCtx, shedCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shedCancel()
	_, ok, err := st.GetContainer(shedCtx, strings.Repeat("b", 64))
	if !errors.Is(err, store.ErrTooManyWaiters) {
		t.Fatalf("second lookup returned (ok=%v, err=%v), want store.ErrTooManyWaiters: "+
			"the cap the flag set is not the cap the store applies", ok, err)
	}
	if st.ShedLookups() != 1 {
		t.Fatalf("ShedLookups = %d, want 1", st.ShedLookups())
	}
}
