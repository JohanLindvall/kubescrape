// SPDX-License-Identifier: MIT

package scrape

// mergeCadence short-circuits when both intervals are spelled identically. That
// must be equivalent to parsing them, including for spellings promDuration
// cannot parse, where the holder's are kept.

import (
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func TestMergeCadenceEqualIntervalsKeepTheHolder(t *testing.T) {
	for _, tc := range []struct {
		name              string
		interval          string
		heldTO, askedTO   string
		wantAdopted       bool
		wantIvl, wantTOut string
	}{
		{"plain", "30s", "", "", false, "30s", ""},
		{"operator syntax", "1d12h", "", "", false, "1d12h", ""},
		{"holder has a timeout", "30s", "10s", "20s", false, "30s", "10s"},
		{"only the endpoint has a timeout", "30s", "", "20s", false, "30s", ""},
		// Unparseable and equal must not become an adoption.
		{"unparseable", "banana", "", "5s", false, "banana", ""},
		{"empty unit", "30", "", "", false, "30", ""},
		{"zero", "0s", "", "", false, "0s", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held := kubemeta.ScrapeTarget{Interval: tc.interval, ScrapeTimeout: tc.heldTO}
			ep := servicemonitors.Endpoint{Interval: tc.interval, ScrapeTimeout: tc.askedTO}
			if got := mergeCadence(&held, &ep); got != tc.wantAdopted {
				t.Errorf("mergeCadence adopted = %v, want %v", got, tc.wantAdopted)
			}
			if held.Interval != tc.wantIvl || held.ScrapeTimeout != tc.wantTOut {
				t.Errorf("after the merge interval=%q timeout=%q, want %q/%q",
					held.Interval, held.ScrapeTimeout, tc.wantIvl, tc.wantTOut)
			}
		})
	}
}

// Equal durations spelled differently ("1m" and "60s") are compared by parsing,
// and keep the holder's.
func TestMergeCadenceDifferentSpellingsStillCompare(t *testing.T) {
	held := kubemeta.ScrapeTarget{Interval: "1m", ScrapeTimeout: "10s"}
	ep := servicemonitors.Endpoint{Interval: "60s", ScrapeTimeout: "20s"}
	if mergeCadence(&held, &ep) {
		t.Error("60s is not finer than 1m; the holder must keep")
	}
	if held.Interval != "1m" || held.ScrapeTimeout != "10s" {
		t.Errorf("holder became %q/%q", held.Interval, held.ScrapeTimeout)
	}
	// A finer interval wins, with its own timeout.
	finer := servicemonitors.Endpoint{Interval: "15s", ScrapeTimeout: "5s"}
	if !mergeCadence(&held, &finer) {
		t.Fatal("15s is finer than 1m and must be adopted")
	}
	if held.Interval != "15s" || held.ScrapeTimeout != "5s" {
		t.Errorf("adopted %q/%q, want 15s/5s", held.Interval, held.ScrapeTimeout)
	}
}
