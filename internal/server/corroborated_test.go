// SPDX-License-Identifier: MIT

package server

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// The park measurement is a difference between two heap readings, so memory
// freed elsewhere in the process is subtracted from it. A low reading is
// therefore retaken over a fresh baseline, and only a repeated one fails. The
// churn here frees 4 MB inside the first attempt's window.
func TestAParkMeasurementSurvivesAOneOffHeapReleaseInsideItsWindow(t *testing.T) {
	if testrace.Enabled {
		t.Skip("memory measurement is meaningless under -race")
	}
	// 4 MB is far more than 64 parked requests retain, so the first attempt's
	// delta is deeply negative.
	ballast := make([][]byte, 4096)
	for i := range ballast {
		ballast[i] = make([]byte, 1024)
	}
	fired := false
	heapChurn = func() {
		if fired {
			return
		}
		fired = true
		ballast = nil
	}
	t.Cleanup(func() { heapChurn = nil })

	got, _, ok := retainedWhileParked(t, parkableHead, 64)
	if !ok {
		t.Fatal("the head this file's own seed corpus starts from did not park")
	}
	if !fired {
		t.Fatal("the churn never ran, so this test proved nothing about the retry")
	}
	if got < plausibleRequestHeap {
		t.Fatalf("the corroborated reading is %d B, under the %d B floor", got, plausibleRequestHeap)
	}
}

// A measurement that has stopped measuring reads low on every attempt and must
// still fail: the floor is the only lower bound here, and every other assertion
// passes when the measurement collapses.
func TestARepeatedlyLowParkMeasurementStillFails(t *testing.T) {
	if testrace.Enabled {
		t.Skip("memory measurement is meaningless under -race")
	}
	// One ballast per attempt, all live at the first baseline and each freed
	// inside its own attempt's window.
	ballasts := make([][][]byte, measureAttempts)
	for i := range ballasts {
		ballasts[i] = make([][]byte, 4096)
		for j := range ballasts[i] {
			ballasts[i][j] = make([]byte, 1024)
		}
	}
	attempt := 0
	heapChurn = func() {
		if attempt < len(ballasts) {
			ballasts[attempt] = nil
			attempt++
		}
	}
	t.Cleanup(func() { heapChurn = nil })

	rec := runRecorded(func(rt measureT) { _, _, _ = retainedWhileParked(rt, parkableHead, 64) })
	if rec == "" {
		t.Fatal("a park measurement that read below the floor on every one of its attempts was accepted: " +
			"the corroboration has weakened the floor into a formality, and a delta that lost the term it " +
			"reports would now pass every assertion in this file")
	}
	if !strings.Contains(rec, "measurement that stopped measuring") {
		t.Errorf("the failure does not name what it is about: %q", rec)
	}
	if attempt != measureAttempts {
		t.Errorf("the churn ran %d times, want %d: the measurement gave up before it had corroborated "+
			"anything", attempt, measureAttempts)
	}
}

var parkableHead = "GET /v1/containers/" + strings.Repeat("ab", 32) + "?wait=600s HTTP/1.1\r\nHost: h\r\n" +
	ordinaryPollHeaders + "\r\n"

// runRecorded runs fn against a T that records a fatal and returns its message,
// empty if fn did not fail. A subtest cannot do this, because its failure also
// fails the parent.
//
// fn gets its own goroutine because a fatal is a runtime.Goexit. The cleanups
// run afterwards, since they release the parked handlers.
func runRecorded(fn func(measureT)) string {
	rec := &recordingT{}
	var wg sync.WaitGroup
	wg.Go(func() {
		fn(rec)
	})
	wg.Wait()
	for _, v := range slices.Backward(rec.cleanups) {
		v()
	}
	return rec.failure
}

type measureT interface {
	Helper()
	Cleanup(func())
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

type recordingT struct {
	failure  string
	cleanups []func()
}

func (r *recordingT) Helper()                   {}
func (r *recordingT) Cleanup(f func())          { r.cleanups = append(r.cleanups, f) }
func (r *recordingT) Fatal(args ...any)         { r.fatal(fmt.Sprint(args...)) }
func (r *recordingT) Fatalf(f string, a ...any) { r.fatal(fmt.Sprintf(f, a...)) }

func (r *recordingT) fatal(msg string) {
	if r.failure == "" {
		r.failure = msg
	}
	runtime.Goexit()
}
