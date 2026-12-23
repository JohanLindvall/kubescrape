// SPDX-License-Identifier: MIT

package journald

import (
	"errors"
	"strings"
	"syscall"
	"testing"
)

// A failed sd_journal_wait returns a negative status immediately. Swallowed, it would
// leave the caught-up loop spinning at full CPU and never engage Run's backoff.
func TestWaitFailureSurfacesAsSourceError(t *testing.T) {
	// Non-negative statuses mean the wait blocked and returned.
	for _, status := range []int{0, 1, 2} {
		if err := waitStatusErr(status); err != nil {
			t.Fatalf("waitStatusErr(%d) = %v, want nil", status, err)
		}
	}
	err := waitStatusErr(-int(syscall.EMFILE))
	if err == nil {
		t.Fatal("a negative wait status must surface as an error, or the caught-up loop spins at full CPU")
	}
	if !errors.Is(err, syscall.EMFILE) {
		t.Fatalf("err = %v, want the errno preserved for errors.Is", err)
	}
}

// go-systemd returns a bare -1 when the dlsym lookup for sd_journal_wait fails. Read as an
// errno it is EPERM, which sends an operator after a permissions problem.
func TestSymbolLookupFailureIsNotReportedAsEPERM(t *testing.T) {
	err := waitStatusErr(-1)
	if err == nil {
		t.Fatal("a failed symbol lookup must still surface as an error")
	}
	if errors.Is(err, syscall.EPERM) {
		t.Fatalf("err = %v, want the symbol lookup named rather than a fabricated EPERM", err)
	}
	if !strings.Contains(err.Error(), "sd_journal_wait") {
		t.Fatalf("err = %v, want the missing symbol named", err)
	}
}
