// SPDX-License-Identifier: MIT

package otlpingest

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"
)

// The listener is unauthenticated, so every request value on the refusal line
// is sender-sized, up to the server's header bound. The throttle bounds how
// often the line is written, not how long it is.
func TestRefusalLineClipsSenderSuppliedValues(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	huge := strings.Repeat("A", 512*1024)
	req := httptest.NewRequest(http.MethodPost, "/v1/logs/"+huge, nil)
	req.Header.Set("Content-Type", "application/x-"+huge)
	req.Header.Set("Content-Encoding", "br-"+huge)

	br := newIngestBodyReader(1<<20, nil, log)
	br.noteRejected(req, ErrBodyTooLarge)

	out := buf.String()
	if out == "" {
		t.Fatal("the refusal was not reported at all")
	}
	// Generous: the message, the fixed fields and three clipped values come to
	// well under 1 KiB.
	if len(out) > 4096 {
		t.Errorf("one refusal produced %d bytes of log; the sender is choosing the line length", len(out))
	}
	if strings.Contains(out, strings.Repeat("A", maxLoggedValueBytes+1)) {
		t.Error("a sender-supplied value reached the line unclipped")
	}
	for _, want := range []string{"path=", "contentType=", "contentEncoding="} {
		if !strings.Contains(out, want) {
			t.Errorf("the line lost %q, so the clip dropped the diagnosis instead of bounding it", want)
		}
	}
}

// A cut inside a rune would put a replacement character in the log, so it
// walks back to a rune start.
func TestClipForLogCutsOnARuneBoundary(t *testing.T) {
	for _, in := range []string{
		strings.Repeat("é", 200),          // 2-byte runes: every odd cut is mid-rune
		strings.Repeat("😀", 100),          // 4-byte runes
		strings.Repeat("a", 95) + "😀tail", // the boundary lands inside the emoji
	} {
		got := clipForLog(in)
		if !utf8.ValidString(got) {
			t.Errorf("clipForLog(%.10q...) produced invalid UTF-8: %q", in, got)
		}
		if len(got) > maxLoggedValueBytes+len("…") {
			t.Errorf("clipForLog returned %d bytes, over the %d-byte bound", len(got), maxLoggedValueBytes)
		}
	}
	if got := clipForLog("short"); got != "short" {
		t.Errorf("a value inside the bound was rewritten: %q", got)
	}
}
