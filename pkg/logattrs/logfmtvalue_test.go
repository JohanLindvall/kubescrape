// SPDX-License-Identifier: MIT

package logattrs

import (
	"testing"
	"unsafe"

	"github.com/JohanLindvall/logfmt"
)

// Unescaping an unquoted value would mangle Windows paths and regexes and inject control
// characters. Only a quoted value that carries an escape is copied.
func TestLogfmtValueViewOnlyUnescapesQuotedAndAliasesTheRest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, line, want string
		aliases          bool
	}{
		{"unquoted windows path", `msg=hi path=C:\logs\app.log`, `C:\logs\app.log`, true},
		{"unquoted regex", `msg=hi path=\d+\s+ok`, `\d+\s+ok`, true},
		{"unquoted newline escape", `msg=hi path=a\nb`, `a\nb`, true},
		{"quoted, nothing to decode", `msg=hi path="a b"`, `a b`, true},
		{"no escapes", `msg=hi path=/var/log/app.log`, `/var/log/app.log`, true},
		{"quoted escape decodes", `msg=hi path="a \"b\""`, `a "b"`, false},
		{"quoted backslash decodes", `msg=hi path="C:\\logs"`, `C:\logs`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := []byte(tc.line)
			var view string
			var seen bool
			_ = logfmt.Iterate(buf, func(key, val []byte) bool {
				if string(key) == "path" {
					view, seen = LogfmtValueView(buf, val), true
				}
				return true
			})
			if !seen {
				t.Fatal("path key not yielded")
			}
			if view != tc.want {
				t.Fatalf("LogfmtValueView = %q; want %q", view, tc.want)
			}
			start := uintptr(unsafe.Pointer(unsafe.SliceData(buf)))
			p := uintptr(unsafe.Pointer(unsafe.StringData(view)))
			if inLine := p >= start && p < start+uintptr(len(buf)); inLine != tc.aliases {
				t.Errorf("view aliases the line = %v; want %v", inLine, tc.aliases)
			}
		})
	}
}
