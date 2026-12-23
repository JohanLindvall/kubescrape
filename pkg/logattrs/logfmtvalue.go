// SPDX-License-Identifier: MIT

package logattrs

import (
	"bytes"
	"unsafe"

	"github.com/JohanLindvall/logfmt"
)

// DecodeLogfmtValue returns the string form of a raw value yielded by
// logfmt.Iterate over line. It always copies.
//
// Escapes are decoded only in a value the writer quoted: `msg="a \"b\""` is
// `a "b"`, but `path=C:\logs\app.log` holds no escape, and decoding it would drop
// the backslashes or insert a newline. A val that cannot be located in line counts
// as unquoted and is returned verbatim.
func DecodeLogfmtValue(line, val []byte) string {
	if !needsDecode(line, val) {
		return string(val)
	}
	return string(logfmt.AppendUnescape(nil, val))
}

// LogfmtValueView is DecodeLogfmtValue without the copy when there is nothing to
// decode: the result may be a read-only view into line, which must then stay
// unchanged for as long as the result is used.
func LogfmtValueView(line, val []byte) string {
	if !needsDecode(line, val) {
		return unsafe.String(unsafe.SliceData(val), len(val))
	}
	return string(logfmt.AppendUnescape(nil, val))
}

// needsDecode reports whether val holds an escape to decode. The cheap test runs
// first.
func needsDecode(line, val []byte) bool {
	return logfmt.NeedsUnescape(val) && quotedValue(line, val)
}

// quotedValue reports whether val was written in quotes. Iterate yields two-index
// subslices of line, so cap gives the offset; the bytes are compared to confirm it.
func quotedValue(line, val []byte) bool {
	off := len(line) - cap(val)
	if off <= 0 || off+len(val) > len(line) || line[off-1] != '"' {
		return false
	}
	return bytes.Equal(line[off:off+len(val)], val)
}
