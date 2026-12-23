// SPDX-License-Identifier: MIT

package logchain

// Attribute keys marking a record whose body was cut at a size cap. Every
// producer that truncates stamps AttrTruncated; AttrOriginalLength (the
// pre-cut body length in bytes) is stamped only where the producer still
// holds the whole message when it cuts — journald reads the oversized
// message and measures it before clip.Runes. The tailer stamps AttrTruncated
// ALONE, for a line cut while its CRI fragments were rejoined and for an entry
// cut while its lines were joined: both caps discard the overflow inside the
// multiline library, which reports a Truncated bool and never the dropped
// size, and the entry's file-offset span also counts CRI framing and newlines.
const (
	AttrTruncated      = "log.truncated"
	AttrOriginalLength = "log.original_length"
)
