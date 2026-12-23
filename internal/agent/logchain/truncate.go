// SPDX-License-Identifier: MIT

package logchain

// Attribute keys marking a record whose body was cut at a size cap.
// AttrOriginalLength (bytes) is stamped only by a producer that held the whole
// message. The tailer never can: the multiline library discards the overflow
// and reports only that it did.
const (
	AttrTruncated      = "log.truncated"
	AttrOriginalLength = "log.original_length"
)
