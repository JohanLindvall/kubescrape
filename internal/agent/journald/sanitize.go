// SPDX-License-Identifier: MIT

package journald

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

const defectWarnEvery = 5 * time.Minute

// utf8Replacement stands in for each invalid byte, U+FFFD.
const utf8Replacement = "�"

// sanitize makes a message valid UTF-8 and at most MaxEntryBytes long. origLen is its raw
// length if it was cut, else 0.
//
// strings.ToValidUTF8 is far slower than utf8.ValidString, so it runs only on invalid input
// and, past the cap, only on what survives the cut: a stall here stalls every unit of the
// node.
//
// A cut result must be cloned: the reslice pins the whole string it was cut from for the
// life of the batch, which batchBytes does not count.
func (r *Reader) sanitize(msg, unit string) (body string, origLen int) {
	raw := len(msg)
	if raw <= r.cfg.MaxEntryBytes {
		if utf8.ValidString(msg) {
			return msg, 0
		}
		r.reportDefect(defectInvalidUTF8, unit)
		msg = strings.ToValidUTF8(msg, utf8Replacement)
		if len(msg) <= r.cfg.MaxEntryBytes {
			return msg, 0
		}
		// A replacement rune is wider than the byte it replaces, so the message may no
		// longer fit.
		return strings.Clone(clip.Runes(msg, r.cfg.MaxEntryBytes)), raw
	}
	cut := clip.Runes(msg, r.cfg.MaxEntryBytes)
	if !utf8.ValidString(cut) {
		// Only the surviving bytes are checked: an invalid byte past the cut changes
		// nothing that is exported.
		r.reportDefect(defectInvalidUTF8, unit)
		cut = clip.Runes(strings.ToValidUTF8(cut, utf8Replacement), r.cfg.MaxEntryBytes)
	}
	return strings.Clone(cut), raw
}

// repairIdent makes a syslog identifier exportable. The journal stores it as raw
// bytes like the message, and it names the resource of an entry without a unit.
func (r *Reader) repairIdent(ident, unit string) string {
	if utf8.ValidString(ident) {
		return ident
	}
	ident = strings.ToValidUTF8(ident, utf8Replacement)
	if unit == "" {
		unit = ident // what the entry is exported under (entry.groupUnit)
	}
	r.reportDefect(defectInvalidIdentifier, unit)
	return ident
}

// Label values of kubescrape_journal_entry_defects_total; its help text lists them.
const (
	defectInvalidUTF8       = "invalid_utf8"
	defectInvalidIdentifier = "invalid_identifier"
	defectNoTimestamp       = "no_timestamp"
)

// reportDefect counts one repair and, throttled per defect class, names a unit that caused
// it. Not throttled per unit: many misbehaving units would flood the log with one fact.
func (r *Reader) reportDefect(defect, unit string) {
	obs.JournalEntryDefects.WithLabelValues(defect).Inc()
	gate, ok := r.defectWarn[defect]
	if !ok || !gate.Allow(defectWarnEvery) {
		return
	}
	switch defect {
	case defectInvalidUTF8:
		r.log.Warn("journal message is not valid UTF-8; the invalid bytes are replaced before export, so the exported body differs from what the producer wrote",
			"unit", unit, "defect", defect)
	case defectInvalidIdentifier:
		r.log.Warn("journal entry's syslog identifier is not valid UTF-8; the invalid bytes are replaced before export, so the exported name differs from what the producer wrote",
			"unit", unit, "defect", defect)
	default:
		r.log.Warn("journal entry carried no timestamp; the record is dated with this agent's clock at read time, not the producer's",
			"unit", unit, "defect", defect)
	}
}
