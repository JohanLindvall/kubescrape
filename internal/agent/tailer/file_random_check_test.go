// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
)

// drop marks content whose entry the next scan drops, because the path is gone. Behind a
// dangling symlink the entry is kept (scanSets.unproven).
func (r *fileRun) drop(in *incarnation) {
	entry := r.storedPositions()[r.path]
	switch {
	case !in.stored:
		in.forgotten = true
	case !storesInode(entry, in.inode):
	case entry.Inode == in.inode && filepath.Dir(in.file) != r.logs && entry.FingerprintLen <= entry.Offset:
		// countDropped: nothing shows that it was longer.
		in.forgotten = true
	default:
		in.unreachable = true
	}
}

// orphan marks content that the agent can no longer find through its positions.
func (r *fileRun) orphan(in *incarnation) {
	switch {
	case in.stored:
	case storesInode(r.storedPositions()[r.path], in.inode):
		// The entry names what the inode held before a truncation, which is not
		// saved at once. openSegmentSource counts that it is not found.
		in.unreachable = true
	case r.discoveryLost, in.saveFailed:
		in.forgotten = true
	}
}

func storesInode(p checkpoint, inode uint64) bool {
	if p.Inode == inode {
		return true
	}
	for _, pending := range p.Pending {
		if pending.Inode == inode {
			return true
		}
	}
	return false
}

// allowLosses adds how many losses the current agent may count: one for each
// incarnation it may owe but not be able to read.
func (r *fileRun) allowLosses() {
	for _, in := range r.incarnations {
		if in.truncated || in.deleted || in.unreachable || !in.stored && in != r.at {
			r.lossesAllowed++
		}
	}
}

// ExportLogs is the collector.
func (r *fileRun) ExportLogs(_ context.Context, ld plog.Logs) error {
	if r.rejectNext > 0 {
		r.rejectNext--
		r.rejected += ld.LogRecordCount()
		r.receive(ld, "reject")
		return &otlpexport.HTTPStatusError{Code: 413}
	}
	if r.failNext > 0 {
		r.failNext--
		r.failedAttempts++
		r.epoch++
		for _, in := range r.incarnations {
			// What was read may have to be read again.
			in.cleanSweeps, in.readTo = 0, 0
		}
		r.note("  export fails")
		return errors.New("collector down")
	}
	r.accepted += ld.LogRecordCount()
	r.receive(ld, "deliver")
	return nil
}

func (r *fileRun) receive(ld plog.Logs, verb string) {
	var ids []string
	for _, rl := range ld.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, record := range sl.LogRecords().All() {
				ids = append(ids, r.checkRecord(record))
			}
		}
	}
	r.note("  %s %s", verb, strings.Join(ids, " "))
}

var lineNumber = regexp.MustCompile(`<(\d+)>`)

// checkRecord checks one record and settles its lines. It returns their numbers.
func (r *fileRun) checkRecord(record plog.LogRecord) string {
	body := record.Body().Str()
	stream, truncated := "", false
	if v, ok := record.Attributes().Get("log.iostream"); ok {
		stream = v.Str()
	}
	if v, ok := record.Attributes().Get(logchain.AttrTruncated); ok {
		truncated = v.Bool()
	}
	var ids []string
	var want strings.Builder
	var previous *fileLine
	oversized := false
	for _, match := range lineNumber.FindAllStringSubmatch(body, -1) {
		ids = append(ids, match[1])
		id, err := strconv.Atoi(match[1])
		if err != nil || id >= len(r.lines) {
			r.fail("only written lines are delivered", "%.80q", body)
			return "?"
		}
		l := r.lines[id]
		oversized = oversized || l.oversized
		if l.stream != stream {
			r.fail("a line keeps its stream", "line %d of %q came on %q", id, l.stream, stream)
		}
		if previous != nil {
			// The CRI stage passes a run without its last fragment on line by line,
			// and the lines may then be joined as a trace.
			givenUp := want.Len() < len(body) && body[want.Len()] == '\n'
			if !previous.partial || givenUp {
				want.WriteString("\n")
			}
			r.noteGap(previous, l)
		}
		want.WriteString(l.onDisk())
		r.settleLine(l)
		previous = l
	}
	switch {
	case previous == nil:
		r.fail("only written lines are delivered", "%.80q", body)
	case truncated && !oversized:
		r.fail("only oversized lines are cut", "%.80q", body)
	case !oversized && body != want.String():
		r.fail("a record is its lines", "got %.200q, want %.200q", body, want.String())
	}
	return strings.Join(ids, "+")
}

func (r *fileRun) settleLine(l *fileLine) {
	switch {
	case !l.settled:
		// The limiter and the size cap may let a line through on a second reading,
		// and a restart may find a file that no sweep noticed or that was given up.
		// A crash can lose the giving up too, if it could not be saved.
		givenUp := l.in.unreachable || l.in.forgotten && r.plan.failSaves
		if l.id < r.newest[l.stream] && l.in.seen && !givenUp && !l.oversized && !r.plan.rateDrop {
			r.fail("lines of a stream arrive in order", "line %d first came after line %d", l.id, r.newest[l.stream])
		}
	case l.settledEpoch == r.epoch:
		r.fail("no duplicates without a failed export or restart", "line %d", l.id)
	case l.end <= l.in.storedTo && !r.plan.rateDrop:
		r.fail("no duplicates of what the positions file covers", "line %d ends at %d, stored %d", l.id, l.end, l.in.storedTo)
	}
	l.settled, l.settledEpoch = true, r.epoch
	r.newest[l.stream] = max(r.newest[l.stream], l.id)
}

// noteGap remembers the lines of the stream that a record passed over.
func (r *fileRun) noteGap(from, to *fileLine) {
	if to.id <= from.id {
		r.fail("a record joins lines in order", "line %d follows %d", to.id, from.id)
		return
	}
	for _, l := range r.lines[from.id+1 : to.id] {
		if l.stream == from.stream {
			r.joinedGap = append(r.joinedGap, joinedGap{l, from, to})
		}
	}
}

// checkStored checks that every line before a stored position is settled, and every
// line of a file that the positions no longer name.
func (r *fileRun) checkStored() {
	entry, ok := r.storedPositions()[r.path]
	if ok {
		r.checkFrontier(entry.Inode, fingerprint{entry.FingerprintLen, entry.FingerprintHash}, entry.Offset)
		for _, p := range entry.Pending {
			r.checkFrontier(p.Inode, fingerprint{p.FingerprintLen, p.FingerprintHash}, p.From)
		}
	}
	if r.plan.rateDrop {
		return
	}
	for _, in := range r.incarnations {
		// Truncated content is given up on while its last lines are still in memory.
		if !in.stored || !in.ended || in.truncated || ok && storesInode(entry, in.inode) {
			continue
		}
		for _, l := range in.lines {
			if why, _ := r.excuse(l); !l.settled && l.complete() && !l.oversized && why == "" {
				r.fail("the positions name every file still owed",
					"incarnation %d is gone from them, but line %d was never delivered", in.id, l.id)
			}
		}
	}
}

func (r *fileRun) checkFrontier(inode uint64, fp fingerprint, offset int64) {
	if inode == 0 && offset == 0 {
		return // file.inode: none is known between a rotation and the next open
	}
	named := r.identify(inode, fp)
	if len(named) == 0 {
		r.fail("a stored position names its content", "inode %d with %d fingerprinted bytes is at %d", inode, fp.Len, offset)
	}
	if len(named) != 1 {
		return // without a fingerprint it can be the content before or after a truncation
	}
	in := named[0]
	in.stored = true
	if offset < in.storedTo {
		r.fail("a stored position does not go back", "incarnation %d went from %d to %d", in.id, in.storedTo, offset)
	}
	in.storedTo = max(in.storedTo, offset)
	if offset > int64(len(in.data)) || offset > 0 && offset < int64(len(in.data)) && in.data[offset-1] != '\n' {
		r.fail("a stored position is at a line's end", "incarnation %d of %d bytes is at %d", in.id, len(in.data), offset)
	}
	for _, l := range in.lines {
		if l.end <= offset && !l.settled && !l.oversized && !r.plan.rateDrop {
			r.fail("the stored position covers only settled lines",
				"incarnation %d is stored at %d, but line %d ending at %d was never delivered", in.id, offset, l.id, l.end)
		}
	}
}

// identify finds the contents a stored identity can mean.
func (r *fileRun) identify(inode uint64, fp fingerprint) (named []*incarnation) {
	for _, in := range r.incarnations {
		if in.inode != inode || fp.Len > int64(len(in.data)) {
			continue
		}
		h := fnv.New64a()
		_, _ = h.Write(in.data[:fp.Len])
		if fp.Len == 0 || h.Sum64() == fp.Hash {
			named = append(named, in)
		}
	}
	return named
}

// settle removes every obstacle and runs the agent until it has nothing left to do.
func (r *fileRun) settle() {
	r.note("settle")
	r.failNext, r.rejectNext = 0, 0
	r.showRotated()
	r.failSaves(false)
	if r.at == nil && r.mayReappear {
		// The agent waits for the path before it reads the rotated files.
		r.write(newRand(uint64(r.plan.seed)))
	}
	if r.at != nil && r.plan.finishLastLine {
		text := r.at.rest
		r.at.rest = nil
		r.append(text)
	}
	unsettled := ""
	for range fileMaxPasses {
		time.Sleep(1100 * time.Millisecond)
		r.pass(true, true)
		r.tl.saveCheckpoints()
		r.checkStored()
		if unsettled = r.unsettled(); unsettled == "" {
			break
		}
	}
	if unsettled != "" {
		r.fail("everything settles", "%s", unsettled)
		return
	}
	accepted := r.accepted
	for range 3 {
		time.Sleep(1100 * time.Millisecond)
		r.pass(true, true)
	}
	if r.accepted != accepted {
		r.fail("everything settles", "records are still exported")
	}
}

// unsettled says what the agent still owes or holds.
func (r *fileRun) unsettled() string {
	entry, stored := r.storedPositions()[r.path]
	open := openInodesIn(r.t, r.dir)
	if r.at == nil {
		if stored || len(open) > 0 {
			return fmt.Sprintf("the deleted log is still stored (%v) or open (%d descriptors)", stored, len(open))
		}
		return ""
	}
	// An unterminated line can still grow.
	end := int64(bytes.LastIndexByte(r.at.data, '\n') + 1)
	switch {
	case !stored || entry.Inode != r.at.inode:
		return "the live log is not stored"
	case len(entry.Pending) > 0:
		return fmt.Sprintf("%d rotated files are still owed: %+v", len(entry.Pending), entry.Pending)
	case entry.Offset != end:
		return fmt.Sprintf("the live log is stored at %d, its last line ends at %d", entry.Offset, end)
	case len(open) != 1 || open[0] != r.at.inode:
		return fmt.Sprintf("%d descriptors are open, want only the live log's", len(open))
	}
	return ""
}

// excuse says why a line may be missing. counted reports whether that must have
// been counted as a loss of its file.
func (r *fileRun) excuse(l *fileLine) (why string, counted bool) {
	in := l.in
	switch {
	case !in.ended:
		if !l.complete() {
			return "not finished", false
		}
		return "", false
	case !in.seen:
		return "came and went between two sweeps", false
	case in.truncated && l.end > in.readTo:
		// LogTornFinalLines: truncation losses appear nowhere.
		return "truncated", false
	case in.forgotten:
		return "no longer known after a crash", false
	case in.unreachable, in.deleted && len(r.incarnations) > maxCarriedFds+1:
		// reopen, openSegmentSource, chargeStall, countNeverOpened.
		return "unreadable", true
	}
	return "", false
}

// lossCounter is a set of the counters that may account for a missing line.
type lossCounter int

const (
	countedLost lossCounter = 1 << iota // the file, once for all its lines
	countedTorn
	countedOversized
	countedDropped
	countedAnywhere lossCounter = 1<<iota - 1
)

// check compares the lines that are missing with the losses counted.
func (r *fileRun) check() {
	r.allowLosses()
	now := readFileMetrics()
	counted := map[lossCounter]float64{
		countedLost:      now.lost - r.before.lost,
		countedTorn:      now.torn - r.before.torn,
		countedOversized: now.oversized - r.before.oversized,
		countedDropped:   now.dropped - r.before.dropped,
	}
	missing := map[lossCounter]int{}         // by the counters allowed for a line
	missingFiles := map[uint64]lossCounter{} // the same, by inode, when the file may be counted
	tornLines := 0
	for _, in := range r.incarnations {
		for _, l := range in.lines {
			torn := in.ended && !l.complete()
			if torn || in.truncated {
				tornLines++ // a truncation can tear any line that was read in part
			}
			if l.settled {
				continue
			}
			why, unreadable := r.excuse(l)
			if why != "" && !unreadable {
				continue
			}
			var by lossCounter
			if torn {
				by |= countedTorn
			}
			if l.oversized {
				by |= countedOversized
			}
			if !torn && r.plan.rateDrop {
				by |= countedDropped
			}
			switch {
			case unreadable:
				missingFiles[in.inode] |= by | countedLost
			case by != 0:
				missing[by]++
			default:
				r.fail("no line is missing", "line %d of incarnation %d, %d-%d of %d bytes, stream %q",
					l.id, in.id, l.start, l.end, len(in.data), l.stream)
			}
		}
	}
	for _, by := range missingFiles {
		missing[by]++
	}
	// Whichever counters are left out, the others must account for the lines that
	// only they can.
	for set := lossCounter(1); set <= countedAnywhere; set++ {
		need, have := 0, 0.0
		for by, n := range missing {
			if by&^set == 0 {
				need += n
			}
		}
		for by, n := range counted {
			if by&set != 0 {
				have += n
			}
		}
		if have < float64(need) {
			r.fail("a loss is counted", "%v counted, %d missing (counters %04b)", have, need, set)
		}
	}
	if n := counted[countedLost]; n > float64(r.lossesAllowed) {
		r.fail("no loss is counted without a cause", "%v lost files counted, at most %d expected", n, r.lossesAllowed)
	}
	if n := counted[countedTorn]; n > 0 && tornLines == 0 {
		r.fail("no loss is counted without a cause", "%v torn lines counted, none exists", n)
	}
	if n := now.impossible - r.before.impossible; n != 0 {
		r.fail("no errors are counted", "%v", n)
	}
	if n := now.entries - r.before.entries; n != float64(r.accepted) {
		r.fail("exported records are counted", "%v counted, %d accepted", n, r.accepted)
	}
	if n := now.rejected - r.before.rejected; n != float64(r.rejected) {
		r.fail("rejected records are counted", "%v counted, %d rejected", n, r.rejected)
	}
	for _, gap := range r.joinedGap {
		if why, _ := r.excuse(gap.line); why == "" && !gap.line.oversized && gap.line.complete() && !r.plan.rateDrop {
			r.fail("a record leaves out no line", "lines %d and %d were joined without line %d", gap.before.id, gap.after.id, gap.line.id)
		}
	}
}
