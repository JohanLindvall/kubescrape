// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const exceptionPrefix = "java.lang.IllegalStateException: "

// randomScript draws the next lines of one stream: a single line, a line in
// fragments or a stack trace.
func randomScript(rnd *rand.Rand, stream string, plan filePlan) (script []scriptLine) {
	filler := func() string { return strings.Repeat("x", rnd.IntN(40)) }
	switch kind := rnd.IntN(12); {
	case kind == 0 && rnd.IntN(4) == 0:
		return []scriptLine{{text: "#" + strings.Repeat("y", fileMaxEntry+oversizeSlack+rnd.IntN(3000)), oversized: true}}
	case kind < 4 && plan.containerd && stream != fileStreamRaw:
		for range 1 + rnd.IntN(4) {
			// A fragment that looks like a trace is held back by the second stage
			// when its run is given up.
			script = append(script, scriptLine{text: pick(rnd, "", "", exceptionPrefix) + "#" + filler(), partial: true})
		}
		return append(script, scriptLine{text: "#" + filler()})
	case kind < 7:
		script = append(script, scriptLine{text: exceptionPrefix + "#"})
		for range 1 + rnd.IntN(3) {
			script = append(script, scriptLine{text: "\tat #.run(App.java:1)"})
		}
		return script
	default:
		return []scriptLine{{text: "#" + filler()}}
	}
}

// write appends a few lines, the last one maybe without its end, and creates the
// log if there is none.
func (r *fileRun) write(rnd *rand.Rand) {
	if r.at == nil {
		r.at = &incarnation{id: len(r.incarnations), file: r.live}
		r.incarnations = append(r.incarnations, r.at)
		r.must(os.WriteFile(r.live, nil, 0o644))
		r.at.inode = inodeOfPath(r.t, r.live)
		r.note("create incarnation %d", r.at.id)
	}
	in := r.at
	text := in.rest
	first := len(r.lines)
	for range pick(rnd, 0, 1, 2, 5, 15) {
		if len(in.data)+len(text) > 0 && rnd.IntN(12) == 0 {
			text = append(text, '\n')
			continue
		}
		text = append(text, r.nextLine(rnd, int64(len(in.data)+len(text)))...)
	}
	cut := len(text)
	if len(text) > 0 && rnd.IntN(3) == 0 {
		cut = rnd.IntN(len(text) + 1)
	}
	text, in.rest = text[:cut:cut], text[cut:]
	// A head without a number would make two incarnations the same file.
	if len(in.lines) > 0 && len(text) > 0 {
		text = r.throughNumber(in.lines[0], text)
	}
	r.append(text)
	ids := "no line"
	if len(r.lines) > first {
		ids = fmt.Sprintf("lines %d-%d", first, len(r.lines)-1)
	}
	r.note("write %d bytes to incarnation %d (now %d; adds %s; unwritten %d)", len(text), in.id, len(in.data), ids, len(in.rest))
}

// throughNumber extends text, which is about to be written, until line l is on
// disk through its number, if it is touched at all.
func (r *fileRun) throughNumber(l *fileLine, text []byte) []byte {
	in := l.in
	all := slices.Concat(in.data, text, in.rest)
	end := l.start + int64(bytes.IndexByte(all[l.start:], '>')) + 1
	written := int64(len(in.data) + len(text))
	if written <= l.start || written >= end {
		return text
	}
	n := end - written
	text = append(text, in.rest[:n]...)
	in.rest = in.rest[n:]
	return text
}

func (r *fileRun) append(text []byte) {
	if len(text) == 0 {
		return
	}
	fh, err := os.OpenFile(r.at.file, os.O_APPEND|os.O_WRONLY, 0)
	r.must(err)
	_, err = fh.Write(text)
	r.must(err)
	r.must(fh.Close())
	r.stamp(r.at.file)
	r.at.data = append(r.at.data, text...)
}

// stamp gives a file the fake time, whose resolution is not up to the kernel.
func (r *fileRun) stamp(path string) {
	r.must(os.Chtimes(path, time.Now(), time.Now()))
}

// nextLine renders the next line of a random stream, to be written at offset at.
func (r *fileRun) nextLine(rnd *rand.Rand, at int64) []byte {
	stream := fileStreamRaw
	if r.plan.containerd {
		stream = pick(rnd, "stdout", "stdout", "stdout", "stderr", "stderr", "stderr", fileStreamRaw)
	}
	if len(r.scripts[stream]) == 0 {
		r.scripts[stream] = randomScript(rnd, stream, r.plan)
	}
	next := r.scripts[stream][0]
	r.scripts[stream] = r.scripts[stream][1:]

	l := &fileLine{id: len(r.lines), in: r.at, start: at, stream: stream, partial: next.partial, oversized: next.oversized}
	header := ""
	if stream != fileStreamRaw {
		tag := "F"
		if l.partial {
			tag = "P"
		}
		header = fmt.Sprintf("%s %s %s ", time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z07:00"), stream, tag)
	}
	raw := header + strings.Replace(next.text, "#", fmt.Sprintf("<%d>", l.id), 1) + "\n"
	l.body = at + int64(len(header))
	l.end = at + int64(len(raw))
	r.lines = append(r.lines, l)
	r.at.lines = append(r.at.lines, l)
	return []byte(raw)
}

// end closes the live incarnation. Its last line has its number on disk, so that
// the checks can tell whose fragment they see.
func (r *fileRun) end() *incarnation {
	in := r.at
	for _, l := range in.lines {
		if l.start < int64(len(in.data)) && !l.complete() {
			r.append(r.throughNumber(l, nil))
		}
	}
	in.rest = nil
	// Lines that never reached the disk do not exist.
	in.lines = slices.DeleteFunc(in.lines, func(l *fileLine) bool { return l.start >= int64(len(in.data)) })
	in.ended = true
	if r.epoch > 0 && !r.opened {
		r.orphan(in) // it goes before the restarted agent looks
	}
	return in
}

func (r *fileRun) rename() {
	if r.at == nil {
		return
	}
	in := r.end()
	r.rotations++
	in.file = fmt.Sprintf("%s.%d", r.live, r.rotations)
	r.must(os.Rename(r.live, in.file))
	r.at = nil
	r.note("rename incarnation %d away", in.id)
}

// truncate is copytruncate, without the copy that nothing reads.
func (r *fileRun) truncate() {
	if r.at == nil {
		return
	}
	in := r.end()
	in.truncated, in.file = true, ""
	r.must(os.Truncate(r.live, 0))
	r.stamp(r.live)
	r.at = &incarnation{id: len(r.incarnations), file: r.live, inode: in.inode}
	r.incarnations = append(r.incarnations, r.at)
	r.note("truncate incarnation %d, starting %d", in.id, r.at.id)
}

func (r *fileRun) deleteLive() {
	if r.at == nil {
		return
	}
	in := r.end()
	r.note("delete incarnation %d from the path", in.id)
	r.delete(in)
	r.at = nil
}

func (r *fileRun) deleteRotated(rnd *rand.Rand) {
	var rotated []*incarnation
	for _, in := range r.incarnations {
		if in != r.at && in.file != "" && !in.hidden {
			rotated = append(rotated, in)
		}
	}
	if len(rotated) == 0 {
		return
	}
	in := pick(rnd, rotated...)
	r.note("delete rotated incarnation %d", in.id)
	r.delete(in)
}

// delete unlinks a file. A second link outside the log directory keeps its inode
// number from being reused.
func (r *fileRun) delete(in *incarnation) {
	if !r.agentHolds(in) {
		in.unreachable = true
	}
	r.must(os.Rename(in.file, filepath.Join(r.dir, fileGraveyard, strconv.Itoa(in.id))))
	in.file, in.deleted = "", true
}

// agentHolds reports whether the agent has a descriptor on the incarnation.
func (r *fileRun) agentHolds(in *incarnation) bool {
	return slices.Contains(openInodesIn(r.t, r.dir), in.inode)
}

// hideRotated makes looking for the rotated files fail without proving them gone:
// the symlink loop in their place cannot be examined.
func (r *fileRun) hideRotated() {
	for _, in := range r.incarnations {
		if in != r.at && in.file != "" {
			r.move(in, filepath.Join(r.dir, fileHiddenDir))
			in.hidden = true
		}
	}
	loop := filepath.Join(r.logs, fileLoop)
	r.must(os.Symlink(loop, loop))
	r.hidden = true
	if r.stalledFrom.IsZero() {
		r.stalledFrom = time.Now()
	}
	r.note("rotated files become unreadable")
}

func (r *fileRun) showRotated() {
	if !r.hidden {
		return
	}
	for _, in := range r.incarnations {
		if !in.hidden {
			continue
		}
		in.hidden = false
		r.move(in, r.logs)
	}
	r.must(os.Remove(filepath.Join(r.logs, fileLoop)))
	r.hidden = false
	r.note("rotated files are readable again")
}

func (r *fileRun) move(in *incarnation, dir string) {
	to := filepath.Join(dir, filepath.Base(in.file))
	r.must(os.Rename(in.file, to))
	in.file = to
}
