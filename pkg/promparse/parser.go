// SPDX-License-Identifier: MIT

// Package promparse is a streaming parser for the Prometheus text exposition
// format, classic and OpenMetrics, including the Prometheus 3 quoted UTF-8
// name syntax ({"my.metric",code="200"} 1, quoted label names, and quoted
// families on # TYPE/# HELP/# UNIT).
//
// It never buffers more than one line, so memory stays independent of the scrape size.
// Names and label values are interned and a pooled parser stays warm, so a large scrape
// parses in a handful of allocations.
//
// Basic use:
//
//	p := promparse.New(promparse.Options{})
//	malformed, err := p.Parse(body, func(s promparse.Sample) error {
//	    fmt.Println(s.Name, s.Labels, s.Value)
//	    return nil // Sample and its Labels are only valid during the callback
//	})
//
// On a hot path, take a parser from the pool instead — it keeps the intern
// tables and the read buffer warm across scrapes:
//
//	p := promparse.Get(promparse.Options{OpenMetrics: true, Exemplars: true})
//	defer promparse.Put(p)
//	malformed, err := p.Parse(body, emit)
package promparse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// MetricType is the declared type of a metric family (# TYPE line).
type MetricType int

// The family types a # TYPE line declares; TypeUntyped is a family without one.
const (
	TypeUntyped MetricType = iota
	TypeCounter
	TypeGauge
	TypeHistogram
	TypeSummary
)

// SampleRole classifies how one series sample participates in its family,
// derived from the family type and the series suffix.
type SampleRole int

const (
	// RoleGauge covers gauges and untyped series.
	RoleGauge SampleRole = iota
	// RoleCounter covers counter samples (with or without _total suffix).
	RoleCounter
	// RoleHistogramBucket is a histogram's _bucket series (one per le). A sample
	// named after a histogram FAMILY itself, which neither format defines, gets this
	// role too, with Name == Family, so that a consumer can refuse it. A summary's
	// quantile series carries the family name by definition.
	RoleHistogramBucket
	// RoleHistogramSum is a histogram's _sum series.
	RoleHistogramSum
	// RoleHistogramCount is a histogram's _count series.
	RoleHistogramCount
	// RoleSummaryQuantile is a summary's quantile series (one per quantile).
	RoleSummaryQuantile
	// RoleSummarySum is a summary's _sum series.
	RoleSummarySum
	// RoleSummaryCount is a summary's _count series.
	RoleSummaryCount
)

// Label is one label pair (excluding __name__).
type Label struct {
	Name  string
	Value string
}

// Exemplar is an OpenMetrics exemplar attached to a sample.
type Exemplar struct {
	Labels      []Label // valid only during the callback
	Value       float64
	TimestampMs int64 // 0 when absent
}

// CopyExemplar returns a deep copy of an exemplar, so it can outlive the emit
// callback that produced it (Sample, its Labels and its Exemplar all alias
// parser-owned memory that the next line reuses).
func CopyExemplar(e Exemplar) Exemplar {
	e.Labels = append([]Label(nil), e.Labels...)
	return e
}

// Sample is one parsed series sample.
type Sample struct {
	// Name is the full series name (e.g. "http_duration_bucket").
	Name string
	// Family is the metric family the sample belongs to (e.g.
	// "http_duration"); equal to Name for gauges/untyped series.
	Family string
	Role   SampleRole
	Labels []Label // valid only during the callback
	Value  float64
	// TimestampMs is 0 when the exposition carries no timestamp.
	TimestampMs int64
	// Exemplar is non-nil when the sample carries one and exemplar parsing
	// is enabled; valid only during the callback.
	Exemplar *Exemplar
	// Help and Unit are the family's "# HELP" text and "# UNIT" declarations, empty
	// when absent, repeated on every sample of the family. Unlike Labels and
	// Exemplar they outlive the callback.
	Help string
	Unit string
}

// MaxTrackedFamilies bounds the ENTRY COUNT of the TYPE table. It is exported for callers
// that keep a per-parse table of their own, such as a filter caching decisions by name.
// The table's bytes are bounded separately, by maxTypeBytes and maxFamilyNameBytes.
const MaxTrackedFamilies = 100_000

// maxFamilyNameBytes bounds ONE family name on a TYPE/HELP/UNIT line, so that a single
// absurd name cannot spend the whole maxTypeBytes budget and leave later families untyped.
// A TYPE line over it is counted malformed.
const maxFamilyNameBytes = 1024

// maxTypeBytes bounds the family names the TYPE table retains for one exposition: the count
// bound alone would let a small compressed response inflate to gigabytes. Past the budget a
// family classifies as untyped.
const maxTypeBytes = 1 << 20

// Interning bounds. A name or value over its length cap, or arriving once the table is
// full, is allocated normally.
//
// A pooled parser keeps the tables WARM across parses, and Get clears one only past HALF of
// a bound, so half a bound is what each pooled parser may retain. That is why the name
// table needs a byte bound as well.
const (
	maxInternedNames   = MaxTrackedFamilies
	maxInternedNameLen = 256
	// maxInternedNameBytes bounds the text the name table retains.
	maxInternedNameBytes = 1 << 20
	// MaxInternedValues bounds the label-value intern table; exported for the same
	// reason as MaxTrackedFamilies.
	MaxInternedValues   = 8192
	maxInternedValueLen = 128
)

// maxLongCacheBytes bounds the text the positional caches (lastKV, exLastKV) may hold in
// strings too LONG to intern. A slot keeps its string until a later line reaches that
// position, so without the bound, lines with a decreasing label count leave a near-line-size
// value at every position. Past it a long string is not remembered, which costs only an
// allocation.
const maxLongCacheBytes = 64 << 10

// MaxLabelsPerSample bounds the label count of ONE sample line; a line over it is dropped
// as malformed. The duplicate-name check is quadratic in the label count and no timeout
// interrupts it, so an unbounded line could stall a scraper for tens of seconds. Exported
// so that a parser of another format can apply the same bound.
const MaxLabelsPerSample = 4096

// MaxMetaBytes bounds the "# HELP"/"# UNIT" text retained for one exposition. Past it,
// later families carry no description or unit. Exported so that a parser of another format
// can apply the same bound.
const MaxMetaBytes = 1 << 20

const maxMetaBytes = MaxMetaBytes

// MaxExemplarLabelSetRunes is the OpenMetrics bound on one exemplar's label set: the
// combined length of names and values in code points, not bytes. Prometheus enforces it too.
//
// An exemplar over it is refused (counted by MalformedExemplars) and its sample kept.
// Exported so that a parser of another format can apply the same bound.
const MaxExemplarLabelSetRunes = 128

type familyMeta struct{ help, unit string }

// Parser parses one scrape body at a time. Not safe for concurrent use.
type Parser struct {
	maxLineBytes int
	// openMetrics switches timestamp units to seconds (float), honors the
	// "# EOF" terminator and allows exemplars.
	openMetrics bool
	// exemplars enables parsing of "# {...} v [ts]" exemplar suffixes
	// (OpenMetrics only).
	exemplars bool

	types map[string]MetricType
	// typeBytes is the text the TYPE table retains; see maxTypeBytes.
	typeBytes int
	names     map[string]string // interned metric/label names
	// nameBytes is the text the name table retains, zeroed wherever that is cleared.
	nameBytes int
	values    map[string]string // interned sample label values (never exemplar ones)
	// metas holds each family's HELP/UNIT; metaBytes is the text it retains, see
	// maxMetaBytes.
	metas     map[string]familyMeta
	metaBytes int
	// lastClass memoizes the previous line's classification by metric name. A
	// TYPE/HELP/UNIT line that CHANGES a table must invalidate it.
	lastClass   classified
	lastClassOK bool
	// lastMetric and the per-position lastKV skip the intern-map probe with a cheaper
	// memcmp, since consecutive lines are near-identical. Exemplar labels have their
	// own cache so as not to evict the sample labels'.
	lastMetric string
	lastKV     []lastKV
	exLastKV   []lastKV
	// longCacheBytes is what lastKV and exLastKV hold in strings too long to
	// intern; see maxLongCacheBytes.
	longCacheBytes int
	// labels and exLabels are reused between lines. CLEAR them before each reuse: a
	// mere reslice leaves entries referencing an earlier line's strings.
	labels   []Label
	exLabels []Label
	exemplar Exemplar
	scratch  []byte // for lines spanning bufio reads
	eof      bool   // saw "# EOF"
	// badExemplars counts this parse's unusable exemplar suffixes. Not part of the
	// malformed count, because their samples were emitted.
	badExemplars int
	// detail breaks this parse's malformed count down by cause.
	detail MalformedDetail
}

// MalformedDetail names the parts of one parse's malformed count that have an identifiable
// CAUSE. Over-long and truncated lines are about the body; duplicate and excess labels are
// faults in the target's exposition. Any other malformed line is only in the total that
// Parse returns.
type MalformedDetail struct {
	// OverLongLines is lines dropped for exceeding Options.MaxLineBytes, usually an
	// exporter emitting a runaway label value or missing a newline.
	OverLongLines int
	// TruncatedLines is the partial line left by a body that ended mid-stream (a read
	// error other than EOF). The scrape was cut, so later series are missing.
	TruncatedLines int
	// DuplicateLabels is sample lines dropped for repeating a label NAME. Prometheus
	// rejects the whole scrape for this; this parser drops the line.
	DuplicateLabels int
	// TooManyLabels is sample lines dropped for exceeding MaxLabelsPerSample.
	TooManyLabels int
}

// Any reports whether any cause was attributed.
func (d MalformedDetail) Any() bool {
	return d.OverLongLines != 0 || d.TruncatedLines != 0 || d.DuplicateLabels != 0 || d.TooManyLabels != 0
}

// DefaultMaxLineBytes bounds one physical line when Options leaves MaxLineBytes zero. It
// keeps memory constant against an endpoint that never emits a newline.
const DefaultMaxLineBytes = 1 << 20

// Options configure a parser. The zero value parses classic Prometheus text
// with the default line bound and no exemplars.
type Options struct {
	// MaxLineBytes skips physical lines longer than this
	// (0 = DefaultMaxLineBytes). Over-long lines are consumed and counted
	// malformed rather than returned.
	MaxLineBytes int
	// OpenMetrics selects OpenMetrics semantics — float-second timestamps,
	// the "# EOF" terminator — typically decided from the response
	// Content-Type.
	OpenMetrics bool
	// Exemplars additionally parses "# {...}" exemplar suffixes onto samples
	// (OpenMetrics only; ignored otherwise).
	Exemplars bool
}

// normLineBytes maps zero onto the default; read literally, it would skip every line.
func normLineBytes(maxLineBytes int) int {
	if maxLineBytes <= 0 {
		return DefaultMaxLineBytes
	}
	return maxLineBytes
}

// New creates a parser.
func New(opts Options) *Parser {
	return &Parser{
		maxLineBytes: normLineBytes(opts.MaxLineBytes),
		openMetrics:  opts.OpenMetrics,
		exemplars:    opts.OpenMetrics && opts.Exemplars,
		types:        make(map[string]MetricType),
		names:        make(map[string]string),
	}
}

// parserPool recycles parsers and their read buffers, keeping the intern tables warm.
var parserPool = sync.Pool{New: func() any {
	return &Pooled{
		p:      New(Options{}),
		reader: bufio.NewReaderSize(nil, parseBufSize),
	}
}}

const parseBufSize = 64 * 1024

// Pooled is a parser taken from the shared pool, with warm intern tables and a reusable read
// buffer. Obtain one with Get and return it with Put. Each Parse is one exposition.
type Pooled struct {
	p      *Parser
	reader *bufio.Reader
}

// Get returns a pooled parser configured for one parse. Return it with Put
// when the parse is done; the parser must not be used afterwards.
func Get(opts Options) *Pooled {
	pp := parserPool.Get().(*Pooled)
	pp.reset(opts)
	return pp
}

// reset is Get's half of a pool round trip, separate so that tests can recycle one parser
// deterministically.
func (pp *Pooled) reset(opts Options) {
	p := pp.p
	p.maxLineBytes = normLineBytes(opts.MaxLineBytes)
	p.openMetrics = opts.OpenMetrics
	p.exemplars = opts.OpenMetrics && opts.Exemplars
	p.releaseLineRefs()
	// The per-exposition tables are reset by every parse, in parseFrom.
	if len(p.names) >= maxInternedNames/2 || p.nameBytes >= maxInternedNameBytes/2 {
		clear(p.names)
		p.nameBytes = 0
	}
	if len(p.values) >= MaxInternedValues/2 {
		clear(p.values)
	}
}

// Put returns a pooled parser for reuse.
func Put(pp *Pooled) {
	pp.release()
	parserPool.Put(pp)
}

// release is Put's half of a pool round trip; see reset.
func (pp *Pooled) release() {
	pp.reader.Reset(nil) // drop the response body reference
	// A parser can sit in the pool for long, so drop every string of the last scrape
	// except the intern tables'.
	pp.p.releaseLineRefs()
	pp.p.resetTypes()
	pp.p.resetMeta()
}

// releaseLineRefs drops every string reference in the per-line reuse state. It clears each
// buffer's whole CAPACITY, because a reslice alone keeps the strings alive.
func (p *Parser) releaseLineRefs() {
	p.lastMetric = ""
	// The memo aliases the last metric name, which may be line-sized, and meta text.
	p.lastClass, p.lastClassOK = classified{}, false
	clear(p.lastKV[:cap(p.lastKV)])
	p.lastKV = p.lastKV[:0]
	clear(p.exLastKV[:cap(p.exLastKV)])
	p.exLastKV = p.exLastKV[:0]
	p.longCacheBytes = 0
	clear(p.labels[:cap(p.labels)])
	p.labels = p.labels[:0]
	clear(p.exLabels[:cap(p.exLabels)])
	p.exLabels = p.exLabels[:0]
	p.exemplar = Exemplar{}
}

// Parse reads one exposition from r through the pooled reader, invoking emit for every
// sample (see Parser.Parse).
func (pp *Pooled) Parse(r io.Reader, emit func(Sample) error) (int, error) {
	pp.reader.Reset(r)
	return pp.p.parseFrom(pp.reader, emit)
}

// MalformedExemplars reports the last parse's unusable exemplar suffixes (see
// Parser.MalformedExemplars). Read it before Put.
func (pp *Pooled) MalformedExemplars() int { return pp.p.MalformedExemplars() }

// MalformedDetail breaks the last parse's malformed count down by cause (see
// Parser.MalformedDetail). Read it before Put.
func (pp *Pooled) MalformedDetail() MalformedDetail { return pp.p.MalformedDetail() }

// lastKV caches the previous line's name and value at one label position.
type lastKV struct {
	name, value string
}

// internName returns a canonical string for a metric or label name, allocating only for one
// not seen before.
func (p *Parser) internName(b []byte) string {
	if len(b) > maxInternedNameLen {
		return string(b)
	}
	if s, ok := p.names[string(b)]; ok {
		return s
	}
	s := string(b)
	if len(p.names) < maxInternedNames && p.nameBytes+len(s) <= maxInternedNameBytes {
		p.names[s] = s
		p.nameBytes += len(s)
	}
	return s
}

// internValue returns a canonical string for a label value, or false for invalid UTF-8.
// Every string in the table is valid, so only a value not in it is checked.
func (p *Parser) internValue(b []byte) (string, bool) {
	if len(b) > maxInternedValueLen {
		return string(b), utf8.Valid(b)
	}
	if s, ok := p.values[string(b)]; ok {
		return s, true
	}
	if !utf8.Valid(b) {
		return "", false
	}
	s := string(b)
	if p.values == nil {
		p.values = make(map[string]string, 256)
	}
	if len(p.values) < MaxInternedValues {
		p.values[s] = s
	}
	return s, true
}

// Byte classes of an UNQUOTED name. A label name takes no colon, and neither kind starts
// with a digit. Quoted names take any valid UTF-8.
const (
	metricNameByte = 1 << iota
	labelNameByte
)

var nameBytes = func() (t [256]uint8) {
	for _, r := range [][2]byte{{'a', 'z'}, {'A', 'Z'}, {'0', '9'}, {'_', '_'}} {
		for c := r[0]; c <= r[1]; c++ {
			t[c] = metricNameByte | labelNameByte
		}
	}
	t[':'] = metricNameByte
	return t
}()

// nameLen returns the length of the unquoted name of the given class that b starts with, 0
// when there is none. The caller must check the byte after it.
func nameLen(b []byte, class uint8) int {
	if len(b) == 0 || (b[0] >= '0' && b[0] <= '9') {
		return 0
	}
	i := 0
	for i < len(b) && nameBytes[b[i]]&class != 0 {
		i++
	}
	return i
}

// InvalidUTF8Replacement stands in for invalid bytes in HELP and UNIT text. Names and label
// values are refused instead: substituting there could merge distinct series.
const InvalidUTF8Replacement = "\uFFFD"

// skipSpaceTab trims leading spaces and tabs. bytes.TrimLeft builds a set per call, which
// dominated parse CPU.
func skipSpaceTab(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\t') {
		b = b[1:]
	}
	return b
}

// trimSeparator drops the single blank that ends a directive's family token. Only one: any
// further indentation belongs to the HELP text.
func trimSeparator(b []byte) []byte {
	if len(b) > 0 && (b[0] == ' ' || b[0] == '\t') {
		return b[1:]
	}
	return b
}

// Parse reads the exposition text from r, invoking emit for every sample.
// The Sample (including Labels and Exemplar) is only valid during the
// callback. A non-nil error from emit aborts the parse. Malformed lines are
// skipped, counted and reported; a malformed count with a nil error means a
// partially usable scrape.
func (p *Parser) Parse(r io.Reader, emit func(Sample) error) (malformed int, err error) {
	return p.parseFrom(bufio.NewReaderSize(r, parseBufSize), emit)
}

// MalformedExemplars reports how many exemplar suffixes of the last parse were unparseable
// or refused (MaxExemplarLabelSetRunes). Their samples were emitted intact, so this counts
// lost annotations, not lost data. Always 0 unless Options.Exemplars is in effect.
func (p *Parser) MalformedExemplars() int { return p.badExemplars }

// MalformedDetail reports which causes the last parse's malformed count can be attributed
// to. The sum of its fields never exceeds the count Parse returned.
func (p *Parser) MalformedDetail() MalformedDetail { return p.detail }

// resetTypes drops the TYPE declarations together with their byte charge: a charge left over
// a cleared table would refuse to type the next exposition's families.
func (p *Parser) resetTypes() {
	clear(p.types)
	p.typeBytes = 0
}

// resetMeta drops the HELP/UNIT declarations and the classification memo built from them.
func (p *Parser) resetMeta() {
	clear(p.metas)
	p.metaBytes = 0
	p.lastClass, p.lastClassOK = classified{}, false
}

func (p *Parser) parseFrom(br *bufio.Reader, emit func(Sample) error) (malformed int, err error) {
	// Each parse is one exposition. Reset here, the one function both entry points
	// run, or a stale "# EOF" would end the next exposition early.
	p.eof = false
	p.resetTypes()
	p.resetMeta()
	p.badExemplars = 0
	p.detail = MalformedDetail{}
	for {
		line, tooLong, rerr := p.readLine(br)
		// After a read error other than EOF the line is a PREFIX, whose cut-off number
		// would parse as a smaller, plausible one. Only EOF completes an unterminated
		// line.
		truncated := rerr != nil && !errors.Is(rerr, io.EOF)
		if tooLong || (truncated && len(line) > 0) {
			malformed++
			if tooLong {
				p.detail.OverLongLines++
			} else {
				p.detail.TruncatedLines++
			}
		} else if len(line) > 0 {
			if ok := p.parseLine(line, emit, &err); err != nil {
				return malformed, err
			} else if !ok {
				malformed++
			}
			if p.eof {
				return malformed, nil
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return malformed, nil
			}
			return malformed, rerr
		}
	}
}

// readLine returns the next line without its trailing newline. Lines longer than
// maxLineBytes are consumed and flagged.
func (p *Parser) readLine(br *bufio.Reader) (line []byte, tooLong bool, err error) {
	p.scratch = p.scratch[:0]
	for {
		chunk, rerr := br.ReadSlice('\n')
		// !tooLong is needed: an over-long first chunk leaves scratch empty, and the
		// line's short tail would then be returned as a complete line.
		if !tooLong && len(p.scratch) == 0 && rerr == nil {
			// The bound excludes the terminator, so that a line is judged alike
			// with and without one.
			if line := trimEOL(chunk); len(line) <= p.maxLineBytes {
				return line, false, nil
			}
			return nil, true, nil
		}
		n := len(chunk)
		if rerr == nil {
			n = len(trimEOL(chunk)) // exclude the terminator, as above
		}
		if len(p.scratch)+n <= p.maxLineBytes {
			p.scratch = append(p.scratch, chunk...)
		} else {
			tooLong = true
		}
		switch {
		case rerr == nil:
			if tooLong {
				return nil, true, nil
			}
			return trimEOL(p.scratch), false, nil
		case errors.Is(rerr, bufio.ErrBufferFull):
			continue
		default:
			if tooLong {
				return nil, true, rerr
			}
			return trimEOL(p.scratch), false, rerr
		}
	}
}

func trimEOL(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

// parseLine handles one line; ok is false for malformed sample lines.
func (p *Parser) parseLine(line []byte, emit func(Sample) error, emitErr *error) bool {
	line = skipSpaceTab(line)
	if len(line) == 0 {
		return true
	}
	if line[0] == '#' {
		return p.parseComment(line)
	}

	s, ok := p.parseSample(line)
	if !ok {
		return false
	}
	c := p.classifyCached(s.Name)
	s.Role, s.Family, s.Help, s.Unit = c.role, c.family, c.help, c.unit
	if err := emit(s); err != nil {
		*emitErr = err
	}
	return true
}

// nextField returns the next space/tab-delimited token and the remainder after it.
func nextField(b []byte) (tok, rest []byte) {
	b = skipSpaceTab(b)
	i := 0
	for i < len(b) && b[i] != ' ' && b[i] != '\t' {
		i++
	}
	return b[:i], b[i:]
}

// parseComment records # TYPE, # HELP and # UNIT declarations and the OpenMetrics # EOF.
// It reports false for a malformed TYPE line and for a HELP or UNIT line whose family name
// is unusable. One without a family declares nothing, and other comments are free text,
// which in the classic format includes UNIT.
func (p *Parser) parseComment(line []byte) bool {
	_, rest := nextField(line) // the leading "#" token
	directive, rest := nextField(rest)
	switch {
	case p.openMetrics && string(directive) == "EOF": // no alloc
		if len(skipSpaceTab(rest)) == 0 {
			p.eof = true
		}
	case string(directive) == "HELP":
		bare, family, text, ok := familyTokenRaw(rest)
		if !ok {
			return len(skipSpaceTab(rest)) == 0
		}
		text = trimSeparator(text)
		if len(text) == 0 {
			break // declares nothing
		}
		// Recognise an unchanged redeclaration before materialising the strings:
		// some exporters repeat HELP before every sample. Escaped text takes the slow
		// path, because its bytes are not its value.
		if bare != nil && bytes.IndexByte(text, '\\') < 0 {
			if m, seen := p.metas[string(bare)]; seen && m.help == string(text) {
				break
			}
		}
		if bare != nil {
			family = string(bare)
		}
		p.setMeta(family, strings.ToValidUTF8(unescapeHelp(text), InvalidUTF8Replacement), "")
	case string(directive) == "UNIT":
		// Carried VERBATIM into the OTLP unit: translating to UCUM would be a guess.
		family, rem, ok := familyToken(rest)
		if !ok {
			return !p.openMetrics || len(skipSpaceTab(rest)) == 0
		}
		unit, rem := nextField(rem)
		if len(unit) > 0 && len(skipSpaceTab(rem)) == 0 {
			p.setMeta(family, "", strings.ToValidUTF8(string(unit), InvalidUTF8Replacement))
		}
	case string(directive) == "TYPE":
		bare, family, rest, ok := familyTokenRaw(rest)
		typ, rest := nextField(rest)
		if !ok || len(typ) == 0 || len(skipSpaceTab(rest)) != 0 {
			return false // malformed TYPE: counted
		}
		t := metricTypeOf(typ)
		var old MetricType
		var seen bool
		if bare != nil {
			old, seen = p.types[string(bare)] // no allocation
		} else {
			old, seen = p.types[family]
		}
		if seen && old == t {
			// An unchanged redeclaration, which some exporters repeat before every
			// sample, must neither copy the name nor invalidate the memo.
			return true
		}
		if bare != nil {
			family = string(bare)
		}
		// Charge per NEW key, not per line, or an exporter repeating its TYPE lines
		// would spend the budget on one family. The map keeps the original key string.
		if !seen {
			if len(p.types) >= MaxTrackedFamilies || p.typeBytes+len(family) > maxTypeBytes {
				return true // over the table bound: not malformed
			}
			p.typeBytes += len(family)
		}
		p.types[family] = t
		p.lastClassOK = false // the memo may hold the family just retyped
	}
	return true
}

// metricTypeOf maps a TYPE line's type token; anything unrecognised is untyped, as in
// Prometheus.
func metricTypeOf(typ []byte) MetricType {
	switch string(typ) {
	case "counter":
		return TypeCounter
	case "gauge":
		return TypeGauge
	case "histogram":
		return TypeHistogram
	case "summary":
		return TypeSummary
	default:
		return TypeUntyped
	}
}

// familyToken reads the family name after a TYPE/HELP/UNIT directive, bare or in the
// Prometheus 3 quoted form. The name is UNESCAPED, to match what quoted sample lines
// produce, and refused past maxFamilyNameBytes. It always allocates; the TYPE and HELP arms,
// which exporters may repeat per sample, use familyTokenRaw.
func familyToken(rest []byte) (string, []byte, bool) {
	bare, name, rem, ok := familyTokenRaw(rest)
	if ok && bare != nil {
		name = string(bare)
	}
	return name, rem, ok
}

// familyTokenRaw is familyToken without materialising a BARE name: bare is a view into the
// line, valid until the next one, to probe a table with before copying. A quoted name is
// decoded into name, with bare nil.
func familyTokenRaw(rest []byte) (bare []byte, name string, rem []byte, ok bool) {
	rest = skipSpaceTab(rest)
	if len(rest) > 0 && rest[0] == '"' {
		fam, rem, ok := parseQuotedSlow(rest[1:])
		return nil, fam, rem, ok && fam != "" && len(fam) <= maxFamilyNameBytes
	}
	tok, rem := nextField(rest)
	if len(tok) == 0 || len(tok) > maxFamilyNameBytes || nameLen(tok, metricNameByte) != len(tok) {
		return nil, "", rem, false
	}
	return tok, "", rem, true
}

// setMeta records a family's HELP text or UNIT; an empty string leaves that field alone.
func (p *Parser) setMeta(family string, help, unit string) {
	if help == "" && unit == "" {
		return
	}
	m, seen := p.metas[family]
	if help == "" {
		help = m.help
	}
	if unit == "" {
		unit = m.unit
	}
	if seen && help == m.help && unit == m.unit {
		// Nothing new is retained, so neither charge the budget nor invalidate the
		// memo.
		return
	}
	// Charge only what is newly RETAINED, the key on first insert plus the text's
	// growth, not each declaration: an exporter repeating its HELP would otherwise
	// exhaust the budget and strip later families of description and unit.
	add := len(help) + len(unit) - len(m.help) - len(m.unit)
	if !seen {
		if len(p.metas) >= MaxTrackedFamilies {
			return // over the table bound
		}
		add += len(family)
	}
	if add > 0 && p.metaBytes+add > maxMetaBytes {
		return
	}
	p.metaBytes += add
	if p.metas == nil {
		p.metas = make(map[string]familyMeta, 16)
	}
	p.metas[family] = familyMeta{help: help, unit: unit}
	p.lastClassOK = false // the memo may hold this family
}

// unescapeHelp decodes the escapes allowed in HELP text: \\ and \n, plus OpenMetrics' \",
// which is accepted in classic text too.
func unescapeHelp(b []byte) string {
	i := bytes.IndexByte(b, '\\')
	if i < 0 {
		return string(b)
	}
	var sb strings.Builder
	sb.Grow(len(b))
	sb.Write(b[:i])
	for ; i < len(b); i++ {
		// A trailing lone backslash is kept as text; a quoted value fails instead.
		if b[i] != '\\' || i+1 >= len(b) {
			sb.WriteByte(b[i])
			continue
		}
		i++
		writeUnescaped(&sb, b[i])
	}
	return sb.String()
}

// writeUnescaped writes the decoding of `\c`: \n, \\ and \" decode, and any other escape is
// kept verbatim. HELP text and quoted values share it so that they cannot disagree.
func writeUnescaped(sb *strings.Builder, c byte) {
	switch c {
	case 'n':
		sb.WriteByte('\n')
	case '\\', '"':
		sb.WriteByte(c)
	default:
		sb.WriteByte('\\')
		sb.WriteByte(c)
	}
}

type classified struct {
	name, family, help, unit string
	role                     SampleRole
}

// classifyCached resolves a metric name through the last-line memo. The returned pointer is
// that memo: read it before the next line.
func (p *Parser) classifyCached(name string) *classified {
	if !p.lastClassOK || name != p.lastClass.name {
		c := classified{name: name}
		c.role, c.family = p.classify(name)
		if len(p.metas) > 0 {
			m := p.metas[c.family]
			c.help, c.unit = m.help, m.unit
		}
		p.lastClass, p.lastClassOK = c, true
	}
	return &p.lastClass
}

// classify resolves the sample role and family from the TYPE table, accounting for the
// _bucket/_sum/_count/_total suffixes.
func (p *Parser) classify(name string) (SampleRole, string) {
	if t, ok := p.types[name]; ok {
		switch t {
		case TypeCounter:
			return RoleCounter, name
		case TypeSummary:
			return RoleSummaryQuantile, name
		case TypeHistogram:
			// See RoleHistogramBucket. As a gauge it would claim the OTLP name, and
			// the family's histogram points would collide with it.
			return RoleHistogramBucket, name
		default:
			return RoleGauge, name
		}
	}
	if base, found := strings.CutSuffix(name, "_bucket"); found {
		if p.types[base] == TypeHistogram {
			return RoleHistogramBucket, base
		}
	}
	if base, found := strings.CutSuffix(name, "_sum"); found {
		switch p.types[base] {
		case TypeHistogram:
			return RoleHistogramSum, base
		case TypeSummary:
			return RoleSummarySum, base
		}
	}
	if base, found := strings.CutSuffix(name, "_count"); found {
		switch p.types[base] {
		case TypeHistogram:
			return RoleHistogramCount, base
		case TypeSummary:
			return RoleSummaryCount, base
		}
	}
	if base, found := strings.CutSuffix(name, "_total"); found {
		if p.types[base] == TypeCounter {
			return RoleCounter, base
		}
	}
	return RoleGauge, name
}

// parseSample parses
//
//	name{labels} value [timestamp] [# {exemplar-labels} value [timestamp]]
func (p *Parser) parseSample(line []byte) (Sample, bool) {
	var s Sample

	// Consecutive lines share the name; one memcmp skips the byte scan.
	i := 0
	if n := len(p.lastMetric); n > 0 && n < len(line) && string(line[:n]) == p.lastMetric {
		switch line[n] {
		case '{', ' ', '\t':
			i = n
			s.Name = p.lastMetric
		}
	}
	if s.Name == "" {
		i = nameLen(line, metricNameByte)
		if i == 0 {
			// The Prometheus 3 quoted form: {"my.metric",label="v"} 1
			return p.parseQuotedNameSample(line)
		}
		if i < len(line) && line[i] != '{' && line[i] != ' ' && line[i] != '\t' {
			return s, false
		}
		if string(line[:i]) == p.lastMetric {
			s.Name = p.lastMetric
		} else {
			s.Name = p.internName(line[:i])
			p.lastMetric = s.Name
		}
	}
	rest := line[i:]
	// Classic exposition allows blanks before the label block; OpenMetrics does
	// not, so there it stays a parse error.
	if !p.openMetrics && len(rest) > 0 && rest[0] != '{' {
		rest = skipSpaceTab(rest)
	}

	clear(p.labels)
	p.labels = p.labels[:0]
	if len(rest) > 0 && rest[0] == '{' {
		var ok bool
		rest, ok = p.parseLabels(rest[1:], &p.labels, &p.lastKV, &p.detail, true)
		if !ok {
			return s, false
		}
	}
	s.Labels = p.labels
	// Not `return s, p.finishSample(&s, rest)`: the call mutates s, and Go does not
	// specify whether the returned copy is taken before or after it.
	ok := p.finishSample(&s, rest)
	return s, ok
}

// parseQuotedNameSample parses the Prometheus 3 quoted-name form, where the metric name is
// the first (bare, quoted) entry of the brace block:
//
//	{"my.metric",code="200","my.label"="v"} 1 [ts]
//
// A quoted first entry followed by '=' is a label, and a block without a name entry is
// malformed. This is a cold path, so the name skips the last-seen cache.
func (p *Parser) parseQuotedNameSample(line []byte) (Sample, bool) {
	var s Sample
	if len(line) < 2 || line[0] != '{' {
		return s, false
	}
	rest := skipSpaceTab(line[1:])
	if len(rest) == 0 || rest[0] != '"' {
		return s, false
	}
	name, rem, ok := p.parseQuoted(rest[1:], nil, true)
	if !ok || name == "" {
		return s, false
	}
	rem = skipSpaceTab(rem)
	if len(rem) == 0 || (rem[0] != ',' && rem[0] != '}') {
		return s, false // before a '=' it is a label, and the block has no name
	}
	s.Name = name
	if rem[0] == ',' {
		rem = rem[1:]
	}
	clear(p.labels)
	p.labels = p.labels[:0]
	rem, ok = p.parseLabels(rem, &p.labels, &p.lastKV, &p.detail, true)
	if !ok {
		return s, false
	}
	s.Labels = p.labels
	// Sequenced as in parseSample.
	ok = p.finishSample(&s, rem)
	return s, ok
}

// finishSample parses the value, optional timestamp and optional exemplar. It takes s by
// pointer because copying the wide struct per sample is costly.
func (p *Parser) finishSample(s *Sample, rest []byte) bool {
	var ok bool
	s.Value, rest, ok = p.parseFloatToken(rest)
	if !ok {
		return false
	}

	rest = skipSpaceTab(rest)
	if len(rest) > 0 && rest[0] != '#' {
		s.TimestampMs, rest, ok = p.parseTimestampToken(rest)
		if !ok {
			return false
		}
		rest = skipSpaceTab(rest)
	}

	// Optional exemplar (OpenMetrics).
	if len(rest) > 0 {
		if rest[0] != '#' || !p.openMetrics {
			return false
		}
		// Options.Exemplars decides whether an exemplar ATTACHES, never whether the
		// line is VALID: a sample must not be lost to a broken annotation. A broken
		// one is counted, but only with the option on, so that the off path does not
		// parse it.
		if p.exemplars {
			if ex, ok := p.parseExemplar(rest[1:]); ok {
				s.Exemplar = ex
			} else {
				p.badExemplars++
			}
		}
	}
	return true
}

// parseExemplar parses "{labels} value [timestamp]" into the parser's reusable exemplar.
func (p *Parser) parseExemplar(rest []byte) (*Exemplar, bool) {
	rest = skipSpaceTab(rest)
	if len(rest) == 0 || rest[0] != '{' {
		return nil, false
	}
	clear(p.exLabels)
	p.exLabels = p.exLabels[:0]
	rest, ok := p.parseLabels(rest[1:], &p.exLabels, &p.exLastKV, nil, false)
	if !ok {
		return nil, false
	}
	if !exemplarLabelsFit(p.exLabels) {
		return nil, false
	}
	p.exemplar = Exemplar{Labels: p.exLabels}
	p.exemplar.Value, rest, ok = p.parseFloatToken(rest)
	if !ok {
		return nil, false
	}
	rest = skipSpaceTab(rest)
	if len(rest) > 0 {
		p.exemplar.TimestampMs, rest, ok = p.parseTimestampToken(rest)
		if !ok || len(skipSpaceTab(rest)) > 0 {
			return nil, false
		}
	}
	return &p.exemplar, true
}

func exemplarLabelsFit(labels []Label) bool {
	runes := 0
	for _, l := range labels {
		runes += utf8.RuneCountInString(l.Name) + utf8.RuneCountInString(l.Value)
		if runes > MaxExemplarLabelSetRunes {
			return false
		}
	}
	return true
}

// goOnlyFloatSyntax reports whether a token uses float syntax that strconv.ParseFloat accepts
// and the exposition format does not: digit separators (`1_000`) and hexadecimal floats
// (`0x1p-3`). Prometheus rejects both.
func goOnlyFloatSyntax(tok []byte) bool {
	for i := range tok {
		switch tok[i] {
		case '_', 'x', 'X':
			return true
		}
	}
	return false
}

func (p *Parser) parseFloatToken(rest []byte) (float64, []byte, bool) {
	tok, rest := nextField(rest)
	if len(tok) == 0 || goOnlyFloatSyntax(tok) {
		return 0, nil, false
	}
	v, err := strconv.ParseFloat(string(tok), 64)
	if err != nil {
		return 0, nil, false
	}
	return v, rest, true
}

// parseTimestampToken reads one timestamp token, integer milliseconds in the classic format
// or fractional seconds in OpenMetrics, and returns milliseconds.
func (p *Parser) parseTimestampToken(rest []byte) (int64, []byte, bool) {
	raw, rest := nextField(rest)
	if len(raw) == 0 || goOnlyFloatSyntax(raw) {
		return 0, nil, false
	}
	tok := string(raw)
	if p.openMetrics {
		f, err := strconv.ParseFloat(tok, 64)
		if err != nil || math.IsNaN(f) || f*1000 < math.MinInt64 || f*1000 >= math.MaxInt64 {
			// Out of int64 range, the conversion would be garbage. The bounds also
			// cover ±Inf.
			return 0, nil, false
		}
		return int64(f * 1000), rest, true
	}
	ts, err := strconv.ParseInt(tok, 10, 64)
	if err != nil {
		return 0, nil, false
	}
	return ts, rest, true
}

// parseLabels parses the label pairs after '{' into dst and returns the remainder after the
// closing '}'. cache is the positional last-seen table for this kind of label block.
//
// For an EXEMPLAR block, detail is nil and internValues false. A broken exemplar drops no
// sample line, so it must not count in MalformedDetail, and its values (trace and span IDs)
// never repeat, so interning them would crowd the sample values out of the shared table.
func (p *Parser) parseLabels(rest []byte, dst *[]Label, cache *[]lastKV, detail *MalformedDetail, internValues bool) ([]byte, bool) {
	for {
		rest = skipSpaceTab(rest)
		if len(rest) == 0 {
			return nil, false
		}
		if rest[0] == '}' {
			return rest[1:], true
		}
		pos := len(*dst)
		if pos == len(*cache) {
			*cache = append(*cache, lastKV{})
		}
		last := &(*cache)[pos]
		// Consecutive lines repeat names positionally; one memcmp skips the byte
		// scan. A quoted name is rare and skips that cache.
		var name string
		if rest[0] == '"' {
			v, rem, qok := p.parseQuoted(rest[1:], nil, true)
			if !qok || v == "" {
				return nil, false
			}
			name = v
			rest = skipSpaceTab(rem)
		} else {
			var i int
			if n := len(last.name); n > 0 && n < len(rest) && rest[n] == '=' && string(rest[:n]) == last.name {
				name = last.name
				i = n
			} else {
				// Any other byte than '=' or a blank after the name fails below.
				i = nameLen(rest, labelNameByte)
				if i == 0 {
					return nil, false
				}
				if string(rest[:i]) == last.name { // no alloc
					name = last.name
				} else {
					name = p.internName(rest[:i])
					p.cacheString(&last.name, name, maxInternedNameLen)
				}
			}
			rest = skipSpaceTab(rest[i:])
		}
		if len(rest) == 0 || rest[0] != '=' {
			return nil, false
		}
		rest = skipSpaceTab(rest[1:])
		if len(rest) == 0 || rest[0] != '"' {
			return nil, false
		}
		value, rem, ok := p.parseQuoted(rest[1:], last, internValues)
		if !ok {
			return nil, false
		}
		// A duplicate label name is malformed: accepted, it would yield duplicate
		// data points downstream. Prometheus rejects the WHOLE scrape for it. The
		// ceiling comes first, because this scan is quadratic.
		if len(*dst) >= MaxLabelsPerSample {
			if detail != nil {
				detail.TooManyLabels++
			}
			return nil, false
		}
		for i := range *dst {
			if (*dst)[i].Name == name {
				if detail != nil {
					detail.DuplicateLabels++
				}
				return nil, false
			}
		}
		*dst = append(*dst, Label{Name: name, Value: value})
		rest = skipSpaceTab(rem)
		if len(rest) > 0 && rest[0] == ',' {
			rest = rest[1:]
		}
	}
}

// parseQuoted parses an escaped value after the opening quote, returning it and the
// remainder after the closing one; invalid UTF-8 is refused. last is the positional cache slot, nil for a quoted NAME.
// intern is false for exemplar values (see parseLabels).
func (p *Parser) parseQuoted(rest []byte, last *lastKV, intern bool) (string, []byte, bool) {
	// IndexByte, not bytes.Cut: this is the per-label hot path, and the index
	// serves three slices below. Any backslash takes the slow path.
	i := bytes.IndexByte(rest, '"') //nolint:modernize // see above
	if i < 0 {
		return "", nil, false
	}
	if bytes.IndexByte(rest[:i], '\\') >= 0 {
		return parseQuotedSlow(rest)
	}
	if last != nil && string(rest[:i]) == last.value {
		return last.value, rest[i+1:], true
	}
	var v string
	var ok bool
	if intern {
		v, ok = p.internValue(rest[:i])
	} else {
		v, ok = string(rest[:i]), utf8.Valid(rest[:i])
	}
	if !ok {
		return "", nil, false
	}
	if last != nil {
		p.cacheString(&last.value, v, maxInternedValueLen)
	}
	return v, rest[i+1:], true
}

// cacheString stores s in one positional-cache slot. A string longer than internable is
// charged to maxLongCacheBytes; past that the slot is emptied, not left holding its old
// string.
func (p *Parser) cacheString(slot *string, s string, internable int) {
	if old := *slot; len(old) > internable {
		p.longCacheBytes -= len(old)
	}
	if len(s) > internable {
		if p.longCacheBytes+len(s) > maxLongCacheBytes {
			*slot = ""
			return
		}
		p.longCacheBytes += len(s)
	}
	*slot = s
}

func parseQuotedSlow(rest []byte) (string, []byte, bool) {
	var sb strings.Builder
	for i := 0; i < len(rest); i++ {
		switch rest[i] {
		case '"':
			s := sb.String()
			return s, rest[i+1:], utf8.ValidString(s)
		case '\\':
			i++
			if i >= len(rest) {
				return "", nil, false // unterminated
			}
			writeUnescaped(&sb, rest[i])
		default:
			sb.WriteByte(rest[i])
		}
	}
	return "", nil, false
}

// ErrTooManySamples can be returned by an emit callback to abort a scrape that exceeds a
// sample budget.
var ErrTooManySamples = errors.New("promparse: sample limit exceeded")

func (t MetricType) String() string {
	switch t {
	case TypeCounter:
		return "counter"
	case TypeGauge:
		return "gauge"
	case TypeHistogram:
		return "histogram"
	case TypeSummary:
		return "summary"
	default:
		return "untyped"
	}
}
