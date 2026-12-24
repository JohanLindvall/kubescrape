// SPDX-License-Identifier: MIT

package journald

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// The startup probe for a reader with nothing to read. sd_journal_open succeeds on a
// journal without journal files, and the reader then waits with no counter moving, so a
// missing mount looks like a quiet node.
//
// It warns and does not refuse: it guesses from outside libsystemd, and a node with
// Storage=none has no journal files. A refusal there would CrashLoop the agent and stop its
// other pipelines.

// defaultJournalRoots are the directories sd_journal_open reads when none is configured:
// the volatile journal and the persistent one.
var defaultJournalRoots = []string{"/run/log/journal", "/var/log/journal"}

// journalRoots mirrors openJournal: an explicit directory is opened alone.
func journalRoots(dir string) []string {
	if dir != "" {
		return []string{dir}
	}
	return defaultJournalRoots
}

// isJournalFile matches what sd_journal reads: live `.journal` files and
// archived `.journal~` ones, whose entries a resumed cursor still needs.
func isJournalFile(name string) bool {
	return strings.HasSuffix(name, ".journal") || strings.HasSuffix(name, ".journal~")
}

// machineIDPath is where sd_id128_get_machine() reads this process's own
// machine id. A var so the probe's tests can point it at a fixture.
var machineIDPath = "/etc/machine-id"

// readMachineID returns the container's own machine id as 32 lowercase hex digits, or ""
// when none is readable. The agent image has none unless the node's is mounted.
func readMachineID() string {
	b, err := os.ReadFile(machineIDPath)
	if err != nil {
		return ""
	}
	// sd_id128_get_machine() parses the file with sd_id128_from_string, which
	// takes either case; compare in the lowercase form journalSubdirID returns.
	id := strings.ToLower(strings.TrimSpace(string(b)))
	if len(id) != 32 {
		return ""
	}
	for i := 0; i < len(id); i++ {
		if c := id[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return ""
		}
	}
	return id
}

// journalSubdirID returns the machine id that a journal root's subdirectory is named after,
// lowercase and without dashes. ok is false for a name sd_journal never opens, in any root:
// it reads only a bare 128-bit id, in plain or dashed form, so neither `remote` nor
// `<id>.<namespace>`.
//
// Such a directory counts as neither found nor refused: no machine id makes libsystemd open
// it, so the machine-id remedy would mislead.
func journalSubdirID(name string) (id string, ok bool) {
	switch len(name) {
	case 32:
		for i := 0; i < len(name); i++ {
			if !isHex(name[i]) {
				return "", false
			}
		}
		return strings.ToLower(name), true
	case 36:
		for i := 0; i < len(name); i++ {
			switch i {
			case 8, 13, 18, 23:
				if name[i] != '-' {
					return "", false
				}
			default:
				if !isHex(name[i]) {
					return "", false
				}
			}
		}
		return strings.ToLower(strings.ReplaceAll(name, "-", "")), true
	}
	// Any other length, which includes a `.<namespace>` suffix.
	return "", false
}

func isHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// machineGate is libsystemd's rule for a root's subdirectories under SD_JOURNAL_LOCAL_ONLY,
// which go-systemd sets: outside /run, only the one named after this process's own machine
// id is opened. Without the node's /etc/machine-id the persistent journal is therefore
// silently not read.
//
// An explicit -journald-dir is opened without that flag, so it is not gated.
type machineGate struct {
	on bool   // SD_JOURNAL_LOCAL_ONLY applies (i.e. no explicit Dir)
	id string // this container's machine id; "" when none is readable
}

// allows reports whether sd_journal will open root/name.
func (g machineGate) allows(root, name string) bool {
	id, ok := journalSubdirID(name)
	if !ok {
		return false
	}
	if !g.on || underRun(root) {
		return true
	}
	return g.id != "" && id == g.id
}

// underRun reports a root LOCAL_ONLY exempts (sd-journal's path_has_prefix
// "/run" check).
func underRun(root string) bool {
	return root == "/run" || strings.HasPrefix(root, "/run/")
}

// countJournalFiles counts the journal files in root and in the id directories below it. A
// directory that cannot be listed counts as nothing: libsystemd cannot read it either.
//
// refused counts the files that only the machine id keeps closed. Once the node's own id
// directory is present, listable or not, the others are foreign journals, as on a node
// cloned from a template. They count as neither: no mount opens them, and the -journald-dir
// remedy would export another machine's journal as this node's.
func countJournalFiles(root string, gate machineGate) (found, refused int, err error) {
	ents, err := os.ReadDir(root)
	if err != nil {
		return 0, 0, err
	}
	var dirs []string
	ownPresent := false
	for _, e := range ents {
		if !e.IsDir() {
			if isJournalFile(e.Name()) {
				found++
			}
			continue
		}
		id, ok := journalSubdirID(e.Name())
		if !ok {
			continue
		}
		if gate.id != "" && id == gate.id {
			ownPresent = true
		}
		dirs = append(dirs, e.Name())
	}
	for _, name := range dirs {
		sub, err := os.ReadDir(filepath.Join(root, name))
		if err != nil {
			continue
		}
		n := 0
		for _, s := range sub {
			if !s.IsDir() && isJournalFile(s.Name()) {
				n++
			}
		}
		switch {
		case gate.allows(root, name):
			found += n
		case ownPresent:
			// A foreign machine's journal beside this node's own: see above.
		default:
			refused += n
		}
	}
	return found, refused, nil
}

// probeJournalFiles counts the configured journal's files, and describes for the warning
// what each root yielded.
func probeJournalFiles(dir string) (found, refused int, detail []string) {
	gate := machineGate{on: dir == "", id: readMachineID()}
	for _, root := range journalRoots(dir) {
		n, ref, err := countJournalFiles(root, gate)
		if err != nil {
			detail = append(detail, root+": "+rootProblem(err))
			continue
		}
		found += n
		refused += ref
		d := root + ": " + strconv.Itoa(n) + " journal files"
		if ref > 0 {
			d += " (" + strconv.Itoa(ref) + " more in a machine-id directory sd_journal will not open"
			if gate.id == "" {
				d += ", this container having no readable " + machineIDPath
			} else {
				d += ", none of them named " + gate.id
			}
			d += ")"
		}
		detail = append(detail, d)
	}
	return found, refused, detail
}

// rootProblem renders why a root yielded nothing. os.ReadDir's own text repeats
// the path, which the caller has already written.
func rootProblem(err error) string {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "no such directory"
	case errors.Is(err, fs.ErrPermission):
		return "permission denied"
	}
	return err.Error()
}

// warnIfJournalUnreadable warns when nothing is readable, and when libsystemd refuses part
// of the journal: then records flow and every counter looks healthy. It must stay silent on
// a correctly mounted agent.
func warnIfJournalUnreadable(cfg Config) {
	found, refused, detail := probeJournalFiles(cfg.Dir)
	if found > 0 && refused == 0 {
		return
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	msg := "-journald is enabled but the journal holds no readable journal files: this reader will export nothing"
	if found > 0 {
		// systemd writes to one of the two locations, so this is normally a persistent
		// journal beside a /run/log/journal that holds only early-boot entries.
		msg = "-journald is reading part of this node's journal and libsystemd is refusing the rest: records will flow and most of the node's history will be missing, with every counter looking healthy"
	}
	log.Warn(msg,
		"lookedIn", strings.Join(detail, "; "),
		"note", emptyJournalNote(refused))
}

// emptyJournalNote names the remedy: refused files need the node's /etc/machine-id, and no
// files at all need the journal itself mounted.
func emptyJournalNote(refused int) string {
	if refused > 0 {
		return "the journal IS mounted and libsystemd is refusing it: under SD_JOURNAL_LOCAL_ONLY a /var/log/journal/<id> directory is opened only when <id> is this container's OWN machine id, so mount the node's /etc/machine-id read-only at /etc/machine-id (the Helm chart does when agent.journald.enabled is set, and deploy/agent.yaml carries it commented out beside the flag) — or set -journald-dir=/var/log/journal, which opens the directory outright at the cost of the volatile journal"
	}
	return "mount the node's journal into the pod — a VOLATILE journal (systemd Storage=volatile, or auto with no /var/log/journal) lives only under /run/log/journal, which the /var/log mount does not cover; the Helm chart adds that hostPath when agent.journald.enabled is set, and deploy/agent.yaml carries it commented out beside the flag"
}
