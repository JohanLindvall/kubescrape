// SPDX-License-Identifier: MIT

package positions

import (
	"os"
	"path/filepath"
	"testing"
)

// The sweep matches a literal basename prefix: a glob built from a path containing [ * ?
// could remove unrelated files.
func TestOrphanSweepIgnoresGlobMetacharacters(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pos[a].json")

	// An orphan of this store.
	ours := filepath.Join(dir, "pos[a].json.tmp-abc123")
	if err := os.WriteFile(ours, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A glob would read "[a]" as a class and match this one.
	bystander := filepath.Join(dir, "posa.json.tmp-xyz")
	if err := os.WriteFile(bystander, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(path); err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := os.Stat(ours); !os.IsNotExist(err) {
		t.Errorf("our orphan temp was not swept (stat err = %v)", err)
	}
	if _, err := os.Stat(bystander); err != nil {
		t.Errorf("unrelated file removed by the sweep: %v", err)
	}
}
