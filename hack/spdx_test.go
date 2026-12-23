// SPDX-License-Identifier: MIT

package hack

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const spdxID = "SPDX-License-Identifier: MIT"

// Reviewers scan file headers, and files from pkg/ travel without the LICENSE.
// Lists tracked files and new ones that are not ignored; testdata/ is exempt.
func TestEverySourceFileCarriesTheLicenseIdentifier(t *testing.T) {
	git := lookPathOrSkip(t, "git")
	license, err := os.ReadFile(filepath.Join("..", "LICENSE"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(license, []byte("MIT License\n")) {
		t.Fatalf("LICENSE no longer starts with %q: change spdxID and every source file's header with it", "MIT License")
	}
	cmd := exec.Command(git, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	cmd.Dir = ".."
	out, err := cmd.Output()
	if err != nil {
		t.Skipf("cannot list the repository's files with git (%v)", err)
	}
	var checked int
	var missing []string
	for path := range strings.SplitSeq(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		marker := commentMarker(path)
		if marker == "" {
			continue
		}
		data, err := os.ReadFile(filepath.Join("..", path))
		if errors.Is(err, fs.ErrNotExist) {
			continue // deleted in the working tree, not yet in the index
		}
		if err != nil {
			t.Fatal(err)
		}
		checked++
		if !hasLicenseHeader(data, marker) {
			missing = append(missing, path)
		}
	}
	if checked == 0 {
		t.Fatal("no source files found: the listing is not this repository's")
	}
	if len(missing) > 0 {
		t.Errorf("%d of %d source files do not start with %q (after a shebang, on the next line):\n  %s",
			len(missing), checked, spdxID, strings.Join(missing, "\n  "))
	}
}

// commentMarker is the line-comment syntax of a file the license rule covers, or
// "" for others.
func commentMarker(path string) string {
	if strings.Contains("/"+path, "/testdata/") {
		return ""
	}
	base := filepath.Base(path)
	switch {
	case strings.HasSuffix(base, ".go"):
		return "//"
	case strings.HasSuffix(base, ".sh"), strings.HasSuffix(base, ".py"),
		base == "Makefile", strings.HasPrefix(base, "Dockerfile"):
		return "#"
	}
	return ""
}

// hasLicenseHeader reports whether the first line, after any shebang, is the
// license identifier.
func hasLicenseHeader(data []byte, marker string) bool {
	lines := strings.SplitN(string(data), "\n", 3)
	if strings.HasPrefix(lines[0], "#!") {
		lines = lines[1:]
	}
	return len(lines) > 0 && strings.TrimRight(lines[0], "\r") == marker+" "+spdxID
}
