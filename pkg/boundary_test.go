// SPDX-License-Identifier: MIT

// Package pkg_test enforces the one structural rule of the public packages.
package pkg_test

import (
	"errors"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// Dependencies under modulePath + "/internal/" are the violation; the standard
// library's own internal packages are not.
const modulePath = "github.com/JohanLindvall/kubescrape"

// Go allows the import, because pkg/ and internal/ share a parent, so nothing else would
// catch it. It would pull internal packages, and types a consumer cannot name, into every
// consumer's build.
func TestPublicPackagesDoNotImportInternal(t *testing.T) {
	// Not the working directory, which differs when a compiled test binary is run.
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Skip("cannot locate the test source; skipping the import-boundary check")
	}
	cmd := exec.Command("go", "list", "-deps", "./...")
	cmd.Dir = filepath.Dir(thisFile)
	out, err := cmd.Output()
	if err != nil {
		// Without a usable toolchain or module cache there is no answer.
		var stderr string
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr = string(ee.Stderr)
		}
		t.Skipf("cannot run `go list -deps ./...` in %s (%v): %s", cmd.Dir, err, stderr)
	}
	var bad []string
	for dep := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if strings.HasPrefix(dep, modulePath+"/internal/") {
			bad = append(bad, dep)
		}
	}
	if len(bad) > 0 {
		t.Errorf("pkg/ transitively imports internal packages, which drags them (and their dependencies) into every external consumer's build and makes their unversioned APIs part of the public packages:\n\t%s",
			strings.Join(bad, "\n\t"))
	}
}
