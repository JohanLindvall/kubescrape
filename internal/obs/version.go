// SPDX-License-Identifier: MIT

package obs

import (
	"runtime/debug"
	"sync"
)

// Version is the build identity, set at link time with
// -ldflags="-X github.com/JohanLindvall/kubescrape/internal/obs.Version=v1.2.3".
// Left empty it is derived from the embedded VCS stamps.
var Version string

var buildInfoOnce sync.Once
var vcsRevision, vcsTime string
var vcsModified bool

func readBuildInfo() {
	buildInfoOnce.Do(func() {
		info, ok := debug.ReadBuildInfo()
		if !ok {
			return
		}
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				vcsRevision = s.Value
			case "vcs.time":
				vcsTime = s.Value
			case "vcs.modified":
				vcsModified = s.Value == "true"
			}
		}
		if Version == "" && info.Main.Version != "" && info.Main.Version != "(devel)" {
			Version = info.Main.Version
		}
	})
}

// BuildVersion reports the release version, or the VCS revision when the binary was
// not built from a tagged module, or "unknown" when neither is available.
func BuildVersion() string {
	readBuildInfo()
	switch {
	case Version != "":
		return Version
	case vcsRevision != "" && vcsModified:
		return vcsRevision + "-dirty"
	case vcsRevision != "":
		return vcsRevision
	}
	return "unknown"
}

// ScopeVersion is BuildVersion() resolved once, for the instrumentation scope of
// exported payloads. It is a var because a scrape can create thousands of scopes.
//
// It is wire-visible: a backend that emits scope labels (otel_scope_version) splits
// every stream at each release.
var ScopeVersion = BuildVersion()

// BuildTime reports the VCS commit time, empty when unavailable.
func BuildTime() string {
	readBuildInfo()
	return vcsTime
}
