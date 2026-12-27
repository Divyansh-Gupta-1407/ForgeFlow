// Package buildinfo identifies the running build, so logs and metrics say
// which version a process is (during a rolling deploy, two are running).
package buildinfo

import "runtime/debug"

// Version is set at build time:
//
//	go build -ldflags "-X forgeflow/internal/buildinfo.Version=v1.2.3" ./cmd/...
//
// The Dockerfile does this from its VERSION build argument. Without it, the
// version is the VCS revision Go embeds when building inside a git checkout
// ("dev+<commit>", with "-dirty" for uncommitted changes), or "dev".
var Version = ""

func init() {
	if Version != "" {
		return
	}
	Version = "dev"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return
	}
	var rev, dirty string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			if s.Value == "true" {
				dirty = "-dirty"
			}
		}
	}
	if len(rev) >= 12 {
		Version = "dev+" + rev[:12] + dirty
	}
}
