package build

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type releaseLocalFixture struct {
	dir       string
	binDir    string
	dockerLog string
}

type releaseFixture struct {
	internalBare string
	publicBare   string
	workDir      string
	binDir       string
	dockerLog    string
	ghNotesLog   string
	ghUploadLog  string
}

func TestReleaseLocalRejectsFloatingBinfmtImage(t *testing.T) {
	requireTool(t, "make")

	fixture := newReleaseLocalFixture(t)
	out, err := runCmdEnv(
		fixture.dir,
		releaseTestEnv(fixture.binDir, fixture.dockerLog, "", ""),
		"make",
		"release-local",
		"REGISTRY_IMAGE=registry.example.com/org/hdhriptv",
		"BINFMT_IMAGE=tonistiigi/binfmt:latest",
	)
	if err == nil {
		t.Fatalf("make release-local unexpectedly succeeded\n%s", out)
	}
	if !strings.Contains(out, "must not use floating :latest tag") {
		t.Fatalf("release-local output = %q, want pinned-image rejection", out)
	}
}

func TestReleaseLocalUsesConfiguredPinnedBinfmtImage(t *testing.T) {
	requireTool(t, "make")

	fixture := newReleaseLocalFixture(t)
	out, err := runCmdEnv(
		fixture.dir,
		releaseTestEnv(fixture.binDir, fixture.dockerLog, "", ""),
		"make",
		"release-local",
		"REGISTRY_IMAGE=registry.example.com/org/hdhriptv",
		"IMAGE_TAG=test-tag",
		"BINFMT_IMAGE=tonistiigi/binfmt:qemu-v10.0.4",
	)
	if err != nil {
		t.Fatalf("make release-local failed: %v\n%s", err, out)
	}

	logText := mustReadFile(t, fixture.dockerLog)
	if !strings.Contains(logText, "run --privileged --rm tonistiigi/binfmt:qemu-v10.0.4 --install arm64,amd64") {
		t.Fatalf("docker log = %q, want configured pinned binfmt image", logText)
	}
	if !strings.Contains(logText, "buildx build --platform linux/amd64,linux/arm64 --provenance=false --tag registry.example.com/org/hdhriptv:test-tag --push .") {
		t.Fatalf("docker log = %q, want multi-arch buildx publish invocation", logText)
	}
}

func TestReleaseGithubSyncTagRejectsMismatchedRemoteTag(t *testing.T) {
	fixture := newReleaseFixture(t)
	initialCommit := strings.TrimSpace(gitDirMust(t, fixture.internalBare, "rev-parse", "refs/tags/v1.0.0^{commit}"))
	gitDirMust(t, fixture.internalBare, "tag", "v1.0.1", initialCommit)

	out, err := runCmdEnv(
		fixture.workDir,
		releaseTestEnv(fixture.binDir, fixture.dockerLog, fixture.ghNotesLog, fixture.ghUploadLog),
		"make",
		"release-github-sync-tag",
		"RELEASE_TAG=v1.0.1",
		"RELEASE_TITLE=v1.0.1",
		"INTERNAL_REMOTE=origin",
		"INTERNAL_REPO_URL="+fixture.internalBare,
		"PUBLIC_REMOTE=public",
		"PUBLIC_REPO_URL="+fixture.publicBare,
		"GITHUB_RELEASE_REPO=example/hdhriptv",
		"RELEASE_IMAGE=example/hdhriptv",
		"BINFMT_IMAGE=tonistiigi/binfmt:qemu-v10.0.4",
	)
	if err == nil {
		t.Fatalf("make release-github-sync-tag unexpectedly succeeded\n%s", out)
	}
	if !strings.Contains(out, "remote tag origin/v1.0.1 points to") {
		t.Fatalf("release-github-sync-tag output = %q, want remote-tag mismatch rejection", out)
	}
}

func TestReleaseGithubSyncTagGeneratesNotesAndUploadsExpectedAssets(t *testing.T) {
	fixture := newReleaseFixture(t)

	out, err := runCmdEnv(
		fixture.workDir,
		releaseTestEnv(fixture.binDir, fixture.dockerLog, fixture.ghNotesLog, fixture.ghUploadLog),
		"make",
		"release-github-sync-tag",
		"RELEASE_TAG=v1.0.1",
		"RELEASE_TITLE=v1.0.1",
		"INTERNAL_REMOTE=origin",
		"INTERNAL_REPO_URL="+fixture.internalBare,
		"PUBLIC_REMOTE=public",
		"PUBLIC_REPO_URL="+fixture.publicBare,
		"GITHUB_RELEASE_REPO=example/hdhriptv",
		"RELEASE_IMAGE=example/hdhriptv",
		"BINFMT_IMAGE=tonistiigi/binfmt:qemu-v10.0.4",
	)
	if err != nil {
		t.Fatalf("make release-github-sync-tag failed: %v\n%s", err, out)
	}

	notes := mustReadFile(t, fixture.ghNotesLog)
	if !strings.Contains(notes, "## Changelog Highlights") {
		t.Fatalf("release notes = %q, want changelog highlights heading", notes)
	}
	if !strings.Contains(notes, "Added release fixture coverage. (2026-03-06)") {
		t.Fatalf("release notes = %q, want new changelog entry", notes)
	}

	uploadLines := strings.Fields(strings.TrimSpace(mustReadFile(t, fixture.ghUploadLog)))
	expectedUploads := []string{
		"dist/hdhriptv-linux-amd64",
		"dist/hdhriptv-linux-arm64",
		"dist/hdhriptv-darwin-amd64",
		"dist/hdhriptv-darwin-arm64",
		"dist/hdhriptv-windows-amd64.exe",
		"dist/SHA256SUMS",
	}
	if len(uploadLines) != len(expectedUploads) {
		t.Fatalf("uploaded asset count = %d, want %d (%q)", len(uploadLines), len(expectedUploads), uploadLines)
	}
	for i, want := range expectedUploads {
		if uploadLines[i] != want {
			t.Fatalf("upload asset[%d] = %q, want %q", i, uploadLines[i], want)
		}
	}
}

func newReleaseLocalFixture(t *testing.T) releaseLocalFixture {
	t.Helper()

	tmpRoot := t.TempDir()
	copyRepoFile(t, "Makefile", tmpRoot)
	copyRepoFile(t, "scripts/build/ldflags.sh", tmpRoot)
	copyRepoFile(t, "scripts/build/version.sh", tmpRoot)
	copyRepoFile(t, "scripts/release/check-pinned-image-ref.sh", tmpRoot)

	binDir, dockerLog, _, _ := installReleaseToolStubs(t, tmpRoot)
	return releaseLocalFixture{
		dir:       tmpRoot,
		binDir:    binDir,
		dockerLog: dockerLog,
	}
}

func newReleaseFixture(t *testing.T) releaseFixture {
	t.Helper()
	requireTool(t, "git")
	requireTool(t, "make")

	tmpRoot := t.TempDir()
	internalBare := filepath.Join(tmpRoot, "internal.git")
	publicBare := filepath.Join(tmpRoot, "public.git")
	seedDir := filepath.Join(tmpRoot, "seed")
	workDir := filepath.Join(tmpRoot, "work")

	gitMust(t, tmpRoot, "init", "--bare", internalBare)
	gitMust(t, tmpRoot, "init", "--bare", publicBare)

	gitMust(t, tmpRoot, "init", seedDir)
	configureGitIdentity(t, seedDir)
	copyRepoFile(t, "Makefile", seedDir)
	copyRepoFile(t, "scripts/build/ldflags.sh", seedDir)
	copyRepoFile(t, "scripts/build/version.sh", seedDir)
	copyRepoFile(t, "scripts/release/check-pinned-image-ref.sh", seedDir)
	copyRepoFile(t, "scripts/release/release-github-sync-tag.sh", seedDir)
	writeFile(t, filepath.Join(seedDir, "CHANGELOG.md"), "- 2026-03-05 [feature] Initial release seed.\n")
	gitMust(t, seedDir, "add", "Makefile", "scripts", "CHANGELOG.md")
	gitMust(t, seedDir, "commit", "-m", "seed release fixture")
	gitMust(t, seedDir, "branch", "-M", "main")
	gitMust(t, seedDir, "tag", "v1.0.0")
	gitMust(t, seedDir, "remote", "add", "origin", internalBare)
	gitMust(t, seedDir, "push", "origin", "main")
	gitMust(t, seedDir, "push", "origin", "refs/tags/v1.0.0")
	gitDirMust(t, internalBare, "symbolic-ref", "HEAD", "refs/heads/main")

	gitMust(t, tmpRoot, "clone", internalBare, workDir)
	configureGitIdentity(t, workDir)

	existingChangelog := mustReadFile(t, filepath.Join(workDir, "CHANGELOG.md"))
	writeFile(
		t,
		filepath.Join(workDir, "CHANGELOG.md"),
		"- 2026-03-06 [bug] Added release fixture coverage.\n"+existingChangelog,
	)
	gitMust(t, workDir, "add", "CHANGELOG.md")
	gitMust(t, workDir, "commit", "-m", "prepare v1.0.1")
	gitMust(t, workDir, "push", "origin", "main")

	binDir, dockerLog, ghNotesLog, ghUploadLog := installReleaseToolStubs(t, tmpRoot)
	return releaseFixture{
		internalBare: internalBare,
		publicBare:   publicBare,
		workDir:      workDir,
		binDir:       binDir,
		dockerLog:    dockerLog,
		ghNotesLog:   ghNotesLog,
		ghUploadLog:  ghUploadLog,
	}
}

func installReleaseToolStubs(t *testing.T, root string) (string, string, string, string) {
	t.Helper()

	binDir := filepath.Join(root, "bin")
	dockerLog := filepath.Join(root, "docker.log")
	ghNotesLog := filepath.Join(root, "gh-notes.log")
	ghUploadLog := filepath.Join(root, "gh-upload.log")

	writeFileMode(t, filepath.Join(binDir, "go"), `#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = "mod" ] && [ "${2:-}" = "download" ]; then
  exit 0
fi
if [ "${1:-}" = "build" ]; then
  output=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "-o" ]; then
      output="$2"
      shift 2
      continue
    fi
    shift
  done
  mkdir -p "$(dirname "$output")"
  printf 'stub-binary\n' > "$output"
  chmod +x "$output"
  exit 0
fi
echo "unexpected go invocation: $*" >&2
exit 1
`, 0o755)

	writeFileMode(t, filepath.Join(binDir, "docker"), `#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "$DOCKER_LOG"
exit 0
`, 0o755)

	writeFileMode(t, filepath.Join(binDir, "gh"), `#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = "auth" ] && [ "${2:-}" = "status" ]; then
  exit 0
fi
if [ "${1:-}" = "release" ] && [ "${2:-}" = "view" ]; then
  exit 1
fi
if [ "${1:-}" = "release" ] && { [ "${2:-}" = "create" ] || [ "${2:-}" = "edit" ]; }; then
  notes_file=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--notes-file" ]; then
      notes_file="$2"
      shift 2
      continue
    fi
    shift
  done
  if [ -n "$notes_file" ]; then
    cp "$notes_file" "$GH_NOTES_LOG"
  fi
  exit 0
fi
if [ "${1:-}" = "release" ] && [ "${2:-}" = "upload" ]; then
  shift 2
  shift
  : > "$GH_UPLOAD_LOG"
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --repo)
        shift 2
        ;;
      --clobber)
        shift
        ;;
      *)
        printf '%s\n' "$1" >> "$GH_UPLOAD_LOG"
        shift
        ;;
    esac
  done
  exit 0
fi
echo "unexpected gh invocation: $*" >&2
exit 1
`, 0o755)

	return binDir, dockerLog, ghNotesLog, ghUploadLog
}

func releaseTestEnv(binDir, dockerLog, ghNotesLog, ghUploadLog string) []string {
	env := append([]string{}, os.Environ()...)
	env = append(env, "PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if dockerLog != "" {
		env = append(env, "DOCKER_LOG="+dockerLog)
	}
	if ghNotesLog != "" {
		env = append(env, "GH_NOTES_LOG="+ghNotesLog)
	}
	if ghUploadLog != "" {
		env = append(env, "GH_UPLOAD_LOG="+ghUploadLog)
	}
	return env
}

func runCmdEnv(dir string, env []string, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	if env != nil {
		cmd.Env = env
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func repoRootPath(t *testing.T) string {
	t.Helper()
	return filepath.Dir(repoMakefilePath(t))
}

func copyRepoFile(t *testing.T, relPath string, dstRoot string) {
	t.Helper()
	srcPath := filepath.Join(repoRootPath(t), relPath)
	data, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatalf("read %s: %v", srcPath, err)
	}
	info, err := os.Stat(srcPath)
	if err != nil {
		t.Fatalf("stat %s: %v", srcPath, err)
	}
	writeFileMode(t, filepath.Join(dstRoot, relPath), string(data), info.Mode())
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}
