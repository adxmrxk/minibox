package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mbctl/internal/jobs"
)

// untar lists the entries of a gzipped tar and returns their contents by name.
func untar(t *testing.T, data []byte) map[string]string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	out := map[string]string{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(tr)
		out[hdr.Name] = string(body)
	}
}

func TestCollectArtifactPacksFilesAndFolders(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "reports"), 0o755)
	os.WriteFile(filepath.Join(dir, "reports", "junit.xml"), []byte("<ok/>"), 0o644)
	os.WriteFile(filepath.Join(dir, "build.txt"), []byte("built"), 0o644)

	data, ok, err := collectArtifact(dir)
	if err != nil || !ok {
		t.Fatalf("collect failed: ok=%v err=%v", ok, err)
	}
	files := untar(t, data)
	if files["build.txt"] != "built" || files["reports/junit.xml"] != "<ok/>" {
		t.Fatalf("archive is missing files: %v", files)
	}
}

// A job must not be able to make the agent read files outside its output folder.
func TestCollectArtifactSkipsSymlinks(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "secret.txt")
	os.WriteFile(outside, []byte("host secret"), 0o600)

	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "ok.txt"), []byte("fine"), 0o644)
	if err := os.Symlink(outside, filepath.Join(dir, "link.txt")); err != nil {
		t.Skipf("symlinks not supported here: %v", err)
	}

	data, ok, err := collectArtifact(dir)
	if err != nil || !ok {
		t.Fatalf("collect failed: ok=%v err=%v", ok, err)
	}
	files := untar(t, data)
	if _, found := files["link.txt"]; found {
		t.Fatal("symlink was archived")
	}
	for _, v := range files {
		if strings.Contains(v, "host secret") {
			t.Fatal("content of a file outside /out leaked into the archive")
		}
	}
}

func TestCollectArtifactReportsEmptyFolder(t *testing.T) {
	_, ok, err := collectArtifact(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("an empty folder should report nothing to send")
	}
}

func TestCollectArtifactRefusesHugeOutput(t *testing.T) {
	dir := t.TempDir()
	// Random-looking bytes do not compress, so this easily exceeds the limit.
	big := make([]byte, jobs.MaxArtifactBytes+4096)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "huge.bin"), big, 0o644)

	data, ok, err := collectArtifact(dir)
	if err != nil {
		t.Fatal(err)
	}
	if data != nil || ok {
		t.Fatalf("oversized output should be refused, got %d bytes", len(data))
	}
}

func TestBuildArgsAddsVolumesBeforeTheCommand(t *testing.T) {
	spec := jobs.Spec{Image: "ci", Cmd: []string{"make", "test"}, MemMB: 512}
	args := buildArgs(spec, []string{"/var/lib/minibox/cache/adam/deps:/cache", "/tmp/mb-out-1:/out"})
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "-v /var/lib/minibox/cache/adam/deps:/cache -v /tmp/mb-out-1:/out") {
		t.Fatalf("volumes missing: %s", joined)
	}
	if indexOf(args, "-v") > indexOf(args, "--") {
		t.Fatalf("volume flags must come before --: %s", joined)
	}
	if args[len(args)-2] != "make" || args[len(args)-1] != "test" {
		t.Fatalf("command should come last: %s", joined)
	}
}

func indexOf(s []string, want string) int {
	for i, v := range s {
		if v == want {
			return i
		}
	}
	return -1
}
