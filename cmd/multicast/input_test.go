package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSession_Key(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		field      int
		separator  string
		terminator byte
		record     string
		want       string
	}{
		{0, "", '\n', "a b\n", "a b"},
		{0, "", '\n', "last", "last"},
		{0, "", 0, "a\nb\x00", "a\nb"},
		{1, "", '\n', "  north \t 20\n", "north"},
		{2, "", '\n', "  north \t 20\n", "20"},
		{3, "", '\n', "north 20\n", ""},
		{2, "", 0, "north\n20\x00", "20"},
		{2, ",", '\n', "north,,20\n", ""},
		{3, ",", '\n', "north,,20\n", "20"},
		{2, "::", '\n', "a::b::c\n", "b"},
		{4, ",", '\n', "a,b,c\n", ""},
	} {
		s := &session{field: tc.field, separator: tc.separator, terminator: tc.terminator}
		if got := s.key(tc.record); got != tc.want {
			t.Errorf("-f %d -d %q: key(%q) = %q, want %q", tc.field, tc.separator, tc.record, got, tc.want)
		}
	}
}

func TestFNV1a(t *testing.T) {
	t.Parallel()
	// FNV-1a's published test vectors.
	for key, want := range map[string]uint64{"": 0xcbf29ce484222325, "a": 0xaf63dc4c8601ec8c, "foobar": 0x85944171f73967e8} {
		if got := fnv1a(key); got != want {
			t.Errorf("fnv1a(%q) = %#x, want %#x", key, got, want)
		}
	}
}

func TestRun_Inputs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first := filepath.Join(dir, "first")
	if err := os.WriteFile(first, []byte("a\nb"), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing")

	// Each input ends its last record, which dedup ends with a newline, and a missing one fails the run but not the
	// others.
	code, stdout, stderr := runWith(t, strings.NewReader("b\nc\n"), "dedup", first, missing, "-")
	if code != exitFailure || stdout != "a\nb\nc\n" {
		t.Errorf("got %d, %q, want %d, %q", code, stdout, exitFailure, "a\nb\nc\n")
	}
	if want := "multicast dedup: open " + missing + ": no such file or directory\n"; stderr != want {
		t.Errorf("stderr %q, want %q", stderr, want)
	}
}

func TestRun_Stats(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runWith(t, strings.NewReader("a\nb\na\n"), "dedup", "--stats")
	want := "multicast dedup: read 3 records\nmulticast dedup: standard output: wrote 2, lost 0\n"
	if code != exitOK || stdout != "a\nb\n" || stderr != want {
		t.Errorf("got %d, %q, stderr %q, want %d, %q, stderr %q", code, stdout, stderr, exitOK, "a\nb\n", want)
	}
}
