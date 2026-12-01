package main

import (
	"strconv"
	"strings"
	"testing"
)

func TestDedup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		input string
		flags []string
		want  string
	}{
		{"lines", "a\nb\na\n\nc\nb\n\n", nil, "a\nb\n\nc\n"},
		{"by field", "north 20\nsouth 21\nnorth 22\n", []string{"-f", "1"}, "north 20\nsouth 21\n"},
		{"by field and delimiter", "1,north\n2,south\n3,north\n", []string{"-f2", "-d,"}, "1,north\n2,south\n"},
		{"zero-terminated", "a\nb\x00a\nb\x00c", []string{"-z"}, "a\nb\x00c\x00"},
		// Remembering at least the last key passed, and forgetting it before two have passed since.
		{"forgetting", "a\nb\nc\na\na\n", []string{"-n", "1"}, "a\nb\nc\na\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runWith(t, strings.NewReader(tc.input), append([]string{"dedup"}, tc.flags...)...)
			if code != exitOK || stdout != tc.want || stderr != "" {
				t.Errorf("got %d, %q, stderr %q, want %d, %q", code, stdout, stderr, exitOK, tc.want)
			}
		})
	}
}

func TestDedup_Many(t *testing.T) {
	t.Parallel()
	// 10,000 keys, each three times: each passes once, but for a share of the error rate taken for repeats.
	var input strings.Builder
	for i := range 30_000 {
		input.WriteString(strconv.Itoa(i % 10_000))
		input.WriteByte('\n')
	}
	code, stdout, _ := runWith(t, strings.NewReader(input.String()), "dedup", "-p", "0.01")
	if n := strings.Count(stdout, "\n"); code != exitOK || n > 10_000 || n < 9_900 {
		t.Errorf("got %d, %d records, want %d, 9,900 to 10,000", code, n, exitOK)
	}
}

func TestQuota(t *testing.T) {
	t.Parallel()
	input := "door 1\nwindow 1\ndoor 2\ndoor 3\nwindow 2\ndoor 4\nwindow 3\n"
	code, stdout, stderr := runWith(t, strings.NewReader(input), "quota", "-n", "2", "-f", "1", "-w", "1h")
	if want := "door 1\nwindow 1\ndoor 2\nwindow 2\n"; code != exitOK || stdout != want || stderr != "" {
		t.Errorf("got %d, %q, stderr %q, want %d, %q", code, stdout, stderr, exitOK, want)
	}
}
