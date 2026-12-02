package main

import (
	"bytes"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
)

// syncBuffer is a bytes.Buffer safe for concurrent use: subscribers, error handlers and commands write at once.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.String()
}

// runWith runs args with stdin, and returns the exit status, stdout and stderr.
func runWith(t *testing.T, stdin io.Reader, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr syncBuffer
	code := run(t.Context(), args, env{stdin: stdin, stdout: &stdout, stderr: &stderr})

	return code, stdout.String(), stderr.String()
}

// openError is the error opening path gives, which Go and TinyGo word differently for a missing file.
func openError(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path) //nolint:gosec // A path the test made.
	if err == nil {
		_ = f.Close()
		t.Fatalf("%s opens", path)
	}

	return err.Error()
}

func TestRun_Help(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"--help"}, {"-h"}, {"help"}, {"help", "tee"}, {"tee", "--help"}, {"dedup", "-h"}, {"quantile", "--help", "-q", "2"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runWith(t, strings.NewReader(""), args...)
			if code != exitOK || !strings.HasPrefix(stdout, "Usage: multicast ") || stderr != "" {
				t.Errorf("got %d, stdout %q, stderr %q, want %d and the help on stdout", code, stdout, stderr, exitOK)
			}
		})
	}
}

func TestRun_Version(t *testing.T) {
	t.Parallel()
	code, stdout, _ := runWith(t, strings.NewReader(""), "--version")
	if code != exitOK || !strings.HasPrefix(stdout, "multicast ") {
		t.Errorf("got %d, %q, want %d and the version", code, stdout, exitOK)
	}
}

func TestRun_Usage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "multicast: missing command\n"},
		{[]string{"bogus"}, `multicast: unknown command "bogus"` + "\n"},
		{[]string{"help", "bogus"}, `multicast: unknown command "bogus"` + "\n"},
		{[]string{"dedup", "--bogus"}, "multicast dedup: unknown flag: --bogus\n"},
		{[]string{"dedup", "-n", "x"}, `multicast dedup: invalid argument "x" for "-n, --remember" flag`},
		{[]string{"dedup", "-n", "0"}, "multicast dedup: invalid count 0: want 1 or more\n"},
		{[]string{"dedup", "-p", "1"}, "multicast dedup: invalid error rate 1: want more than 0, and less than 1\n"},
		{[]string{"dedup", "-f", "-1"}, "multicast dedup: invalid field -1: want 0, the whole record, or more\n"},
		{[]string{"dedup", "-d", ""}, "multicast dedup: empty delimiter\n"},
		{[]string{"quota", "-n", "0"}, "multicast quota: invalid max 0: want 1 or more\n"},
		{[]string{"quota", "-w", "0s"}, "multicast quota: invalid window 0s: want more than 0\n"},
		{[]string{"quota", "-k", "0"}, "multicast quota: invalid keys 0: want 1 or more\n"},
		{[]string{"topk", "-k", "0"}, "multicast topk: invalid top 0: want 1 to 1048576\n"},
		{[]string{"topk", "--every", "-1"}, "multicast topk: invalid count -1: want 0, never, or more\n"},
		{[]string{"distinct", "-b", "17"}, "multicast distinct: invalid precision 17: want 4 to 16\n"},
		{[]string{"distinct", "--interval", "-1s"}, "multicast distinct: invalid interval -1s: want 0, never, or more\n"},
		{[]string{"quantile", "-q", "0.5,1.5"}, "multicast quantile: invalid quantile 1.5: want 0 to 1\n"},
		{[]string{"quantile", "-c", "5"}, "multicast quantile: invalid compression 5: want 10 to 10000\n"},
		{[]string{"tee", "-m", "async"}, `multicast tee: invalid mode "async": want sync, parallel or nonblocking` + "\n"},
		{[]string{"tee", "-b", "-1"}, "multicast tee: invalid buffer -1: want 0 or more\n"},
		{[]string{"tee", "--timeout", "-1s"}, "multicast tee: invalid timeout -1s: want 0, none, or more\n"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runWith(t, strings.NewReader("a\n"), tc.args...)
			if code != exitUsage || stdout != "" || !strings.HasPrefix(stderr, tc.want) || !strings.Contains(stderr, "--help' for more") {
				t.Errorf("got %d, stdout %q, stderr %q, want %d and %q", code, stdout, stderr, exitUsage, tc.want)
			}
		})
	}
}
