package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
)

// readFile returns name's content.
func readFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(name))
	if err != nil {
		t.Fatal(err)
	}

	return string(b)
}

// lines returns n numbered lines, over 64 KiB for 20,000, so that a command stopping early breaks its pipe.
func lines(n int) string {
	var b strings.Builder
	for i := range n {
		b.WriteString(strconv.Itoa(i))
		b.WriteByte('\n')
	}

	return b.String()
}

func TestTee(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		input string
		flags []string
	}{
		{"lines", "a\nb\n\nc\n", nil},
		{"no newline at the end", "a\nb", nil},
		{"empty", "", nil},
		{"zero-terminated", "a\nb\x00c\x00", []string{"-z"}},
		{"long", lines(100_000), []string{"--mode", "parallel", "--buffer", "4"}},
		{"nonblocking with room", lines(10), []string{"--mode", "nonblocking", "--buffer", "100"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
			code, stdout, stderr := runWith(t, strings.NewReader(tc.input), append([]string{"tee", a, b}, tc.flags...)...)
			if code != exitOK || stderr != "" {
				t.Fatalf("got %d, stderr %q, want %d", code, stderr, exitOK)
			}
			for name, got := range map[string]string{"stdout": stdout, a: readFile(t, a), b: readFile(t, b)} {
				if got != tc.input {
					t.Errorf("%s holds %d bytes, want the %d of the input", name, len(got), len(tc.input))
				}
			}
		})
	}
}

func TestTeeAppend(t *testing.T) {
	t.Parallel()
	out := filepath.Join(t.TempDir(), "out")
	if err := os.WriteFile(out, []byte("before\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runWith(t, strings.NewReader("after\n"), "tee", "-a", out, "--no-stdout"); code != exitOK {
		t.Fatalf("got %d, stderr %q", code, stderr)
	}
	if got := readFile(t, out); got != "before\nafter\n" {
		t.Errorf("got %q, want %q", got, "before\nafter\n")
	}
}

func TestTeeExec(t *testing.T) {
	t.Parallel()
	if runtime.Compiler == "tinygo" {
		t.Skip("TinyGo dies of SIGPIPE once head stops reading, where Go gets EPIPE: TODO.md")
	}
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	input := lines(20_000)
	// head stops reading early, which leaves the others alone and fails nothing.
	code, stdout, stderr := runWith(t, strings.NewReader(input),
		"tee", "--no-stdout", "-e", "cat > "+a, "-e", "head -n 1", "--exec", "wc -l > "+b)
	if code != exitOK || stderr != "" {
		t.Fatalf("got %d, stderr %q, want %d", code, stderr, exitOK)
	}
	if stdout != "0\n" {
		t.Errorf("head wrote %q, want %q", stdout, "0\n")
	}
	if got := readFile(t, a); got != input {
		t.Errorf("cat wrote %d bytes, want %d", len(got), len(input))
	}
	if got := strings.TrimSpace(readFile(t, b)); got != "20000" {
		t.Errorf("wc counted %s lines, want 20000", got)
	}
}

func TestTeeExec_Failure(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runWith(t, strings.NewReader("a\n"), "tee", "-e", "cat >/dev/null; exit 3")
	if want := "multicast tee: 'cat >/dev/null; exit 3': exit status 3\n"; code != exitFailure || stdout != "a\n" || stderr != want {
		t.Errorf("got %d, %q, stderr %q, want %d, %q, stderr %q", code, stdout, stderr, exitFailure, "a\n", want)
	}
}

func TestTeeExec_Interrupted(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	input, _, stderr, code := start(ctx, nil, "tee", "-e", "cat >/dev/null; exit 3")
	defer func() { _ = input.Close() }()
	// Taken by the reader, which starts once every output is subscribed.
	_, _ = io.WriteString(input, "a\n")
	// As main does on SIGINT, which a terminal sends the command too: its failure is not reported.
	cancel()
	if got := <-code; got != exitOK || stderr.String() != "" {
		t.Errorf("got %d, stderr %q, want %d", got, stderr.String(), exitOK)
	}
}

func TestTee_WriteError(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skip("no /dev/full:", err)
	}
	dir := t.TempDir()
	out, lost := filepath.Join(dir, "out"), filepath.Join(dir, "lost")
	// /dev/full fails each write, which breaks it at the first: it loses every record, even those published after.
	code, stdout, stderr := runWith(t, strings.NewReader("a\nb"), "tee", "/dev/full", out, "--lost", lost, "--stats")
	if code != exitFailure || stdout != "a\nb" || readFile(t, out) != "a\nb" {
		t.Errorf("got %d, %q, %q, want %d and the input", code, stdout, readFile(t, out), exitFailure)
	}
	if got := readFile(t, lost); got != "a\nb\n" {
		t.Errorf("lost %q, want %q", got, "a\nb\n")
	}
	want := "multicast tee: /dev/full: no space left on device\n" +
		"multicast tee: read 2 records\n" +
		"multicast tee: standard output: wrote 2, lost 0\n" +
		"multicast tee: /dev/full: wrote 0, lost 2\n" +
		"multicast tee: " + out + ": wrote 2, lost 0\n"
	if stderr != want {
		t.Errorf("stderr %q, want %q", stderr, want)
	}
}

// blockedWriter blocks each Write until release is closed.
type blockedWriter struct {
	syncBuffer

	release chan struct{}
}

func (w *blockedWriter) Write(p []byte) (int, error) {
	<-w.release

	return w.syncBuffer.Write(p)
}

func TestTee_NonBlocking(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		out, lost := filepath.Join(t.TempDir(), "out"), filepath.Join(t.TempDir(), "lost")
		stdin, input := io.Pipe()
		stdout := &blockedWriter{release: make(chan struct{})}
		var stderr syncBuffer
		code := make(chan int)
		go func() {
			code <- run(t.Context(), []string{"tee", "-m", "nonblocking", "--lost", lost, out}, env{stdin: stdin, stdout: stdout, stderr: &stderr})
		}()
		synctest.Wait() // Each output waits for a record.

		// Standard output takes the first record and blocks on it, so misses the second, which the file takes.
		_, _ = io.WriteString(input, "a\n")
		synctest.Wait()
		_, _ = io.WriteString(input, "b\n")
		synctest.Wait()
		close(stdout.release)
		_ = input.Close()

		// A missed record is lost, as it chose, not a failure.
		if got := <-code; got != exitOK || stderr.String() != "" {
			t.Errorf("got %d, stderr %q, want %d", got, stderr.String(), exitOK)
		}
		if got := stdout.String(); got != "a\n" {
			t.Errorf("stdout %q, want %q", got, "a\n")
		}
		if got := readFile(t, out); got != "a\nb\n" {
			t.Errorf("file %q, want %q", got, "a\nb\n")
		}
		if got := readFile(t, lost); got != "b\n" {
			t.Errorf("lost %q, want %q", got, "b\n")
		}
	})
}

func TestTee_Partial(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		input, stdout, _, code := start(t.Context(), nil, "tee")
		// A whole record goes out at once, though the read ends in the middle of the next.
		_, _ = io.WriteString(input, "a\nb")
		synctest.Wait()
		if got := stdout.String(); got != "a\n" {
			t.Errorf("got %q, want %q", got, "a\n")
		}
		_, _ = io.WriteString(input, "c\n")
		synctest.Wait()
		if got := stdout.String(); got != "a\nbc\n" {
			t.Errorf("got %q, want %q", got, "a\nbc\n")
		}
		_ = input.Close()
		if got := <-code; got != exitOK {
			t.Errorf("got %d, want %d", got, exitOK)
		}
	})
}
