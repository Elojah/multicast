package main

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestTopk(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		input string
		flags []string
		want  string
	}{
		{"lines", "b\na\nb\nc\nb\na\n", nil, "3\tb\n2\ta\n1\tc\n"},
		{"top", "b\na\nb\nc\nb\na\n", []string{"-k", "2"}, "3\tb\n2\ta\n"},
		{"by field", "GET /a\nPOST /b\nGET /c\n", []string{"-f1"}, "2\tGET\n1\tPOST\n"},
		{"every", "a\nb\na\nb\nc\nb\n", []string{"--every", "3", "-k", "1"}, "2\ta\n\n2\tb\n"},
		{"zero-terminated", "a\nb\x00a\nb\x00c\x00", []string{"-z"}, "2\ta\nb\x001\tc\x00"},
		{"empty", "", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runWith(t, strings.NewReader(tc.input), append([]string{"topk"}, tc.flags...)...)
			if code != exitOK || stdout != tc.want || stderr != "" {
				t.Errorf("got %d, %q, stderr %q, want %d, %q", code, stdout, stderr, exitOK, tc.want)
			}
		})
	}
}

func TestTopk_Trim(t *testing.T) {
	t.Parallel()
	// Hot keys among far more cold ones than the texts topk keeps, which it trims many times.
	var input strings.Builder
	for i := range 50_000 {
		input.WriteString("cold-" + strconv.Itoa(i) + "\n")
		if i%5 == 0 {
			input.WriteString("hot-" + strconv.Itoa(i%3) + "\n")
		}
	}
	code, stdout, _ := runWith(t, strings.NewReader(input.String()), "topk", "-k", "3")
	if code != exitOK {
		t.Fatalf("got %d", code)
	}
	got := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(got) != 3 {
		t.Fatalf("got %q, want 3 hot keys", stdout)
	}
	for _, line := range got {
		if _, key, _ := strings.Cut(line, "\t"); !strings.HasPrefix(key, "hot-") {
			t.Errorf("got %q, want a hot key", line)
		}
	}
}

func TestDistinct(t *testing.T) {
	t.Parallel()
	var input strings.Builder
	for i := range 30_000 {
		input.WriteString(strconv.Itoa(i%10_000) + "\n")
	}
	code, stdout, _ := runWith(t, strings.NewReader(input.String()), "distinct")
	n, err := strconv.Atoi(strings.TrimSuffix(stdout, "\n"))
	// About 0.8% off, so within 3%.
	if code != exitOK || err != nil || n < 9_700 || n > 10_300 {
		t.Errorf("got %d, %q, want %d and about 10000", code, stdout, exitOK)
	}

	code, stdout, _ = runWith(t, strings.NewReader("a\nb\nc\nd\na\n"), "distinct", "--every", "2")
	if code != exitOK || stdout != "2\n2\n1\n" {
		t.Errorf("--every 2: got %d, %q, want %d, %q", code, stdout, exitOK, "2\n2\n1\n")
	}
}

func TestQuantile(t *testing.T) {
	t.Parallel()
	var input strings.Builder
	for i := range 1000 {
		input.WriteString("x " + strconv.Itoa(i+1) + "\n")
	}
	code, stdout, stderr := runWith(t, strings.NewReader(input.String()), "quantile", "-f", "2", "-q", "0,0.5,1")
	if want := "1\t500.5\t1000\n"; code != exitOK || stdout != want || stderr != "" {
		t.Errorf("got %d, %q, stderr %q, want %d, %q", code, stdout, stderr, exitOK, want)
	}

	// A number missing fails the run, but the report holds the others.
	code, stdout, stderr = runWith(t, strings.NewReader("1\nx\n 3 \n5\n"), "quantile", "-q", "0.5")
	if want := "multicast quantile: line 2: invalid number \"x\"\n"; code != exitFailure || stdout != "3\n" || stderr != want {
		t.Errorf("got %d, %q, stderr %q, want %d, %q, stderr %q", code, stdout, stderr, exitFailure, "3\n", want)
	}

	code, stdout, _ = runWith(t, strings.NewReader(""), "quantile", "-q", "0.5")
	if code != exitOK || stdout != "NaN\n" {
		t.Errorf("no number: got %d, %q, want %d, %q", code, stdout, exitOK, "NaN\n")
	}
}

// started runs args in a goroutine, with stdin a pipe the test writes to, and returns it, stdout, stderr and the exit
// status to come.
func started(ctx context.Context, report <-chan struct{}, args ...string) (*io.PipeWriter, *syncBuffer, *syncBuffer, <-chan int) {
	stdin, input := io.Pipe()
	var stdout, stderr syncBuffer
	code := make(chan int, 1)
	go func() {
		code <- run(ctx, args, env{stdin: stdin, stdout: &stdout, stderr: &stderr, report: report})
	}()

	return input, &stdout, &stderr, code
}

func TestReport_Interval(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		input, stdout, _, code := started(t.Context(), nil, "distinct", "--interval", "1s")
		_, _ = io.WriteString(input, "a\nb\n")
		time.Sleep(time.Second)
		synctest.Wait()
		if got := stdout.String(); got != "2\n" {
			t.Errorf("after 1s: %q, want %q", got, "2\n")
		}
		_, _ = io.WriteString(input, "c\n")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		// Each window starts over, even with nothing in it.
		if got := stdout.String(); got != "2\n1\n0\n" {
			t.Errorf("after 3s: %q, want %q", got, "2\n1\n0\n")
		}
		_ = input.Close()
		// The last window, empty, has its report already.
		if got := <-code; got != exitOK || stdout.String() != "2\n1\n0\n" {
			t.Errorf("got %d, %q, want %d, %q", got, stdout.String(), exitOK, "2\n1\n0\n")
		}
	})
}

func TestReport_Asked(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		report := make(chan struct{})
		input, stdout, _, code := started(t.Context(), report, "topk")
		_, _ = io.WriteString(input, "a\nb\na\n")
		synctest.Wait()
		report <- struct{}{}
		synctest.Wait()
		// A report asked for starts nothing over.
		if got := stdout.String(); got != "2\ta\n1\tb\n" {
			t.Errorf("asked: %q, want %q", got, "2\ta\n1\tb\n")
		}
		_, _ = io.WriteString(input, "b\nb\n")
		_ = input.Close()
		if want := "2\ta\n1\tb\n\n3\tb\n2\ta\n"; <-code != exitOK || stdout.String() != want {
			t.Errorf("got %q, want %q", stdout.String(), want)
		}
	})
}

func TestReport_Interrupted(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		input, stdout, _, code := started(ctx, nil, "quantile", "-q", "0.5")
		_, _ = io.WriteString(input, "1\n3\n5\n")
		synctest.Wait()
		// As main does on SIGINT: the reader is left blocked, and what was read reported.
		cancel()
		if got := <-code; got != exitOK || stdout.String() != "3\n" {
			t.Errorf("got %d, %q, want %d, %q", got, stdout.String(), exitOK, "3\n")
		}
		_ = input.Close()
	})
}
