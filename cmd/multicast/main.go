// Command multicast puts the library on the command line. tee fans standard input out to standard output, files and
// commands, each a subscriber of a Group. dedup, quota, topk, distinct and quantile filter or summarise a stream in
// fixed memory, with packages filter and sketch.
//
// Each reads records, lines or with -z NUL-terminated, from the FILEs named or standard input, and writes standard
// output. It exits with 0, 1 once something failed, or 2 for a mistake on the command line. SIGUSR1 asks for a report
// now. SIGINT or SIGTERM stops the reading: what was read is written, the final report too, then the process dies of
// that signal.
package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
)

// signalError is ctx's cause once SIGINT or SIGTERM arrives.
type signalError struct {
	sig syscall.Signal
}

func (e *signalError) Error() string {
	return e.sig.String()
}

func main() {
	ctx, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGUSR1)
	report := make(chan struct{}, 1)
	go relay(signals, report, cancel)

	code := run(ctx, os.Args[1:], env{stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr, report: report})

	var signalled *signalError
	if errors.As(context.Cause(ctx), &signalled) {
		// Dying of the signal, as relay left it to its default, tells a calling shell the user interrupted it, so that a
		// loop stops. The exit status is the fallback.
		_ = syscall.Kill(syscall.Getpid(), signalled.sig)
		code = 128 + int(signalled.sig)
	}
	os.Exit(code)
}

// relay asks for a report on each SIGUSR1, and cancels with the first SIGINT or SIGTERM, after which the next one
// kills, in case finishing up hangs.
func relay(signals <-chan os.Signal, report chan<- struct{}, cancel context.CancelCauseFunc) {
	for sig := range signals {
		s, ok := sig.(syscall.Signal)
		if !ok {
			continue
		}
		if s == syscall.SIGUSR1 {
			select {
			case report <- struct{}{}:
			default: // One is already pending.
			}

			continue
		}
		signal.Reset(syscall.SIGINT, syscall.SIGTERM)
		cancel(&signalError{sig: s})
	}
}
