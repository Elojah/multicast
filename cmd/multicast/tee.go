package main

import (
	"context"
	"io"
	"os"
	"os/exec"
	"time"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/message"
	"github.com/elojah/multicast/subscriber"
	"github.com/spf13/pflag"
)

var teeCommand = command{
	name:     "tee",
	operands: "[FILE]...",
	short:    "copy standard input to standard output, FILEs and commands",
	long: `Copy standard input to standard output, to each FILE, and to the standard input of each command, each one
an output with a subscriber of its own: a slow one holds up the others only as long as --buffer, --mode
and --timeout let it.

A command that stops reading, as head does, is dropped quietly. An output whose write fails otherwise
is reported and dropped, and the exit status is 1, as it is once a command exits with a failure.
A record an output misses is lost to it, which --stats counts and --lost keeps.`,
	define: defineTee,
}

// teeOptions are tee's flags.
type teeOptions struct {
	append   bool
	exec     []string
	noStdout bool
	buffer   int
	mode     string
	timeout  time.Duration
	lost     string
}

// child is a command tee writes to.
type child struct {
	// name is the command line, quoted, as diagnostics and --stats name it.
	name  string
	cmd   *exec.Cmd
	stdin io.WriteCloser
}

func defineTee(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var o teeOptions
	fs.BoolVarP(&o.append, "append", "a", false, "append to the FILEs rather than overwrite them")
	fs.StringArrayVarP(&o.exec, "exec", "e", nil, "also write to the standard input of `CMD`, run with sh -c; repeatable")
	fs.BoolVar(&o.noStdout, "no-stdout", false, "do not copy to standard output")
	fs.IntVarP(&o.buffer, "buffer", "b", 0, "let an output fall up to `N` reads behind before it holds up the others")
	fs.StringVarP(&o.mode, "mode", "m", "sync", "how a read reaches the outputs: sync, each in turn; parallel, all at once;\nnonblocking, a busy output misses it")
	fs.DurationVar(&o.timeout, "timeout", 0, "an output that has not taken a read within `D`, such as 100ms, misses it")
	fs.StringVar(&o.lost, "lost", "", "append each record an output missed to `FILE`, once per output")

	return func(ctx context.Context, files []string) error { return o.run(ctx, s, files) }
}

// run copies standard input to every output, then closes them, and waits for the commands.
func (o *teeOptions) run(ctx context.Context, s *session, files []string) error {
	options, err := o.subscriberOptions()
	if err != nil {
		return err
	}
	var lost *lostFile
	if o.lost != "" {
		if lost, err = s.openLost(o.lost); err != nil {
			return err
		}
		defer lost.close()
	}

	g := multicast.New[string]()
	if !o.noStdout {
		if err := s.subscribe(ctx, g, newOutput("standard output", s.stdout), lost, options...); err != nil {
			return err
		}
	}
	opened := o.openFiles(ctx, s, g, lost, files, options)
	defer closeFiles(s, opened)
	children := o.startCommands(ctx, s, g, lost, options)

	err = s.stream(ctx, g, nil, 0, s.writeStats, nil)
	for _, c := range children {
		// Its end of input, after which it finishes, unless it ended already.
		_ = c.stdin.Close()
		// Once interrupted, a command's failure goes unreported: a signal from the terminal reaches it too.
		if err := c.cmd.Wait(); err != nil && ctx.Err() == nil {
			s.warnf("%s: %v", c.name, err)
		}
	}

	return err
}

// subscriberOptions returns the subscriber options --buffer, --mode and --timeout set.
func (o *teeOptions) subscriberOptions() ([]subscriber.Option[string], error) {
	var options []subscriber.Option[string]
	switch o.mode {
	case "sync":
	case "parallel":
		options = append(options, subscriber.WithDefaultMessageOptions(message.WithParallel[string]()))
	case "nonblocking":
		options = append(options, subscriber.WithDefaultMessageOptions(message.WithNonBlocking[string]()))
	default:
		return nil, usagef("invalid mode %q: want sync, parallel or nonblocking", o.mode)
	}
	switch {
	case o.buffer < 0:
		return nil, usagef("invalid buffer %d: want 0 or more", o.buffer)
	case o.buffer > 0:
		options = append(options, subscriber.WithBuffer[string](o.buffer))
	}
	switch {
	case o.timeout < 0:
		return nil, usagef("invalid timeout %s: want 0, none, or more", o.timeout)
	case o.timeout > 0:
		options = append(options, subscriber.WithTimeout[string](o.timeout))
	}

	return options, nil
}

// openFiles creates or opens each file, and subscribes it to g. A file that fails to open is reported, and left out.
func (o *teeOptions) openFiles(
	ctx context.Context, s *session, g *multicast.Group[string], lost *lostFile, files []string, options []subscriber.Option[string],
) []*os.File {
	flag := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if o.append {
		flag = os.O_WRONLY | os.O_CREATE | os.O_APPEND
	}
	opened := make([]*os.File, 0, len(files))
	for _, name := range files {
		f, err := os.OpenFile(name, flag, 0o666) //nolint:gosec // The files named, created as tee creates them.
		if err != nil {
			s.warnf("%v", err)

			continue
		}
		opened = append(opened, f)
		if err := s.subscribe(ctx, g, newOutput(name, f), lost, options...); err != nil {
			s.warnf("%s: %v", name, err)
		}
	}

	return opened
}

// startCommands starts each command, and subscribes its standard input to g. A command that fails to start is
// reported, and left out.
func (o *teeOptions) startCommands(
	ctx context.Context, s *session, g *multicast.Group[string], lost *lostFile, options []subscriber.Option[string],
) []child {
	children := make([]child, 0, len(o.exec))
	for _, line := range o.exec {
		name := "'" + line + "'"
		// Not killed on a signal: the end of its input lets it finish with what it got.
		cmd := exec.CommandContext(context.WithoutCancel(ctx), "sh", "-c", line) //nolint:gosec // Running the commands given is the point.
		cmd.Stdout = s.stdout
		cmd.Stderr = s.stderr
		stdin, err := cmd.StdinPipe()
		if err == nil {
			err = cmd.Start()
		}
		if err != nil {
			s.warnf("%s: %v", name, err)

			continue
		}
		children = append(children, child{name: name, cmd: cmd, stdin: stdin})
		if err := s.subscribe(ctx, g, newOutput(name, stdin), lost, options...); err != nil {
			s.warnf("%s: %v", name, err)
		}
	}

	return children
}

// closeFiles closes each file, reporting a failure: some file systems report a failed write only then.
func closeFiles(s *session, files []*os.File) {
	for _, f := range files {
		if err := f.Close(); err != nil {
			s.warnf("%v", err)
		}
	}
}
