package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/spf13/pflag"
)

// Exit statuses, as grep and diff use them. main makes a signal's 128 plus its number.
const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

// env is where a command reads and writes, and how it is asked for a report.
type env struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
	// report receives each time a report is asked for, by SIGUSR1.
	report <-chan struct{}
}

// command is a subcommand.
type command struct {
	name string
	// operands follow [OPTION]... in the synopsis.
	operands string
	// summary is the command's line in multicast --help, about what follows its synopsis in its own.
	summary string
	about   string
	// define defines the command's own flags on fs, and returns its body, called with the operands once they are
	// parsed. It returns a *usageError for a flag's value it rejects.
	define func(fs *pflag.FlagSet, s *session) func(ctx context.Context, operands []string) error
}

// usageError is a mistake on the command line, for which a command exits with exitUsage.
type usageError struct {
	msg string
}

func (e *usageError) Error() string {
	return e.msg
}

// session is one run of a command: its env, the flags commands share, and how it went.
type session struct {
	env

	// name starts every diagnostic, such as "multicast tee".
	name string

	// delim ends each record: '\n', or NUL with --zero-terminated.
	delim byte
	// field is the field holding a record's key, from 1, or 0 for the whole record, and separator what separates
	// fields, or "" for runs of blanks.
	field     int
	separator string
	stats     bool

	// read counts the records read, and sinks are the outputs --stats reports on.
	read  atomic.Uint64
	sinks []*sink

	failed atomic.Bool
	// mu keeps each diagnostic on its own line.
	mu sync.Mutex
}

// commands are the subcommands, in the order multicast --help lists them.
var commands = []command{teeCommand, dedupCommand, quotaCommand, topkCommand, distinctCommand, quantileCommand}

// run runs the command args names with the rest of args, and returns the exit status.
func run(ctx context.Context, args []string, e env) int {
	if len(args) == 0 {
		_, _ = fmt.Fprint(e.stderr, "multicast: missing command\nTry 'multicast --help' for more information.\n")

		return exitUsage
	}
	switch args[0] {
	case "-h", "--help":
		writeUsage(e.stdout)

		return exitOK
	case "help":
		if len(args) == 1 {
			writeUsage(e.stdout)

			return exitOK
		}
		args = []string{args[1], "--help"}
	case "--version":
		_, _ = fmt.Fprintln(e.stdout, "multicast", version())

		return exitOK
	}
	i := slices.IndexFunc(commands, func(c command) bool { return c.name == args[0] })
	if i < 0 {
		_, _ = fmt.Fprintf(e.stderr, "multicast: unknown command %q\nTry 'multicast --help' for more information.\n", args[0])

		return exitUsage
	}

	return commands[i].run(ctx, args[1:], e)
}

// writeUsage writes multicast --help to w.
func writeUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: multicast COMMAND [OPTION]... [FILE]...
Fan a stream out to several outputs, or filter and summarise it in fixed memory.

Commands:
`)
	for _, c := range commands {
		_, _ = fmt.Fprintf(w, "  %-10s%s\n", c.name, c.summary)
	}
	_, _ = fmt.Fprint(w, `
Records are lines, or with -z end with NUL. Each command reads the FILEs named, or standard input, and writes
standard output. Exit status is 0 on success, 1 once something failed, 2 for a mistake on the command line.
SIGUSR1 asks for a report now. SIGINT or SIGTERM stops reading, then writes what was read and the final report.

Run 'multicast COMMAND --help' for a command's options.
`)
}

// version returns the module's version, "(devel)" when built from a working tree.
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "(unknown)"
	}

	return info.Main.Version
}

// usagef returns a *usageError.
func usagef(format string, args ...any) error {
	return &usageError{msg: fmt.Sprintf(format, args...)}
}

// run parses args as c's flags and operands, calls c's body, and returns the exit status.
func (c *command) run(ctx context.Context, args []string, e env) int {
	s := &session{env: e, name: "multicast " + c.name, delim: '\n'}
	fs := pflag.NewFlagSet(s.name, pflag.ContinueOnError)
	fs.SortFlags = false
	fs.Usage = func() {} // run writes the help itself, to stdout, or the error to stderr.
	body := c.define(fs, s)
	zero := fs.BoolP("zero-terminated", "z", false, "records end with NUL, not newline")
	fs.BoolVar(&s.stats, "stats", false, "write to standard error how many records were read and written, at exit")
	help := fs.BoolP("help", "h", false, "write this help and exit")
	err := fs.Parse(args)
	switch {
	case err != nil:
		return s.usage(err)
	case *help:
		_, _ = fmt.Fprintf(e.stdout, "Usage: multicast %s [OPTION]... %s\n%s\n\nOptions:\n%s", c.name, c.operands, c.about, fs.FlagUsages())

		return exitOK
	case s.field < 0:
		return s.usage(usagef("invalid field %d: want 0, the whole record, or more", s.field))
	case fs.Changed("delimiter") && s.separator == "":
		return s.usage(usagef("empty delimiter"))
	}
	if *zero {
		s.delim = 0
	}

	err = body(ctx, fs.Args())
	if usage := (*usageError)(nil); errors.As(err, &usage) {
		return s.usage(err)
	}
	if s.stats {
		s.writeStats()
	}
	switch {
	case err != nil:
		s.warnf("%v", err)

		return exitFailure
	case s.failed.Load():
		return exitFailure
	default:
		return exitOK
	}
}

// logf writes a diagnostic to stderr.
func (s *session) logf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = fmt.Fprintf(s.stderr, s.name+": "+format+"\n", args...)
}

// warnf writes a diagnostic to stderr, and makes the command exit with exitFailure.
func (s *session) warnf(format string, args ...any) {
	s.failed.Store(true)
	s.logf(format, args...)
}

// usage writes err to stderr with a pointer to --help, and returns exitUsage.
func (s *session) usage(err error) int {
	s.logf("%v\nTry '%s --help' for more information.", err, s.name)

	return exitUsage
}

// writeStats writes to stderr how many records were read, and what each output did with them.
func (s *session) writeStats() {
	s.logf("read %d records", s.read.Load())
	for _, k := range s.sinks {
		s.logf("%s: wrote %d, lost %d", k.name, k.written.Load(), k.lost.Load())
	}
}

// keyFlags defines --field and --delimiter, which pick a record's key.
func (s *session) keyFlags(fs *pflag.FlagSet) {
	fs.IntVarP(&s.field, "field", "f", 0, "a record's key is field `N`, from 1, rather than the whole record")
	fs.StringVarP(&s.separator, "delimiter", "t", "", "fields are separated by `STR`, rather than runs of blanks")
}

// openInput opens the input name, standard input for "-", and returns it with the function closing it.
func (s *session) openInput(name string) (io.Reader, func(), error) {
	if name == "-" {
		return s.stdin, func() {}, nil
	}
	f, err := os.Open(name) //nolint:gosec // Reading the files named on the command line is the point.
	if err != nil {
		return nil, nil, err
	}

	return f, func() { _ = f.Close() }, nil
}
