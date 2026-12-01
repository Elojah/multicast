package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/message"
	"github.com/elojah/multicast/store"
	"github.com/elojah/multicast/subscriber"
)

// errBroken is what an output returns for each batch once a write failed: its subscriber stays, rather than being
// evicted, so that each record it misses is dead-lettered, even one published after, while the write error is reported
// once.
var errBroken = errors.New("output broken")

// output is standard output, or one of tee's files or commands. Its subscriber writes to it, flushing once per batch,
// so once per read.
type output struct {
	name string
	w    *bufio.Writer
	// terminator, unless "", ends each record lacking it, as grep or uniq end the last line: tee copies its input as is.
	terminator string

	// written and lost count records, for --stats.
	written atomic.Uint64
	lost    atomic.Uint64
	// broken is set once a write failed: the output takes no more records.
	broken atomic.Bool
}

// lostFile appends each record an output lost, for tee --lost. Its methods may be called concurrently, and once closed
// it drops what it gets: a Publish racing Shutdown, after a signal, may still report a loss.
type lostFile struct {
	mu         sync.Mutex
	f          *os.File
	terminator byte
	s          *session
}

func newOutput(name string, w io.Writer) *output {
	return &output{name: name, w: bufio.NewWriterSize(w, readSize)}
}

// write writes record, as handle: records come in batches, to writeBatch, but Subscribe needs a handle.
func (out *output) write(ctx context.Context, id uint64, record string) error {
	return out.writeBatch(ctx, id, &message.Slice[string]{record})
}

// writeBatch writes each record of batch, then flushes. A failed write fails the whole batch, though part of it may be
// written, and every batch after with errBroken.
func (out *output) writeBatch(_ context.Context, _ uint64, batch message.Batch[string]) error {
	if out.broken.Load() {
		return errBroken
	}
	for record := range batch.All() {
		// A bufio.Writer keeps its error for Flush.
		_, _ = out.w.WriteString(record)
		if out.terminator != "" && !strings.HasSuffix(record, out.terminator) {
			_, _ = out.w.WriteString(out.terminator)
		}
	}
	if err := out.flush(); err != nil {
		return err
	}
	out.written.Add(uint64(batch.Len())) //nolint:gosec // A length.

	return nil
}

// flush flushes out's buffer. A failure breaks out, and its error names out rather than the path or fd an
// *os.PathError has.
func (out *output) flush() error {
	err := out.w.Flush()
	if err == nil {
		return nil
	}
	out.broken.Store(true)
	if path, ok := errors.AsType[*os.PathError](err); ok {
		err = path.Err
	}

	return fmt.Errorf("%s: %w", out.name, err)
}

// subscribe subscribes out to g, with options. Each record out loses is counted, then appended to lost if not nil.
func (s *session) subscribe(
	ctx context.Context, g *multicast.Group[string], out *output, lost *lostFile, options ...subscriber.Option[string],
) error {
	s.outputs = append(s.outputs, out)
	_, err := g.Subscribe(ctx, out.write, slices.Concat(options, []subscriber.Option[string]{
		subscriber.WithBatchHandler(out.writeBatch),
		subscriber.WithDeadLetters[string](store.PutFunc[string](func(_ context.Context, r subscriber.Record[string]) error {
			out.lost.Add(1)
			lost.put(r.Message)

			return nil
		})),
		subscriber.WithErrorHandler[string](s.outputError),
	})...)

	return err
}

// outputError is an output's error handler. It reports the write error that broke the output, unless a broken pipe: a
// command such as head stopped reading, which is no failure, as with tee -p. A record the output missed, timed out,
// dropped or refused once broken, is lost to it, which is no failure either.
func (s *session) outputError(_ context.Context, err error) {
	if errors.Is(err, errBroken) || errors.Is(err, syscall.EPIPE) || errors.Is(err, subscriber.ErrTimeout) ||
		errors.Is(err, subscriber.ErrDropped) || errors.Is(err, subscriber.ErrClosed) {
		return
	}
	s.warnf("%v", err)
}

// openLost opens name for appending.
func (s *session) openLost(name string) (*lostFile, error) {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o666) //nolint:gosec // The file named, as tee creates it.
	if err != nil {
		return nil, err
	}

	return &lostFile{f: f, terminator: s.terminator, s: s}, nil
}

// pass writes each record keep keeps to standard output: a filter of package filter, run as subscriber.WithFilter in
// the reader's goroutine.
func (s *session) pass(ctx context.Context, inputs []string, keep func(record string) bool) error {
	g := multicast.New[string]()
	out := newOutput("standard output", s.stdout)
	out.terminator = string(s.terminator)
	if err := s.subscribe(ctx, g, out, nil, subscriber.WithFilter(keep)); err != nil {
		return err
	}

	return s.stream(ctx, g, inputs, 0, s.writeStats, nil)
}

// put appends record, with a terminator if it lacks one. It stops at the first error, and a nil l drops record.
func (l *lostFile) put(record string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return
	}
	if record[len(record)-1] != l.terminator {
		record += string(l.terminator)
	}
	if _, err := l.f.WriteString(record); err != nil {
		l.s.warnf("%v", err)
		_ = l.f.Close()
		l.f = nil
	}
}

// close closes the file: put drops each record from then on.
func (l *lostFile) close() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return
	}
	if err := l.f.Close(); err != nil {
		l.s.warnf("%v", err)
	}
	l.f = nil
}
