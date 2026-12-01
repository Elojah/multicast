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

// sink is an output: standard output, or one of tee's files or commands. Its subscriber writes to it, flushing once per
// batch, so once per read.
type sink struct {
	name string
	w    *bufio.Writer
	// end, unless "", ends each record lacking it, as grep or uniq end the last line: tee copies its input as is.
	end string

	// written and lost count records, for --stats.
	written atomic.Uint64
	lost    atomic.Uint64
	// gone is set once a write failed, which unsubscribed the subscriber.
	gone atomic.Bool
}

// lostFile appends each record an output lost, for tee --lost. Its methods may be called concurrently, and once closed
// it drops what it gets: a Publish racing Shutdown, after a signal, may still report a loss.
type lostFile struct {
	mu    sync.Mutex
	f     *os.File
	delim byte
	s     *session
}

func newSink(name string, w io.Writer) *sink {
	return &sink{name: name, w: bufio.NewWriterSize(w, readSize)}
}

// write writes record, as handle: records come in batches, to writeBatch, but Subscribe needs a handle.
func (k *sink) write(_ context.Context, _ uint64, record string) error {
	k.writeRecord(record)
	if err := k.w.Flush(); err != nil {
		return k.error(err)
	}
	k.written.Add(1)

	return nil
}

// writeBatch writes each record of batch, then flushes. A failed write fails the whole batch, though part of it may be
// written.
func (k *sink) writeBatch(_ context.Context, _ uint64, batch message.Batch[string]) error {
	for record := range batch.All() {
		k.writeRecord(record)
	}
	if err := k.w.Flush(); err != nil {
		return k.error(err)
	}
	k.written.Add(uint64(batch.Len())) //nolint:gosec // A length.

	return nil
}

// writeRecord buffers record, ended with end if it lacks it. A bufio.Writer keeps its error for Flush.
func (k *sink) writeRecord(record string) {
	_, _ = k.w.WriteString(record)
	if k.end != "" && !strings.HasSuffix(record, k.end) {
		_, _ = k.w.WriteString(k.end)
	}
}

// error names k in err, rather than the path or fd the *os.PathError has.
func (k *sink) error(err error) error {
	var path *os.PathError
	if errors.As(err, &path) {
		err = path.Err
	}

	return fmt.Errorf("%s: %w", k.name, err)
}

// subscribe subscribes k to g, with options. Its first write error unsubscribes it, and is reported unless a broken
// pipe: a command such as head stopped reading, which is no failure, as with tee -p. Each record it loses is counted,
// then appended to lost if not nil.
func (s *session) subscribe(
	ctx context.Context, g *multicast.Group[string], k *sink, lost *lostFile, options ...subscriber.Option[string],
) error {
	s.sinks = append(s.sinks, k)
	_, err := g.Subscribe(ctx, k.write, slices.Concat(options, []subscriber.Option[string]{
		subscriber.WithBatchHandler(k.writeBatch),
		subscriber.WithDeadLetters[string](store.PutFunc[string](func(_ context.Context, r subscriber.Record[string]) error {
			k.lost.Add(1)
			lost.put(r.Message)

			return nil
		})),
		subscriber.WithEvict[string](func(err error) bool { return failure(err) != nil }),
		subscriber.WithErrorHandler[string](func(_ context.Context, err error) {
			if err = failure(err); err == nil {
				return
			}
			k.gone.Store(true)
			if !errors.Is(err, syscall.EPIPE) {
				s.warnf("%v", err)
			}
		}),
	})...)

	return err
}

// failure returns the write error err is, or evicted with, or nil for a record lost while the output still works:
// timed out, dropped, or missed once unsubscribed. A write error is unwrapped only if it evicted: Close may have
// unsubscribed the output first.
func failure(err error) error {
	if errors.Is(err, subscriber.ErrTimeout) || errors.Is(err, subscriber.ErrDropped) || errors.Is(err, subscriber.ErrClosed) {
		return nil
	}
	if evicted := (*subscriber.EvictedError[string])(nil); errors.As(err, &evicted) {
		return evicted.Err
	}

	return err
}

// openLost opens name for appending.
func (s *session) openLost(name string) (*lostFile, error) {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o666) //nolint:gosec // The file named, as tee creates it.
	if err != nil {
		return nil, err
	}

	return &lostFile{f: f, delim: s.delim, s: s}, nil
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
	if record[len(record)-1] != l.delim {
		record += string(l.delim)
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

// pass writes each record keep keeps to standard output: a filter of package filter, run as subscriber.WithFilter in
// the reader's goroutine.
func (s *session) pass(ctx context.Context, inputs []string, keep func(record string) bool) error {
	g := multicast.New[string]()
	out := newSink("standard output", s.stdout)
	out.end = string(s.delim)
	if err := s.subscribe(ctx, g, out, nil, subscriber.WithFilter(keep)); err != nil {
		return err
	}

	return s.stream(ctx, g, inputs, 0, s.writeStats, func() {})
}
