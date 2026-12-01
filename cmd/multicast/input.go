package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/message"
)

const (
	// readSize is the input buffer's size, so the most a read takes at once.
	readSize = 64 << 10
	// maxBatch caps the records of a batch, so that short records still reach subscribers in bounded batches.
	maxBatch = 4096
	// blanks separate fields without --delimiter.
	blanks = " \t\n"
)

// stream publishes the records of inputs to g, standard input if none, until they run out or ctx is done, then shuts
// g down. Meanwhile it calls onReport each time a report is asked for, and onTick every interval, if positive. Both
// run in stream's goroutine, so neither may wait for a subscriber.
func (s *session) stream(
	ctx context.Context, g *multicast.Group[string], inputs []string, interval time.Duration, onReport, onTick func(),
) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.readAll(ctx, g, inputs)
	}()
	var tick <-chan time.Time
	if interval > 0 {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		tick = ticker.C
	}
	for running := true; running; {
		select {
		case <-done:
			running = false
		// A read blocked on a terminal or a pipe cannot be interrupted, so the reader is left to it: it publishes
		// nothing once ctx is done.
		case <-ctx.Done():
			running = false
		case <-s.report:
			onReport()
		case <-tick:
			onTick()
		}
	}

	return g.Shutdown(context.WithoutCancel(ctx))
}

// readAll publishes the records of each input in turn, "-" being standard input, until ctx is done.
func (s *session) readAll(ctx context.Context, g *multicast.Group[string], inputs []string) {
	if len(inputs) == 0 {
		inputs = []string{"-"}
	}
	for _, name := range inputs {
		if ctx.Err() != nil {
			return
		}
		r, closeInput, err := s.openInput(name)
		if err != nil {
			s.warnf("%v", err)

			continue
		}
		err = s.publish(ctx, g, r)
		closeInput()
		// Interrupted, which main reports.
		if err != nil && ctx.Err() == nil {
			s.warnf("%s: %v", name, err)
		}
	}
}

// publish reads records from r and publishes them in batches: once the next record needs a read, which may block, so
// that a stream trickling in goes through at once, as tee(1) writes what each read returns, or every maxBatch records.
func (s *session) publish(ctx context.Context, g *multicast.Group[string], r io.Reader) error {
	in := bufio.NewReaderSize(r, readSize)
	var batch message.Slice[string]
	for {
		// A record keeps its terminator, so that tee copies its input as is. Only an input's last may lack one, and
		// none is empty.
		record, err := in.ReadString(s.delim)
		if record != "" {
			batch = append(batch, record)
		}
		if len(batch) > 0 && (err != nil || len(batch) == maxBatch || !s.holdsRecord(in)) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.read.Add(uint64(len(batch)))
			// Subscribers read the batch after PublishBatch returns, so the next one is a new slice.
			published := batch
			g.PublishBatch(ctx, &published)
			batch = nil
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// holdsRecord reports whether in holds a whole record, which the next ReadString returns without a read.
func (s *session) holdsRecord(in *bufio.Reader) bool {
	buffered, _ := in.Peek(in.Buffered())

	return bytes.IndexByte(buffered, s.delim) >= 0
}

// key returns the part of record --field and --delimiter pick, without the record's terminator: the whole record by
// default, or "" if it has too few fields.
func (s *session) key(record string) string {
	if record != "" && record[len(record)-1] == s.delim {
		record = record[:len(record)-1]
	}
	if s.field == 0 {
		return record
	}
	if s.separator == "" {
		return blankField(record, s.field)
	}
	for range s.field - 1 {
		var found bool
		if _, record, found = strings.Cut(record, s.separator); !found {
			return ""
		}
	}
	field, _, _ := strings.Cut(record, s.separator)

	return field
}

// blankField returns the n-th field of record, fields being separated by runs of blanks, as in awk.
func blankField(record string, n int) string {
	for {
		record = strings.TrimLeft(record, blanks)
		if record == "" {
			return ""
		}
		end := strings.IndexAny(record, blanks)
		if end < 0 {
			end = len(record)
		}
		if n--; n == 0 {
			return record[:end]
		}
		record = record[end:]
	}
}

// hash returns the FNV-1a hash of key: a sketch's key. It is the same on every run, so runs repeat exactly, and
// package sketch mixes keys before use anyway.
func hash(key string) uint64 {
	const (
		offset = 14695981039346656037
		prime  = 1099511628211
	)
	h := uint64(offset)
	for i := range len(key) {
		h ^= uint64(key[i])
		h *= prime
	}

	return h
}
