package main

import (
	"bufio"
	"context"
	"time"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/message"
	"github.com/elojah/multicast/subscriber"
	"github.com/spf13/pflag"
)

// Ticks, which stream publishes to a report command's subscriber, to its handle: records come in batches, to its batch
// handler.
const (
	// tickNow asks for a report, as SIGUSR1 does.
	tickNow = "now"
	// tickWindow asks for a report, then a reset, every --interval.
	tickWindow = "window"
)

// summary is what a report command keeps of the records it reads, in a sketch. Its subscriber calls it, so one
// goroutine at a time.
type summary struct {
	// add takes a record.
	add func(record string)
	// write writes a report.
	write func(w *bufio.Writer)
	// reset forgets every record taken.
	reset func()
}

// window is when a report command reports, besides once the records run out: every --every records, and every
// --interval.
type window struct {
	every    int
	interval time.Duration
}

// define defines --every and --interval.
func (w *window) define(fs *pflag.FlagSet) {
	fs.IntVar(&w.every, "every", 0, "report every `N` records, then start over")
	fs.DurationVar(&w.interval, "interval", 0, "report every `D`, such as 10s, then start over")
}

// summarise feeds sum the records of inputs, and writes its report to standard output: every w.every records and every
// w.interval, then starts over; each time one is asked for; and once the records run out, unless a report covers them.
func (s *session) summarise(ctx context.Context, inputs []string, w window, sum summary) error {
	switch {
	case w.every < 0:
		return usagef("invalid count %d: want 0, never, or more", w.every)
	case w.interval < 0:
		return usagef("invalid interval %s: want 0, never, or more", w.interval)
	}
	out := newSink("standard output", s.stdout)
	// The records since the last reset, and the reports that reset: the subscriber's, then summarise's once Shutdown
	// returns.
	n, windows := 0, 0
	report := func(reset bool) error {
		sum.write(out.w)
		if reset {
			sum.reset()
			n = 0
			windows++
		}
		if err := out.w.Flush(); err != nil {
			return out.error(err)
		}

		return nil
	}

	g := multicast.New[string]()
	_, err := g.Subscribe(ctx, func(_ context.Context, _ uint64, tick string) error {
		return report(tick == tickWindow)
	}, subscriber.WithBatchHandler(func(_ context.Context, _ uint64, batch message.Batch[string]) error {
		for record := range batch.All() {
			sum.add(record)
			if n++; n == w.every {
				if err := report(true); err != nil {
					return err
				}
			}
		}

		return nil
	}), subscriber.WithEvict[string](func(err error) bool { return failure(err) != nil }), subscriber.WithErrorHandler[string](
		func(_ context.Context, err error) {
			// Only a write fails, and evicts: the records still coming are lost to it, unreported.
			if err = failure(err); err != nil {
				out.gone.Store(true)
				s.warnf("%v", err)
			}
		},
	))
	if err != nil {
		return err
	}
	err = s.stream(ctx, g, inputs, w.interval, func() { g.Publish(ctx, tickNow) }, func() { g.Publish(ctx, tickWindow) })
	if err != nil || out.gone.Load() || (n == 0 && windows > 0) {
		return err
	}

	return report(false)
}
