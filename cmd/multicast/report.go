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
	// tickInterval asks for a report, then a reset, every --interval.
	tickInterval = "interval"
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

// schedule is when a report command reports, then starts over, besides once the records run out: every --every
// records, and every --interval.
type schedule struct {
	every    int
	interval time.Duration
}

// define defines --every and --interval.
func (sc *schedule) define(fs *pflag.FlagSet) {
	fs.IntVar(&sc.every, "every", 0, "report every `N` records, then start over")
	fs.DurationVar(&sc.interval, "interval", 0, "report every `D`, such as 10s, then start over")
}

// summarise feeds sum the records of inputs, and writes its report to standard output: as sc says, then starts over;
// each time one is asked for; and once the records run out, unless a report covers them.
func (s *session) summarise(ctx context.Context, inputs []string, sc schedule, sum summary) error {
	switch {
	case sc.every < 0:
		return usagef("invalid count %d: want 0, never, or more", sc.every)
	case sc.interval < 0:
		return usagef("invalid interval %s: want 0, never, or more", sc.interval)
	}
	out := newOutput("standard output", s.stdout)
	// The records since the last reset, and the resets: the subscriber's, then summarise's once Shutdown returns.
	n, resets := 0, 0
	report := func(reset bool) error {
		if out.broken.Load() {
			return errBroken
		}
		sum.write(out.w)
		if reset {
			sum.reset()
			n = 0
			resets++
		}

		return out.flush()
	}

	g := multicast.New[string]()
	_, err := g.Subscribe(ctx,
		func(_ context.Context, _ uint64, tick string) error {
			return report(tick == tickInterval)
		},
		subscriber.WithBatchHandler(func(_ context.Context, _ uint64, batch message.Batch[string]) error {
			// Nothing more can be reported.
			if out.broken.Load() {
				return errBroken
			}
			for record := range batch.All() {
				sum.add(record)
				if n++; n == sc.every {
					if err := report(true); err != nil {
						return err
					}
				}
			}

			return nil
		}),
		subscriber.WithErrorHandler[string](s.outputError),
	)
	if err != nil {
		return err
	}
	err = s.stream(ctx, g, inputs, sc.interval, func() { g.Publish(ctx, tickNow) }, func() { g.Publish(ctx, tickInterval) })
	if err != nil || out.broken.Load() || (n == 0 && resets > 0) {
		return err
	}

	return report(false)
}
