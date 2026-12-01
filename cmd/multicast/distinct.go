package main

import (
	"bufio"
	"context"
	"strconv"

	"github.com/elojah/multicast/sketch"
	"github.com/spf13/pflag"
)

// The precisions sketch.HyperLogLog takes.
const (
	minPrecision = 4
	maxPrecision = 16
)

var distinctCommand = command{
	name:     "distinct",
	operands: "[FILE]...",
	short:    "count the distinct keys",
	long: `Write about how many distinct keys came, as sort -u | wc -l does, but in one pass and in fixed memory: 2^B
bytes, for a count off by about 1.04/√(2^B), 16 KiB and 0.8% by default, 1 KiB and 3.3% for B = 10.
It is a HyperLogLog.

With no FILE, or when FILE is -, read standard input.`,
	define: defineDistinct,
}

func defineDistinct(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var (
		b  int
		sc schedule
	)
	fs.IntVarP(&b, "precision", "b", 14, "count in 2^`B` one-byte registers, B from 4 to 16")
	s.keyFlags(fs)
	sc.define(fs)

	return func(ctx context.Context, inputs []string) error {
		if b < minPrecision || b > maxPrecision {
			return usagef("invalid precision %d: want %d to %d", b, minPrecision, maxPrecision)
		}
		keys := sketch.NewHyperLogLog(b)

		return s.summarise(ctx, inputs, sc, summary{
			add: func(record string) { keys.Add(s.keyHash(record)) },
			write: func(w *bufio.Writer) {
				_, _ = w.WriteString(strconv.FormatUint(keys.Count(), 10))
				_ = w.WriteByte(s.terminator)
			},
			reset: keys.Reset,
		})
	}
}
