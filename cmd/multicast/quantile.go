package main

import (
	"bufio"
	"context"
	"strconv"
	"strings"

	"github.com/elojah/multicast/sketch"
	"github.com/spf13/pflag"
)

// The compressions sketch.TDigest takes.
const (
	minCompression = 10
	maxCompression = 10_000
)

var quantileCommand = command{
	name:     "quantile",
	operands: "[FILE]...",
	short:    "report quantiles of numbers",
	long: `Write quantiles of the numbers the keys hold, such as the median and the 99th percentile, on one line,
separated by tabs, in the order of --quantiles, as sort -n would tell, but in one pass and in fixed
memory: about 72·C bytes, 7 KiB by default, off by about 0.03% of rank. It is a t-digest. A key that
is not a number is reported and skipped, and a report of no numbers is NaN.

With no FILE, or when FILE is -, read standard input.`,
	define: defineQuantile,
}

func defineQuantile(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var (
		qs []float64
		c  float64
		sc schedule
	)
	fs.Float64SliceVarP(&qs, "quantiles", "q", []float64{0.5, 0.9, 0.99}, "report the quantiles `Q`, comma-separated, each from 0 to 1")
	fs.Float64VarP(&c, "compression", "c", 100, "keep up to `C` + 2 centroids, C from 10 to 10000")
	s.keyFlags(fs)
	sc.define(fs)

	return func(ctx context.Context, inputs []string) error {
		if len(qs) == 0 {
			return usagef("no quantile")
		}
		for _, q := range qs {
			if !(q >= 0 && q <= 1) {
				return usagef("invalid quantile %g: want 0 to 1", q)
			}
		}
		if !(c >= minCompression && c <= maxCompression) {
			return usagef("invalid compression %g: want %d to %d", c, minCompression, maxCompression)
		}
		numbers := sketch.NewTDigest(c)
		// Records are numbered from 1, across inputs, for diagnostics.
		nth := 0

		return s.summarise(ctx, inputs, sc, summary{
			add: func(record string) {
				nth++
				key := s.key(record)
				x, err := strconv.ParseFloat(strings.TrimSpace(key), 64)
				if err != nil {
					s.warnf("record %d: invalid number %q", nth, key)

					return
				}
				numbers.Add(x)
			},
			write: func(w *bufio.Writer) {
				var b [32]byte
				for i, q := range qs {
					if i > 0 {
						_ = w.WriteByte('\t')
					}
					_, _ = w.Write(strconv.AppendFloat(b[:0], numbers.Quantile(q), 'f', -1, 64))
				}
				_ = w.WriteByte(s.terminator)
			},
			reset: numbers.Reset,
		})
	}
}
