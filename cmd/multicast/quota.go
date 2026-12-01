package main

import (
	"context"
	"time"

	"github.com/elojah/multicast/filter"
	"github.com/spf13/pflag"
)

var quotaCommand = command{
	name:     "quota",
	operands: "[FILE]...",
	summary:  "pass at most N records of each key per window",
	about: `Write each record unless N records with its key were written within the last window, so that a flood of
one key leaves room for the others. A key that never stops gets N records through every two windows.
It counts in a count-min sketch, in fixed memory: about 11.5·K·log2(2/P) bytes, 123 KiB by default, for
up to K keys passing records within a window. It also drops up to a share P of the records whose key is
under its quota.

With no FILE, or when FILE is -, read standard input.`,
	define: defineQuota,
}

func defineQuota(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var (
		n, keys int
		d       time.Duration
		p       float64
	)
	fs.IntVarP(&n, "max", "n", 10, "write at most `N` records of each key per window")
	fs.DurationVarP(&d, "window", "w", time.Minute, "the window, `D` long, such as 1h")
	fs.IntVarP(&keys, "keys", "k", 1000, "up to `K` keys pass records within a window")
	fs.Float64VarP(&p, "error-rate", "p", 0.001, "drop at most a share `P` of the records under their quota")
	s.keyFlags(fs)

	return func(ctx context.Context, inputs []string) error {
		switch {
		case n < 1:
			return usagef("invalid max %d: want 1 or more", n)
		case d <= 0:
			return usagef("invalid window %s: want more than 0", d)
		case keys < 1:
			return usagef("invalid keys %d: want 1 or more", keys)
		case !(p > 0 && p < 1):
			return usagef("invalid error rate %g: want more than 0, and less than 1", p)
		}

		return s.pass(ctx, inputs, filter.Quota(func(record string) uint64 { return hash(s.key(record)) }, n, d, keys, p))
	}
}
