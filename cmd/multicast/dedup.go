package main

import (
	"context"

	"github.com/elojah/multicast/filter"
	"github.com/spf13/pflag"
)

var dedupCommand = command{
	name:     "dedup",
	operands: "[FILE]...",
	summary:  "pass each record whose key did not come before",
	about: `Write each record whose key did not come before, in order, as awk '!seen[$0]++' does, but in fixed memory and
without sort: it remembers at least the last N keys passed, and forgets each before 2N have, in about
2.9·N·log2(2/P) bits, 4.9 MiB by default. It is a Bloom filter, so it also drops up to a share P of
the records whose key it does not remember.

With no FILE, or when FILE is -, read standard input.`,
	define: defineDedup,
}

func defineDedup(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var (
		n int
		p float64
	)
	fs.IntVarP(&n, "remember", "n", 1_000_000, "remember at least the last `N` keys passed")
	fs.Float64VarP(&p, "error-rate", "p", 0.0001, "drop at most a share `P` of new keys, taken for repeats")
	s.keyFlags(fs)

	return func(ctx context.Context, inputs []string) error {
		switch {
		case n < 1:
			return usagef("invalid count %d: want 1 or more", n)
		case !(p > 0 && p < 1):
			return usagef("invalid error rate %g: want more than 0, and less than 1", p)
		}

		return s.pass(ctx, inputs, filter.Unique(func(record string) uint64 { return hash(s.key(record)) }, n, p))
	}
}
