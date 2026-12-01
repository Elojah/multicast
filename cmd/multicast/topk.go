package main

import (
	"bufio"
	"context"
	"strconv"
	"strings"

	"github.com/elojah/multicast/sketch"
	"github.com/spf13/pflag"
)

// maxTop is the most keys sketch.TopK finds.
const maxTop = 1 << 20

var topkCommand = command{
	name:     "topk",
	operands: "[FILE]...",
	short:    "report the most frequent keys",
	long: `Write the K most frequent keys, the most frequent first, each after about how many times it came and a tab,
as sort | uniq -c | sort -rn | head does, but in one pass and in fixed memory, about 290·K bytes and
4 KiB at least, besides the keys' text. It is HeavyKeeper, which finds the most frequent keys best when
a few stand out. An empty line separates reports.

With no FILE, or when FILE is -, read standard input.`,
	define: defineTopk,
}

// topk finds the most frequent keys, and keeps their text, since the sketch keeps their hashes.
type topk struct {
	s      *session
	sketch *sketch.TopK
	// texts holds the text of each key added since the last trim, which keeps the top's only, once it holds more than
	// limit. A key enters TopK's top only when added, so each key on top has its text.
	texts map[uint64]string
	limit int
	// top and kept are trim's and write's, reused.
	top  []sketch.Entry
	kept []string
	// reports counts the reports written, all but the first after an empty line.
	reports int
}

func defineTopk(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var (
		k  int
		sc schedule
	)
	fs.IntVarP(&k, "top", "k", 10, "report the `K` most frequent keys")
	s.keyFlags(fs)
	sc.define(fs)

	return func(ctx context.Context, inputs []string) error {
		if k < 1 || k > maxTop {
			return usagef("invalid top %d: want 1 to %d", k, maxTop)
		}
		t := newTopk(s, k)

		return s.summarise(ctx, inputs, sc, summary{add: t.add, write: t.write, reset: t.reset})
	}
}

func newTopk(s *session, k int) *topk {
	limit := max(4096, 64*k)

	return &topk{
		s:      s,
		sketch: sketch.NewTopK(k),
		texts:  make(map[uint64]string, limit+1),
		limit:  limit,
		top:    make([]sketch.Entry, 0, k),
		kept:   make([]string, 0, k),
	}
}

func (t *topk) add(record string) {
	key := t.s.key(record)
	h := fnv1a(key)
	t.sketch.Add(h)
	if _, ok := t.texts[h]; ok {
		return
	}
	// A copy, so that texts holds no record.
	t.texts[h] = strings.Clone(key)
	if len(t.texts) > t.limit {
		t.trim()
	}
}

// trim keeps only the texts of the keys on top.
func (t *topk) trim() {
	t.top = t.sketch.Top(t.top[:0])
	t.kept = t.kept[:0]
	for _, e := range t.top {
		t.kept = append(t.kept, t.texts[e.Key])
	}
	clear(t.texts)
	for i, e := range t.top {
		t.texts[e.Key] = t.kept[i]
	}
}

func (t *topk) write(w *bufio.Writer) {
	if t.reports > 0 {
		_ = w.WriteByte(t.s.terminator)
	}
	t.reports++
	t.top = t.sketch.Top(t.top[:0])
	for _, e := range t.top {
		_, _ = w.WriteString(strconv.FormatUint(e.Count, 10))
		_ = w.WriteByte('\t')
		_, _ = w.WriteString(t.texts[e.Key])
		_ = w.WriteByte(t.s.terminator)
	}
}

func (t *topk) reset() {
	t.sketch.Reset()
	clear(t.texts)
}
