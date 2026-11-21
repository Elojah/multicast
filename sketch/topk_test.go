package sketch_test

import (
	"math"
	"slices"
	"testing"

	"github.com/elojah/multicast/sketch"
)

// With few keys, TopK counts each exactly, and lists the most frequent first, then by key.
func TestTopK(t *testing.T) {
	t.Parallel()

	for _, c := range []struct {
		k      int
		counts map[uint64]uint64
		want   []sketch.Entry
	}{
		{3, map[uint64]uint64{1: 5, 2: 3, 3: 4, 4: 1}, []sketch.Entry{{1, 5}, {3, 4}, {2, 3}}},
		{2, map[uint64]uint64{7: 2, 5: 2, 9: 1}, []sketch.Entry{{5, 2}, {7, 2}}},
		{5, map[uint64]uint64{1: 1}, []sketch.Entry{{1, 1}}},
	} {
		top := sketch.NewTopK(c.k)
		// Round robin, so that every key's count grows at once.
		for left := true; left; {
			left = false
			for key, n := range c.counts {
				if n > 0 {
					top.Add(key)
					c.counts[key] = n - 1
					left = true
				}
			}
		}
		if got := top.Top(nil); !slices.Equal(got, c.want) {
			t.Errorf("TopK(%d) found %v, want %v", c.k, got, c.want)
		}
	}
}

// On a stream where key i comes 1/(i+1) as often as key 0, TopK finds at least 90% of the k most frequent keys, those
// it finds first within 5% of their count, whether keys come one at a time or ten at once.
func TestTopK_Zipf(t *testing.T) {
	t.Parallel()

	stream, counts := zipf(1000, 10_000)
	for _, k := range []int{10, 100} {
		one, together := sketch.NewTopK(k), sketch.NewTopK(k)
		for _, key := range stream {
			one.Add(key)
		}
		for _, chunk := range chunks(counts, 10) {
			together.AddN(chunk.Key, chunk.Count)
		}
		for name, top := range map[string]*sketch.TopK{"Add": one, "AddN": together} {
			checkTop(t, name, top.Top(nil), counts, k)
		}
	}
}

// AddN counts a key as many times as Add would, its buckets its own.
func TestTopK_AddN(t *testing.T) {
	t.Parallel()

	one, together := sketch.NewTopK(10), sketch.NewTopK(10)
	for key := range uint64(10) {
		together.AddN(key, 100*key)
		together.AddN(key, 0)
		for range 100 * key {
			one.Add(key)
		}
	}
	if got, want := together.Top(nil), one.Top(nil); !slices.Equal(got, want) {
		t.Errorf("TopK after AddN found %v, after Add %v", got, want)
	}
	together.AddN(1, math.MaxUint64)
	if got := together.Top(nil)[0]; got != (sketch.Entry{Key: 1, Count: math.MaxUint32}) {
		t.Errorf("TopK found %v first after AddN(1, MaxUint64), want key 1 at %d", got, uint32(math.MaxUint32))
	}
}

// Top appends to dst, without allocating if it has room. Not parallel: AllocsPerRun counts every goroutine's
// allocations.
func TestTopK_Top(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	top := sketch.NewTopK(2)
	top.AddN(1, 2)
	top.Add(2)
	got := top.Top([]sketch.Entry{{Key: 9, Count: 9}})
	if want := []sketch.Entry{{9, 9}, {1, 2}, {2, 1}}; !slices.Equal(got, want) {
		t.Errorf("Top appended %v, want %v", got, want)
	}
	dst := make([]sketch.Entry, 0, 2)
	if allocs := testing.AllocsPerRun(100, func() { top.Top(dst) }); allocs != 0 {
		t.Errorf("Top allocates %v times with room in dst, want 0", allocs)
	}
}

// As keys take each other's place, TopK keeps each key once, its index finding every key in it.
func TestTopK_Churn(t *testing.T) {
	t.Parallel()

	r := newRand()
	for _, k := range []int{1, 3, 4, 7} {
		top := sketch.NewTopK(k)
		dst := make([]sketch.Entry, 0, k)
		for i := range 20_000 {
			// Keys among few enough to come back, with counts climbing, so that some leave and come back.
			top.AddN(r.Uint64N(uint64(max(4*k+3, 1))), 1+uint64(i)/1000)
			dst = top.Top(dst[:0])
			if len(dst) > k {
				t.Fatalf("TopK(%d) found %d keys", k, len(dst))
			}
			seen := map[uint64]bool{}
			for _, e := range dst {
				if seen[e.Key] {
					t.Fatalf("TopK(%d) found key %d twice: %v", k, e.Key, dst)
				}
				seen[e.Key] = true
			}
		}
	}
}

// Reset forgets every key.
func TestTopK_Reset(t *testing.T) {
	t.Parallel()

	top := sketch.NewTopK(3)
	top.AddN(1, 10)
	top.Reset()
	if got := top.Top(nil); len(got) != 0 {
		t.Errorf("TopK found %v after Reset", got)
	}
	top.Add(2)
	if got, want := top.Top(nil), []sketch.Entry{{2, 1}}; !slices.Equal(got, want) {
		t.Errorf("TopK found %v after Reset and Add(2), want %v", got, want)
	}
}

// A k below 1 is clamped to 1.
func TestNewTopK(t *testing.T) {
	t.Parallel()

	for _, k := range []int{0, -1} {
		top := sketch.NewTopK(k)
		top.AddN(1, 2)
		top.Add(2)
		if got, want := top.Top(nil), []sketch.Entry{{1, 2}}; !slices.Equal(got, want) {
			t.Errorf("TopK(%d) found %v, want %v", k, got, want)
		}
	}
}

// TopK allocates nothing past its creation, keys taking each other's place in it included. Not parallel:
// AllocsPerRun counts every goroutine's allocations.
func TestTopK_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	stream, _ := zipf(1000, 10_000)
	top := sketch.NewTopK(10)
	dst := make([]sketch.Entry, 0, 10)
	i := 0
	step := func() {
		top.Add(stream[i%len(stream)])
		top.AddN(stream[(i+1)%len(stream)], 3)
		i++
		if i%100 == 0 {
			dst = top.Top(dst[:0])
		}
		if i%10_000 == 0 {
			top.Reset()
		}
	}
	if allocs := testing.AllocsPerRun(len(stream), step); allocs != 0 {
		t.Errorf("a key allocates %v times, want 0", allocs)
	}
}

// BenchmarkTopK measures counting a key of a skewed stream, and listing the keys found.
func BenchmarkTopK(b *testing.B) {
	stream, _ := zipf(1000, 10_000)
	b.Run("add", func(b *testing.B) {
		top := sketch.NewTopK(100)
		i := 0
		for b.Loop() {
			top.Add(stream[i%len(stream)])
			i++
		}
	})
	b.Run("top", func(b *testing.B) {
		top := sketch.NewTopK(100)
		for _, key := range stream {
			top.Add(key)
		}
		dst := make([]sketch.Entry, 0, 100)
		for b.Loop() {
			dst = top.Top(dst[:0])
		}
	})
}

// checkTop checks that got holds at least 90% of the k most frequent keys, and that its first tenth are counted
// within 5%.
func checkTop(t *testing.T, name string, got []sketch.Entry, counts []uint64, k int) {
	t.Helper()

	// Key i is the i-th most frequent.
	found := 0
	for i, e := range got {
		if e.Key < uint64(max(k, 0)) {
			found++
		}
		if i >= k/10 {
			continue
		}
		if want := counts[e.Key]; math.Abs(float64(e.Count)-float64(want)) > 0.05*float64(want) {
			t.Errorf("TopK(%d) with %s counted key %d %d times, want %d within 5%%", k, name, e.Key, e.Count, want)
		}
	}
	if found < 9*k/10 {
		t.Errorf("TopK(%d) with %s found %d of the %d most frequent keys, want at least %d", k, name, found, k, 9*k/10)
	}
}

// chunks returns each key's count in chunks of at most n, shuffled.
func chunks(counts []uint64, n uint64) []sketch.Entry {
	var all []sketch.Entry
	for key, count := range counts {
		for ; count > 0; count -= min(count, n) {
			all = append(all, sketch.Entry{Key: uint64(key), Count: min(count, n)})
		}
	}
	newRand().Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })

	return all
}
