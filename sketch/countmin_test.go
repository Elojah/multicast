package sketch_test

import (
	"math"
	"testing"

	"github.com/elojah/multicast/sketch"
)

// With room to spare, CountMin counts each key exactly.
func TestCountMin(t *testing.T) {
	t.Parallel()

	c := sketch.NewCountMinSize(1<<12, 4)
	for key := range uint64(10) {
		c.AddN(key, key)
		c.Add(key)
	}
	for key := range uint64(10) {
		if got := c.Count(key); got != key+1 {
			t.Errorf("CountMin counted key %d %d times, want %d", key, got, key+1)
		}
	}
	if got := c.Count(10); got != 0 {
		t.Errorf("CountMin counted key 10, never added, %d times", got)
	}
	if got, want := c.Total(), uint64(55); got != want {
		t.Errorf("CountMin's Total is %d, want %d", got, want)
	}
}

// CountMin never counts a key fewer times than it came, and more by over epsilon·Total for at most a share delta of keys.
func TestCountMin_Accuracy(t *testing.T) {
	t.Parallel()

	stream, counts := zipf(1000, 10_000)
	for _, bound := range []struct{ epsilon, delta float64 }{{0.01, 0.01}, {0.001, 0.01}, {0.01, 0.1}} {
		c := sketch.NewCountMin(bound.epsilon, bound.delta)
		for _, key := range stream {
			c.Add(key)
		}
		over := 0
		// Keys past len(counts) never came.
		for key := range uint64(10 * len(counts)) {
			want := uint64(0)
			if key < uint64(len(counts)) {
				want = counts[key]
			}
			got := c.Count(key)
			if got < want {
				t.Fatalf("CountMin(epsilon = %v) counted key %d %d times, under %d", bound.epsilon, key, got, want)
			}
			if float64(got-want) > bound.epsilon*float64(c.Total()) {
				over++
			}
		}
		if limit := int(bound.delta * float64(10*len(counts))); over > limit {
			t.Errorf("CountMin(epsilon = %v, delta = %v) counted %d keys over epsilon·Total, want at most %d",
				bound.epsilon, bound.delta, over, limit)
		}
	}
}

// Merge counts both sketches' keys, never fewer times than they came, and adds their Totals.
func TestCountMin_Merge(t *testing.T) {
	t.Parallel()

	stream, counts := zipf(1000, 10_000)
	a, b := sketch.NewCountMin(0.01, 0.01), sketch.NewCountMin(0.01, 0.01)
	for i, key := range stream {
		if i%2 == 0 {
			a.Add(key)
		} else {
			b.Add(key)
		}
	}
	a.Merge(b)
	if got, want := a.Total(), uint64(len(stream)); got != want {
		t.Errorf("merged CountMin's Total is %d, want %d", got, want)
	}
	for key, want := range counts {
		if got := a.Count(uint64(key)); got < want {
			t.Errorf("merged CountMin counted key %d %d times, under %d", key, got, want)
		}
	}
}

// Merge panics on a CountMin of another size.
func TestCountMin_MergeSize(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Error("Merge of CountMin of another size did not panic")
		}
	}()
	sketch.NewCountMinSize(10, 2).Merge(sketch.NewCountMinSize(10, 3))
}

// Counters stop at their largest, rather than wrap to a count under the true one, and so does Total.
func TestCountMin_Saturates(t *testing.T) {
	t.Parallel()

	c := sketch.NewCountMinSize(16, 2)
	c.AddN(1, math.MaxUint64)
	c.AddN(1, math.MaxUint32)
	if got, want := c.Count(1), uint64(math.MaxUint32); got != want {
		t.Errorf("CountMin counted key 1 %d times, want %d", got, want)
	}
	c.Merge(c)
	if got, want := c.Count(1), uint64(math.MaxUint32); got != want {
		t.Errorf("CountMin merged with itself counted key 1 %d times, want %d", got, want)
	}
	if got, want := c.Total(), uint64(math.MaxUint64); got != want {
		t.Errorf("CountMin's Total is %d, want %d", got, want)
	}
}

// Reset forgets every count.
func TestCountMin_Reset(t *testing.T) {
	t.Parallel()

	c := sketch.NewCountMin(0.01, 0.01)
	c.AddN(1, 5)
	c.Reset()
	if got := c.Count(1); got != 0 {
		t.Errorf("CountMin counted key 1 %d times after Reset", got)
	}
	if got := c.Total(); got != 0 {
		t.Errorf("CountMin's Total is %d after Reset", got)
	}
}

// Parameters out of range are clamped, so CountMin still never counts a key fewer times than it came.
func TestNewCountMin(t *testing.T) {
	t.Parallel()

	odd := []float64{0, -1, math.Inf(-1), math.NaN(), 1, 2, math.Inf(1)}
	sketches := make([]*sketch.CountMin, 0, 2*len(odd)+6)
	for _, x := range odd {
		sketches = append(sketches, sketch.NewCountMin(x, 0.01), sketch.NewCountMin(0.01, x))
	}
	for _, n := range []int{0, -1, 1} {
		sketches = append(sketches, sketch.NewCountMinSize(n, 1), sketch.NewCountMinSize(1, n))
	}
	for i, c := range sketches {
		c.AddN(1, 2)
		c.Add(2)
		if c.Count(1) < 2 || c.Count(2) < 1 {
			t.Errorf("CountMin %d counted keys 1 and 2 %d and %d times, under 2 and 1", i, c.Count(1), c.Count(2))
		}
	}
}

// CountMin allocates nothing past its creation. Not parallel: AllocsPerRun counts every goroutine's allocations.
func TestCountMin_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	c, other := sketch.NewCountMin(0.01, 0.01), sketch.NewCountMin(0.01, 0.01)
	key := uint64(0)
	step := func() {
		c.Add(key)
		c.Count(key)
		key++
		if key%100 == 0 {
			c.Merge(other)
			c.Reset()
		}
	}
	if allocs := testing.AllocsPerRun(1000, step); allocs != 0 {
		t.Errorf("a key allocates %v times, want 0", allocs)
	}
}

// BenchmarkCountMin measures counting a key, and reading its count.
func BenchmarkCountMin(b *testing.B) {
	b.Run("add", func(b *testing.B) {
		c := sketch.NewCountMin(0.001, 0.01)
		key := uint64(0)
		for b.Loop() {
			c.Add(key % 1000)
			key++
		}
	})
	b.Run("count", func(b *testing.B) {
		c := sketch.NewCountMin(0.001, 0.01)
		c.Add(0)
		for b.Loop() {
			c.Count(0)
		}
	})
}
