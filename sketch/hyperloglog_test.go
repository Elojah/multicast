package sketch_test

import (
	"math"
	"testing"

	"github.com/elojah/multicast/sketch"
)

// HyperLogLog counts a few keys exactly, copies left out.
func TestHyperLogLog(t *testing.T) {
	t.Parallel()

	h := sketch.NewHyperLogLog(10)
	if got := h.Count(); got != 0 {
		t.Errorf("empty HyperLogLog counted %d keys", got)
	}
	for n := range uint64(20) {
		h.Add(n)
		h.Add(n)
		if got := h.Count(); got != n+1 {
			t.Errorf("HyperLogLog counted %d keys, want %d", got, n+1)
		}
	}
}

// HyperLogLog counts within 3 standard errors, 1.04/√registers of the keys, at every precision and count.
func TestHyperLogLog_Accuracy(t *testing.T) {
	t.Parallel()

	for _, precision := range []int{4, 10, 12, 14} {
		h := sketch.NewHyperLogLog(precision)
		limit := 3 * 1.04 / math.Sqrt(float64(int(1)<<precision))
		key := uint64(0)
		for _, n := range []uint64{10, 100, 1000, 10_000, 100_000, 1_000_000} {
			for ; key < n; key++ {
				h.Add(key)
			}
			got := h.Count()
			if miss := math.Abs(float64(got)-float64(n)) / float64(n); miss > limit {
				t.Errorf("HyperLogLog(precision = %d) counted %d of %d keys, off by %.2f%%, want at most %.2f%%",
					precision, got, n, 100*miss, 100*limit)
			}
		}
	}
}

// Merge counts the keys of both, as one HyperLogLog taking them all would.
func TestHyperLogLog_Merge(t *testing.T) {
	t.Parallel()

	a, b, both := sketch.NewHyperLogLog(10), sketch.NewHyperLogLog(10), sketch.NewHyperLogLog(10)
	for key := range uint64(30_000) {
		if key < 20_000 {
			a.Add(key)
		}
		if key >= 10_000 {
			b.Add(key)
		}
		both.Add(key)
	}
	a.Merge(b)
	if got, want := a.Count(), both.Count(); got != want {
		t.Errorf("merged HyperLogLog counted %d keys, want %d", got, want)
	}
}

// A precision out of [4, 16] is clamped, and Merge panics on a HyperLogLog of another precision.
func TestHyperLogLog_Precision(t *testing.T) {
	t.Parallel()

	sketch.NewHyperLogLog(0).Merge(sketch.NewHyperLogLog(4))
	sketch.NewHyperLogLog(100).Merge(sketch.NewHyperLogLog(16))
	defer func() {
		if recover() == nil {
			t.Error("Merge of HyperLogLog of another precision did not panic")
		}
	}()
	sketch.NewHyperLogLog(10).Merge(sketch.NewHyperLogLog(11))
}

// Reset forgets every key.
func TestHyperLogLog_Reset(t *testing.T) {
	t.Parallel()

	h := sketch.NewHyperLogLog(10)
	for key := range uint64(1000) {
		h.Add(key)
	}
	h.Reset()
	if got := h.Count(); got != 0 {
		t.Errorf("HyperLogLog counted %d keys after Reset", got)
	}
	h.Add(1)
	if got := h.Count(); got != 1 {
		t.Errorf("HyperLogLog counted %d keys after Reset and one Add, want 1", got)
	}
}

// HyperLogLog allocates nothing past its creation. Not parallel: AllocsPerRun counts every goroutine's allocations.
func TestHyperLogLog_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	h, other := sketch.NewHyperLogLog(10), sketch.NewHyperLogLog(10)
	key := uint64(0)
	step := func() {
		h.Add(key)
		h.Count()
		key++
		if key%100 == 0 {
			h.Merge(other)
			h.Reset()
		}
	}
	if allocs := testing.AllocsPerRun(1000, step); allocs != 0 {
		t.Errorf("a key allocates %v times, want 0", allocs)
	}
}

// BenchmarkHyperLogLog measures taking a key, and counting.
func BenchmarkHyperLogLog(b *testing.B) {
	b.Run("add", func(b *testing.B) {
		h := sketch.NewHyperLogLog(14)
		key := uint64(0)
		for b.Loop() {
			h.Add(key)
			key++
		}
	})
	b.Run("count", func(b *testing.B) {
		h := sketch.NewHyperLogLog(14)
		for key := range uint64(100_000) {
			h.Add(key)
		}
		for b.Loop() {
			h.Count()
		}
	})
}
