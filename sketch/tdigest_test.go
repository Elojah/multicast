package sketch_test

import (
	"math"
	"testing"

	"github.com/elojah/multicast/sketch"
)

// With few numbers, every centroid is a number, so quantiles are numbers added and the CDF is exact.
func TestTDigest(t *testing.T) {
	t.Parallel()

	d := sketch.NewTDigest(100)
	for _, x := range []float64{3, 1, 5, 2, 4} {
		d.Add(x)
	}
	if got := d.Count(); got != 5 {
		t.Errorf("TDigest counted %d numbers, want 5", got)
	}
	for _, c := range []struct{ q, want float64 }{{-1, 1}, {0, 1}, {0.25, 2}, {0.5, 3}, {0.75, 4}, {1, 5}, {2, 5}} {
		if got := d.Quantile(c.q); got != c.want {
			t.Errorf("TDigest's Quantile(%v) is %v, want %v", c.q, got, c.want)
		}
	}
	// Numbers equal to x count half.
	for _, c := range []struct{ x, want float64 }{{0, 0}, {1, 0.1}, {2.5, 0.4}, {3, 0.5}, {5, 0.9}, {6, 1}} {
		if got := d.CDF(c.x); math.Abs(got-c.want) > 1e-12 {
			t.Errorf("TDigest's CDF(%v) is %v, want %v", c.x, got, c.want)
		}
	}
}

// A TDigest of one number, or of copies of one, returns it.
func TestTDigest_One(t *testing.T) {
	t.Parallel()

	d := sketch.NewTDigest(10)
	for range 1000 {
		d.Add(7)
	}
	for _, q := range []float64{0, 0.5, 1} {
		if got := d.Quantile(q); got != 7 {
			t.Errorf("TDigest of 7s has Quantile(%v) %v, want 7", q, got)
		}
	}
	if got := d.CDF(7); got != 0.5 {
		t.Errorf("TDigest of 7s has CDF(7) %v, want 0.5", got)
	}
}

// An empty TDigest has no quantile nor CDF.
func TestTDigest_Empty(t *testing.T) {
	t.Parallel()

	d := sketch.NewTDigest(100)
	if got := d.Quantile(0.5); !math.IsNaN(got) {
		t.Errorf("empty TDigest's Quantile(0.5) is %v, want NaN", got)
	}
	if got := d.CDF(0); !math.IsNaN(got) {
		t.Errorf("empty TDigest's CDF(0) is %v, want NaN", got)
	}
}

// TDigest's quantiles and CDF are off by at most 0.1% of rank, in whatever order numbers come, and its extremes exact.
func TestTDigest_Accuracy(t *testing.T) {
	t.Parallel()

	const n = 100_000
	perm := newRand().Perm(n)
	for _, order := range []struct {
		name  string
		value func(i int) float64
	}{
		{"random", func(i int) float64 { return float64(perm[i]) }},
		{"ascending", func(i int) float64 { return float64(i) }},
		{"descending", func(i int) float64 { return float64(n - 1 - i) }},
	} {
		d := sketch.NewTDigest(100)
		for i := range n {
			d.Add(order.value(i))
		}
		checkRanks(t, order.name, d, n)
	}
}

// Merge takes the numbers of both, and stays as close.
func TestTDigest_Merge(t *testing.T) {
	t.Parallel()

	const n = 100_000
	a, b := sketch.NewTDigest(100), sketch.NewTDigest(100)
	for i, x := range newRand().Perm(n) {
		if i%3 == 0 {
			a.Add(float64(x))
		} else {
			b.Add(float64(x))
		}
	}
	a.Merge(b)
	a.Merge(sketch.NewTDigest(100))
	if got := a.Count(); got != n {
		t.Errorf("merged TDigest counted %d numbers, want %d", got, n)
	}
	checkRanks(t, "merged", a, n)

	empty := sketch.NewTDigest(100)
	empty.Merge(a)
	checkRanks(t, "merged into an empty one", empty, n)
}

// TDigest ignores NaN and infinities.
func TestTDigest_NaN(t *testing.T) {
	t.Parallel()

	d := sketch.NewTDigest(100)
	for _, x := range []float64{math.NaN(), math.Inf(1), 1, math.Inf(-1)} {
		d.Add(x)
	}
	if got := d.Count(); got != 1 {
		t.Errorf("TDigest counted %d numbers, want 1", got)
	}
	if got := d.Quantile(1); got != 1 {
		t.Errorf("TDigest's Quantile(1) is %v, want 1", got)
	}
}

// Reset forgets every number.
func TestTDigest_Reset(t *testing.T) {
	t.Parallel()

	d := sketch.NewTDigest(100)
	for x := range 1000 {
		d.Add(float64(x))
	}
	d.Reset()
	if got := d.Count(); got != 0 {
		t.Errorf("TDigest counted %d numbers after Reset", got)
	}
	d.Add(5)
	if got := d.Quantile(0); got != 5 {
		t.Errorf("TDigest's Quantile(0) is %v after Reset and Add(5), want 5", got)
	}
}

// A compression out of [10, 10,000] is clamped, so TDigest still returns the extremes.
func TestNewTDigest(t *testing.T) {
	t.Parallel()

	for _, compression := range []float64{0, -1, math.Inf(-1), math.NaN(), 1e9, math.Inf(1)} {
		d := sketch.NewTDigest(compression)
		for x := range 10_000 {
			d.Add(float64(x))
		}
		if lowest, highest := d.Quantile(0), d.Quantile(1); lowest != 0 || highest != 9999 {
			t.Errorf("TDigest(%v) has extremes %v and %v, want 0 and 9999", compression, lowest, highest)
		}
	}
}

// TDigest allocates nothing past its creation, merges included. Not parallel: AllocsPerRun counts every goroutine's
// allocations.
func TestTDigest_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	d, other := sketch.NewTDigest(10), sketch.NewTDigest(10)
	perm := newRand().Perm(1000)
	for _, x := range perm {
		other.Add(float64(x))
	}
	i := 0
	step := func() {
		d.Add(float64(perm[i%len(perm)]))
		i++
		if i%100 == 0 {
			d.Quantile(0.99)
			d.CDF(500)
			d.Merge(other)
		}
		if i%1000 == 0 {
			d.Reset()
		}
	}
	if allocs := testing.AllocsPerRun(10_000, step); allocs != 0 {
		t.Errorf("a number allocates %v times, want 0", allocs)
	}
}

// BenchmarkTDigest measures adding a number, and reading a quantile.
func BenchmarkTDigest(b *testing.B) {
	perm := newRand().Perm(1 << 16)
	b.Run("add", func(b *testing.B) {
		d := sketch.NewTDigest(100)
		i := 0
		for b.Loop() {
			d.Add(float64(perm[i&(len(perm)-1)]))
			i++
		}
	})
	b.Run("quantile", func(b *testing.B) {
		d := sketch.NewTDigest(100)
		for _, x := range perm {
			d.Add(float64(x))
		}
		for b.Loop() {
			d.Quantile(0.99)
		}
	})
}

// checkRanks checks that d, of the numbers 0 to n − 1, has quantiles and a CDF off by at most 0.1% of rank, and exact
// extremes.
func checkRanks(t *testing.T, name string, d *sketch.TDigest, n int) {
	t.Helper()

	if lowest, highest := d.Quantile(0), d.Quantile(1); lowest != 0 || highest != float64(n-1) {
		t.Errorf("%s TDigest has extremes %v and %v, want 0 and %d", name, lowest, highest, n-1)
	}
	const limit = 0.001
	for _, q := range []float64{0.001, 0.01, 0.1, 0.5, 0.9, 0.99, 0.999} {
		if miss := math.Abs(d.Quantile(q)/float64(n-1) - q); miss > limit {
			t.Errorf("%s TDigest's Quantile(%v) is off by %.3f%% of rank, want at most %.1f%%", name, q, 100*miss, 100*limit)
		}
		if miss := math.Abs(d.CDF(q*float64(n-1)) - q); miss > limit {
			t.Errorf("%s TDigest's CDF at quantile %v is off by %.3f%%, want at most %.1f%%", name, q, 100*miss, 100*limit)
		}
	}
}
