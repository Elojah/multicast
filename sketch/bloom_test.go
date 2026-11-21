package sketch_test

import (
	"math"
	"testing"

	"github.com/elojah/multicast/sketch"
)

// Bloom has every key it took, and Add reports a key new only the first time.
func TestBloom(t *testing.T) {
	t.Parallel()

	b := sketch.NewBloom(100, 0.001)
	for key := range uint64(100) {
		if b.Has(key) {
			t.Fatalf("Bloom has key %d, never added", key)
		}
		if !b.Add(key) {
			t.Fatalf("Bloom added key %d, never added, as known", key)
		}
		if b.Add(key) {
			t.Fatalf("Bloom added key %d again as new", key)
		}
	}
	for key := range uint64(100) {
		if !b.Has(key) {
			t.Errorf("Bloom lost key %d", key)
		}
	}
}

// Once it took n keys, Bloom has about a share p of the others: within 10%, since the hash count is rounded.
func TestBloom_FalsePositives(t *testing.T) {
	t.Parallel()

	const (
		n      = 1000
		others = 1_000_000
	)
	for _, p := range []float64{0.1, 0.01, 0.001} {
		b := sketch.NewBloom(n, p)
		for key := range uint64(n) {
			b.Add(key)
		}
		wrong := 0
		for key := uint64(n); key < n+others; key++ {
			if b.Has(key) {
				wrong++
			}
		}
		if limit := int(1.1 * p * others); wrong > limit {
			t.Errorf("Bloom(p = %v) has %d of %d keys never added, want at most %d", p, wrong, others, limit)
		}
	}
}

// Reset forgets every key.
func TestBloom_Reset(t *testing.T) {
	t.Parallel()

	b := sketch.NewBloom(10, 0.01)
	b.Add(1)
	b.Reset()
	if b.Has(1) {
		t.Error("Bloom has key 1 after Reset")
	}
	if !b.Add(1) {
		t.Error("Bloom added key 1 after Reset as known")
	}
}

// A p out of [1e-10, 1], or an n below 1, is clamped, so Bloom still has each key it took.
func TestBloom_Rate(t *testing.T) {
	t.Parallel()

	for _, p := range []float64{0, -1, math.Inf(-1), math.NaN(), 1, 2, math.Inf(1)} {
		for _, n := range []int{0, -1, 10} {
			b := sketch.NewBloom(n, p)
			b.Add(1)
			b.Add(2)
			if !b.Has(1) || !b.Has(2) {
				t.Errorf("Bloom(n = %d, p = %v) lost a key it took", n, p)
			}
		}
	}
}

// Bloom allocates nothing past its creation. Not parallel: AllocsPerRun counts every goroutine's allocations.
func TestBloom_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	b := sketch.NewBloom(100, 0.01)
	key := uint64(0)
	step := func() {
		b.Add(key)
		b.Has(key + 1)
		key++
		if key%100 == 0 {
			b.Reset()
		}
	}
	if allocs := testing.AllocsPerRun(1000, step); allocs != 0 {
		t.Errorf("a key allocates %v times, want 0", allocs)
	}
}

// BenchmarkBloom measures adding a new key, and looking up one it has.
func BenchmarkBloom(b *testing.B) {
	b.Run("add", func(b *testing.B) {
		bloom := sketch.NewBloom(10_000, 0.01)
		key := uint64(0)
		for b.Loop() {
			bloom.Add(key)
			key++
		}
	})
	b.Run("has", func(b *testing.B) {
		bloom := sketch.NewBloom(10_000, 0.01)
		bloom.Add(0)
		for b.Loop() {
			bloom.Has(0)
		}
	})
}
