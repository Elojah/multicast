package filter_test

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/elojah/multicast/filter"
)

// frame is a radio sensor's, which it sends more than once, so that one gets through.
type frame struct {
	sensor uint32
	count  uint32
}

func byFrame(f frame) uint64 { return uint64(f.sensor)<<32 | uint64(f.count) }

func self(key uint64) uint64 { return key }

// Unique passes the first frame with each key, and rejects its copies.
func TestUnique(t *testing.T) {
	t.Parallel()

	pass := filter.Unique(byFrame, 100, 0.01)
	got := passes(pass, frame{1, 1}, frame{1, 1}, frame{2, 1}, frame{1, 2}, frame{2, 1}, frame{1, 2}, frame{2, 2})
	if want := []bool{true, false, true, true, false, false, true}; !slices.Equal(got, want) {
		t.Errorf("Unique passed %v, want %v", got, want)
	}
}

// Unique remembers a key until n others have passed since, and forgets it before 2n have: the earlier the key in a
// generation of n, the longer it stays.
func TestUnique_Forgets(t *testing.T) {
	t.Parallel()

	const (
		n   = 4
		key = 0
	)
	for before := range n {
		pass := filter.Unique(self, n, 1e-6)
		other := uint64(1)
		for range before {
			pass(other)
			other++
		}
		if !pass(key) {
			t.Fatalf("Unique rejected key %d, never seen, after %d others", key, before)
		}
		others := 0
		for !pass(key) {
			if others == 2*n {
				t.Fatalf("Unique still remembers key %d, passed after %d others, %d others later", key, before, others)
			}
			if !pass(other) {
				t.Fatalf("Unique rejected key %d, never seen", other)
			}
			other++
			others++
		}
		if want := 2*n - 1 - before; others != want {
			t.Errorf("Unique forgot key %d, passed after %d others, once %d others had passed, want %d", key, before, others, want)
		}
	}
}

// Of the keys it never saw, Unique rejects up to a share p, small as n is, and it rejects every key it remembers.
func TestUnique_FalsePositives(t *testing.T) {
	t.Parallel()

	const keys = 200_000
	for _, n := range []int{10, 1000} {
		for _, p := range []float64{0.1, 0.01, 0.001} {
			pass := filter.Unique(self, n, p)
			// Every key passed, of which Unique remembers at least the last n.
			passed := make([]uint64, 0, keys)
			rejected := 0
			for key := range uint64(keys) {
				if pass(key) {
					passed = append(passed, key)
				} else {
					rejected++
				}
			}
			if limit := int(p * keys); rejected > limit {
				t.Errorf("Unique(n = %d, p = %v) rejected %d of %d keys never seen, want at most %d", n, p, rejected, keys, limit)
			}
			for _, key := range passed[len(passed)-n:] {
				if pass(key) {
					t.Errorf("Unique(n = %d, p = %v) passed key %d again, among the last %d passed", n, p, key, n)
				}
			}
		}
	}
}

// Of the values racing in with one key, one passes.
func TestUnique_Concurrent(t *testing.T) {
	t.Parallel()

	pass := filter.Unique(self, 100, 0.01)
	var (
		passed atomic.Int64
		wg     sync.WaitGroup
	)
	for v := range uint64(1000) {
		wg.Go(func() {
			if pass(v % 10) {
				passed.Add(1)
			}
		})
	}
	wg.Wait()
	if n := passed.Load(); n != 10 {
		t.Errorf("Unique passed %d values, want the first of each of 10 keys", n)
	}
}

// Unique with n of 0 or less passes every value, copies included.
func TestUnique_Zero(t *testing.T) {
	t.Parallel()

	for _, n := range []int{0, -1} {
		pass := filter.Unique(self, n, 0.01)
		if got, want := passes(pass, 1, 1, 1), []bool{true, true, true}; !slices.Equal(got, want) {
			t.Errorf("Unique(n = %d) passed %v, want %v", n, got, want)
		}
	}
}

// A p out of [1e-9, 1] is clamped to it, so Unique still passes each key once.
func TestUnique_Rate(t *testing.T) {
	t.Parallel()

	for _, p := range []float64{0, -1, math.Inf(-1), math.NaN(), 1, 2, math.Inf(1)} {
		pass := filter.Unique(self, 100, p)
		if got, want := passes(pass, 1, 2, 1, 2), []bool{true, true, false, false}; !slices.Equal(got, want) {
			t.Errorf("Unique(p = %v) passed %v, want %v", p, got, want)
		}
	}
}

// Unique allocates nothing past its creation, rotations included. Not parallel: AllocsPerRun counts every goroutine's
// allocations.
func TestUnique_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	const n = 10
	pass := filter.Unique(self, n, 0.01)
	key := uint64(0)
	// A new key, then a copy, rotating once in n calls.
	step := func() {
		pass(key)
		pass(key)
		key++
	}
	if allocs := testing.AllocsPerRun(10*n, step); allocs != 0 {
		t.Errorf("a key allocates %v times, want 0", allocs)
	}
}

// BenchmarkUnique measures a key new to Unique, and a copy of one it remembers.
func BenchmarkUnique(b *testing.B) {
	for _, bench := range []struct {
		name string
		key  func(i uint64) uint64
	}{
		{name: "new", key: self},
		{name: "copy", key: func(uint64) uint64 { return 0 }},
	} {
		b.Run(bench.name, func(b *testing.B) {
			pass := filter.Unique(self, 10_000, 0.01)
			i := uint64(0)
			for b.Loop() {
				pass(bench.key(i))
				i++
			}
		})
	}
}
