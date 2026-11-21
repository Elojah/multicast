package filter_test

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/elojah/multicast/filter"
)

// Quota passes the first n values of each key, and rejects the others.
func TestQuota(t *testing.T) {
	t.Parallel()

	pass := filter.Quota(self, 2, time.Hour, 100, 1e-6)
	got := passes(pass, 1, 1, 1, 2, 1, 2, 2)
	if want := []bool{true, true, false, true, false, true, false}; !slices.Equal(got, want) {
		t.Errorf("Quota passed %v, want %v", got, want)
	}
}

// Quota passes at most n values of a key in any span of d, so the window before still counts.
func TestQuota_Window(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const d = time.Second
		pass := filter.Quota(self, 2, d, 100, 1e-6)
		start := time.Now()
		ats := []time.Duration{0, d / 2, 9 * d / 10, d, 19 * d / 10, 2 * d}
		got := make([]bool, 0, len(ats))
		for _, at := range ats {
			time.Sleep(at - time.Since(start))
			got = append(got, pass(1))
		}
		if want := []bool{true, true, false, false, false, true}; !slices.Equal(got, want) {
			t.Errorf("Quota passed %v at 0, d/2, 0.9d, d, 1.9d and 2d, want %v", got, want)
		}
	})
}

// Quota forgets a value between d and 2d after it passed: the earlier in its window, the longer it stays.
func TestQuota_Forgets(t *testing.T) {
	t.Parallel()

	const (
		d    = time.Second
		step = d / 10
		key  = 1
	)
	for before := range 10 {
		at := time.Duration(before) * step
		synctest.Test(t, func(t *testing.T) {
			pass := filter.Quota(self, 1, d, 100, 1e-6)
			time.Sleep(at)
			if !pass(key) {
				t.Fatalf("Quota rejected key %d, never seen, at %v", key, at)
			}
			passed := time.Now()
			for !pass(key) {
				if time.Since(passed) > 2*d {
					t.Fatalf("Quota still counts key %d, passed at %v, %v later", key, at, time.Since(passed))
				}
				time.Sleep(step)
			}
			if got, want := time.Since(passed), 2*d-at; got != want {
				t.Errorf("Quota forgot key %d, passed at %v, %v later, want %v", key, at, got, want)
			}
		})
	}
}

// Of the values of keys under their quota, Quota rejects up to a share p, with as many keys within d as it was told.
func TestQuota_FalseRejects(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const (
			keys    = 1000
			windows = 20
			d       = time.Second
		)
		for _, n := range []int{1, 3} {
			for _, p := range []float64{0.1, 0.01, 0.001} {
				pass := filter.Quota(self, n, d, keys, p)
				rejected, key := 0, uint64(0)
				for range windows {
					for range keys {
						for range n {
							if !pass(key) {
								rejected++
							}
						}
						key++
					}
					time.Sleep(d)
				}
				if values := windows * keys * n; rejected > int(p*float64(values)) {
					t.Errorf("Quota(n = %d, p = %v) rejected %d of %d values under quota, want at most %d",
						n, p, rejected, values, int(p*float64(values)))
				}
			}
		}
	})
}

// Of the values racing in with one key, n pass.
func TestQuota_Concurrent(t *testing.T) {
	t.Parallel()

	const n = 3
	pass := filter.Quota(self, n, time.Hour, 100, 0.01)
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
	if got := passed.Load(); got != 10*n {
		t.Errorf("Quota passed %d values, want the first %d of each of 10 keys", got, n)
	}
}

// Quota with n or d of 0 or less passes every value.
func TestQuota_Zero(t *testing.T) {
	t.Parallel()

	for _, bound := range []struct {
		n int
		d time.Duration
	}{{0, time.Hour}, {-1, time.Hour}, {1, 0}, {1, -time.Hour}} {
		pass := filter.Quota(self, bound.n, bound.d, 100, 0.01)
		if got, want := passes(pass, 1, 1, 1), []bool{true, true, true}; !slices.Equal(got, want) {
			t.Errorf("Quota(n = %d, d = %v) passed %v, want %v", bound.n, bound.d, got, want)
		}
	}
}

// A p out of [1e-9, 1], or keys below 1, is clamped, so Quota still passes n values of each key.
func TestQuota_Rate(t *testing.T) {
	t.Parallel()

	for _, p := range []float64{0, -1, math.Inf(-1), math.NaN(), 1, 2, math.Inf(1)} {
		pass := filter.Quota(self, 1, time.Hour, 100, p)
		if got, want := passes(pass, 1, 2, 1, 2), []bool{true, true, false, false}; !slices.Equal(got, want) {
			t.Errorf("Quota(p = %v) passed %v, want %v", p, got, want)
		}
	}
	for _, keys := range []int{0, -1} {
		pass := filter.Quota(self, 1, time.Hour, keys, 0.01)
		if got, want := passes(pass, 1, 2, 1, 2), []bool{true, true, false, false}; !slices.Equal(got, want) {
			t.Errorf("Quota(keys = %d) passed %v, want %v", keys, got, want)
		}
	}
}

// Quota allocates nothing past its creation, rotations included. Not parallel: AllocsPerRun counts every goroutine's
// allocations.
func TestQuota_Allocs(t *testing.T) { //nolint:paralleltest // AllocsPerRun counts every goroutine's allocations
	// d is short enough for the windows to rotate.
	pass := filter.Quota(self, 1, time.Microsecond, 100, 0.01)
	key := uint64(0)
	step := func() {
		pass(key)
		pass(key)
		key++
	}
	if allocs := testing.AllocsPerRun(1000, step); allocs != 0 {
		t.Errorf("a key allocates %v times, want 0", allocs)
	}
}

// BenchmarkQuota measures a key under its quota, and one over it.
func BenchmarkQuota(b *testing.B) {
	for _, bench := range []struct {
		name string
		key  func(i uint64) uint64
	}{
		{name: "under", key: func(i uint64) uint64 { return i % 100 }},
		{name: "over", key: func(uint64) uint64 { return 0 }},
	} {
		b.Run(bench.name, func(b *testing.B) {
			// Each key gets a value in every 100, so stays under 1000 an hour until its 1000th.
			pass := filter.Quota(self, 1000, time.Hour, 100, 0.01)
			i := uint64(0)
			for b.Loop() {
				pass(bench.key(i))
				i++
			}
		})
	}
}
