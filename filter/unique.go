package filter

import (
	"math"
	"sync"

	"github.com/elojah/multicast/sketch"
)

// minRate is the lowest false positive rate Unique takes, since a Bloom filter cannot reach 0.
const minRate = 1e-9

// Unique returns a filter that passes a value unless a value with its key passed before, as far as it remembers, such
// as each frame a radio sensor repeats, keyed by sensor and frame counter. It remembers each key it passes until at
// least n others have passed since, and forgets it before 2n have, in fixed memory: about 2.9·n·log2(2/p) bits, 27 KiB
// for n = 10,000 and p = 0.01. n <= 0 passes every value.
//
// It is a Bloom filter: of the keys it does not remember, it wrongly rejects up to a share p, clamped to [1e-9, 1],
// which the subscriber never gets, nor reports (subscriber.WithFilter). Use it where losing a message now and then
// beats handling one twice. A key is remembered once passed, taken or not, so a message lost then published again is
// rejected, though not one subscriber.WithReplay hands over. Of the values racing in with one key, one passes.
//
// Values with the same key are duplicates. For a string ID, key can return maphash.String with one seed.
func Unique[T any](key func(msg T) uint64, n int, p float64) func(T) bool {
	// key returns a uint64 rather than a comparable K, since TinyGo panics in maphash.Comparable.
	if n <= 0 {
		return func(T) bool { return true }
	}
	u := newUnique(n, p)

	return func(msg T) bool { return u.pass(key(msg)) }
}

// unique keeps keys in two generations of a Bloom filter: current takes each key passed, until it took n, then
// replaces previous, which is reset to become current. A key remembered is in either, so both are checked.
type unique struct {
	// mu guards current, previous and passed, so that previous is reset in place, and of the values racing in with one
	// key, one passes.
	mu       sync.Mutex
	current  *sketch.Bloom
	previous *sketch.Bloom
	passed   int

	n int
}

// newUnique sizes each generation for n keys and half of p, since a key is checked against both.
func newUnique(n int, p float64) *unique {
	if p < minRate || math.IsNaN(p) {
		p = minRate
	}
	p = min(p, 1)

	return &unique{current: sketch.NewBloom(n, p/2), previous: sketch.NewBloom(n, p/2), n: n}
}

// pass reports whether key is new, and remembers it if so.
func (u *unique) pass(key uint64) bool {
	u.mu.Lock()
	pass := !u.previous.Has(key) && u.current.Add(key)
	if pass {
		u.count()
	}
	u.mu.Unlock()

	return pass
}

// count counts a key passed, then rotates the generations once current took n keys.
func (u *unique) count() {
	u.passed++
	if u.passed < u.n {
		return
	}
	u.previous.Reset()
	u.current, u.previous = u.previous, u.current
	u.passed = 0
}
