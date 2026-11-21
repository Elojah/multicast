package filter

import (
	"math"
	"math/bits"
	"sync"
)

const (
	// minRate is the lowest false positive rate Unique takes, since a Bloom filter cannot reach 0.
	minRate = 1e-9
	// maxHashes bounds hashes, which minRate makes 31.
	maxHashes = 32
	// golden is splitmix64's increment, added before each mix so that key 0 does not hash to 0.
	golden = 0x9e3779b97f4a7c15
)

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
// replaces previous, which is cleared to become current. A key remembered is in either, so both are checked.
type unique struct {
	// mu guards current, previous and passed: a mutex rather than atomics, so that previous is cleared in place, and of
	// the values racing in with one key, one passes.
	mu       sync.Mutex
	current  []uint64
	previous []uint64
	passed   int

	n int
	// hashes is how many bits each key sets, of size in each generation.
	hashes uint64
	size   uint64
}

// newUnique sizes each generation for n keys and half of p, since a key is checked against both.
func newUnique(n int, p float64) *unique {
	if p < minRate || math.IsNaN(p) {
		p = minRate
	}
	p = min(p, 1)
	perKey := -math.Log(p/2) / (math.Ln2 * math.Ln2)
	words := uint64(math.Ceil(float64(n) * perKey / 64))
	generations := make([]uint64, 2*words)

	return &unique{
		current:  generations[:words:words],
		previous: generations[words:],
		n:        n,
		hashes:   uint64(max(1, math.Round(perKey*math.Ln2))),
		size:     words * 64,
	}
}

// pass reports whether key is new, and remembers it if so.
func (u *unique) pass(key uint64) bool {
	var buf [maxHashes]uint64
	at := u.locate(key, &buf)

	u.mu.Lock()
	pass := !has(u.previous, at) && !has(u.current, at)
	if pass {
		u.add(at)
	}
	u.mu.Unlock()

	return pass
}

// locate returns the bits key sets, below size, in buf. Each comes from a mix of its own: double hashing, two hashes
// combined, lets two keys share every bit about once in size² pairs, more often than p in a small filter. The high half
// of a multiplication stands in for a modulo, which a Cortex-M0 has no instruction for.
func (u *unique) locate(key uint64, buf *[maxHashes]uint64) []uint64 {
	h := mix(key + golden)
	for i := range u.hashes {
		h += golden
		buf[i], _ = bits.Mul64(mix(h), u.size)
	}

	return buf[:u.hashes]
}

// add sets the bits at in current, then rotates the generations once current took n keys.
func (u *unique) add(at []uint64) {
	for _, bit := range at {
		u.current[bit/64] |= 1 << (bit % 64)
	}
	u.passed++
	if u.passed < u.n {
		return
	}
	clear(u.previous)
	u.current, u.previous = u.previous, u.current
	u.passed = 0
}

// has reports whether every bit at is set in generation.
func has(generation, at []uint64) bool {
	for _, bit := range at {
		if generation[bit/64]&(1<<(bit%64)) == 0 {
			return false
		}
	}

	return true
}

// mix is splitmix64's finalizer, so that keys close together, such as frame counters, set bits far apart.
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31

	return x
}
