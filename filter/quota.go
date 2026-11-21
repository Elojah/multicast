package filter

import (
	"math"
	"sync"
	"time"

	"github.com/elojah/multicast/sketch"
)

// Quota returns a filter that passes a value unless n values with its key passed within d, as far as it remembers,
// such as the alarms of a door sensor with a loose contact. It passes at most n values of a key in any span of d, and
// forgets each one between d and 2d after it passed, so a key that never stops gets n values through every 2d. n <= 0
// or d <= 0 passes every value.
//
// It counts in a count-min sketch, in fixed memory: about 11.5·keys·log2(2/p) bytes, 9 KiB for keys = 100 and p = 0.01,
// where keys is how many keys pass values within d. Of the values whose key is under its quota, it wrongly rejects up
// to a share p, clamped to [1e-9, 1], which the subscriber never gets, nor reports (subscriber.WithFilter). Of the
// values racing in with one key, at most n pass.
//
// For a string ID, key can return maphash.String with one seed.
func Quota[T any](key func(msg T) uint64, n int, d time.Duration, keys int, p float64) func(T) bool {
	if n <= 0 || d <= 0 {
		return func(T) bool { return true }
	}
	q := newQuota(n, d, keys, p)

	return func(msg T) bool { return q.pass(key(msg)) }
}

// quota counts the values passed in two generations of a count-min sketch, each spanning d: current until end, then
// previous until end + d. A value counts in either, so both are summed.
type quota struct {
	// mu guards current, previous and end, so that previous is reset in place, and a value's count is checked and
	// raised at once.
	mu       sync.Mutex
	current  *sketch.CountMin
	previous *sketch.CountMin
	// end is when current ends, as time since start.
	end time.Duration

	start time.Time
	d     time.Duration
	n     uint64
}

// newQuota sizes each generation for that many keys and half of p, since a value is counted in both. A value under its
// quota is rejected only if, in every row of a generation, another key shares its counter: a chance of
// 1 − (1 − 1/w)^keys, at most 1/2 with w = keys/ln 2 + 1 counters a row, so log2(2/p) rows bring it to p/2.
func newQuota(n int, d time.Duration, keys int, p float64) *quota {
	if p < minRate || math.IsNaN(p) {
		p = minRate
	}
	p = min(p, 1)
	width := int(math.Ceil(float64(max(keys, 1))/math.Ln2)) + 1
	depth := int(math.Ceil(math.Log2(2 / p)))

	return &quota{
		current:  sketch.NewCountMinSize(width, depth),
		previous: sketch.NewCountMinSize(width, depth),
		end:      d,
		start:    time.Now(),
		d:        d,
		n:        uint64(max(n, 0)),
	}
}

// pass reports whether key is under its quota, and counts it if so.
func (q *quota) pass(key uint64) bool {
	// Read before the lock: if another call rotates meanwhile, now is still before the new end.
	now := time.Since(q.start)
	q.mu.Lock()
	q.rotate(now)
	pass := q.previous.Count(key)+q.current.Count(key) < q.n
	if pass {
		q.current.Add(key)
	}
	q.mu.Unlock()

	return pass
}

// rotate makes current previous once it ended at now, or resets both if it ended d ago or more.
func (q *quota) rotate(now time.Duration) {
	if now < q.end {
		return
	}
	q.previous.Reset()
	if now-q.end < q.d {
		q.current, q.previous = q.previous, q.current
		q.end = after(q.end, q.d)

		return
	}
	q.current.Reset()
	q.end = after(now, q.d)
}

// after returns t + d, or the largest time.Duration if it overflows.
func after(t, d time.Duration) time.Duration {
	if sum := t + d; sum >= t {
		return sum
	}

	return math.MaxInt64
}
