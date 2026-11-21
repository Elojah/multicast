package sketch

import "math"

const (
	// minEpsilon bounds NewCountMin's width to 271,829 counters a row, 1 MiB.
	minEpsilon = 1e-5
	// minDelta bounds NewCountMin's depth to 21 rows.
	minDelta = 1e-9
)

// CountMin is a count-min sketch: it counts how many times each key came, never fewer, and more by at most a share of
// all it counted. Create one with NewCountMin or NewCountMinSize.
type CountMin struct {
	// counters holds depth rows of width, row r at [r·width, (r+1)·width).
	counters []uint32
	width    uint64
	depth    uint64
	total    uint64
}

// NewCountMin returns a CountMin whose Count is above the true count by at most epsilon·Total, with probability at
// least 1 − delta, in 4·⌈e/epsilon⌉·⌈ln(1/delta)⌉ bytes: 5.3 KiB for epsilon = delta = 0.01. epsilon is clamped to
// [1e-5, 1], delta to [1e-9, 1].
func NewCountMin(epsilon, delta float64) *CountMin {
	epsilon = clamp(epsilon, minEpsilon, 1)
	delta = clamp(delta, minDelta, 1)

	return newCountMin(uint64(math.Ceil(math.E/epsilon)), max(1, uint64(math.Ceil(-math.Log(delta)))))
}

// NewCountMinSize returns a CountMin of depth rows of width counters, each at least 1, in 4·width·depth bytes. A
// collision in every row makes Count wrong, so each row added divides the chance of one by about width over the
// number of keys.
func NewCountMinSize(width, depth int) *CountMin {
	return newCountMin(uint64(max(width, 1)), uint64(max(depth, 1)))
}

// newCountMin returns a CountMin of depth rows of width.
func newCountMin(width, depth uint64) *CountMin {
	return &CountMin{counters: make([]uint32, width*depth), width: width, depth: depth}
}

// Add counts key once.
func (c *CountMin) Add(key uint64) {
	c.AddN(key, 1)
}

// AddN counts key n times. It raises only the counters below the new count (a conservative update), so a key that
// shares one with a busier key leaves it alone. Counters stop at 2³²−1, rather than wrap, so Count stays at or above
// the true count.
func (c *CountMin) AddN(key, n uint64) {
	if n == 0 {
		return
	}
	c.total = addSat(c.total, n)
	// Both at most 2³²−1, so their sum fits.
	target := uint32(min(c.Count(key)+min(n, math.MaxUint32), math.MaxUint32)) //nolint:gosec // clamped to uint32
	h := mix(key + golden)
	for row := range c.depth {
		h += golden
		i := row*c.width + below(mix(h), c.width)
		c.counters[i] = max(c.counters[i], target)
	}
}

// Count returns how many times key came, or more: the least of its counters, the one least shared.
func (c *CountMin) Count(key uint64) uint64 {
	least := uint32(math.MaxUint32)
	h := mix(key + golden)
	for row := range c.depth {
		h += golden
		least = min(least, c.counters[row*c.width+below(mix(h), c.width)])
	}

	return uint64(least)
}

// Total returns how many times every key came, Merge included: the sum epsilon is a share of.
func (c *CountMin) Total() uint64 {
	return c.total
}

// Merge adds other's counts to c's, as if c had counted other's keys too, though Count may be higher than if it had:
// the bound on its error is the same, for the Total of both. other must have the same width and depth, or Merge
// panics.
func (c *CountMin) Merge(other *CountMin) {
	if c.width != other.width || c.depth != other.depth {
		panic("sketch: Merge of CountMin of another size")
	}
	for i, o := range other.counters {
		sum := c.counters[i] + o
		if sum < o {
			sum = math.MaxUint32
		}
		c.counters[i] = sum
	}
	c.total = addSat(c.total, other.total)
}

// Reset forgets every count.
func (c *CountMin) Reset() {
	clear(c.counters)
	c.total = 0
}
