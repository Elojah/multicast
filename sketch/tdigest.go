package sketch

import (
	"math"
	"slices"
)

const (
	minCompression = 10
	maxCompression = 10_000
)

// TDigest summarises a stream of numbers to tell its quantiles, such as the median or the 99th percentile, and its
// CDF. Create one with NewTDigest.
//
// It is a merging t-digest: numbers wait in a buffer, sorted and merged into centroids once it is full, each centroid
// a mean and how many numbers it stands for. A centroid near the median stands for many, one near a tail for few, so
// that extreme quantiles stay close too, as the arcsine scale function sets: each may span one unit of
// k(q) = compression/2π · asin(2q − 1).
type TDigest struct {
	// centroids are sorted by mean, and scratch is where a merge writes the next ones, each of compression + 2 at most.
	centroids []centroid
	scratch   []centroid
	buffer    []float64
	// weight is the sum of the centroids' weights, n that of every number added, the buffer included.
	weight float64
	n      uint64
	// lowest and highest are the exact extremes, which Quantile(0) and Quantile(1) return.
	lowest  float64
	highest float64
	// step is 2π/compression: how far a centroid may reach, as an arcsine.
	step float64
	// reverse is whether the next merge goes from the highest mean down, as every other does, so that neither tail ends
	// up with smaller centroids than the other.
	reverse bool
}

// centroid stands for weight numbers around mean. One of weight 1 is a number added, exact.
type centroid struct {
	mean   float64
	weight float64
}

// add merges c into a.
func (a *centroid) add(c centroid) {
	a.weight += c.weight
	a.mean += (c.mean - a.mean) * c.weight / a.weight
}

// NewTDigest returns a TDigest of compression + 2 centroids at most, and a buffer of 5·compression numbers, in about
// 72·compression bytes: 7 KiB for 100. The higher compression, the closer its quantiles: off by about 0.03% of rank
// for 100, 0.01% for 200, on numbers in random order. compression is clamped to [10, 10,000].
func NewTDigest(compression float64) *TDigest {
	compression = clamp(compression, minCompression, maxCompression)
	size := int(math.Ceil(compression)) + 2

	return &TDigest{
		centroids: make([]centroid, 0, size),
		scratch:   make([]centroid, 0, size),
		buffer:    make([]float64, 0, int(math.Ceil(5*compression))),
		lowest:    math.Inf(1),
		highest:   math.Inf(-1),
		step:      2 * math.Pi / compression,
	}
}

// Add takes x, unless NaN or infinite.
func (t *TDigest) Add(x float64) {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return
	}
	if len(t.buffer) == cap(t.buffer) {
		t.flush()
	}
	t.buffer = append(t.buffer, x)
	t.n++
	t.lowest = min(t.lowest, x)
	t.highest = max(t.highest, x)
}

// Count returns how many numbers Add took, Merge included.
func (t *TDigest) Count() uint64 {
	return t.n
}

// Quantile returns about the number a share q of the others are below, q clamped to [0, 1]: the lowest added at 0,
// the highest at 1, and NaN if none was. Its error is in rank, not value. It merges the buffer first, so it writes.
func (t *TDigest) Quantile(q float64) float64 {
	t.flush()
	if t.weight == 0 {
		return math.NaN()
	}
	index := clamp(q, 0, 1) * t.weight
	if index < 1 {
		return t.lowest
	}
	if index >= t.weight-1 {
		return t.highest
	}
	if x, ok := t.quantileTail(index); ok {
		return x
	}

	return t.quantileBetween(index)
}

// CDF returns about the share of the numbers added below x, those equal to x counting half, and NaN if none was. It
// merges the buffer first, so it writes.
func (t *TDigest) CDF(x float64) float64 {
	t.flush()
	switch {
	case t.weight == 0:
		return math.NaN()
	case x < t.lowest:
		return 0
	case x > t.highest:
		return 1
	case len(t.centroids) == 1:
		if t.highest == t.lowest {
			return 0.5
		}

		return (x - t.lowest) / (t.highest - t.lowest)
	}
	if share, ok := t.cdfTail(x); ok {
		return share
	}

	return t.cdfBetween(x)
}

// Merge takes every number other took, as if Add had, but closer than Add would since other's centroids are already
// sorted. It merges both buffers first, so it writes to other too.
func (t *TDigest) Merge(other *TDigest) {
	other.flush()
	if other.weight == 0 {
		return
	}
	t.flush()
	t.merge(nil, other.centroids, other.weight)
	t.n += other.n
	t.lowest = min(t.lowest, other.lowest)
	t.highest = max(t.highest, other.highest)
}

// Reset forgets every number.
func (t *TDigest) Reset() {
	t.centroids = t.centroids[:0]
	t.buffer = t.buffer[:0]
	t.weight, t.n = 0, 0
	t.lowest, t.highest = math.Inf(1), math.Inf(-1)
	t.reverse = false
}

// flush merges the buffer into the centroids.
func (t *TDigest) flush() {
	if len(t.buffer) == 0 {
		return
	}
	slices.Sort(t.buffer)
	t.merge(t.buffer, nil, float64(len(t.buffer)))
	t.buffer = t.buffer[:0]
}

// merge merges into the centroids either values or centroids, sorted, of weight in all, in one pass, each new centroid
// taking the next in order while it spans less than one unit of the scale function.
func (t *TDigest) merge(values []float64, centroids []centroid, weight float64) {
	total := t.weight + weight
	c := cursor{a: t.centroids, values: values, centroids: centroids, reverse: t.reverse}
	out := t.scratch[:0]
	current, _ := c.next()
	// done is the weight of the centroids out, and limit the most current may reach, both from the lowest mean or, if
	// reverse, the highest: the scale function is symmetric.
	done, limit := 0.0, total*t.limit(0)
	for next, ok := c.next(); ok; next, ok = c.next() {
		if done+current.weight+next.weight <= limit {
			current.add(next)

			continue
		}
		out = appendCentroid(out, current)
		done += current.weight
		limit = total * t.limit(done/total)
		current = next
	}
	out = appendCentroid(out, current)
	if t.reverse {
		slices.Reverse(out)
	}
	t.centroids, t.scratch = out, t.centroids[:0]
	t.weight = total
	t.reverse = !t.reverse
}

// limit returns the quantile at one unit of the scale function past q: (sin(asin(2q − 1) + step) + 1)/2.
func (t *TDigest) limit(q float64) float64 {
	// Rounding may take 2q − 1 past 1, where asin is NaN, and past π/2, sin would come back down.
	theta := math.Asin(clamp(2*q-1, -1, 1)) + t.step
	if theta >= math.Pi/2 {
		return 1
	}

	return (math.Sin(theta) + 1) / 2
}

// quantileTail interpolates between the exact extreme and the first or last centroid's mean, if index falls in between.
func (t *TDigest) quantileTail(index float64) (float64, bool) {
	first, last := t.centroids[0], t.centroids[len(t.centroids)-1]
	if first.weight > 1 && index < first.weight/2 {
		return t.lowest + (index-1)/(first.weight/2-1)*(first.mean-t.lowest), true
	}
	if last.weight > 1 && t.weight-index <= last.weight/2 {
		return t.highest - (t.weight-index-1)/(last.weight/2-1)*(t.highest-last.mean), true
	}

	return 0, false
}

// quantileBetween interpolates between the means of the two centroids index falls between, each centroid's weight
// spread around its mean, but one of weight 1's on its mean.
func (t *TDigest) quantileBetween(index float64) float64 {
	done := t.centroids[0].weight / 2
	for i := range len(t.centroids) - 1 {
		left, right := t.centroids[i], t.centroids[i+1]
		between := (left.weight + right.weight) / 2
		if done+between <= index {
			done += between

			continue
		}
		leftUnit, rightUnit := 0.0, 0.0
		if left.weight == 1 {
			if index-done < 0.5 {
				return left.mean
			}
			leftUnit = 0.5
		}
		if right.weight == 1 {
			if done+between-index <= 0.5 {
				return right.mean
			}
			rightUnit = 0.5
		}
		// Two of weight 1 return above, so the weights are not both 0.
		toLeft, toRight := index-done-leftUnit, done+between-index-rightUnit

		return min(max((left.mean*toRight+right.mean*toLeft)/(toLeft+toRight), left.mean), right.mean)
	}

	return t.highest
}

// cdfTail interpolates between the exact extreme and the first or last centroid's mean, if x falls in between.
func (t *TDigest) cdfTail(x float64) (float64, bool) {
	first, last := t.centroids[0], t.centroids[len(t.centroids)-1]
	if x < first.mean {
		// The lowest is a number added, so first.weight > 1.
		if x == t.lowest {
			return 0.5 / t.weight, true
		}

		return (1 + (x-t.lowest)/(first.mean-t.lowest)*(first.weight/2-1)) / t.weight, true
	}
	if x > last.mean {
		if x == t.highest {
			return 1 - 0.5/t.weight, true
		}

		return 1 - (1+(t.highest-x)/(t.highest-last.mean)*(last.weight/2-1))/t.weight, true
	}

	return 0, false
}

// cdfBetween finds the centroids x equals, or the two it falls between, and interpolates their weights.
func (t *TDigest) cdfBetween(x float64) float64 {
	done := 0.0
	for i := 0; i < len(t.centroids); i++ {
		c := t.centroids[i]
		if c.mean == x {
			// Every centroid at x counts half.
			at := 0.0
			for ; i < len(t.centroids) && t.centroids[i].mean == x; i++ {
				at += t.centroids[i].weight
			}

			return (done + at/2) / t.weight
		}
		if i+1 == len(t.centroids) || x >= t.centroids[i+1].mean {
			done += c.weight

			continue
		}
		right := t.centroids[i+1]
		// A centroid of weight 1 stands for a number on its mean, which takes no part in the interpolation.
		leftOut, rightOut := 0.0, 0.0
		switch {
		case c.weight == 1 && right.weight == 1:
			return (done + 1) / t.weight
		case c.weight == 1:
			leftOut = 0.5
		case right.weight == 1:
			rightOut = 0.5
		}
		between := (c.weight+right.weight)/2 - leftOut - rightOut
		start := done + c.weight/2 + leftOut

		return (start + between*(x-c.mean)/(right.mean-c.mean)) / t.weight
	}

	return 1
}

// appendCentroid appends c to out, or merges it into the last if out is full, which rounding alone could cause.
func appendCentroid(out []centroid, c centroid) []centroid {
	if len(out) == cap(out) {
		out[len(out)-1].add(c)

		return out
	}

	return append(out, c)
}

// cursor walks the centroids a and either values, as centroids of weight 1, or centroids, all sorted by mean, from the
// lowest or, if reverse, the highest.
type cursor struct {
	a         []centroid
	values    []float64
	centroids []centroid
	i, j      int
	reverse   bool
}

// next returns the next centroid, if any is left.
func (c *cursor) next() (centroid, bool) {
	other, hasOther := c.other()
	if c.i == len(c.a) {
		if hasOther {
			c.j++
		}

		return other, hasOther
	}
	a := c.a[c.index(c.i, len(c.a))]
	if hasOther && (other.mean < a.mean) != c.reverse && other.mean != a.mean {
		c.j++

		return other, true
	}
	c.i++

	return a, true
}

// other returns the next of values or centroids, without moving past it.
func (c *cursor) other() (centroid, bool) {
	if n := len(c.values); c.j < n {
		return centroid{mean: c.values[c.index(c.j, n)], weight: 1}, true
	}
	if n := len(c.centroids); c.j < n {
		return c.centroids[c.index(c.j, n)], true
	}

	return centroid{}, false
}

// index returns where the i-th of n is, from the end if reverse.
func (c *cursor) index(i, n int) int {
	if c.reverse {
		return n - 1 - i
	}

	return i
}
