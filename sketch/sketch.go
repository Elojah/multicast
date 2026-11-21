package sketch

import (
	"math"
	"math/bits"
)

// golden is splitmix64's increment, added before each mix so that key 0 does not hash to 0.
const golden = 0x9e3779b97f4a7c15

// mix is splitmix64's finalizer, so that keys close together, such as frame counters, land far apart.
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31

	return x
}

// below maps h to [0, n). The high half of a multiplication stands in for a modulo, which a Cortex-M0 has no
// instruction for.
func below(h, n uint64) uint64 {
	hi, _ := bits.Mul64(h, n)

	return hi
}

// clamp returns x within [lo, hi], and lo for NaN.
func clamp(x, lo, hi float64) float64 {
	if x < lo || math.IsNaN(x) {
		return lo
	}

	return min(x, hi)
}

// addSat32 returns a + n, or the largest uint32 if it overflows.
func addSat32(a uint32, n uint64) uint32 {
	return uint32(min(uint64(a)+min(n, math.MaxUint32), math.MaxUint32)) //nolint:gosec // clamped to uint32
}

// addSat returns a + b, or the largest uint64 if it overflows.
func addSat(a, b uint64) uint64 {
	if sum := a + b; sum >= a {
		return sum
	}

	return math.MaxUint64
}
