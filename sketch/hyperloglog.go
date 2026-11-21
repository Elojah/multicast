package sketch

import (
	"math"
	"math/bits"
)

const (
	minPrecision = 4
	maxPrecision = 16
)

// HyperLogLog counts the distinct keys it took, within a share of error that depends only on its size, however many
// keys and copies come. Create one with NewHyperLogLog.
type HyperLogLog struct {
	// registers holds, for each group of keys, picked by the high bits of their hash, the highest rank seen: the
	// leading zeros of the other bits, plus one.
	registers []uint8
	// histogram counts the registers holding each rank, from 0 to 65 − precision, so that Count needs no pass over them.
	histogram [66 - minPrecision]uint32
	precision uint8
}

// NewHyperLogLog returns a HyperLogLog of 2^precision one-byte registers, whose Count is off by about 1.04/√registers
// of the distinct keys: 3.3% for 1 KiB, at precision 10, 1.6% for 4 KiB, at 12, 0.8% for 16 KiB, at 14. precision is
// clamped to [4, 16].
func NewHyperLogLog(precision int) *HyperLogLog {
	precision = min(max(precision, minPrecision), maxPrecision)
	h := &HyperLogLog{registers: make([]uint8, 1<<precision), precision: uint8(precision)} //nolint:gosec // clamped to [4, 16]
	h.histogram[0] = uint32(len(h.registers))                                             //nolint:gosec // at most 1<<16

	return h
}

// Add takes key.
func (h *HyperLogLog) Add(key uint64) {
	x := mix(key + golden)
	p := h.precision
	// The bit set below the hash's low bits caps the leading zeros at 64 − precision.
	h.raise(x>>(64-p), uint8(bits.LeadingZeros64(x<<p|1<<(p-1))+1)) //nolint:gosec // at most 61
}

// Count returns about how many distinct keys Add took, with Ertl's estimator, from the histogram of the registers: a
// single formula, without the switch to linear counting nor the bias tables of other estimators, so even a few keys
// are counted closely. It takes as long whatever the size.
func (h *HyperLogLog) Count() uint64 {
	m := float64(len(h.registers))
	q := 64 - int(h.precision)
	z := m * tau(1-float64(h.histogram[q+1])/m)
	for k := q; k >= 1; k-- {
		z = 0.5 * (z + float64(h.histogram[k]))
	}
	z += m * sigma(float64(h.histogram[0])/m)
	estimate := m * m / (2 * math.Ln2 * z)
	// Converting a float64 out of range is up to the compiler.
	if estimate >= 1<<64 {
		return math.MaxUint64
	}

	return uint64(math.Round(estimate))
}

// Merge takes every key other took, as if Add had. other must have the same precision, or Merge panics.
func (h *HyperLogLog) Merge(other *HyperLogLog) {
	if h.precision != other.precision {
		panic("sketch: Merge of HyperLogLog of another precision")
	}
	for i, rank := range other.registers {
		h.raise(uint64(i), rank)
	}
}

// Reset forgets every key.
func (h *HyperLogLog) Reset() {
	clear(h.registers)
	clear(h.histogram[:])
	h.histogram[0] = uint32(len(h.registers)) //nolint:gosec // at most 1<<16
}

// raise sets register i to rank if higher, and moves it in the histogram.
func (h *HyperLogLog) raise(i uint64, rank uint8) {
	if old := h.registers[i]; rank > old {
		h.histogram[old]--
		h.histogram[rank]++
		h.registers[i] = rank
	}
}

// sigma is Ertl's σ, for the registers still at 0.
func sigma(x float64) float64 {
	if x == 1 {
		return math.Inf(1)
	}
	y, z := 1.0, x
	for {
		x *= x
		next := z + x*y
		if next == z {
			return z
		}
		y += y
		z = next
	}
}

// tau is Ertl's τ, for the registers at the highest rank.
func tau(x float64) float64 {
	if x == 0 || x == 1 {
		return 0
	}
	y, z := 1.0, 1-x
	for {
		x = math.Sqrt(x)
		y *= 0.5
		next := z - (1-x)*(1-x)*y
		if next == z {
			return z / 3
		}
		z = next
	}
}
