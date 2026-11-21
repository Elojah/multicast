package sketch_test

import "math/rand/v2"

// newRand returns a source of the same numbers every run, under TinyGo too: tests draw only integers from it, since
// math.Exp and math.Log, which rand's Zipf and NormFloat64 call, may round differently there.
func newRand() *rand.Rand {
	return rand.New(rand.NewPCG(1, 2)) //nolint:gosec // A test needs no cryptographic randomness.
}

// zipf returns a stream in which key i of keys comes ⌊scale/(i+1)⌋ times, shuffled, and how many times each came.
func zipf(keys, scale uint64) ([]uint64, []uint64) {
	counts := make([]uint64, keys)
	var stream []uint64
	for key := range keys {
		counts[key] = scale / (key + 1)
		for range counts[key] {
			stream = append(stream, key)
		}
	}
	newRand().Shuffle(len(stream), func(i, j int) { stream[i], stream[j] = stream[j], stream[i] })

	return stream, counts
}
