package sketch

import "math"

// minBloomRate is the lowest false positive rate NewBloom takes, since a Bloom filter cannot reach 0.
const minBloomRate = 1e-10

// Bloom is a Bloom filter: it tells keys it never took from those it did, but for a share of false positives. Create
// one with NewBloom.
type Bloom struct {
	words []uint64
	// size is the number of bits, of which each key sets hashes.
	size   uint64
	hashes uint64
}

// NewBloom returns a Bloom that, once it took n keys, reports about a share p of the others as taken, in about
// 1.44·n·log2(1/p) bits: 12 KiB for n = 10,000 and p = 0.01. n is at least 1, and p is clamped to [1e-10, 1].
func NewBloom(n int, p float64) *Bloom {
	p = clamp(p, minBloomRate, 1)
	perKey := -math.Log(p) / (math.Ln2 * math.Ln2)
	words := max(1, uint64(math.Ceil(float64(max(n, 1))*perKey/64)))

	return &Bloom{
		words:  make([]uint64, words),
		size:   words * 64,
		hashes: uint64(max(1, math.Round(perKey*math.Ln2))),
	}
}

// Add takes key, and reports whether it is new: whether Has reported false before.
func (b *Bloom) Add(key uint64) bool {
	// missing gathers the bits that were unset, without a branch, which half the bits of a new key would mispredict.
	var missing uint64
	h := mix(key + golden)
	for range b.hashes {
		h += golden
		word, bit := b.locate(h)
		missing |= bit &^ b.words[word]
		b.words[word] |= bit
	}

	return missing != 0
}

// Has reports whether key was taken, or is a false positive.
func (b *Bloom) Has(key uint64) bool {
	h := mix(key + golden)
	for range b.hashes {
		h += golden
		if word, bit := b.locate(h); b.words[word]&bit == 0 {
			return false
		}
	}

	return true
}

// Reset forgets every key.
func (b *Bloom) Reset() {
	clear(b.words)
}

// locate returns the word and the mask of the bit h stands for. Each bit comes from a mix of its own: double hashing,
// two hashes combined, lets two keys share every bit about once in size² pairs, more often than p in a small filter.
func (b *Bloom) locate(h uint64) (uint64, uint64) {
	bit := below(mix(h), b.size)

	return bit / 64, 1 << (bit % 64)
}
