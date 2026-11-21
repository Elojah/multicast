package sketch

import (
	"cmp"
	"math"
	"slices"
)

const (
	maxTopK = 1 << 20
	// topKRows is how many buckets a key has: two keep a frequent key's count, more only slow Add.
	topKRows = 2
	// decaySteps bounds the counts another key decays: 0.8^100 is about 2e-10.
	decaySteps = 100
)

// decayChances holds, for each count, the chance out of 2³² that another key decays it: 0.8^count, from integers only, so
// that the same keys give the same counts under any compiler.
var decayChances = decayTable()

// TopK finds the k keys that came most often, the heavy hitters, such as the chattiest sensors, with about how many
// times, in fixed memory whatever the number of keys. Create one with NewTopK.
//
// It is HeavyKeeper: each key has a bucket in each of two rows, holding the fingerprint of a key and its count. A key
// decays another's count by one with chance 0.8^count, and takes its bucket once it reaches 0, so that rare keys wear
// each other out while frequent ones hold theirs. It finds the most frequent keys best when a few stand out: when all
// come about as often, which come on top is up to chance. It has no Merge, since buckets cannot be merged soundly.
type TopK struct {
	// buckets holds topKRows rows of width.
	buckets []bucket
	width   uint64
	// heap holds the k keys of highest count, the lowest first.
	heap []ranked
	// index finds a key in heap: an open addressing table of a power of two slots, at least 2k, each holding a key's
	// place in heap plus one, or 0. mask is its size minus one.
	index []uint32
	mask  uint64
	// random is a splitmix64 stream for the decays, from 0, so that the same keys give the same counts.
	random uint64
}

// Entry is a key TopK found, with about how many times it came.
type Entry struct {
	Key   uint64
	Count uint64
}

// bucket is one of a key's, if fingerprint is its, or another's. A count of 0 is empty.
type bucket struct {
	fingerprint uint32
	count       uint32
}

// ranked is a key in TopK's heap, with its count and its slot in the index.
type ranked struct {
	key   uint64
	count uint32
	slot  uint32
}

// NewTopK returns a TopK of the k most frequent keys, k clamped to [1, 2²⁰], in about 290·k bytes, 4 KiB at least:
// 28 KiB for k = 100.
func NewTopK(k int) *TopK {
	k = min(max(k, 1), maxTopK)
	width := uint64(max(16*k, 256))
	slots := 2
	for slots < 2*k {
		slots *= 2
	}

	return &TopK{
		buckets: make([]bucket, topKRows*width),
		width:   width,
		heap:    make([]ranked, 0, k),
		index:   make([]uint32, slots),
		mask:    uint64(max(slots, 2)) - 1,
	}
}

// Add counts key once.
func (t *TopK) Add(key uint64) {
	t.AddN(key, 1)
}

// AddN counts key n times, as n Adds in a row would.
func (t *TopK) AddN(key, n uint64) {
	if n == 0 {
		return
	}
	h := mix(key + golden)
	fingerprint := uint32(h >> 32)
	count := uint32(0)
	for row := range uint64(topKRows) {
		h += golden
		b := &t.buckets[row*t.width+below(mix(h), t.width)]
		if b.count == 0 || b.fingerprint == fingerprint {
			b.fingerprint = fingerprint
			b.count = addSat32(b.count, n)
		} else {
			t.decay(b, fingerprint, n)
		}
		if b.fingerprint == fingerprint {
			count = max(count, b.count)
		}
	}
	t.rank(key, count)
}

// Top appends the keys found to dst, k at most, the most frequent first, then by key, and returns it. It allocates
// nothing if dst has room.
func (t *TopK) Top(dst []Entry) []Entry {
	start := len(dst)
	for _, r := range t.heap {
		dst = append(dst, Entry{Key: r.key, Count: uint64(r.count)})
	}
	slices.SortFunc(dst[start:], func(a, b Entry) int {
		if c := cmp.Compare(b.Count, a.Count); c != 0 {
			return c
		}

		return cmp.Compare(a.Key, b.Key)
	})

	return dst
}

// Reset forgets every key.
func (t *TopK) Reset() {
	clear(t.buckets)
	clear(t.index)
	t.heap = t.heap[:0]
	t.random = 0
}

// decay decays b, another key's bucket, once for each of n tries that draws under decayChances[count], and gives it to
// fingerprint once its count reaches 0, with the tries left.
func (t *TopK) decay(b *bucket, fingerprint uint32, n uint64) {
	for b.count < decaySteps {
		tries, ok := t.nextDecay(b.count, n)
		if !ok {
			return
		}
		n -= tries
		b.count--
		if b.count == 0 {
			b.fingerprint = fingerprint
			b.count = addSat32(1, n)

			return
		}
		if n == 0 {
			return
		}
	}
}

// nextDecay returns how many tries, of n at most, it takes to decay count, or false if more. One try is a draw, in
// integers, and more a geometric skip, so that AddN takes as long whatever n.
func (t *TopK) nextDecay(count uint32, n uint64) (uint64, bool) {
	t.random += golden
	r := mix(t.random)
	if n == 1 {
		return 1, r < uint64(decayChances[count])<<32
	}
	p := float64(decayChances[count]) / (1 << 32)
	u := float64(r>>11) / (1 << 53)
	tries := 1 + math.Floor(math.Log1p(-u)/math.Log1p(-p))
	if tries > float64(n) {
		return 0, false
	}

	return uint64(tries), true
}

// rank puts key in the heap with count, if higher than the lowest there, or raises it there.
func (t *TopK) rank(key uint64, count uint32) {
	full := len(t.heap) == cap(t.heap)
	// A key in the heap has a count at least the lowest, so the lookup can wait.
	if count == 0 || (full && count <= t.heap[0].count) {
		return
	}
	if i, ok := t.find(key); ok {
		if count > t.heap[i].count {
			t.heap[i].count = count
			t.down(i)
		}

		return
	}
	if !full {
		t.heap = append(t.heap, ranked{key: key, count: count})
		t.insert(len(t.heap) - 1)
		t.up(len(t.heap) - 1)

		return
	}
	t.remove(t.heap[0].slot)
	t.heap[0] = ranked{key: key, count: count}
	t.insert(0)
	t.down(0)
}

// up moves heap's i-th entry up to its place.
func (t *TopK) up(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if t.heap[parent].count <= t.heap[i].count {
			return
		}
		t.swap(i, parent)
		i = parent
	}
}

// down moves heap's i-th entry down to its place.
func (t *TopK) down(i int) {
	for {
		lowest := i
		for _, child := range [2]int{2*i + 1, 2*i + 2} {
			if child < len(t.heap) && t.heap[child].count < t.heap[lowest].count {
				lowest = child
			}
		}
		if lowest == i {
			return
		}
		t.swap(i, lowest)
		i = lowest
	}
}

// swap swaps heap's i-th and j-th entries, and their places in the index.
func (t *TopK) swap(i, j int) {
	t.heap[i], t.heap[j] = t.heap[j], t.heap[i]
	t.index[t.heap[i].slot] = uint32(i + 1) //nolint:gosec // k at most 2²⁰
	t.index[t.heap[j].slot] = uint32(j + 1) //nolint:gosec // k at most 2²⁰
}

// find returns key's place in heap, if there.
func (t *TopK) find(key uint64) (int, bool) {
	for slot := t.home(key); ; slot = (slot + 1) & t.mask {
		at := t.index[slot]
		if at == 0 {
			return 0, false
		}
		if t.heap[at-1].key == key {
			return int(at - 1), true
		}
	}
}

// insert puts heap's i-th entry in the index, in the first free slot from its key's.
func (t *TopK) insert(i int) {
	slot := t.home(t.heap[i].key)
	for t.index[slot] != 0 {
		slot = (slot + 1) & t.mask
	}
	t.index[slot] = uint32(i + 1) //nolint:gosec // k at most 2²⁰
	t.heap[i].slot = uint32(slot) //nolint:gosec // at most 2²¹ slots
}

// remove frees slot in the index, moving back each entry after it that a lookup would no longer reach, so that a free
// slot always ends a lookup.
func (t *TopK) remove(slot uint32) {
	free := uint64(slot)
	t.index[free] = 0
	for next := (free + 1) & t.mask; t.index[next] != 0; next = (next + 1) & t.mask {
		at := t.index[next]
		// It may move back unless its key's slot is past free, up to next.
		if home := t.home(t.heap[at-1].key); (next-home)&t.mask >= (next-free)&t.mask {
			t.index[free] = at
			t.heap[at-1].slot = uint32(free) //nolint:gosec // at most 2²¹ slots
			t.index[next] = 0
			free = next
		}
	}
}

// home returns key's slot in the index.
func (t *TopK) home(key uint64) uint64 {
	return mix(key^golden) & t.mask
}

// decayTable returns decayChances: each 4/5 of the one before, from 2³² − 1.
func decayTable() [decaySteps]uint32 {
	var table [decaySteps]uint32
	chance := uint32(math.MaxUint32)
	for count := range table {
		table[count] = chance
		chance -= chance / 5
	}

	return table
}
