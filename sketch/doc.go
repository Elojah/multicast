// Package sketch holds probabilistic data structures, which answer questions about a stream of keys in fixed memory,
// for a share of error: Bloom whether a key came before, CountMin how many times, HyperLogLog how many distinct keys
// came, TopK which came most. TDigest tells the quantiles of a stream of numbers instead, such as readings.
//
//	seen := sketch.NewBloom(10_000, 0.01)
//	id, err := g.Subscribe(ctx, func(_ context.Context, _ uint64, f frame) error {
//		if !seen.Add(uint64(f.Meter)) {
//			return nil
//		}
//		...
//	})
//
// Keys are uint64, mixed before use, so that keys close together, such as sensor IDs, spread. For a string, use
// maphash.String with one seed. A sketch allocates only when created, and its constructor clamps each parameter to the
// range it states, NaN to the lowest.
//
// A sketch is not safe for concurrent use. Feed it from one goroutine, such as a subscriber's handle, which handles one
// message at a time, and read it there too, such as every n-th message, or lock one mutex around every call on both
// sides.
package sketch
