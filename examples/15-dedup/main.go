// filter.Unique hands a subscriber each message once, by key. A water meter sends each reading twice over radio, so
// that one gets through, and the bill must add it once: keyed by meter and frame counter, the copies are rejected
// before Publish sends them. It may also reject one new frame in 1,000 (a Bloom filter), for fixed memory.
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/filter"
	"github.com/elojah/multicast/subscriber"
)

// frame is a meter's reading, the litres used since its last one.
type frame struct {
	Meter  uint32
	Count  uint32 // goes up by one with each reading
	Litres int
}

func main() {
	ctx := context.Background()
	g := multicast.New[frame]()

	// Read once Shutdown returns, after the last handle.
	billed := 0
	_, err := g.Subscribe(ctx, func(_ context.Context, _ uint64, f frame) error {
		billed += f.Litres
		fmt.Printf("meter %d, frame %d: %d litres\n", f.Meter, f.Count, f.Litres)

		return nil
	}, subscriber.WithFilter(filter.Unique(func(f frame) uint64 { return uint64(f.Meter)<<32 | uint64(f.Count) }, 1000, 0.001)))
	if err != nil {
		log.Fatal(err)
	}

	frames := []frame{{7, 1, 10}, {7, 1, 10}, {8, 1, 4}, {7, 2, 12}, {8, 1, 4}, {7, 2, 12}, {8, 2, 5}, {8, 2, 5}}
	taken := 0
	for _, f := range frames {
		taken += g.Publish(ctx, f)
	}
	if err := g.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(frames), "frames, handed over", taken, "times:", billed, "litres")
}
