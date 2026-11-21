// Package sketch answers questions about a stream in fixed memory. A gateway hears water meters over radio, and every
// 1,000 frames reports how many meters it heard, which sent the most, and the median and 99th percentile of the litres
// they read, in about 18 KiB however many meters there are. One subscriber feeds the sketches, and reports from its
// handle, which handles one frame at a time, so they need no lock.
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/sketch"
)

// frame is a meter's reading, the litres used since its last one.
type frame struct {
	Meter  uint32
	Litres float64
}

// report is how many frames each report covers.
const report = 1000

func main() {
	ctx := context.Background()
	g := multicast.New[frame]()

	var (
		meters    = sketch.NewHyperLogLog(10)      // 1 KiB, off by about 3%
		chattiest = sketch.NewTopK(3)              // 4 KiB
		frames    = sketch.NewCountMin(0.01, 0.01) // 5 KiB, over by at most 1% of the frames
		litres    = sketch.NewTDigest(100)         // 7 KiB
		top       = make([]sketch.Entry, 0, 3)
		heard     = 0
	)
	_, err := g.Subscribe(ctx, func(_ context.Context, _ uint64, f frame) error {
		meter := uint64(f.Meter)
		meters.Add(meter)
		chattiest.Add(meter)
		frames.Add(meter)
		litres.Add(f.Litres)
		heard++
		if heard%report != 0 {
			return nil
		}

		top = chattiest.Top(top[:0])
		fmt.Printf("%d frames from about %d meters\n", report, meters.Count())
		for _, e := range top {
			fmt.Printf("  meter %d: about %d frames, at most %d\n", e.Key, e.Count, frames.Count(e.Key))
		}
		fmt.Printf("  litres: median %.1f, 99th percentile %.1f\n", litres.Quantile(0.5), litres.Quantile(0.99))
		meters.Reset()
		chattiest.Reset()
		frames.Reset()
		litres.Reset()

		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	// Low meter numbers send more often, and most readings are small.
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // A simulation needs no cryptographic randomness.
	for range 2 * report {
		g.Publish(ctx, frame{Meter: r.Uint32N(r.Uint32N(200) + 1), Litres: float64(r.IntN(r.IntN(500)+1)) / 10})
	}
	if err := g.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
}
