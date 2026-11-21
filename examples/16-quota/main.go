// filter.Quota hands a subscriber at most n messages per key within a window. A door sensor with a loose contact
// raises its alarm again and again, which would drown the others: keyed by sensor, at most 3 alarms an hour from each
// reach the siren. It may also reject one alarm in 1,000 under its quota (a count-min sketch), for fixed memory.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/filter"
	"github.com/elojah/multicast/subscriber"
)

// alarm is a sensor's, numbered from 1 for each.
type alarm struct {
	Sensor uint32
	Count  int
}

func main() {
	ctx := context.Background()
	g := multicast.New[alarm]()

	_, err := g.Subscribe(ctx, func(_ context.Context, _ uint64, a alarm) error {
		fmt.Printf("siren: sensor %d, alarm %d\n", a.Sensor, a.Count)

		return nil
	}, subscriber.WithFilter(filter.Quota(func(a alarm) uint64 { return uint64(a.Sensor) }, 3, time.Hour, 100, 0.001)))
	if err != nil {
		log.Fatal(err)
	}

	// Sensor 3, the door, raises 8 alarms, among 2 from sensor 5, a window.
	alarms := []alarm{{3, 1}, {3, 2}, {5, 1}, {3, 3}, {3, 4}, {3, 5}, {5, 2}, {3, 6}, {3, 7}, {3, 8}}
	taken := 0
	for _, a := range alarms {
		taken += g.Publish(ctx, a)
	}
	if err := g.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(alarms), "alarms, handed over", taken, "times")
}
