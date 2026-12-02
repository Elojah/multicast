package main

import (
	"context"
	"log"
	"net"

	"github.com/elojah/mqtt"
)

func Example() {
	ctx, cancel := context.WithCancel(context.Background())
	l, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- mqtt.NewBroker().Serve(ctx, l) }()

	run(l.Addr().String())

	cancel()
	if err := <-served; err != nil {
		log.Fatal(err)
	}

	// Output:
	// rule: fan on, north at 10:00:01, 31°C
	// rule: fan on, north at 10:00:03, 33°C
	// local: north at 10:00:00, 20°C
	// local: north at 10:00:01, 31°C
	// local: north at 10:00:02, 22°C
	// local: north at 10:00:03, 33°C
	// uplink back
	// uplink: sent north at 10:00:00, 20°C
	// uplink: sent north at 10:00:01, 31°C
	// uplink: sent north at 10:00:02, 22°C
	// uplink: sent north at 10:00:03, 33°C
}
