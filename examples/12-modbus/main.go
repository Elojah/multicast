// A gateway polls a PLC's temperature over Modbus TCP and fans it out to a fan rule and a trend, each filtering the
// repeated readings with filter.Changed. The rule writes the fan's coil over its own connection, and middleware.Retry
// retries a busy PLC or a timed-out request. When the PLC stops answering, the rule's next attempt connects again, while
// the next reading waits in its buffer.
//
// It is a module of its own, to keep github.com/elojah/modbus out of the library's go.mod:
// `go run -C examples/12-modbus .`. plc.go simulates the PLC, in process.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/elojah/modbus"
	"github.com/elojah/multicast"
	"github.com/elojah/multicast/filter"
	"github.com/elojah/multicast/message"
	"github.com/elojah/multicast/middleware"
	"github.com/elojah/multicast/store"
	"github.com/elojah/multicast/subscriber"
)

const (
	// The PLC's unit identifier, its temperature, in tenths of a degree, and its fan.
	unit                = 1
	temperatureRegister = 0
	fanCoil             = 0

	// The fan goes on above fanOn and off below fanOff, in tenths of a degree, so that a temperature hovering around
	// 30°C does not switch it at every poll.
	fanOn  = 300
	fanOff = 290
	// The trend keeps a reading once it has moved by deadband, in tenths of a degree.
	deadband = 10

	// A gateway would poll every second or so.
	pollEvery = 10 * time.Millisecond
	// A request the PLC has not answered by then fails with context.DeadlineExceeded.
	requestTimeout = 100 * time.Millisecond
)

type reading struct {
	Poll   int
	Tenths uint16
}

func (r reading) String() string {
	return fmt.Sprintf("poll %d, %.1f°C", r.Poll, float64(r.Tenths)/10)
}

func main() {
	ctx := context.Background()
	readings := []uint16{215, 216, 221, 232, 305, 309, 318, 296, 291, 284, 281}
	addr, stopPLC := servePLC(ctx, newPLC(readings))
	poller := connect(addr)

	g := multicast.New[reading]()
	closeRule := subscribeRule(ctx, g, addr)
	trend := store.NewRing[reading](1024)
	subscribeTrend(ctx, g, trend)
	poll(ctx, g, poller, len(readings))

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := g.Shutdown(shutdownCtx); err != nil {
		log.Fatal(err)
	}
	closeRule()
	if err := poller.Close(); err != nil {
		log.Fatal(err)
	}
	if err := stopPLC(); err != nil {
		log.Fatal(err)
	}

	printTrend(ctx, trend)
}

// connect returns a client of the PLC at addr. Its transport dials on the first request, and again on the next one
// after a failure.
func connect(addr string) *modbus.Client {
	return modbus.NewClient(modbus.NewTCPTransport(addr, modbus.WithTimeout(requestTimeout)))
}

// subscribeRule subscribes the fan rule, which writes the fan's coil over its own connection, dialed again after a
// timeout. It returns a func that closes the connection once the rule is done.
func subscribeRule(ctx context.Context, g *multicast.Group[reading], addr string) func() {
	client := connect(addr)
	// Set once a write timed out: the PLC may be gone from that connection, so the transport closed it, and Retry's next
	// attempt dials a new one. Only the rule's goroutine uses it, in handle, so it needs no lock.
	reconnecting := false
	handle := func(ctx context.Context, _ uint64, r reading) error {
		if reconnecting {
			fmt.Println("rule: reconnecting")
			reconnecting = false
		}
		on := r.Tenths > fanOn
		if err := client.WriteCoil(ctx, unit, fanCoil, on); err != nil {
			reconnecting = errors.Is(err, context.DeadlineExceeded)

			return err
		}
		fmt.Printf("rule: %s, fan %s\n", r, onOff(on))

		return nil
	}

	retry := middleware.Retry[reading](middleware.RetryPolicy{
		Attempts: 5, Delay: 10 * time.Millisecond, Multiplier: 2,
		IsRetryable: func(err error) bool {
			return errors.Is(err, modbus.ErrServerDeviceBusy) || errors.Is(err, context.DeadlineExceeded)
		},
	})
	// Room for the rule's ID, since Shutdown waits for the send.
	done := make(chan uint64, 1)
	_, err := g.Subscribe(ctx, handle,
		// In parallel, so that the trend never waits for the rule.
		subscriber.WithDefaultMessageOptions(message.WithParallel[reading](), message.WithTimeout[reading](pollEvery)),
		// A reading that switches the fan waits there while the rule reconnects.
		subscriber.WithBuffer[reading](1),
		// The first reading passes, then each one that switches the fan from where the last one passed set it.
		subscriber.WithFilter(filter.Changed(func(prev, next reading) bool {
			if prev.Tenths > fanOn {
				return next.Tenths < fanOff
			}

			return next.Tenths > fanOn
		})),
		subscriber.WithMiddleware(retry),
		subscriber.WithErrorHandler[reading](logError),
		subscriber.WithDone[reading](ctx, done),
	)
	if err != nil {
		log.Fatal(err)
	}

	return func() {
		<-done // sent after handle's last call
		closeClient(client)
	}
}

// subscribeTrend adds the trend, standing in for a time series database.
func subscribeTrend(ctx context.Context, g *multicast.Group[reading], trend *store.Ring[reading]) {
	_, err := g.Subscribe(ctx, store.Enqueue[reading](trend),
		subscriber.WithFilter(filter.Changed(func(prev, next reading) bool {
			return max(prev.Tenths, next.Tenths)-min(prev.Tenths, next.Tenths) >= deadband
		})),
		subscriber.WithErrorHandler[reading](logError),
	)
	if err != nil {
		log.Fatal(err)
	}
}

// poll publishes a reading of the temperature every pollEvery. A gateway would poll until SIGTERM, here n times, as
// many as the PLC has readings.
func poll(ctx context.Context, g *multicast.Group[reading], client *modbus.Client, n int) {
	ticker := time.NewTicker(pollEvery)
	defer ticker.Stop()
	for i := 1; i <= n; i++ {
		<-ticker.C
		registers, err := client.ReadRegisters(ctx, unit, modbus.InputRegisters, temperatureRegister, 1)
		if err != nil {
			// The next poll brings a newer reading.
			log.Println(err)

			continue
		}
		g.Publish(ctx, reading{Poll: i, Tenths: registers[0]})
	}
}

// printTrend prints what the trend kept, oldest first.
func printTrend(ctx context.Context, trend *store.Ring[reading]) {
	for trend.Len() > 0 {
		entry, err := trend.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("trend:", entry.Message)
		if err := trend.Ack(ctx, entry.ID); err != nil {
			log.Fatal(err)
		}
	}
}

// closeClient closes client, and logs why it failed to.
func closeClient(client *modbus.Client) {
	if err := client.Close(); err != nil {
		log.Println(err)
	}
}

func logError(_ context.Context, err error) {
	log.Println(err)
}

func onOff(on bool) string {
	if on {
		return "on"
	}

	return "off"
}
