// A gateway takes readings over MQTT and fans each out to a rule, a local store, and an uplink. Its message handler runs
// in the goroutine reading the connection, which it must not hold up, so it publishes with message.WithNonBlocking, to
// buffered subscribers. The uplink only queues each reading in an outbox (store.Enqueue), and store.Drain sends them in
// order once the link is back.
//
// It is a module of its own, to keep github.com/elojah/mqtt out of the library's go.mod: `go run -C examples/11-mqtt .`
// uses the broker at MQTT_ADDR, localhost:1883 by default (`docker run --rm -p 1883:1883 eclipse-mosquitto mosquitto
// -c /mosquitto-no-auth.conf`). Its test serves an mqtt.Broker, in process.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/elojah/mqtt"
	"github.com/elojah/multicast"
	"github.com/elojah/multicast/message"
	"github.com/elojah/multicast/middleware"
	"github.com/elojah/multicast/store"
	"github.com/elojah/multicast/subscriber"
)

// Each sensor publishes to prefix + its name + suffix.
const (
	prefix = "multicast/examples/mqtt/sensors/"
	suffix = "/temperature"
	qos    = mqtt.AtLeastOnce
)

var errLinkDown = errors.New("uplink down")

type reading struct {
	Sensor  string    `json:"-"` // from the topic
	At      time.Time `json:"at"`
	Celsius int       `json:"celsius"`
}

func (r reading) String() string {
	return fmt.Sprintf("%s at %s, %d°C", r.Sensor, r.At.Format(time.TimeOnly), r.Celsius)
}

func at(seconds, celsius int) reading {
	return reading{"north", time.Date(2026, 10, 1, 10, 0, seconds, 0, time.UTC), celsius}
}

func main() {
	addr := os.Getenv("MQTT_ADDR")
	if addr == "" {
		addr = "localhost:1883"
	}
	run(addr)
}

func run(addr string) {
	ctx := context.Background()
	readings := []reading{at(0, 20), at(1, 31), at(2, 22), at(3, 33)}

	g := multicast.New[reading]()
	local, outbox := store.NewRing[reading](1024), store.NewRing[reading](1024)
	subscribe(ctx, g, local, outbox)
	up := make(chan struct{})
	drained := uplink(ctx, outbox, up, len(readings))

	var received sync.WaitGroup
	received.Add(len(readings))
	gateway := dial(ctx, addr, mqtt.WithClientID("multicast-example-gateway"), mqtt.WithHandler(func(m mqtt.Message) {
		defer received.Done()
		r, err := decode(m)
		if err != nil {
			log.Println(err)

			return
		}
		g.Publish(ctx, r, message.WithNonBlocking[reading]())
	}))
	if _, err := gateway.Subscribe(ctx, mqtt.Subscription{Filter: prefix + "+" + suffix, QoS: qos}); err != nil {
		log.Fatal(err)
	}

	sensor := dial(ctx, addr, mqtt.WithClientID("multicast-example-sensor"))
	for _, r := range readings {
		payload, err := json.Marshal(r)
		if err != nil {
			log.Fatal(err)
		}
		// Returns once the broker acknowledged it.
		if err := sensor.Publish(ctx, mqtt.Message{Topic: prefix + r.Sensor + suffix, Payload: payload, QoS: qos}); err != nil {
			log.Fatal(err)
		}
	}
	closeConn(sensor)

	// A gateway would run until SIGTERM. Here, until the readings are in.
	received.Wait()
	closeConn(gateway)
	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := g.Shutdown(shutdownCtx); err != nil {
		log.Fatal(err)
	}

	printLocal(ctx, local)

	fmt.Println("uplink back")
	close(up)
	if err := <-drained; !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

// subscribe adds the rule, the local store and the uplink, each with a buffer, since the gateway publishes without
// waiting: a reading that finds a buffer full is lost, as a *subscriber.DroppedError.
func subscribe(ctx context.Context, g *multicast.Group[reading], local, outbox *store.Ring[reading]) {
	options := []subscriber.Option[reading]{
		subscriber.WithBuffer[reading](64),
		subscriber.WithErrorHandler[reading](func(_ context.Context, err error) { log.Println(err) }),
	}
	handlers := []subscriber.Handler[reading]{
		func(_ context.Context, _ uint64, r reading) error {
			if r.Celsius > 30 {
				fmt.Println("rule: fan on,", r)
			}

			return nil
		},
		// Standing in for a database on the gateway's disk.
		store.Enqueue[reading](local),
		// Drain sends what the uplink queues.
		store.Enqueue[reading](outbox),
	}
	for _, handle := range handlers {
		if _, err := g.Subscribe(ctx, handle, options...); err != nil {
			log.Fatal(err)
		}
	}
}

// uplink sends what the outbox holds, oldest first, retrying each reading until sent, and returns what Drain returned.
// send stands in for a request to the cloud, failing until up is closed. A gateway would drain until it stops, here
// until it has sent n readings.
func uplink(ctx context.Context, outbox *store.Ring[reading], up <-chan struct{}, n int) <-chan error {
	sending, stop := context.WithCancel(ctx)
	send := func(_ context.Context, _ uint64, r reading) error {
		select {
		case <-up:
		default:
			return errLinkDown
		}
		fmt.Println("uplink: sent", r)
		if n--; n == 0 {
			stop()
		}

		return nil
	}
	retry := middleware.Retry[reading](middleware.RetryPolicy{
		Attempts: math.MaxInt, Delay: 10 * time.Millisecond, Multiplier: 2, MaxDelay: 100 * time.Millisecond,
	})

	drained := make(chan error, 1)
	go func() {
		defer stop()
		drained <- store.Drain(sending, outbox, retry(send), nil)
	}()

	return drained
}

// dial connects to the broker at addr, and returns once it acknowledged the connection.
func dial(ctx context.Context, addr string, options ...mqtt.Option) *mqtt.Conn {
	conn, err := mqtt.Dial(ctx, addr, options...)
	if err != nil {
		log.Fatal(err)
	}

	return conn
}

// closeConn disconnects conn, once its handler is no longer called.
func closeConn(conn *mqtt.Conn) {
	if err := conn.Close(); err != nil {
		log.Fatal(err)
	}
}

// decode reads a reading from m, whose topic names the sensor.
func decode(m mqtt.Message) (reading, error) {
	var r reading
	if err := json.Unmarshal(m.Payload, &r); err != nil {
		return reading{}, fmt.Errorf("%s: %w", m.Topic, err)
	}
	r.Sensor = strings.TrimSuffix(strings.TrimPrefix(m.Topic, prefix), suffix)

	return r, nil
}

// printLocal prints what the local store holds, oldest first.
func printLocal(ctx context.Context, local *store.Ring[reading]) {
	for local.Len() > 0 {
		entry, err := local.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("local:", entry.Message)
		if err := local.Ack(ctx, entry.ID); err != nil {
			log.Fatal(err)
		}
	}
}
