package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"

	"github.com/elojah/modbus"
)

var _ modbus.Handler = (*plc)(nil)

// plc simulates a PLC: input register temperatureRegister holds its temperature, and coil fanCoil drives its fan. Each
// read of the register returns its next reading, then the last one again. It answers its first write with exception 6,
// server device busy, as a PLC starting up does, and never answers its third, nor any later request on that connection,
// as if it were gone. Serve calls it from a goroutine per connection, which serves its requests in order.
type plc struct {
	mu       sync.Mutex
	readings []uint16
	writes   atomic.Int64
	fan      atomic.Bool
}

func newPLC(readings []uint16) *plc {
	return &plc{readings: readings}
}

// ReadBits reads the fan. The PLC has no discrete inputs.
func (p *plc) ReadBits(_ context.Context, _ uint8, table modbus.Table, address, quantity uint16) ([]bool, error) {
	if table != modbus.Coils {
		return nil, modbus.ErrIllegalFunction
	}
	if address != fanCoil || quantity != 1 {
		return nil, modbus.ErrIllegalDataAddress
	}

	return []bool{p.fan.Load()}, nil
}

// WriteBits writes the fan.
func (p *plc) WriteBits(ctx context.Context, _ uint8, address uint16, values []bool) error {
	if address != fanCoil || len(values) != 1 {
		return modbus.ErrIllegalDataAddress
	}
	switch p.writes.Add(1) {
	case 1:
		fmt.Println("plc: busy")

		return modbus.ErrServerDeviceBusy
	case 3:
		// Serve reads the connection's next request only once this returns, so it answers none until the PLC stops.
		// ErrNoResponse then answers nothing.
		<-ctx.Done()

		return modbus.ErrNoResponse
	}
	p.fan.Store(values[0])

	return nil
}

// ReadRegisters returns the temperature. The PLC has no holding registers.
func (p *plc) ReadRegisters(_ context.Context, _ uint8, table modbus.Table, address, quantity uint16) ([]uint16, error) {
	if table != modbus.InputRegisters {
		return nil, modbus.ErrIllegalFunction
	}
	if address != temperatureRegister || quantity != 1 {
		return nil, modbus.ErrIllegalDataAddress
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	tenths := p.readings[0]
	if len(p.readings) > 1 {
		p.readings = p.readings[1:]
	}

	return []uint16{tenths}, nil
}

// WriteRegisters refuses every request: the PLC has no holding registers.
func (p *plc) WriteRegisters(context.Context, uint8, uint16, []uint16) error {
	return modbus.ErrIllegalFunction
}

// servePLC serves p over Modbus TCP on a free local port, and returns its address and stop, which stops the server,
// ending the write p never answers.
func servePLC(ctx context.Context, p *plc) (string, func() error) {
	l, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithCancel(ctx)
	served := make(chan error, 1)
	go func() { served <- modbus.Serve(ctx, l, p) }()

	return l.Addr().String(), func() error {
		cancel()

		return <-served
	}
}
