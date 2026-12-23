package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type gauge struct{ current, peak atomic.Int64 }

func (g *gauge) enter() {
	v := g.current.Add(1)
	for high := g.peak.Load(); v > high; high = g.peak.Load() {
		if g.peak.CompareAndSwap(high, v) {
			break
		}
	}
}
func (g *gauge) leave() { g.current.Add(-1) }

type gauges struct{ links, pending gauge }

func waitUntil(ctx context.Context, due time.Time) error {
	if wait := time.Until(due); wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return ctx.Err()
}

const timeout = 15 * time.Second

func (c config) meter(ctx context.Context, days []day, id int, epoch time.Time, m *meterStats, g *gauges) error {
	name := fmt.Sprintf("simgo%05d", id)
	p := c.plan(days, id)
	join := epoch.Add(p.join)
	if c.broker == "" {
		// Exercise the identical per-meter signal and JSON path without timers or sockets.
		return c.generate(name, p, join.Add(p.phase), m, func(time.Time, []byte) error { return ctx.Err() })
	}
	if err := waitUntil(ctx, join); err != nil {
		return err
	}
	opts := mqtt.NewClientOptions().AddBroker(c.broker).SetClientID(c.run + name).
		SetCleanSession(true).SetAutoReconnect(false).SetConnectRetry(false).
		SetProtocolVersion(4).SetConnectTimeout(timeout).SetWriteTimeout(timeout).
		SetUsername(os.Getenv("MQTT_USERNAME")).SetPassword(os.Getenv("MQTT_PASSWORD"))
	client := mqtt.NewClient(opts)
	token := client.Connect()
	if !token.WaitTimeout(timeout + time.Second) {
		return fmt.Errorf("CONNECT timeout")
	}
	if err := token.Error(); err != nil {
		return fmt.Errorf("CONNECT: %w", err)
	}
	g.links.enter()
	defer g.links.leave()
	defer client.Disconnect(100)
	topic := "research/power/v1/" + name + "/" + c.mode
	if c.mode == "interval" {
		topic = "research/energy/v1/" + name + "/interval"
	}
	// Fixed schedule, including a one second connection budget. A slow CONNACK
	// or PUBACK shows up as lateness instead of silently shifting every deadline.
	origin := join.Add(time.Second + p.phase)
	return c.generate(name, p, origin, m, func(due time.Time, b []byte) error {
		if err := waitUntil(ctx, due); err != nil {
			return err
		}
		m.lag(time.Since(due))
		g.pending.enter()
		defer g.pending.leave()
		ack := client.Publish(topic, 1, false, b)
		if !ack.WaitTimeout(timeout) {
			return fmt.Errorf("PUBACK timeout")
		}
		if err := ack.Error(); err != nil {
			return fmt.Errorf("publish: %w", err)
		}
		m.acks++
		return nil
	})
}
