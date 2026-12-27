package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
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

type gauges struct {
	links, pending    gauge
	sent, acks, bytes atomic.Int64
}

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

// Read the lab credentials once per process, before starting the replay clock.
// The same immutable TLS config is safe to share across independent sockets.
func clientTLS(broker, dir string) (*tls.Config, error) {
	if dir == "" {
		return nil, nil
	}
	u, err := url.Parse(broker)
	if err != nil || u.Scheme != "ssl" || u.Hostname() == "" {
		return nil, fmt.Errorf("MQTT_TLS_DIR requires ssl://host:port")
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid replay CA certificate")
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key"))
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: u.Hostname(),
		Certificates: []tls.Certificate{pair},
	}, nil
}

func clientOptions(broker, id string, cfg *tls.Config) *mqtt.ClientOptions {
	opts := mqtt.NewClientOptions().AddBroker(broker).SetClientID(id).
		SetCleanSession(true).SetAutoReconnect(false).SetConnectRetry(false).
		SetProtocolVersion(4).SetConnectTimeout(timeout).SetWriteTimeout(timeout)
	if cfg != nil {
		return opts.SetTLSConfig(cfg)
	}
	return opts.SetUsername(os.Getenv("MQTT_USERNAME")).SetPassword(os.Getenv("MQTT_PASSWORD"))
}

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
	client := mqtt.NewClient(clientOptions(c.broker, c.run+name, c.tlsConfig))
	token := client.Connect()
	if !token.WaitTimeout(timeout + time.Second) {
		return fmt.Errorf("CONNECT timeout")
	}
	if err := token.Error(); err != nil {
		return fmt.Errorf("CONNECT: %w", err)
	}
	if c.arm == "E9" || c.arm == "E11" || c.arm == "E12" || c.arm == "B30Z" {
		p.clock = ctx
	}
	if c.mode == "adaptive" {
		box, err := c.subscribe(client, name)
		if err != nil {
			client.Disconnect(0)
			return err
		}
		p.box = box
		p.clock = ctx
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
		g.pending.enter()
		defer g.pending.leave()
		if c.statsDir != "" {
			g.sent.Add(1)
			g.bytes.Add(int64(len(b)))
		}
		sent := time.Now()
		ack := client.Publish(topic, 1, false, b)
		if !ack.WaitTimeout(timeout) {
			return fmt.Errorf("PUBACK timeout")
		}
		if err := ack.Error(); err != nil {
			return fmt.Errorf("publish: %w", err)
		}
		m.puback.record(time.Since(sent))
		m.dispatch.record(sent.Sub(due))
		m.acks++
		if c.statsDir != "" {
			g.acks.Add(1)
		}
		return nil
	})
}
