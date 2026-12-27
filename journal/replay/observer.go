package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type reception struct {
	seq, slots int
	latest     int64
	hash, wire hash.Hash
}

type receiver struct {
	sync.Mutex
	c                                                                                               config
	names                                                                                           map[string]int
	seen                                                                                            []reception
	packets, samples, bytes, duplicates, errors, negative, complete, summarized, spectral, features int
	freshness, age                                                                                  delays
}

func newReceiver(c config) *receiver {
	r := &receiver{c: c, names: make(map[string]int, c.meters), seen: make([]reception, c.meters)}
	for i := range r.seen {
		r.names[fmt.Sprintf("simgo%05d", c.first+i)] = i
		r.seen[i].hash = sha256.New()
		r.seen[i].wire = newDigest()
	}
	return r
}

func (r *receiver) take(body []byte, now int64) {
	var p packet
	err := json.Unmarshal(body, &p)
	r.Lock()
	defer r.Unlock()
	if err != nil {
		r.errors++
		return
	}
	if p.Run != r.c.run {
		return
	}
	i, ok := r.names[p.Meter]
	if !ok || p.Mode != r.c.mode || p.Seq <= 0 || p.Latest <= 0 {
		r.errors++
		return
	}
	s := &r.seen[i]
	if p.Seq <= s.seq {
		r.duplicates++
		return
	}
	values := p.Power
	if (p.Packed != nil) != (r.c.arm == "B30Z") || (r.c.arm == "E12" && p.Features == nil) {
		r.errors++
		return
	}
	if p.Packed != nil {
		if len(values) > 0 || p.Reporting != 30 || p.Version != 2 || s.slots%30 != 0 {
			r.errors++
			return
		}
		values, err = p.Packed.unpack()
		if err != nil {
			r.errors++
			return
		}
	}
	step := 1
	if r.c.mode == "interval" {
		if p.Wh == nil || len(values) != 0 {
			r.errors++
			return
		}
		values = []float64{*p.Wh}
		step = quarter
	}
	size := len(values)
	if v := p.Features; v != nil {
		if (r.c.arm != "E12" && r.c.arm != "OPT-F" && r.c.arm != "OPT-FR") || size != 0 || p.Version != 2 || !validPeriod(v.N) || s.slots%v.N != 0 || v.N != p.Reporting || v.M2 < 0 || v.S < 0 || v.Mean < 0 || v.Peak < max(v.First, v.Last, v.Mean) || (r.c.arm == "E12" && v.N != 30) || (r.c.arm != "E12" && p.Policy <= 0) {
			r.errors++
			return
		}
		size = v.N
	}
	if v := p.Summary; v != nil {
		if (r.c.arm != "E8" && !selective(r.c.arm)) || size != 0 || !validPeriod(v.N) || s.slots%v.N != 0 || v.SD < 0 || v.Mean < 0 || p.Reporting != v.N || p.Policy <= 0 || r.c.arm == "E8" && v.N != window {
			r.errors++
			return
		}
		size = v.N
	}
	if v := p.FFT; v != nil {
		if !spectralArm(r.c.arm) || size != 0 || !validPeriod(v.N) || s.slots%v.N != 0 || p.Reporting != v.N || len(v.Bins) < 1 || len(v.Bins) > v.N/2 || len(v.Bins) > r.c.k || v.Mean < 0 ||
			(selective(r.c.arm) && p.Policy <= 0) || (!selective(r.c.arm) && (len(v.Bins) != r.c.k || v.N != r.c.chunk)) {
			r.errors++
			return
		}
		size = v.N
	}
	if spectralArm(r.c.arm) && (p.Version != 2 || (!selective(r.c.arm) && p.FFT == nil) || size != p.Reporting) {
		r.errors++
		return
	}
	expectedLabel := r.c.feedback && s.slots+size >= 3*window && (s.slots+size)%window == 0
	if (p.Label != nil) != expectedLabel || p.Label != nil && *p.Label < 0 {
		r.errors++
		return
	}
	if p.Seq != s.seq+1 || p.Start != logicalStart+s.slots || size == 0 || p.Step != step ||
		size*step+s.slots > r.c.seconds() || p.Latest < s.latest {
		r.errors++
		return
	}
	for _, v := range values {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(v))
		s.hash.Write(b[:])
	}
	s.seq = p.Seq
	s.latest = p.Latest
	s.slots += step * size
	if p.Features != nil {
		r.features += size
	}
	if p.Summary != nil {
		r.summarized += size
	}
	if p.FFT != nil {
		r.spectral += size
	}
	recordWire(s.wire, body)
	if s.slots == r.c.seconds() {
		r.complete++
	}
	r.packets++
	r.samples += size
	r.bytes += len(body)
	// Age of the latest slot on delivery includes source delay and the two host clocks.
	if r.c.speed == 1 {
		if now < p.Latest {
			r.negative++
		} else {
			r.freshness.record(time.Duration(now-p.Latest) * time.Millisecond)
		}
	}
}

func (r *receiver) snapshot(final bool) map[string]any {
	r.Lock()
	defer r.Unlock()
	now := time.Now().UnixMilli()
	row := map[string]any{"event": "receiver", "epoch_ms": now, "received": r.packets, "samples_received": r.samples, "received_bytes": r.bytes,
		"complete_meters": r.complete, "duplicates": r.duplicates, "invalid": r.errors, "clock_negative": r.negative}
	if final {
		h := sha256.New()
		wire := newDigest()
		for i, s := range r.seen {
			fmt.Fprintf(h, "%d:", r.c.first+i)
			h.Write(s.hash.Sum(nil))
			wire.Write(s.wire.Sum(nil))
		}
		row["event"] = "result"
		row["wire_sha256"] = fmt.Sprintf("%x", wire.Sum(nil))
		row["summarized_samples"] = r.summarized
		row["fft_samples"] = r.spectral
		row["feature_samples"] = r.features
		if r.summarized == 0 && r.spectral == 0 && r.features == 0 {
			row["stream_sha256"] = fmt.Sprintf("%x", h.Sum(nil))
		}
		if r.negative == 0 && r.c.speed == 1 {
			row["age_at_receipt_ms"] = r.freshness.percentiles()
			row["sampled_aoi_ms"] = r.age.percentiles()
		}
	} else if r.c.speed == 1 {
		// Sample once per second only between first and last delivery, by meter.
		var tick delays
		for _, s := range r.seen {
			if s.seq > 0 && s.slots < r.c.seconds() && now >= s.latest {
				d := time.Duration(now-s.latest) * time.Millisecond
				tick.record(d)
				r.age.record(d)
			}
		}
		if r.negative == 0 {
			row["active_aoi_p95_ms"] = tick.quantile(.95)
		}
	}
	return row
}

// The launcher supplies the sent packet count on stdin after publisher completion.
// Closing stdin stops the observer even if the SSH session is interrupted.
func observe(c config, in io.Reader, out io.Writer) error {
	if c.broker == "" {
		return fmt.Errorf("observer requires broker")
	}
	cfg, err := clientTLS(c.broker, os.Getenv("MQTT_TLS_DIR"))
	if err != nil {
		return err
	}
	client := mqtt.NewClient(clientOptions(c.broker, "observe"+c.run, cfg))
	check := func(t mqtt.Token) error {
		if !t.WaitTimeout(timeout) {
			return fmt.Errorf("MQTT observer timeout")
		}
		return t.Error()
	}
	if err = check(client.Connect()); err != nil {
		return err
	}
	defer client.Disconnect(100)
	topic := "research/power/v1/+/" + c.mode
	if c.mode == "interval" {
		topic = "research/energy/v1/+/interval"
	}
	r := newReceiver(c)
	if err = check(client.Subscribe(topic, 1, func(_ mqtt.Client, m mqtt.Message) { r.take(m.Payload(), time.Now().UnixMilli()) })); err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	if err = enc.Encode(map[string]any{"event": "ready", "epoch_ms": time.Now().UnixMilli()}); err != nil {
		return err
	}
	stop := make(chan int, 1)
	go func() {
		var count int
		if _, err := fmt.Fscan(in, &count); err != nil {
			count = -1
		}
		stop <- count
	}()
	ticks := time.NewTicker(time.Second)
	defer ticks.Stop()
	for {
		select {
		case <-ticks.C:
			if !client.IsConnected() {
				return fmt.Errorf("observer disconnected")
			}
			if err = enc.Encode(r.snapshot(false)); err != nil {
				return err
			}
		case expected := <-stop:
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) {
				r.Lock()
				finished := r.packets >= expected
				r.Unlock()
				if finished {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if !client.IsConnected() {
				return fmt.Errorf("observer disconnected")
			}
			if err = check(client.Unsubscribe(topic)); err != nil {
				return err
			}
			return enc.Encode(r.snapshot(true))
		}
	}
}
