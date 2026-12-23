package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func testConfig() config {
	return config{mode: "raw", duration: 30 * time.Minute, first: 1, meters: 8, ramp: 2 * time.Second, seed: 2026, speed: 1, chunk: 53, jump: 500, run: "test"}
}

func TestTrainingBoundary(t *testing.T) {
	var b strings.Builder
	b.WriteString("segment,position,interval_end_utc,current_consumption\n")
	// Exactly 192 train rows: discard two partial segments, retain the intact day.
	for i := range 320 {
		seg, pos := 1, i+1
		if i >= 24 {
			seg, pos = 2, i-23
		}
		if i >= 120 {
			seg, pos = 3, i-119
		}
		stamp := time.Unix(int64(logicalStart+i*quarter), 0).UTC().Format(time.RFC3339)
		fmt.Fprintf(&b, "%d,%d,%s,%d\n", seg, pos, stamp, i)
	}
	path := t.TempDir() + "/data.csv"
	if err := os.WriteFile(path, []byte(b.String()), 0600); err != nil {
		t.Fatal(err)
	}
	d, err := loadDays(path)
	if err != nil || len(d) != 1 || d[0][0] != 24 || d[0][95] != 119 {
		t.Fatalf("training split: days=%v err=%v", d, err)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(b.String(), "2,40,", "2,41,", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDays(path); err == nil {
		t.Fatal("gap not detected")
	}
}

func TestSignalAndSchedule(t *testing.T) {
	c := testConfig()
	var d day
	for i := range d {
		d[i] = 134.08 + float64(i)
	}
	days := []day{d}
	start := time.Unix(logicalStart, 0)
	ref := c.plan(days, 17)
	other := c.plan(days, 18)
	if ref.join == other.join || ref.phase == other.phase || ref.join >= c.ramp || ref.phase >= time.Second {
		t.Fatal("meter timing")
	}
	var digest [32]byte
	for _, mode := range []string{"raw", "micro", "batch", "hybrid", "interval"} {
		c.mode = mode
		p := c.plan(days, 17)
		if p.join != ref.join || p.wh[0] != ref.wh[0] || (mode != "interval" && p.phase != ref.phase) {
			t.Fatal("schedule or signal changed")
		}
		var m meterStats
		n, seq := 0, 0
		wh := 0.0
		err := c.generate("simgo00017", p, start, &m, func(due time.Time, b []byte) error {
			var pkt packet
			if err := json.Unmarshal(b, &pkt); err != nil {
				return err
			}
			seq++
			if pkt.Start != logicalStart+n || pkt.Seq != seq || pkt.Meter != "simgo00017" || len(b) > 16384 {
				t.Fatalf("coverage: %s %d", mode, seq)
			}
			if mode == "interval" {
				if pkt.Synthetic || pkt.Step != quarter || pkt.Wh == nil || *pkt.Wh != ref.wh[n/quarter] || len(pkt.Power) != 0 || due.UnixMilli() != pkt.Latest {
					t.Fatal("interval replay")
				}
				n += quarter
				return nil
			}
			size := len(pkt.Power)
			if !pkt.Synthetic || size == 0 || pkt.Wh != nil || pkt.Step != 1 || n%window+size > window ||
				(mode == "batch" && size != window) || (mode == "raw" && size != 1) ||
				((mode == "micro" || mode == "hybrid") && size > c.chunk) {
				t.Fatal("packet size")
			}
			for _, w := range pkt.Power {
				wh += w / 3600
				n++
				if n%quarter == 0 {
					if math.Abs(wh-ref.wh[n/quarter-1]) > 1e-8 {
						t.Fatal("energy mismatch")
					}
					wh = 0
				}
			}
			dueSec := n - 1
			if mode == "batch" {
				dueSec++
			}
			if pkt.Latest != start.UnixMilli()+int64(n-1)*1000 || !due.Equal(start.Add(time.Duration(dueSec)*time.Second)) {
				t.Fatal("clock")
			}
			return nil
		})
		if err != nil || n != c.seconds() || seq != m.packets {
			t.Fatalf("incomplete %s: %v", mode, err)
		}
		if mode == "raw" {
			digest = m.digest
		}
		if mode != "interval" && digest != m.digest {
			t.Fatal("mode-dependent samples")
		}
	}
}

func TestDifferentWorkerCounts(t *testing.T) {
	c := testConfig()
	days := []day{{}}
	for i := range days[0] {
		days[0][i] = 66
	}
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)
	a, err := replay(t.Context(), c, days)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GOMAXPROCS(4)
	b, err := replay(t.Context(), c, days)
	if err != nil || a.Digest != b.Digest || a.Packets != c.meters*c.seconds() || b.Packets != a.Packets || b.Acks != 0 || b.P99 != nil {
		t.Fatalf("parallel replay: %+v %+v %v", a, b, err)
	}
	c.duration = time.Second
	c.mode = "batch"
	if err := c.validate(); err == nil {
		t.Fatal("partial batch accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := waitUntil(ctx, time.Now().Add(time.Hour)); err == nil {
		t.Fatal("cancellation ignored")
	}
}

func TestDelayPercentiles(t *testing.T) {
	total := delays{hist: make(map[int64]int)}
	if total.p99() != nil {
		t.Fatal("empty result should have no percentile")
	}
	for range 2 {
		var m delays
		for range 49 {
			m.record(400 * time.Microsecond)
		}
		total.merge(m)
	}
	total.record(1300 * time.Microsecond)
	total.record(10 * time.Millisecond)
	if p := total.p99(); p == nil || *p != 2 || total.max != 10*time.Millisecond {
		t.Fatal("incorrect percentile or rounding")
	}
}

func TestLabTLS(t *testing.T) {
	if cfg, err := clientTLS("tcp://127.0.0.1:1883", ""); err != nil || cfg != nil {
		t.Fatal("local defaults changed")
	}
	dir := t.TempDir()
	if _, err := clientTLS("tcp://127.0.0.1:1883", dir); err == nil {
		t.Fatal("plaintext downgrade accepted")
	}
	if _, err := clientTLS("ssl://127.0.0.1:28883", dir); err == nil {
		t.Fatal("missing client bundle accepted")
	}
}

func TestBroker(t *testing.T) {
	broker := os.Getenv("MQTT_TEST_BROKER")
	if broker == "" {
		t.Skip("set MQTT_TEST_BROKER for an isolated broker")
	}
	c := testConfig()
	c.broker = broker
	c.run = rand.Text()[:10]
	c.duration = 5 * time.Second
	c.speed = 5
	c.ramp = 150 * time.Millisecond
	cfg, err := clientTLS(broker, os.Getenv("MQTT_TLS_DIR"))
	if err != nil {
		t.Fatal(err)
	}
	sub := mqtt.NewClient(clientOptions(broker, "check"+c.run, cfg))
	check := func(tok mqtt.Token) {
		t.Helper()
		if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
			t.Fatalf("subscriber: %v", tok.Error())
		}
	}
	check(sub.Connect())
	defer sub.Disconnect(100)
	n := c.meters * c.seconds()
	got := make(chan packet, n+1)
	check(sub.Subscribe("research/power/v1/+/raw", 1, func(_ mqtt.Client, msg mqtt.Message) {
		var p packet
		if json.Unmarshal(msg.Payload(), &p) == nil && p.Run == c.run {
			select {
			case got <- p:
			default:
			}
		}
	}))
	r, err := replay(t.Context(), c, []day{{}})
	if err != nil || r.Acks != n || r.Connections != int64(c.meters) ||
		r.P99 == nil || r.AckP99 == nil || r.MutualTLS != (cfg != nil) {
		t.Fatalf("broker: %+v %v", r, err)
	}
	seq := map[string]int{}
	limit := time.After(5 * time.Second)
	for range n {
		select {
		case p := <-got:
			seq[p.Meter]++
			if len(p.Power) != 1 || seq[p.Meter] != p.Seq || p.Power[0] != 0 || p.Latest == 0 {
				t.Fatal("invalid reading")
			}
		case <-limit:
			t.Fatalf("incomplete delivery: %v", seq)
		}
	}
	for id := 1; id <= c.meters; id++ {
		if seq[fmt.Sprintf("simgo%05d", id)] != c.seconds() {
			t.Fatal(seq)
		}
	}
}
