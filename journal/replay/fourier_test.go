package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestSpectrumContract(t *testing.T) {
	// Analytic fixtures check scaling, signs, Nyquist and phase without a broker.
	for _, n := range []int{10, 30, 60, 300, 600} {
		x := make([]float64, n)
		for i := range x {
			a := 2 * math.Pi * float64(i) / float64(n)
			x[i] = 120 + 20*math.Cos(2*a) + 10*math.Sin(a) + 5*math.Pow(-1, float64(i))
		}
		got := encodeSpectrum(x, n/2)
		if math.Abs(got.Mean-120) > 1e-10 {
			t.Fatal("DC", got.Mean)
		}
		for i, b := range got.Bins {
			var want [2]float64
			switch i + 1 {
			case 1:
				want[1] = -5
			case 2:
				want[0] = 10
			case n / 2:
				want[0] = 5
			}
			if math.Hypot(b[0]-want[0], b[1]-want[1]) > 1e-10 {
				t.Fatalf("n=%d bin=%d got %v need %v", n, i+1, b, want)
			}
		}
		short := encodeSpectrum(x, 2)
		if short.Mean != got.Mean || len(short.Bins) != 2 || short.Bins[1] != got.Bins[1] {
			t.Fatal("truncation")
		}
	}
}

func TestFramePolicy(t *testing.T) {
	a := policy{Interval: 30, K: 4, Version: 2}
	b := policy{Interval: 60, K: 7, Version: 3}
	if a.nextFrame(b, 30) != a || a.nextFrame(b, 60) != b || !b.valid("E10R") || a.valid("E8") {
		t.Fatal("frame boundary")
	}
	for _, bad := range []policy{{Interval: 30, K: 16}, {Interval: 10, K: 1, Summary: true}, {Interval: 1, Summary: true}, {Interval: 30, K: -1}, {Interval: 29, K: 1}} {
		if bad.valid("E10") {
			t.Fatal("accepted invalid command", bad)
		}
	}
	var box inbox
	box.accept("E10", []byte(`{"interval":30,"k":2,"version":3,"expires_ms":10}`), 1)
	if box.current(5).K != 2 || box.current(10).Interval != 1 {
		t.Fatal("expiry")
	}
}

func TestCaptureInput(t *testing.T) {
	var b bytes.Buffer
	if err := binary.Write(&b, binary.LittleEndian, []float64{1, 2.5}); err != nil {
		t.Fatal(err)
	}
	if got, err := readPower(bytes.NewReader(b.Bytes()), 2); err != nil || got[1] != 2.5 {
		t.Fatal(got, err)
	}
	for _, n := range []int{1, 3} {
		if _, err := readPower(bytes.NewReader(b.Bytes()), n); err == nil {
			t.Fatal("wrong length accepted")
		}
	}
}

// Encode a fixed test vector. This exercises the wire contract only, without
// a replay clock, PRNG, network, fleet workers or services.
func TestFrameWire(t *testing.T) {
	for _, arm := range []string{"E3", "E8", "E9", "E10", "E10R", "E11"} {
		c := testConfig()
		c.meters = 1
		c.arm, c.mode, c.feedback = arm, "micro", true
		c.k, c.chunk = 4, 600
		c.captured = make([]float64, 1800)
		c.captured[599] = 4000
		c.captured[600] = 700
		c.captured[1499] = 800
		c.captured[1500] = 5000
		if arm == "E3" {
			c.mode = "batch"
		}
		if selective(arm) || arm == "E8" {
			c.mode = "adaptive"
		}
		if err := c.validate(); err != nil {
			t.Fatal(err)
		}
		p := c.plan(nil, 1)
		p.box = new(inbox)
		if selective(arm) {
			p.box.latest.Store(&policy{Interval: 30, K: 3, Version: 1, Expires: math.MaxInt64})
		}
		if arm == "E8" {
			p.box.latest.Store(&policy{Interval: 600, Summary: true, Version: 1, Expires: math.MaxInt64})
		}
		var m meterStats
		rx := newReceiver(c)
		labels := 0
		err := c.generate("simgo00001", p, time.Unix(1000, 0), &m, func(due time.Time, b []byte) error {
			var msg packet
			if err := json.Unmarshal(b, &msg); err != nil {
				return err
			}
			if msg.Synthetic {
				t.Fatal("measured values replaced")
			}
			if msg.Label != nil {
				labels++
				if *msg.Label != 800 {
					t.Fatal("label includes power outside target", *msg.Label)
				}
			}
			if selective(arm) {
				if msg.Seq == 1 {
					p.box.latest.Store(&policy{Interval: 30, K: 1, Version: 2, Expires: math.MaxInt64})
				}
				if msg.Seq == 2 {
					if len(msg.FFT.Bins) != 1 {
						t.Fatal("unchanged cadence masks K update")
					}
					p.box.latest.Store(&policy{Interval: 60, Summary: true, Version: 3, Expires: math.MaxInt64})
				}
				if msg.Seq == 3 {
					if msg.Summary == nil {
						t.Fatal("missing summary")
					}
					p.box.latest.Store(&policy{Interval: 30, Version: 4, Expires: math.MaxInt64})
				}
			}
			rx.take(b, due.UnixMilli()+1)
			return nil
		})
		if err != nil || labels != 1 || rx.errors != 0 || rx.complete != 1 || rx.samples != 1800 || rx.spectral != m.spectral || rx.summarized != m.summarized || len(m.windows) != 3 {
			t.Fatalf("%s %v labels %d errors %d received %d", arm, err, labels, rx.errors, rx.samples)
		}
		if selective(arm) && (m.spectral != 60 || m.summarized != 60 || m.windows[0].bins != 4) {
			t.Fatal("mixed accounting")
		}
		if (arm == "E9" || arm == "E11") && m.spectral != 1800 {
			t.Fatal("missing fixed FFT")
		}
		if (m.spectral > 0 || m.summarized > 0) && rx.snapshot(true)["stream_sha256"] != nil {
			t.Fatal("lossy stream marked as verified raw")
		}
	}
}
