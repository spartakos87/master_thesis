package main

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"
)

// Fixed protocol vectors, with a spike exactly between two edge frames.
func TestPaperFrames(t *testing.T) {
	var export bytes.Buffer
	for _, arm := range []string{"B30", "B30Z", "E12", "E13", "E14", "E15", "E16", "OPT", "OPT-R", "OPT-F", "OPT-FR"} {
		c := config{arm: arm, meters: 1, first: 1, chunk: 30, k: 4, feedback: true, duration: 1800 * time.Second, speed: 1, jump: 1, mode: "adaptive", run: "test", captured: make([]float64, 1800)}
		if arm == "B30" || arm == "B30Z" || arm == "E12" {
			c.mode = "micro"
		}
		if err := c.validate(); err != nil {
			t.Fatal(err)
		}
		for i := range c.captured {
			c.captured[i] = float64(i%13) + 0.25
		}
		c.captured[630] = 900
		p := c.plan(nil, 1)
		pol := policy{Interval: 30, Features: arm == "OPT-F" || arm == "OPT-FR", Version: 1, Expires: math.MaxInt64}
		if !pol.valid(arm) {
			t.Fatal(arm)
		}
		p.box = &inbox{maxK: 4}
		p.box.latest.Store(&pol)
		m := meterStats{}
		rx := newReceiver(c)
		e := c.generate("simgo00001", p, time.Unix(1000, 0), &m, func(due time.Time, b []byte) error {
			var message packet
			if err := json.Unmarshal(b, &message); err != nil {
				return err
			}
			if message.Label != nil && *message.Label != 900 {
				t.Fatal(arm, "incorrect label")
			}
			if arm == "E12" || arm == "B30Z" || arm == "B30" {
				message.Meter = arm
				out, err := json.Marshal(message)
				if err != nil {
					return err
				}
				export.Write(out)
				export.WriteByte('\n')
			}
			rx.take(b, due.UnixMilli()+2)
			return nil
		})
		if e != nil || rx.errors != 0 || rx.samples != 1800 || rx.complete != 1 || len(m.windows) != 3 || m.packets != 60 {
			t.Fatal(arm, e, rx.errors, m.packets)
		}
		if (arm == "E12" || pol.Features) != (rx.features == 1800 && m.features == 1800) {
			t.Fatal("feature coverage", arm)
		}
		if arm == "B30Z" && !bytes.Equal(rx.seen[0].hash.Sum(nil), m.digest[:]) {
			t.Fatal("lossless hash")
		}
	}
	if to := os.Getenv("PAPER_FRAME_TEST_OUTPUT"); to != "" {
		f, e := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		if _, e = f.Write(export.Bytes()); e != nil {
			t.Fatal(e)
		}
	}
}

func TestFeatureSafety(t *testing.T) {
	if (policy{Interval: 30, Features: true, K: 1}).valid("OPT-F") || (policy{Interval: 30, Features: true}).valid("OPT") {
		t.Fatal("mixed/unsupported encoding")
	}
	z, e := pack(make([]float64, 30))
	if e != nil {
		t.Fatal(e)
	}
	z.Data = append(z.Data, 0)
	if _, e = z.unpack(); e == nil {
		t.Fatal("accepted trailing bytes")
	}
	f := extract([]float64{1, 1, 4, 0})
	if f.Peak != 4 || f.S != 25 || f.Mean != 1.5 || f.M2 != 9 {
		t.Fatal(f)
	}
}
