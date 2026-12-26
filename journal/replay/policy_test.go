package main

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestSelectiveSummary(t *testing.T) {
	c := testConfig()
	c.arm = "E8"
	c.mode = "adaptive"
	c.meters = 1
	days := []day{{}}
	for j := range days[0] {
		days[0][j] = 50 + float64(j)
	}
	p := c.plan(days, 1)
	p.box = new(inbox)
	var stats meterStats
	r := newReceiver(c)
	start := time.Now()
	summaries := 0
	err := c.generate("simgo00001", p, start, &stats, func(due time.Time, b []byte) error {
		var msg packet
		if e := json.Unmarshal(b, &msg); e != nil {
			return e
		}
		if msg.Seq == 6 {
			p.box.accept("E8", []byte(`{"version":2,"expires_ms":3999999999999,"summary":true,"interval":600}`), time.Now().UnixMilli())
		}
		if msg.Summary != nil {
			summaries++
			if msg.Start != logicalStart+600 || msg.Summary.N != 600 || len(msg.Power) != 0 || msg.Summary.SD <= 0 {
				t.Fatal("summary timing or content")
			}
			p.box.accept("E8", []byte(`{"version":3,"expires_ms":3999999999999,"interval":10}`), time.Now().UnixMilli())
		}
		r.take(b, due.UnixMilli()+2)
		return nil
	})
	if err != nil || summaries != 1 || stats.summarized != 600 || r.samples != 1800 || r.errors != 0 || r.complete != 1 || r.summarized != 600 {
		t.Fatal(err, summaries, r.samples, r.errors)
	}
	raw := c
	raw.arm = "E1"
	raw.mode = "raw"
	var plain meterStats
	if err := raw.generate("simgo00001", raw.plan(days, 1), start, &plain, func(time.Time, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if plain.digest != stats.digest || plain.windows[1].moments != stats.windows[1].moments || plain.wire == stats.wire {
		t.Fatal("paired stream comparison")
	}
	if stats.windows[1].wireBytes >= stats.windows[1].fullBytes {
		t.Fatal("summary not compressed")
	}
}
func TestSummaryStatisticsAndPolicyExpiry(t *testing.T) {
	var ref reference
	for i := 1; i <= 600; i++ {
		ref.add(float64(i))
	}
	ref.finish(10)
	if ref.Mean != 300.5 || math.Abs(ref.SD-math.Sqrt(600*601/12.0)) > 1e-8 {
		t.Fatal(ref)
	}
	var box inbox
	msg := []byte(`{"version":2,"expires_ms":100,"interval":600,"summary":true}`)
	box.accept("E7", msg, 2)
	if box.current(2).Summary {
		t.Fatal("E7 must be lossless")
	}
	box.accept("E8", msg, 2)
	box.accept("E8", []byte(`{"version":1,"expires_ms":110,"interval":10}`), 2)
	if !box.current(99).Summary || box.current(100).Interval != 1 {
		t.Fatal("expired or stale command")
	}
}
