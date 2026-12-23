package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestObserverIntegrity(t *testing.T) {
	for _, mode := range []string{"raw", "micro", "hybrid", "batch", "interval"} {
		c := testConfig()
		c.mode = mode
		c.meters = 1
		days := []day{{}}
		for j := range days[0] {
			days[0][j] = 13.1
		}
		r := newReceiver(c)
		p := c.plan(days, 1)
		var sender meterStats
		var first []byte
		err := c.generate("simgo00001", p, time.Now(), &sender, func(due time.Time, b []byte) error {
			if first == nil {
				first = b
			}
			r.take(b, due.UnixMilli()+3)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		summary, err := replay(context.Background(), c, days)
		if err != nil {
			t.Fatal(err)
		}
		r.take(first, time.Now().UnixMilli())
		result := r.snapshot(true)
		if result["stream_sha256"] != summary.Digest || result["received"] != summary.Packets ||
			result["samples_received"] != summary.Samples || result["duplicates"] != 1 || result["invalid"] != 0 || result["complete_meters"] != 1 {
			t.Fatalf("bad verification %s: %v", mode, result)
		}
	}
}

func TestRecordingAndObserverClock(t *testing.T) {
	c := testConfig()
	c.duration = 3 * time.Second
	c.meters = 1
	c.statsDir = t.TempDir()
	if _, err := replay(t.Context(), c, []day{{}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"meters.csv", "histograms.csv", "publisher.jsonl"} {
		if info, err := os.Stat(filepath.Join(c.statsDir, name)); err != nil || info.Size() == 0 {
			t.Fatal(name)
		}
	}
	if _, err := replay(t.Context(), c, []day{{}}); err == nil {
		t.Fatal("overwriting previous measurements")
	}
	r := newReceiver(c)
	r.take([]byte(`{"run":"test","meter":"simgo00001","mode":"raw","seq":1,"generated_unix_ms":200,"t0_s":1767247200,"dt_s":1,"p_w":[4]}`), 199)
	if r.negative != 1 || r.snapshot(true)["age_at_receipt_ms"] != nil {
		t.Fatal("negative clock delay accepted")
	}
}
