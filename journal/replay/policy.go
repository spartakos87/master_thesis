package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash"
	"math"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Per-connection inbox. The MQTT callback never mutates a buffer being sent.
type policy struct {
	Features bool  `json:"features,omitempty"`
	K        int   `json:"k,omitempty"`
	Version  int64 `json:"version"`
	Interval int   `json:"interval"`
	Summary  bool  `json:"summary"`
	Expires  int64 `json:"expires_ms"`
}
type inbox struct {
	latest atomic.Pointer[policy]
	maxK   int
}

func (b *inbox) accept(arm string, body []byte, now int64) {
	var p policy
	if json.Unmarshal(body, &p) != nil || p.Version < 1 || p.Expires <= now || !p.valid(arm) || (b.maxK > 0 && p.K > b.maxK) {
		return
	}
	for {
		prev := b.latest.Load()
		if prev != nil && prev.Version >= p.Version {
			return
		}
		if b.latest.CompareAndSwap(prev, &p) {
			return
		}
	}
}
func (b *inbox) current(now int64) policy {
	if b != nil {
		if p := b.latest.Load(); p != nil && p.Expires > now {
			return *p
		}
	}
	return policy{Interval: 1}
}
func (c config) subscribe(client mqtt.Client, name string) (*inbox, error) {
	b := &inbox{maxK: c.k}
	sub := client.Subscribe("research/control/v1/"+c.run+"/"+name, 1,
		func(_ mqtt.Client, m mqtt.Message) { b.accept(c.arm, m.Payload(), time.Now().UnixMilli()) })
	if !sub.WaitTimeout(timeout) {
		return nil, fmt.Errorf("control subscription timeout")
	}
	return b, sub.Error()
}

type moments struct {
	N    int     `json:"n"`
	Mean float64 `json:"mean_w"`
	SD   float64 `json:"sd_w"`
}
type reference struct {
	moments
	featureSamples                              int
	first, last, diffs                          float64
	peak, firstHalf                             float64
	fftSamples, fftFrames, bins, summarySamples int
	encodeNS                                    int64
	at                                          int64
	summarized                                  bool
	fullBytes, wireBytes                        int
}

func (r *reference) add(v float64) {
	if r.N == 0 {
		r.first = v
	} else {
		r.diffs += (v - r.last) * (v - r.last)
	}
	r.last = v
	r.N++
	diff := v - r.Mean
	r.Mean += diff / float64(r.N)
	r.SD += diff * (v - r.Mean)
	r.peak = max(r.peak, v)
	if r.N <= window/2 {
		r.firstHalf = r.peak
	}
}
func (r *reference) finish(t int64) {
	r.diffs = math.Sqrt((r.diffs + (r.first-r.last)*(r.first-r.last)) / float64(r.N))
	r.at = t
	r.SD = math.Sqrt(max(0, r.SD) / float64(r.N-1))
}
func recordWire(h hash.Hash, body []byte) {
	var n [8]byte
	binary.LittleEndian.PutUint64(n[:], uint64(len(body)))
	h.Write(n[:])
	h.Write(body)
}
func newDigest() hash.Hash { return sha256.New() }
