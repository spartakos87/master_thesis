package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"time"
)

const (
	quarter      = 900
	window       = 600
	logicalStart = 1767247200 // Fixed replay timeline, aligned to both clocks.
)

// Take intact blocks only from the same chronological training split as hourly.py.
// None of the recorded forecasts or held-out labels enters a generated stream.
type day [96]float64

func loadDays(path string) ([]day, error) { return loadCohort(path, false) }
func loadCohort(path string, holdout bool) ([]day, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) < 2 {
		return nil, fmt.Errorf("empty interval CSV")
	}
	cols := map[string]int{}
	for i, name := range rows[0] {
		cols[name] = i
	}
	for _, k := range []string{"current_consumption", "interval_end_utc", "segment", "position"} {
		if _, ok := cols[k]; !ok {
			return nil, fmt.Errorf("missing column %s", k)
		}
	}
	var days []day
	var block day
	var prev time.Time
	lastSeg, lastPos := 0, 0
	rows = rows[1:]
	limit := len(rows) * 3 / 5
	if holdout {
		limit = len(rows)
	}
	for i, row := range rows[:limit] {
		seg, e1 := strconv.Atoi(row[cols["segment"]])
		pos, e2 := strconv.Atoi(row[cols["position"]])
		t, e3 := time.Parse(time.RFC3339, row[cols["interval_end_utc"]])
		wh, e4 := strconv.ParseFloat(row[cols["current_consumption"]], 64)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || seg < 1 || pos < 1 ||
			!t.After(prev) || math.IsNaN(wh) || math.IsInf(wh, 0) || wh < 0 {
			return nil, fmt.Errorf("invalid interval at CSV line %d", i+2)
		}
		if seg != lastSeg {
			if seg <= lastSeg || pos != 1 {
				return nil, fmt.Errorf("invalid segment at CSV line %d", i+2)
			}
		} else if pos != lastPos+1 || (t.Sub(prev)-quarter*time.Second).Abs() > 2*time.Second {
			return nil, fmt.Errorf("gap within segment at CSV line %d", i+2)
		}
		lastSeg, lastPos, prev = seg, pos, t
		block[(pos-1)%len(block)] = wh
		if pos%len(block) == 0 && (!holdout || i+1-len(block) >= len(rows)*4/5) {
			days = append(days, block)
		}
	}
	if len(days) == 0 {
		return nil, fmt.Errorf("no complete 96-slot block in selected cohort")
	}
	return days, nil
}

// Illustrative piecewise-constant W, solely for stressing the infrastructure.
// Normalise the 30 equal 30-second pieces to preserve the measured quarter's Wh.
func shape(r *rand.Rand, wh float64) [30]float64 {
	var w [30]float64
	var sum float64
	start, n := r.IntN(26), 1+r.IntN(5)
	step := r.Float64() * 5
	for i := range w {
		w[i] = 0.85 + r.Float64()*0.3
		if i >= start && i < start+n {
			w[i] += step
		}
		sum += w[i]
	}
	for i := range w {
		w[i] *= wh * 3600 / (sum * 30)
	}
	return w
}

type packet struct {
	Features  *features `json:"features,omitempty"`
	Packed    *packed   `json:"packed,omitempty"`
	FFT       *spectrum `json:"fft,omitempty"`
	Label     *float64  `json:"label_peak_w,omitempty"`
	Summary   *moments  `json:"summary,omitempty"`
	Policy    int64     `json:"policy,omitempty"`
	Reporting int       `json:"reporting_s,omitempty"`

	Version   int       `json:"v"`
	Run       string    `json:"run"`
	Meter     string    `json:"meter"`
	Mode      string    `json:"mode"`
	Seq       int       `json:"seq"`
	Source    string    `json:"src"`
	Synthetic bool      `json:"synthetic"`
	Start     int       `json:"t0_s"`
	Step      int       `json:"dt_s"`
	Window    int       `json:"window_s,omitempty"`
	Latest    int64     `json:"generated_unix_ms"`
	Power     []float64 `json:"p_w,omitempty"`
	Wh        *float64  `json:"energy_wh,omitempty"`
}

type plan struct {
	join  time.Duration
	phase time.Duration
	wh    []float64
	rng   *rand.Rand
	box   *inbox
	clock context.Context
}

func (c config) plan(days []day, id int) plan {
	// Independent PRNGs so changing the ramp, parallelism or reporting mode
	// cannot change the measured block or its synthetic shape.
	timing := rand.New(rand.NewPCG(c.seed, uint64(id)))
	var join time.Duration
	if c.ramp > 0 {
		join = time.Duration(timing.Int64N(int64(c.ramp)))
		if c.burst > 0 && rand.New(rand.NewPCG(c.seed^0x4ab1, uint64(id))).Float64() < c.burst {
			join = c.ramp - c.ramp/10 + join/10
		}
	}
	period := time.Second
	if c.mode == "interval" {
		period = quarter * time.Second
	}
	p := plan{join: join, phase: c.scaled(time.Duration(timing.Int64N(int64(period))))}
	if c.captured == nil {
		r := rand.New(rand.NewPCG(c.seed^0xad43d2aff0343e9b, uint64(id)))
		d := &days[r.IntN(len(days))]
		count := (c.seconds() + quarter - 1) / quarter
		start := r.IntN(len(d) - count + 1)
		p.wh = d[start : start+count]
		p.rng = r
	}
	return p
}

type emitFunc func(time.Time, []byte) error

func (c config) generate(name string, p plan, origin time.Time, m *meterStats, emit emitFunc) error {
	h := sha256.New()
	var buf [8]byte
	pkt := packet{Version: 1, Run: c.run, Meter: name, Mode: c.mode, Source: "em1:0.act_power", Step: 1, Window: window, Synthetic: true}
	if c.captured != nil {
		pkt.Synthetic = false
		pkt.Source = "shelly.capture_w"
	}
	period := 1
	if c.mode == "interval" {
		period = quarter
		pkt.Source = "current_consumption"
		pkt.Step = quarter
		pkt.Window = 0
		pkt.Synthetic = false // Replayed Wh values. The device and timing are virtual.
	}
	var powers [30]float64
	wire := newDigest()
	var ref reference
	var active policy
	if spectralArm(c.arm) {
		pkt.Version = 2
		if !selective(c.arm) {
			active = policy{Interval: c.chunk, K: c.k}
			pkt.Reporting = c.chunk
		}
	}
	if c.arm == "E12" || c.arm == "B30Z" || c.arm == "B30" {
		pkt.Version = 2
		pkt.Reporting = c.chunk
		active = policy{Interval: c.chunk, Features: c.arm == "E12"}
	}
	var last float64
	for sec := 0; sec < c.seconds(); sec += period {
		chunk := c.chunk
		if c.mode == "adaptive" {
			if p.clock != nil {
				if err := waitUntil(p.clock, origin.Add(c.scaled(time.Duration(sec)*time.Second))); err != nil {
					return err
				}
			}
			next := p.box.current(time.Now().UnixMilli())
			// Keep each frame intact. E8 also locks its representation for 600 s.
			if selective(c.arm) {
				if len(pkt.Power) == 0 {
					active = active.nextFrame(next, sec)
				}
			} else if sec%window == 0 || (!active.Summary && !next.Summary) {
				active = next
			}
			chunk = active.Interval
			pkt.Policy, pkt.Reporting = active.Version, active.Interval
		}
		var v float64
		if c.mode == "interval" {
			v = p.wh[sec/quarter]
			pkt.Wh = &p.wh[sec/quarter]
		} else if c.captured != nil {
			v = c.captured[sec]
			pkt.Power = append(pkt.Power, v)
		} else {
			if sec%quarter == 0 {
				powers = shape(p.rng, p.wh[sec/quarter])
			}
			v = powers[(sec%quarter)/30]
			pkt.Power = append(pkt.Power, v)
		}
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v))
		h.Write(buf[:])
		m.samples++
		if c.arm != "" {
			ref.add(v)
		}
		jump := c.mode == "hybrid" && sec > 0 && math.Abs(v-last) >= c.jump
		last = v
		if c.mode != "interval" && c.mode != "raw" && (sec+1)%window != 0 && sec+1 < c.seconds() &&
			(c.mode == "batch" || (len(pkt.Power) < chunk && !jump)) {
			continue
		}
		pkt.Start = logicalStart + sec
		if len(pkt.Power) > 0 {
			pkt.Start -= len(pkt.Power) - 1
		}
		pkt.Seq++
		due := origin.Add(c.scaled(time.Duration(sec) * time.Second))
		pkt.Latest = due.UnixMilli()
		if c.mode == "batch" {
			due = due.Add(c.scaled(time.Second))
		}
		if c.arm != "" && (sec+1)%window == 0 {
			ref.finish(pkt.Latest)
			if c.feedback && len(m.windows) >= 2 {
				// For origin i, max over i+1 and the first 300 s of i+2.
				truth := max(m.windows[len(m.windows)-1].peak, ref.firstHalf)
				pkt.Label = &truth
			}
		}
		// Fixed spectral encoders, like adaptive encoders, cannot start
		// processing before the last sample of the frame is available.
		if (c.arm == "E9" || c.arm == "E11" || c.arm == "E12" || c.arm == "B30Z") && p.clock != nil {
			if err := waitUntil(p.clock, due); err != nil {
				return err
			}
		}
		if active.Summary || active.K > 0 || active.Features || c.arm == "B30Z" {
			if len(pkt.Power) != active.Interval {
				return fmt.Errorf("partial encoded frame")
			}
			full, err := json.Marshal(pkt)
			if err != nil {
				return err
			}
			ref.fullBytes += len(full)
			t := time.Now()
			if active.Features {
				pkt.Features = extract(pkt.Power)
				ref.featureSamples += len(pkt.Power)
				m.features += len(pkt.Power)
			} else if c.arm == "B30Z" {
				pkt.Packed, err = pack(pkt.Power)
				if err != nil {
					return err
				}
			} else if active.Summary {
				var chunkStats reference
				for _, v := range pkt.Power {
					chunkStats.add(v)
				}
				chunkStats.finish(pkt.Latest)
				pkt.Summary = &chunkStats.moments
				ref.summarySamples += len(pkt.Power)
				ref.summarized = true
				m.summarized += len(pkt.Power)
			} else {
				pkt.FFT = encodeSpectrum(pkt.Power, active.K)
				ref.fftSamples += len(pkt.Power)
				ref.fftFrames++
				ref.bins += active.K
				m.spectral += len(pkt.Power)
			}
			ref.encodeNS += time.Since(t).Nanoseconds()
		}
		power := pkt.Power
		if pkt.Summary != nil || pkt.FFT != nil || pkt.Features != nil || pkt.Packed != nil {
			pkt.Power = nil
		}
		body, err := json.Marshal(pkt)
		if err != nil {
			return err
		}
		if err = emit(due, body); err != nil {
			return err
		}
		recordWire(wire, body)
		if c.arm != "" {
			ref.wireBytes += len(body)
			if pkt.Power != nil {
				ref.fullBytes += len(body)
			}
			if (sec+1)%window == 0 {
				m.windows = append(m.windows, ref)
				ref = reference{}
			}
		}
		m.packets++
		m.bytes += len(body)
		pkt.Features, pkt.Packed = nil, nil
		pkt.Power = power[:0]
		pkt.Summary, pkt.FFT, pkt.Label = nil, nil, nil
	}
	copy(m.digest[:], h.Sum(nil))
	copy(m.wire[:], wire.Sum(nil))
	return nil
}
