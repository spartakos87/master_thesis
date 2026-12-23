// Parallel MQTT replay. Every meter owns its signal, clock, buffer and connection.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"time"

	"golang.org/x/sync/errgroup"
)

type config struct {
	run, broker, mode    string
	meters, first, chunk int
	seed                 uint64
	duration, ramp       time.Duration
	speed, jump          float64
}

func (c config) seconds() int                         { return int(c.duration / time.Second) }
func (c config) scaled(d time.Duration) time.Duration { return time.Duration(float64(d) / c.speed) }

func (c config) validate() error {
	if c.first < 1 || c.first > 999999 || c.meters < 1 || c.meters > 999999-c.first+1 {
		return fmt.Errorf("meter IDs must fit 1..999999")
	}
	if c.duration < time.Second || c.duration > 24*time.Hour || c.duration%time.Second != 0 {
		return fmt.Errorf("use whole seconds between 1s and 24h")
	}
	if c.ramp < 0 || c.ramp > 24*time.Hour || !(c.speed >= 1 && c.speed <= 1e6) {
		return fmt.Errorf("check ramp (0..24h) and speed (1..1000000)")
	}
	if c.chunk < 1 || c.chunk > window || !(c.jump > 0 && c.jump <= 1e6) {
		return fmt.Errorf("chunk must be 1..600 and jump-w must be positive and finite up to 1e6")
	}
	switch c.mode {
	case "interval":
		if c.seconds()%quarter != 0 {
			return fmt.Errorf("interval needs complete 15m slots")
		}
	case "batch":
		if c.seconds()%window != 0 {
			return fmt.Errorf("batch needs complete 10m windows")
		}
	case "raw", "micro", "hybrid":
	default:
		return fmt.Errorf("unknown mode %q", c.mode)
	}
	if c.broker != "" {
		u, err := url.Parse(c.broker)
		if err != nil || u.Hostname() == "" || u.Port() == "" || (u.Scheme != "tcp" && u.Scheme != "ssl") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("use tcp://host:port or ssl://host:port and supply credentials via environment")
		}
	}
	return nil
}

type meterStats struct {
	packets, samples, bytes, acks int
	digest                        [32]byte
	hist                          map[int64]int
	max                           time.Duration
}

func (m *meterStats) lag(d time.Duration) {
	if m.hist == nil {
		m.hist = make(map[int64]int)
	}
	m.hist[(d+time.Millisecond-1).Milliseconds()]++
	if d > m.max {
		m.max = d
	}
}

type report struct {
	Run         string   `json:"run"`
	Mode        string   `json:"mode"`
	MQTT        bool     `json:"mqtt"`
	Procs       int      `json:"gomaxprocs"`
	Meters      int      `json:"meters"`
	First       int      `json:"first"`
	Seed        uint64   `json:"seed"`
	Seconds     int      `json:"seconds_per_meter"`
	Ramp        string   `json:"ramp_wall"`
	Speed       float64  `json:"speed"`
	Chunk       int      `json:"chunk_s"`
	Jump        float64  `json:"jump_w"`
	Blocks      int      `json:"training_blocks"`
	Connections int64    `json:"peak_connected"`
	Pending     int64    `json:"peak_publishes_in_progress"`
	Samples     int      `json:"samples"`
	Packets     int      `json:"packets"`
	Bytes       int      `json:"payload_bytes"`
	Acks        int      `json:"pubacks"`
	Digest      string   `json:"stream_sha256"`
	Elapsed     float64  `json:"elapsed_s"`
	P99         *int64   `json:"dispatch_lag_p99_ms_ceil"`
	Max         *float64 `json:"dispatch_lag_max_ms"`
}

func replay(ctx context.Context, c config, days []day) (report, error) {
	var out report
	if err := c.validate(); err != nil {
		return out, err
	}
	if len(days) == 0 {
		return out, fmt.Errorf("no training data")
	}
	stats := make([]meterStats, c.meters)
	var g gauges
	workers, ctx := errgroup.WithContext(ctx)
	start := time.Now()
	for i := range stats {
		workers.Go(func() error {
			if err := c.meter(ctx, days, c.first+i, start, &stats[i], &g); err != nil {
				return fmt.Errorf("meter %d: %w", c.first+i, err)
			}
			return nil
		})
	}
	if err := workers.Wait(); err != nil {
		return out, err
	}
	out = report{Run: c.run, Mode: c.mode, MQTT: c.broker != "", Procs: runtime.GOMAXPROCS(0), Meters: c.meters, First: c.first, Seed: c.seed,
		Seconds: c.seconds(), Ramp: c.ramp.String(), Speed: c.speed, Chunk: c.chunk, Jump: c.jump, Blocks: len(days),
		Connections: g.links.peak.Load(), Pending: g.pending.peak.Load(), Elapsed: time.Since(start).Seconds()}
	h := sha256.New()
	hist := map[int64]int{}
	var maxLag time.Duration
	for i, m := range stats {
		fmt.Fprintf(h, "%d:", c.first+i)
		h.Write(m.digest[:])
		out.Samples += m.samples
		out.Packets += m.packets
		out.Bytes += m.bytes
		out.Acks += m.acks
		for k, n := range m.hist {
			hist[k] += n
		}
		if m.max > maxLag {
			maxLag = m.max
		}
	}
	out.Digest = fmt.Sprintf("%x", h.Sum(nil))
	if out.MQTT {
		if out.Packets != out.Acks {
			return out, fmt.Errorf("incomplete acknowledgements")
		}
		bins := make([]int64, 0, len(hist))
		for k := range hist {
			bins = append(bins, k)
		}
		sort.Slice(bins, func(i, j int) bool { return bins[i] < bins[j] })
		rank := int(math.Ceil(float64(out.Packets) * 0.99))
		for _, k := range bins {
			rank -= hist[k]
			if rank <= 0 {
				out.P99 = &k
				break
			}
		}
		v := float64(maxLag) / float64(time.Millisecond)
		out.Max = &v
	}
	return out, nil
}

func run() error {
	c := config{run: rand.Text()[:10]}
	file := flag.String("csv", "../data/hourly/Shelly_intervals.csv", "canonical chronological interval CSV")
	flag.StringVar(&c.broker, "broker", "", "test MQTT tcp://host:port or ssl://host:port (empty: unpaced offline)")
	flag.IntVar(&c.meters, "meters", 100, "independent meters and, for MQTT, publisher connections")
	flag.IntVar(&c.first, "first", 1, "first meter number for splitting work across hosts")
	flag.Uint64Var(&c.seed, "seed", 2026, "repeatable signal and timing")
	flag.DurationVar(&c.duration, "duration", 15*time.Minute, "event time per meter, up to 24h")
	flag.DurationVar(&c.ramp, "ramp", 10*time.Second, "random connection spread in wall time")
	flag.Float64Var(&c.speed, "speed", 1, "MQTT time multiplier, 1 for real-time replay")
	flag.StringVar(&c.mode, "mode", "raw", "raw, micro, hybrid, batch (synthetic W) or interval (recorded Wh)")
	flag.IntVar(&c.chunk, "chunk", 60, "micro/hybrid maximum samples per packet")
	flag.Float64Var(&c.jump, "jump-w", 500, "hybrid immediate flush threshold in W")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	days, err := loadDays(*file)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	r, err := replay(ctx, c, days)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(r)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
