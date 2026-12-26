// Parallel MQTT replay. Every meter owns its signal, clock, buffer and connection.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"time"

	"golang.org/x/sync/errgroup"
)

type config struct {
	run, broker, mode, statsDir, arm string
	meters, first, chunk             int
	seed                             uint64
	duration, ramp                   time.Duration
	speed, jump                      float64
	tlsConfig                        *tls.Config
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
	if c.arm != "" {
		required := map[string]string{"E1": "raw", "E2": "micro", "E3": "batch", "E4": "adaptive", "E5": "adaptive", "E6": "adaptive", "E7": "adaptive", "E8": "adaptive"}
		if required[c.arm] != c.mode || c.seconds()%window != 0 {
			return fmt.Errorf("invalid arm, mode or incomplete ten-minute window")
		}
	}
	switch c.mode {
	case "interval":
		if c.seconds()%quarter != 0 {
			return fmt.Errorf("interval needs complete 15m slots")
		}
	case "adaptive":
		if c.arm == "" {
			return fmt.Errorf("adaptive requires E4..E8")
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
	digest, wire                  [32]byte
	windows                       []reference
	summarized                    int
	dispatch, puback              delays
}

type delays struct {
	hist map[int64]int
	max  time.Duration
}

func (d *delays) record(duration time.Duration) {
	if d.hist == nil {
		d.hist = make(map[int64]int)
	}
	d.hist[(duration+time.Millisecond-1).Milliseconds()]++
	if duration > d.max {
		d.max = duration
	}
}

func (d *delays) merge(m delays) {
	for k, n := range m.hist {
		d.hist[k] += n
	}
	d.max = max(d.max, m.max)
}

type report struct {
	Wire       string `json:"wire_sha256"`
	Summarized int    `json:"summarized_samples"`

	StartMS     int64          `json:"start_ms"`
	EndMS       int64          `json:"end_ms"`
	DispatchMS  map[string]any `json:"dispatch_ms_ceil,omitempty"`
	PubackMS    map[string]any `json:"puback_ms_ceil,omitempty"`
	Run         string         `json:"run"`
	Mode        string         `json:"mode"`
	MQTT        bool           `json:"mqtt"`
	MutualTLS   bool           `json:"mutual_tls"`
	Procs       int            `json:"gomaxprocs"`
	Meters      int            `json:"meters"`
	First       int            `json:"first"`
	Seed        uint64         `json:"seed"`
	Seconds     int            `json:"seconds_per_meter"`
	Ramp        string         `json:"ramp_wall"`
	Speed       float64        `json:"speed"`
	Chunk       int            `json:"chunk_s"`
	Jump        float64        `json:"jump_w"`
	Blocks      int            `json:"training_blocks"`
	Connections int64          `json:"peak_connected"`
	Pending     int64          `json:"peak_publishes_in_progress"`
	Samples     int            `json:"samples"`
	Packets     int            `json:"packets"`
	Bytes       int            `json:"payload_bytes"`
	Acks        int            `json:"pubacks"`
	Digest      string         `json:"stream_sha256"`
	Elapsed     float64        `json:"elapsed_s"`
	P99         *int64         `json:"dispatch_lag_p99_ms_ceil"`
	Max         *float64       `json:"dispatch_lag_max_ms"`
	AckP99      *int64         `json:"puback_rtt_p99_ms_ceil"`
}

func replay(ctx context.Context, c config, days []day) (report, error) {
	var out report
	if err := c.validate(); err != nil {
		return out, err
	}
	if len(days) == 0 {
		return out, fmt.Errorf("no training data")
	}
	if c.broker != "" {
		cfg, err := clientTLS(c.broker, os.Getenv("MQTT_TLS_DIR"))
		if err != nil {
			return out, err
		}
		c.tlsConfig = cfg
	}
	stats := make([]meterStats, c.meters)
	var g gauges
	workers, ctx := errgroup.WithContext(ctx)
	start := time.Now()
	var stopRecording func() error
	if c.statsDir != "" {
		stop, err := g.startRecording(c.statsDir, start)
		if err != nil {
			return out, err
		}
		stopRecording = stop
	}
	for i := range stats {
		workers.Go(func() error {
			if err := c.meter(ctx, days, c.first+i, start, &stats[i], &g); err != nil {
				return fmt.Errorf("meter %d: %w", c.first+i, err)
			}
			return nil
		})
	}
	err := workers.Wait()
	end := time.Now()
	if stopRecording != nil {
		if writeErr := stopRecording(); err == nil {
			err = writeErr
		}
	}
	if err != nil {
		return out, err
	}
	out = report{StartMS: start.UnixMilli(), EndMS: end.UnixMilli(), Run: c.run, Mode: c.mode, MQTT: c.broker != "", MutualTLS: c.tlsConfig != nil, Procs: runtime.GOMAXPROCS(0), Meters: c.meters, First: c.first, Seed: c.seed,
		Seconds: c.seconds(), Ramp: c.ramp.String(), Speed: c.speed, Chunk: c.chunk, Jump: c.jump, Blocks: len(days),
		Connections: g.links.peak.Load(), Pending: g.pending.peak.Load(), Elapsed: end.Sub(start).Seconds()}
	h := sha256.New()
	wire := sha256.New()
	dispatch := delays{hist: make(map[int64]int)}
	puback := delays{hist: make(map[int64]int)}
	for i, m := range stats {
		fmt.Fprintf(h, "%d:", c.first+i)
		h.Write(m.digest[:])
		wire.Write(m.wire[:])
		out.Summarized += m.summarized
		out.Samples += m.samples
		out.Packets += m.packets
		out.Bytes += m.bytes
		out.Acks += m.acks
		dispatch.merge(m.dispatch)
		puback.merge(m.puback)
	}
	out.Wire = fmt.Sprintf("%x", wire.Sum(nil))
	out.Digest = fmt.Sprintf("%x", h.Sum(nil))
	if out.MQTT {
		if out.Packets != out.Acks {
			return out, fmt.Errorf("incomplete acknowledgements")
		}
		out.P99 = dispatch.p99()
		out.AckP99 = puback.p99()
		out.DispatchMS = dispatch.percentiles()
		out.PubackMS = puback.percentiles()
		v := float64(dispatch.max) / float64(time.Millisecond)
		out.Max = &v
	}
	if c.statsDir != "" {
		if err := c.writeStats(stats, dispatch, puback); err != nil {
			return out, err
		}
	}
	return out, nil
}

func run() error {
	c := config{run: rand.Text()[:10]}
	holdout := flag.Bool("holdout", false, "use only complete blocks from the chronological test split")
	file := flag.String("csv", "../data/hourly/Shelly_intervals.csv", "canonical chronological interval CSV")
	flag.StringVar(&c.broker, "broker", "", "test MQTT tcp://host:port or ssl://host:port (empty: unpaced offline)")
	flag.IntVar(&c.meters, "meters", 100, "independent meters and, for MQTT, publisher connections")
	flag.IntVar(&c.first, "first", 1, "first meter number for splitting work across hosts")
	flag.Uint64Var(&c.seed, "seed", 2026, "repeatable signal and timing")
	flag.DurationVar(&c.duration, "duration", 15*time.Minute, "event time per meter, up to 24h")
	flag.DurationVar(&c.ramp, "ramp", 10*time.Second, "random connection spread in wall time")
	flag.Float64Var(&c.speed, "speed", 1, "MQTT time multiplier, 1 for real-time replay")
	flag.StringVar(&c.arm, "arm", "", "study arm E1..E8")
	flag.StringVar(&c.mode, "mode", "raw", "raw, micro, hybrid, batch (synthetic W) or interval (recorded Wh)")
	flag.IntVar(&c.chunk, "chunk", 60, "micro/hybrid maximum samples per packet")
	flag.Float64Var(&c.jump, "jump-w", 500, "hybrid immediate flush threshold in W")
	flag.StringVar(&c.statsDir, "stats-dir", "", "new statistics files in this existing directory")
	flag.StringVar(&c.run, "run-id", c.run, "unique alphanumeric run id up to ten characters")
	observer := flag.Bool("observe", false, "receive the given run on the broker host")
	flag.Parse()
	if !regexp.MustCompile("^[A-Za-z0-9]{1,10}$").MatchString(c.run) {
		return fmt.Errorf("invalid run id")
	}
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	if *observer {
		if err := c.validate(); err != nil {
			return err
		}
		return observe(c, os.Stdin, os.Stdout)
	}
	days, err := loadCohort(*file, *holdout)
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
