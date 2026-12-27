package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"
)

// All delays use upper millisecond bins. A null result means no observations.
func (d delays) quantile(q float64) *int64 {
	bins := make([]int64, 0, len(d.hist))
	count := 0
	for k, n := range d.hist {
		bins = append(bins, k)
		count += n
	}
	sort.Slice(bins, func(i, j int) bool { return bins[i] < bins[j] })
	rank := int(float64(count) * q)
	if float64(rank) < float64(count)*q {
		rank++
	}
	for _, k := range bins {
		rank -= d.hist[k]
		if rank <= 0 {
			return &k
		}
	}
	return nil
}

func (d delays) p99() *int64 { return d.quantile(.99) }
func (d delays) percentiles() map[string]any {
	return map[string]any{"p50": d.quantile(.50), "p95": d.quantile(.95), "p99": d.p99(), "max": d.quantile(1)}
}

func saveCSV(path string, header []string, produce func(*csv.Writer)) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	w.Write(header)
	produce(w)
	w.Flush()
	err = f.Close()
	if w.Error() != nil {
		return w.Error()
	}
	return err
}

func bin(v *int64) string {
	if v == nil {
		return ""
	}
	return strconv.FormatInt(*v, 10)
}

func (c config) writeStats(meters []meterStats, dispatch, acks delays) error {
	err := saveCSV(filepath.Join(c.statsDir, "meters.csv"),
		[]string{"meter", "samples", "packets", "payload_bytes", "pubacks", "dispatch_p99_ms_ceil", "puback_p99_ms_ceil"},
		func(w *csv.Writer) {
			for i, v := range meters {
				w.Write([]string{fmt.Sprintf("simgo%05d", c.first+i), strconv.Itoa(v.samples), strconv.Itoa(v.packets),
					strconv.Itoa(v.bytes), strconv.Itoa(v.acks), bin(v.dispatch.p99()), bin(v.puback.p99())})
			}
		})
	if err != nil {
		return err
	}
	if c.arm != "" {
		header := []string{
			"meter", "window", "generated_ms", "n", "mean_w", "sd_w", "peak_w",
			"summary", "json_bytes", "uncompressed_json_bytes", "first_300_peak_w",
			"summary_samples", "fft_samples", "fft_frames", "fft_bins", "encode_ns", "feature_samples", "slope_rms_w",
		}
		err = saveCSV(filepath.Join(c.statsDir, "reference.csv"), header, func(w *csv.Writer) {
			for i, m := range meters {
				for j, x := range m.windows {
					w.Write([]string{
						fmt.Sprintf("simgo%05d", c.first+i), strconv.Itoa(j), strconv.FormatInt(x.at, 10),
						strconv.Itoa(x.N), fmt.Sprint(x.Mean), fmt.Sprint(x.SD), fmt.Sprint(x.peak),
						strconv.FormatBool(x.summarized), strconv.Itoa(x.wireBytes), strconv.Itoa(x.fullBytes),
						fmt.Sprint(x.firstHalf), strconv.Itoa(x.summarySamples), strconv.Itoa(x.fftSamples),
						strconv.Itoa(x.fftFrames), strconv.Itoa(x.bins), strconv.FormatInt(x.encodeNS, 10), strconv.Itoa(x.featureSamples), strconv.FormatFloat(x.diffs, 'g', -1, 64),
					})
				}
			}
		})
		if err != nil {
			return err
		}
	}
	return saveCSV(filepath.Join(c.statsDir, "histograms.csv"), []string{"metric", "upper_ms", "count"}, func(w *csv.Writer) {
		for i, d := range []delays{dispatch, acks} {
			bins := make([]int64, 0, len(d.hist))
			for k := range d.hist {
				bins = append(bins, k)
			}
			sort.Slice(bins, func(i, j int) bool { return bins[i] < bins[j] })
			for _, k := range bins {
				w.Write([]string{[]string{"dispatch", "puback"}[i], strconv.FormatInt(k, 10), strconv.Itoa(d.hist[k])})
			}
		}
	})
}

// The timer reads monotone counters. No I/O is performed in the meter goroutines.
func (g *gauges) startRecording(dir string, start time.Time) (func() error, error) {
	f, err := os.OpenFile(filepath.Join(dir, "publisher.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		enc := json.NewEncoder(f)
		timer := time.NewTicker(time.Second)
		defer timer.Stop()
		last, prev := start, int64(0)
		write := func() error {
			now := time.Now()
			sent := g.sent.Load()
			delta := now.Sub(last).Seconds()
			if delta <= 0 {
				return nil
			}
			row := map[string]any{"epoch_ms": now.UnixMilli(), "elapsed_s": now.Sub(start).Seconds(),
				"connected": g.links.current.Load(), "inflight": g.pending.current.Load(), "sent": sent,
				"pubacks": g.acks.Load(), "payload_bytes": g.bytes.Load(), "messages_s": float64(sent-prev) / delta}
			last, prev = now, sent
			return enc.Encode(row)
		}
		var problem error
		for {
			select {
			case <-timer.C:
				if problem == nil {
					problem = write()
				}
			case <-done:
				if problem == nil {
					problem = write()
				}
				if closeErr := f.Close(); problem == nil {
					problem = closeErr
				}
				result <- problem
				return
			}
		}
	}()
	return func() error { close(done); return <-result }, nil
}
