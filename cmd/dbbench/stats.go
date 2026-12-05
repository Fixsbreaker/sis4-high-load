package main

import (
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"
)

// recorder collects latencies. Every sample is kept, so the percentiles are exact.
type recorder struct {
	mu      sync.Mutex
	samples []time.Duration
	errors  int
	lastErr error
}

func (r *recorder) add(d time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.errors++
		r.lastErr = err
		return
	}
	r.samples = append(r.samples, d)
}

// result is one row of a CSV file.
type result struct {
	experiment, variant, name string
	count, errors             int
	rate                      float64 // successful operations per second
	p50, p95, p99, max        time.Duration
}

func (r *recorder) result(experiment, variant, name string, elapsed time.Duration) result {
	r.mu.Lock()
	defer r.mu.Unlock()
	slices.Sort(r.samples)
	out := result{experiment: experiment, variant: variant, name: name,
		count: len(r.samples), errors: r.errors, rate: float64(len(r.samples)) / elapsed.Seconds()}
	if len(r.samples) > 0 {
		out.p50 = percentile(r.samples, 50)
		out.p95 = percentile(r.samples, 95)
		out.p99 = percentile(r.samples, 99)
		out.max = r.samples[len(r.samples)-1]
	}
	if r.errors > 0 {
		fmt.Printf("  ! %s/%s: %d errors, last: %v\n", variant, name, r.errors, r.lastErr)
	}
	return out
}

// percentile uses the nearest-rank method on sorted samples.
func percentile(sorted []time.Duration, p float64) time.Duration {
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return sorted[max(i, 0)]
}

var csvHeader = []string{"experiment", "variant", "name", "run", "count", "errors", "rate_per_s", "p50_ms", "p95_ms", "p99_ms", "max_ms"}

func ms(d time.Duration) string { return strconv.FormatFloat(float64(d)/1e6, 'f', 3, 64) }

// save appends results to results/raw/<experiment>.csv and prints them.
func save(dir string, runNo int, results ...result) error {
	for _, res := range results {
		path := filepath.Join(dir, "raw", res.experiment+".csv")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		_, statErr := os.Stat(path)
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		w := csv.NewWriter(f)
		if os.IsNotExist(statErr) {
			_ = w.Write(csvHeader)
		}
		_ = w.Write([]string{res.experiment, res.variant, res.name, strconv.Itoa(runNo), strconv.Itoa(res.count),
			strconv.Itoa(res.errors), strconv.FormatFloat(res.rate, 'f', 1, 64), ms(res.p50), ms(res.p95), ms(res.p99), ms(res.max)})
		w.Flush()
		if err := f.Close(); err != nil {
			return err
		}
		fmt.Printf("  %-14s %-28s %-20s n=%-7d err=%-5d %9.1f/s  p50=%-9s p95=%-9s p99=%-9s ms\n",
			res.experiment, res.variant, res.name, res.count, res.errors, res.rate, ms(res.p50), ms(res.p95), ms(res.p99))
	}
	return nil
}
