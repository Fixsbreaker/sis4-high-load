// Command loadtest drives the whole running stack through REST: votes and result reads at
// fixed rates (open loop), optionally in stages, with a report every few seconds. Then it can
// check that PostgreSQL holds every vote that was acknowledged.
//
// SIS #4 additions: stages (a ramp), per-interval percentiles, 503 (shed / unavailable)
// counted apart from other errors, Zipf-skewed poll popularity, and requests launched by a
// scheduler instead of a fixed worker pool, so a slow server cannot slow the offered load.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type stage struct {
	dur          time.Duration
	votes, reads int
}

func parseStages(spec string) ([]stage, error) {
	var out []stage
	for _, part := range strings.Split(spec, ",") {
		f := strings.Split(strings.TrimSpace(part), ":")
		if len(f) != 3 {
			return nil, fmt.Errorf("stage %q: want duration:votes:reads", part)
		}
		d, err := time.ParseDuration(f[0])
		if err != nil {
			return nil, err
		}
		v, err1 := strconv.Atoi(f[1])
		r, err2 := strconv.Atoi(f[2])
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("stage %q: bad rate", part)
		}
		out = append(out, stage{d, v, r})
	}
	return out, nil
}

// window collects the results of one kind of request during one report interval.
type window struct {
	samples              []time.Duration
	shed, failed, missed int
	degraded             int
	example              string
}

type recorder struct {
	mu    sync.Mutex
	cur   window
	total window
}

func (r *recorder) add(d time.Duration, code int, degraded bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range []*window{&r.cur, &r.total} {
		switch {
		case err == nil && code == http.StatusOK:
			w.samples = append(w.samples, d)
			if degraded {
				w.degraded++
			}
		case err == nil && code == http.StatusServiceUnavailable:
			w.shed++
		case errMissed == err:
			w.missed++
		default:
			w.failed++
			if err != nil {
				w.example = err.Error()
			} else {
				w.example = "HTTP " + strconv.Itoa(code)
			}
		}
	}
}

func (r *recorder) take() window {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.cur
	r.cur = window{}
	return w
}

func pct(samples []time.Duration, p float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	return float64(samples[max(int(math.Ceil(p/100*float64(len(samples))))-1, 0)]) / 1e6
}

var errMissed = fmt.Errorf("generator in-flight limit reached")

var client *http.Client

type result struct {
	code     int
	body     []byte
	degraded bool
}

func call(method, url, user, body string) (result, error) {
	req, err := http.NewRequest(method, url, bytes.NewBufferString(body))
	if err != nil {
		return result{}, err
	}
	req.Header.Set("X-User-ID", user)
	resp, err := client.Do(req)
	if err != nil {
		return result{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return result{code: resp.StatusCode, body: data, degraded: bytes.Contains(data, []byte(`"degraded"`))}, err
}

// pacer launches op at the current stage's rate. Latency counts from the planned start, so a
// slow server cannot hide its queueing (no coordinated omission).
type pacer struct {
	rate     atomic.Int64
	inflight chan struct{}
	rec      *recorder
	op       func() (result, error)
	wg       sync.WaitGroup
}

func (p *pacer) run(ctx context.Context) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	start, sent, rate := time.Now(), int64(0), p.rate.Load()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if r := p.rate.Load(); r != rate { // new stage: restart the schedule
				start, sent, rate = now, 0, r
			}
			if rate <= 0 {
				continue
			}
			due := int64(now.Sub(start).Seconds() * float64(rate))
			for ; sent < due; sent++ {
				planned := start.Add(time.Duration(float64(sent) / float64(rate) * float64(time.Second)))
				select {
				case p.inflight <- struct{}{}:
				default:
					p.rec.add(0, 0, false, errMissed)
					continue
				}
				p.wg.Add(1)
				go func() {
					defer func() { <-p.inflight; p.wg.Done() }()
					res, err := p.op()
					p.rec.add(time.Since(planned), res.code, res.degraded, err)
				}()
			}
		}
	}
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8080", "REST server")
	dsn := flag.String("pg", "", "PostgreSQL DSN to verify that acknowledged votes were stored; empty skips")
	voteRate := flag.Int("votes", 3000, "votes per second (SIS #1 peak), when -stages is empty")
	readRate := flag.Int("reads", 15000, "result reads per second (SIS #1: 15,000-30,000), when -stages is empty")
	window := flag.Duration("duration", 30*time.Second, "test length, when -stages is empty")
	stagesSpec := flag.String("stages", "", "comma-separated duration:votes:reads, e.g. 60s:500:2500,60s:1000:5000")
	pollCount := flag.Int("polls", 1000, "polls to create")
	zipfS := flag.Float64("zipf", 0, "Zipf exponent (>1) for poll popularity; 0 = uniform")
	report := flag.Duration("report", 5*time.Second, "report interval")
	maxInflight := flag.Int("max-inflight", 4000, "requests in flight per kind before the generator counts a miss")
	timeout := flag.Duration("timeout", 2*time.Second, "client timeout of one request")
	maxConns := flag.Int("max-conns", 400, "connections to the service, like the upstream pool of an ingress proxy; 0 = unlimited")
	flag.Parse()

	client = &http.Client{Timeout: *timeout, Transport: &http.Transport{
		MaxIdleConns: 2 * *maxInflight, MaxIdleConnsPerHost: 2 * *maxInflight, IdleConnTimeout: 90 * time.Second,
		MaxConnsPerHost: *maxConns,
	}}
	stages := []stage{{*window, *voteRate, *readRate}}
	if *stagesSpec != "" {
		var err error
		if stages, err = parseStages(*stagesSpec); err != nil {
			log.Fatal(err)
		}
	}

	polls := make([]string, *pollCount)
	for i := range polls {
		var res result
		var err error
		for attempt := 0; attempt < 20; attempt++ { // the service may still be starting
			if res, err = call("POST", *url+"/v1/polls", "loadtest", `{"title":"load","options":["A","B","C","D","E"]}`); err == nil && res.code == http.StatusCreated {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		if err != nil || res.code != http.StatusCreated {
			log.Fatalf("create poll: %v %d %s", err, res.code, res.body)
		}
		var created struct {
			PollID string `json:"poll_id"`
		}
		if err := json.Unmarshal(res.body, &created); err != nil {
			log.Fatal(err)
		}
		polls[i] = created.PollID
	}
	pick := func() string { return polls[rand.IntN(len(polls))] }
	if *zipfS > 1 {
		var mu sync.Mutex
		z := rand.NewZipf(rand.New(rand.NewPCG(1, 2)), *zipfS, 1, uint64(len(polls)-1))
		pick = func() string { mu.Lock(); defer mu.Unlock(); return polls[z.Uint64()] }
	}

	votes, reads := &recorder{}, &recorder{}
	vp := &pacer{inflight: make(chan struct{}, *maxInflight), rec: votes, op: func() (result, error) {
		return call("POST", *url+"/v1/polls/"+pick()+"/vote", uuid.NewString(), fmt.Sprintf(`{"option_id":%d}`, 1+rand.IntN(5)))
	}}
	rp := &pacer{inflight: make(chan struct{}, *maxInflight), rec: reads, op: func() (result, error) {
		return call("GET", *url+"/v1/polls/"+pick(), "reader", "")
	}}
	ctx, cancel := context.WithCancel(context.Background())
	vp.rate.Store(int64(stages[0].votes))
	rp.rate.Store(int64(stages[0].reads))
	go vp.run(ctx)
	go rp.run(ctx)

	began := time.Now()
	fmt.Printf("# began %d\n", began.Unix())
	fmt.Println("t_s,stage,kind,offered_per_s,ok_per_s,shed,failed,missed,degraded,p50_ms,p95_ms,p99_ms,max_ms")
	ticker := time.NewTicker(*report)
	emit := func(stageIdx int, offered [2]int) {
		t := time.Since(began).Seconds()
		for i, r := range []*recorder{votes, reads} {
			w := r.take()
			slices.Sort(w.samples)
			fmt.Printf("%.0f,%d,%s,%d,%.0f,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.1f\n", t, stageIdx+1, []string{"vote", "read"}[i], offered[i],
				float64(len(w.samples))/report.Seconds(), w.shed, w.failed, w.missed, w.degraded,
				pct(w.samples, 50), pct(w.samples, 95), pct(w.samples, 99), pct(w.samples, 100))
			if w.failed > 0 {
				fmt.Fprintf(os.Stderr, "  t=%.0fs %s last failure: %s\n", t, []string{"vote", "read"}[i], w.example)
			}
		}
	}
	for i, s := range stages {
		vp.rate.Store(int64(s.votes))
		rp.rate.Store(int64(s.reads))
		end := time.After(s.dur)
	wait:
		for {
			select {
			case <-ticker.C:
				emit(i, [2]int{s.votes, s.reads})
			case <-end:
				break wait
			}
		}
	}
	cancel()
	vp.wg.Wait()
	rp.wg.Wait()
	ticker.Stop()
	loadEnded := time.Now()
	total := time.Duration(0)
	for _, s := range stages {
		total += s.dur
	}
	fmt.Println("# summary over the whole run")
	for i, r := range []*recorder{votes, reads} {
		w := r.total
		slices.Sort(w.samples)
		fmt.Printf("# %-5s ok=%d shed(503)=%d failed=%d missed=%d degraded=%d  %.0f/s  p50=%.2f ms  p95=%.2f ms  p99=%.2f ms  max=%.1f ms\n",
			[]string{"votes", "reads"}[i], len(w.samples), w.shed, w.failed, w.missed, w.degraded, float64(len(w.samples))/total.Seconds(),
			pct(w.samples, 50), pct(w.samples, 95), pct(w.samples, 99), pct(w.samples, 100))
		if w.failed > 0 {
			fmt.Printf("#       last failure: %s\n", w.example)
		}
	}
	if *dsn == "" {
		return
	}

	conn, err := pgx.Connect(context.Background(), *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(context.Background())
	acknowledged := len(votes.total.samples)
	var rows, counters int
	for {
		if err := conn.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM votes WHERE poll_id = ANY($1::uuid[])),
			(SELECT coalesce(sum(total_votes), 0) FROM polls WHERE poll_id = ANY($1::uuid[]))`, polls).Scan(&rows, &counters); err != nil {
			log.Fatal(err)
		}
		if rows >= acknowledged || time.Since(loadEnded) > 60*time.Second {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Printf("# PostgreSQL: %d vote rows, counters sum %d, acknowledged by the service %d; checked %.1f s after the load ended\n",
		rows, counters, acknowledged, time.Since(loadEnded).Seconds())
	// A failed or shed request may still have been counted, so the database may hold more, never less.
	if rows < acknowledged || counters != rows {
		fmt.Println("# MISMATCH")
		os.Exit(1)
	}
	fmt.Println("# OK: no acknowledged vote is missing")
}
