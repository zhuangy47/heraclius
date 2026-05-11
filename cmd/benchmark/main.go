package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/zhuangy47/heraclius/internal/network"
	"github.com/zhuangy47/heraclius/pkg/client"
)

func main() {
	coordAddrs := flag.String("coordinators",
		"10.10.1.1:9000,10.10.1.2:9000,10.10.1.3:9000,10.10.1.4:9000",
		"comma-separated coordinator addresses (all nodes in the cluster)")
	vus := flag.Int("vus", 0, "number of virtual users (required)")
	stepDur := flag.Duration("step-duration", 30*time.Second, "duration of the load step")
	reqTimeout := flag.Duration("timeout", 0, "per-request timeout; 0 (default) means bounded only by step duration")
	waitReady := flag.Duration("wait-ready", 0, "poll cluster until ready before running; 0 to skip")
	targetTPS := flag.Float64("tps", 0, "target total requests per second (0 for unlimited)")
	connsPerCoord := flag.Int("conns-per-coord", 32, "parallel Noise connections per coordinator (transport fan-out; VU->coord pinning preserved)")
	flag.Parse()

	if *vus <= 0 {
		fmt.Fprintln(os.Stderr, "usage: benchmark -vus <N> [flags]")
		flag.PrintDefaults()
		os.Exit(1)
	}

	addrs := strings.Split(*coordAddrs, ",")
	cl, cleanup := connect(addrs, *reqTimeout, *connsPerCoord)
	defer cleanup()

	ctx := context.Background()

	if *waitReady > 0 {
		if err := waitUntilReady(ctx, cl, *waitReady); err != nil {
			log.Fatalf("cluster never became ready: %v", err)
		}
	}

	if err := cl.Clear(ctx); err != nil {
		log.Fatalf("clear KV store: %v", err)
	}
	log.Printf("KV store cleared")

	log.Printf("starting step: vus=%d duration=%s tps_limit=%.1f", *vus, *stepDur, *targetTPS)
	res := runStep(ctx, cl, *vus, *stepDur, *reqTimeout, *targetTPS)
	throughput := float64(res.reqs) / stepDur.Seconds()
	avgLatMs, minLatMs, p50LatMs, p99LatMs, maxLatMs := latencySummary(res.latencies)
	fmt.Printf("%-12s  %-12s  %-12s  %-12s  %-12s  %-12s  %-12s  %-12s  %-12s\n",
		"vus", "requests", "tps", "avg_ms", "min_ms", "p50_ms", "p99_ms", "max_ms", "cancelled")
	fmt.Printf("%-12s  %-12s  %-12s  %-12s  %-12s  %-12s  %-12s  %-12s  %-12s\n",
		"------------", "------------", "------------", "------------", "------------", "------------", "------------", "------------", "------------")
	fmt.Printf("%d,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%d\n",
		*vus, res.reqs, throughput, avgLatMs, minLatMs, p50LatMs, p99LatMs, maxLatMs, res.cancelled)
	if res.errs > 0 {
		fmt.Printf("errors: %d\n", res.errs)
	}
}

type stepResult struct {
	reqs      int64
	cancelled int64
	errs      int64
	latencies []int64 // ns, merged from per-VU slices
}

// per-VU slices are merged at the end so the hot path has no shared atomics
// each VU pins to coords[vu_idx % len(coords)] (paper's VU->coord mapping)
func runStep(ctx context.Context, cl *client.Client, vus int, dur, reqTimeout time.Duration, tps float64) stepResult {
	coords := cl.CoordinatorAddrs()
	if len(coords) == 0 {
		return stepResult{}
	}

	type vuStats struct {
		reqs, cancelled, errs int64
		latNs                 []int64
	}
	stats := make([]vuStats, vus)

	var errSampleMu sync.Mutex
	errSamples := make(map[string]int)
	const maxErrSamples = 5

	stepCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var limiter *rate.Limiter
	if tps > 0 {
		limiter = rate.NewLimiter(rate.Limit(tps), 1)
	}

	var wg sync.WaitGroup
	wg.Add(vus)
	for i := 0; i < vus; i++ {
		i := i
		coord := coords[i%len(coords)]
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(rand.Int63()))
			var key [32]byte
			s := &stats[i]
			for {
				if stepCtx.Err() != nil {
					return
				}

				if limiter != nil {
					if err := limiter.Wait(stepCtx); err != nil {
						return
					}
				}

				binary.LittleEndian.PutUint64(key[0:8], rng.Uint64())
				binary.LittleEndian.PutUint64(key[8:16], rng.Uint64())
				binary.LittleEndian.PutUint64(key[16:24], rng.Uint64())
				binary.LittleEndian.PutUint64(key[24:32], rng.Uint64())

				// skip WithCancel alloc when no per-request timeout is set
				reqCtx := stepCtx
				var reqCancel context.CancelFunc
				if reqTimeout > 0 {
					reqCtx, reqCancel = context.WithTimeout(stepCtx, reqTimeout)
				}
				_, _, lat, err := cl.GetFromTimed(reqCtx, coord, key[:])
				if reqCancel != nil {
					reqCancel()
				}

				if err == nil {
					s.reqs++
					s.latNs = append(s.latNs, lat.Nanoseconds())
				} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					s.cancelled++
				} else {
					s.errs++
					msg := err.Error()
					errSampleMu.Lock()
					if len(errSamples) < maxErrSamples {
						errSamples[msg]++
					} else if _, seen := errSamples[msg]; seen {
						errSamples[msg]++
					}
					errSampleMu.Unlock()
				}
			}
		}()
	}

	wg.Wait()

	var res stepResult
	totalLats := 0
	for i := range stats {
		totalLats += len(stats[i].latNs)
	}
	res.latencies = make([]int64, 0, totalLats)
	for i := range stats {
		res.reqs += stats[i].reqs
		res.cancelled += stats[i].cancelled
		res.errs += stats[i].errs
		res.latencies = append(res.latencies, stats[i].latNs...)
	}

	if len(errSamples) > 0 {
		log.Printf("error samples (vus=%d):", vus)
		for msg, count := range errSamples {
			log.Printf("  [%dx] %s", count, msg)
		}
	}

	return res
}

// sorts latNs in place
func latencySummary(latNs []int64) (avg, min, p50, p99, max float64) {
	if len(latNs) == 0 {
		return 0, 0, 0, 0, 0
	}
	sort.Slice(latNs, func(i, j int) bool { return latNs[i] < latNs[j] })
	var sum int64
	for _, v := range latNs {
		sum += v
	}
	const nsPerMs = 1e6
	min = float64(latNs[0]) / nsPerMs
	max = float64(latNs[len(latNs)-1]) / nsPerMs
	p50 = float64(latNs[len(latNs)/2]) / nsPerMs
	p99idx := (len(latNs) * 99) / 100
	if p99idx >= len(latNs) {
		p99idx = len(latNs) - 1
	}
	p99 = float64(latNs[p99idx]) / nsPerMs
	avg = float64(sum) / float64(len(latNs)) / nsPerMs
	return
}

func waitUntilReady(ctx context.Context, cl *client.Client, total time.Duration) error {
	deadline := time.Now().Add(total)
	probeKey := []byte("__bench_probe__")
	probeVal := []byte("ready")
	attempt := 0
	for {
		attempt++
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := cl.Put(probeCtx, probeKey, probeVal)
		cancel()
		if err == nil {
			log.Printf("cluster ready after %d probe(s)", attempt)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("after %d probes (%v): %w", attempt, total, err)
		}
		log.Printf("probe %d failed (%v), retrying...", attempt, err)
		time.Sleep(2 * time.Second)
	}
}

func connect(coordAddrs []string, timeout time.Duration, connsPerCoord int) (*client.Client, func()) {
	noiseKey, err := network.GenerateStaticKey()
	if err != nil {
		log.Fatalf("generate noise key: %v", err)
	}

	var cl *client.Client
	handler := func(_ []byte, msg network.Message) {
		if msg.Type == network.MsgClientResponse && cl != nil {
			cl.HandleResponse(msg.Payload)
		}
	}

	transport := network.NewTransport(noiseKey, handler)
	cl = client.New(transport, coordAddrs)
	if timeout > 0 {
		cl.SetTimeout(timeout)
	}

	if err := cl.ConnectN(connsPerCoord); err != nil {
		log.Fatalf("connect to coordinators %v: %v", coordAddrs, err)
	}
	time.Sleep(500 * time.Millisecond)

	return cl, func() { cl.Close() }
}
