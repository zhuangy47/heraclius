package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

func keyFor(i int) string { return fmt.Sprintf("k-%030d", i) }

func main() {
	endpoints := flag.String("endpoints", "", "comma-separated etcd client endpoints (host:port)")
	vus := flag.Int("vus", 0, "number of virtual users (required)")
	stepDur := flag.Duration("step-duration", 30*time.Second, "duration of the load step")
	prepopulate := flag.Int("prepopulate", 256, "number of keys to PUT before measuring")
	conns := flag.Int("conns", 16, "number of underlying clientv3 connections (VUs round-robin across them)")
	dialTimeout := flag.Duration("dial-timeout", 10*time.Second, "client dial timeout")
	flag.Parse()

	if *vus <= 0 || *endpoints == "" {
		fmt.Fprintln(os.Stderr, "usage: bench-client -endpoints host:port,... -vus N [-step-duration 30s] [-prepopulate 256] [-conns 16]")
		os.Exit(2)
	}

	eps := strings.Split(*endpoints, ",")
	nopLogger := zap.NewNop()
	clients := make([]*clientv3.Client, *conns)
	for i := 0; i < *conns; i++ {
		c, err := clientv3.New(clientv3.Config{
			Endpoints:   eps,
			DialTimeout: *dialTimeout,
			Logger:      nopLogger,
		})
		if err != nil {
			log.Fatalf("clientv3.New: %v", err)
		}
		defer c.Close()
		clients[i] = c
	}

	if *prepopulate > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		for k := 0; k < *prepopulate; k++ {
			if _, err := clients[0].Put(ctx, keyFor(k), fmt.Sprintf("v%d", k)); err != nil {
				log.Printf("prepopulate warning: %v", err)
				break
			}
		}
		cancel()
	}

	keys := *prepopulate
	if keys < 1 {
		keys = 1
	}

	var totalReqs, totalErrs, totalCancelled int64
	const maxSamples = 1_000_000
	var sampleCount int64
	samples := make([]int64, 0, maxSamples)
	var samplesMu sync.Mutex

	ctx, cancel := context.WithTimeout(context.Background(), *stepDur)
	defer cancel()

	startWall := time.Now()
	var wg sync.WaitGroup
	for vu := 0; vu < *vus; vu++ {
		wg.Add(1)
		go func(vu int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(vu)*1_000003 + 0xDEADBEEF))
			cli := clients[vu%len(clients)]
			for ctx.Err() == nil {
				k := keyFor(rng.Intn(keys))
				t0 := time.Now()
				_, err := cli.Get(ctx, k)
				if err != nil {
					if ctx.Err() != nil {
						atomic.AddInt64(&totalCancelled, 1)
						return
					}
					atomic.AddInt64(&totalErrs, 1)
					continue
				}
				dt := time.Since(t0).Nanoseconds()
				atomic.AddInt64(&totalReqs, 1)
				if atomic.AddInt64(&sampleCount, 1) <= maxSamples {
					samplesMu.Lock()
					samples = append(samples, dt)
					samplesMu.Unlock()
				}
			}
		}(vu)
	}
	wg.Wait()
	elapsedSec := time.Since(startWall).Seconds()

	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	var avg, mn, p50, p99, mx float64
	if n := len(samples); n > 0 {
		var sum int64
		for _, x := range samples {
			sum += x
		}
		avg = float64(sum) / float64(n) / 1e6
		mn = float64(samples[0]) / 1e6
		p50 = float64(samples[idx(n, 0.50)]) / 1e6
		p99 = float64(samples[idx(n, 0.99)]) / 1e6
		mx = float64(samples[n-1]) / 1e6
	}
	tps := float64(totalReqs) / elapsedSec
	if elapsedSec <= 0 {
		tps = 0
	}

	fmt.Printf("%d,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%d\n",
		*vus, totalReqs, tps, avg, mn, p50, p99, mx, totalCancelled)
	if totalErrs > 0 {
		fmt.Printf("errors: %d\n", totalErrs)
	}
}

func idx(n int, q float64) int {
	i := int(float64(n) * q)
	if i >= n {
		i = n - 1
	}
	if i < 0 {
		i = 0
	}
	return i
}
