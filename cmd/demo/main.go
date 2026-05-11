package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/zhuangy47/heraclius/internal/network"
	"github.com/zhuangy47/heraclius/pkg/client"
)

func main() {
	coordAddrs := flag.String("coordinators", "127.0.0.1:9001",
		"comma-separated coordinator leader addresses")
	timeout := flag.Duration("timeout", 30*time.Second, "per-request timeout")
	waitReady := flag.Duration("wait-ready", 90*time.Second,
		"poll a probe PUT until it succeeds, up to this duration")
	flag.Parse()

	addrs := strings.Split(*coordAddrs, ",")
	cl, cleanup := connect(addrs, *timeout)
	defer cleanup()

	ctx := context.Background()

	if *waitReady > 0 {
		if err := waitUntilReady(ctx, cl, *waitReady); err != nil {
			log.Fatalf("cluster never became ready: %v", err)
		}
	}

	entries := buildEntries()

	fmt.Printf("Heraclius demo: %d values via %s\n\n", len(entries), strings.Join(addrs, ","))

	fmt.Println("--- PUT phase ---")
	for _, e := range entries {
		start := time.Now()
		if err := cl.Put(ctx, []byte(e.key), e.value); err != nil {
			log.Fatalf("PUT %q: %v", e.key, err)
		}
		fmt.Printf("  PUT %-24s %s  (%-8s, %s)\n",
			e.key, summarize(e.value), humanBytes(len(e.value)), time.Since(start).Round(time.Millisecond))
	}

	fmt.Println("\n--- GET phase ---")
	var failures int
	for _, e := range entries {
		start := time.Now()
		got, found, err := cl.Get(ctx, []byte(e.key))
		if err != nil {
			log.Fatalf("GET %q: %v", e.key, err)
		}
		ok := found && string(got) == string(e.value)
		mark := "OK"
		if !ok {
			mark = "FAIL"
			failures++
		}
		fmt.Printf("  GET %-24s %s  (%s, %s)\n",
			e.key, summarize(got), mark, time.Since(start).Round(time.Millisecond))
	}

	fmt.Println("\n--- Overwrite check ---")
	overwriteKey := []byte("demo-overwrite")
	if err := cl.Put(ctx, overwriteKey, []byte("first")); err != nil {
		log.Fatalf("PUT overwrite first: %v", err)
	}
	if err := cl.Put(ctx, overwriteKey, []byte("second")); err != nil {
		log.Fatalf("PUT overwrite second: %v", err)
	}
	got, _, err := cl.Get(ctx, overwriteKey)
	if err != nil {
		log.Fatalf("GET overwrite: %v", err)
	}
	if string(got) != "second" {
		log.Fatalf("overwrite check: expected %q, got %q", "second", got)
	}
	fmt.Printf("  overwrite resolved to %q\n", got)

	fmt.Println("\n--- Missing-key check ---")
	_, found, err := cl.Get(ctx, []byte("asldfjasdhfkasdjhfkalsjhdf"))
	if err != nil {
		log.Fatalf("GET missing: %v", err)
	}
	if found {
		log.Fatalf("missing-key check: expected found=false")
	}
	fmt.Println("  missing key returned found=false")

	fmt.Println()
	if failures > 0 {
		log.Fatalf("DEMO FAILED: %d/%d values mismatched", failures, len(entries))
	}
	fmt.Printf("Demo OK: %d values written and verified\n", len(entries))
}

type entry struct {
	key   string
	value []byte
}

// leader may have logged "started" before Noise handshakes finished
func waitUntilReady(ctx context.Context, cl *client.Client, total time.Duration) error {
	deadline := time.Now().Add(total)
	probeKey := []byte("__demo_probe__")
	probeVal := []byte("ready")

	attempt := 0
	for {
		attempt++
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := cl.Put(probeCtx, probeKey, probeVal)
		cancel()
		if err == nil {
			fmt.Printf("Probe succeeded on attempt %d.\n\n", attempt)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("after %d probes (%v): last error: %w", attempt, total, err)
		}
		fmt.Printf("Probe attempt %d failed (%v), retrying...\n", attempt, err)
		time.Sleep(2 * time.Second)
	}
}

func buildEntries() []entry {
	bigText := strings.Repeat("cs598fts ", 4096) // 40 kb ish
	binary := make([]byte, 16*1024)              // 16 kb
	for i := range binary {
		binary[i] = byte(i * 31)
	}
	allZeros := make([]byte, 1024)
	allOnes := make([]byte, 1024)
	for i := range allOnes {
		allOnes[i] = 0xFF
	}

	jsonDoc, _ := json.Marshal(map[string]any{
		"user":  "yanni",
		"roles": []string{"admin", "ops"},
		"meta":  map[string]int{"logins": 67, "score": 1738},
	})

	return []entry{
		{"demo-hw", []byte("hello world")},
		{"demo-empty-value", []byte("")},
		{"demo-single-byte", []byte{0x42}},
		{"demo-number", []byte("3.141592653589793")},
		{"demo-bool", []byte("true")},
		{"demo-unicode", []byte("héllo 世界 🌍 emoji")},
		{"demo-newlines", []byte("line1\nline2\r\nline3\tcol")},
		{"demo-quotes", []byte(`"quoted" and 'single' and \backslash`)},
		{"demo-json", jsonDoc},
		{"demo-binary-16k", binary},
		{"demo-zeros-1k", allZeros},
		{"demo-ones-1k", allOnes},
		{"demo-large-text-40k", []byte(bigText)},
		{"demo-ts-" + time.Now().UTC().Format("20060102T150405"), []byte("timestamped")},
	}
}

func summarize(v []byte) string {
	const max = 32
	if len(v) == 0 {
		return "<empty>"
	}
	if isPrintable(v) {
		s := string(v)
		if len(s) > max {
			return fmt.Sprintf("%q…", s[:max])
		}
		return fmt.Sprintf("%q", s)
	}
	sum := sha256.Sum256(v)
	return fmt.Sprintf("<binary sha256=%s>", hex.EncodeToString(sum[:4]))
}

func isPrintable(b []byte) bool {
	if len(b) > 1024 {
		return false
	}
	for _, c := range b {
		if c < 0x20 && c != '\n' && c != '\r' && c != '\t' {
			return false
		}
	}
	return true
}

func humanBytes(n int) string {
	switch {
	case n >= 1024:
		return fmt.Sprintf("%.1fKB", float64(n)/1024)
	default:
		return fmt.Sprintf("%dB", n)
	}
}

func connect(coordAddrs []string, timeout time.Duration) (*client.Client, func()) {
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
	cl.SetTimeout(timeout)

	if err := cl.Connect(); err != nil {
		log.Fatalf("connect to coordinators %v: %v", coordAddrs, err)
	}
	time.Sleep(500 * time.Millisecond)

	return cl, func() { cl.Close() }
}
