package client

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/flynn/noise"
	"github.com/zhuangy47/heraclius/internal/decision"
	"github.com/zhuangy47/heraclius/internal/network"
)

func TestHandleResponse_RoutesToPendingChannel(t *testing.T) {
	c := &Client{}

	ch := make(chan *decision.Response, 1)
	c.pending.Store("req-1", ch)

	resp := decision.Response{
		RequestID: "req-1",
		Value:     []byte("hello"),
		Found:     true,
	}
	data, _ := resp.Serialize()

	c.HandleResponse(data)

	select {
	case got := <-ch:
		if got.RequestID != "req-1" {
			t.Errorf("expected request ID 'req-1', got %q", got.RequestID)
		}
		if string(got.Value) != "hello" {
			t.Errorf("expected value 'hello', got %q", got.Value)
		}
		if !got.Found {
			t.Error("expected found=true")
		}
	default:
		t.Fatal("expected response on channel")
	}
}

func TestHandleResponse_IgnoresUnknownRequestID(t *testing.T) {
	c := &Client{}

	resp := decision.Response{RequestID: "unknown"}
	data, _ := resp.Serialize()

	c.HandleResponse(data)
}

func TestHandleResponse_IgnoresDuplicates(t *testing.T) {
	c := &Client{}

	ch := make(chan *decision.Response, 1)
	c.pending.Store("req-1", ch)

	resp := decision.Response{RequestID: "req-1", Found: true}
	data, _ := resp.Serialize()

	c.HandleResponse(data)
	c.HandleResponse(data) // duplicate

	select {
	case <-ch:
	default:
		t.Fatal("expected one response")
	}
	select {
	case <-ch:
		t.Fatal("should not have a second response")
	default:
	}
}

func TestSetTimeout(t *testing.T) {
	c := &Client{
		timeout: DefaultTimeout,
	}

	c.SetTimeout(5 * time.Second)
	if c.timeout != 5*time.Second {
		t.Errorf("expected 5s timeout, got %v", c.timeout)
	}
}

func TestSubmit_NoCoordinators(t *testing.T) {
	c := &Client{
		coordinatorAddrs: nil,
		timeout:          time.Second,
	}

	req := &decision.Request{ID: "r1", Op: decision.OpGet, Key: []byte("k")}
	_, err := c.submit(context.Background(), req, "", nil)
	if err == nil {
		t.Fatal("should error with no coordinator addresses")
	}
}

func TestSubmit_ContextCancellation(t *testing.T) {
	key, err := generateTestNoiseKey()
	if err != nil {
		t.Fatalf("generate noise key: %v", err)
	}
	transport := newTestTransport(key)
	defer transport.Close()

	c := &Client{
		transport:        transport,
		coordinatorAddrs: []string{"127.0.0.1:1"},
		timeout:          30 * time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req := &decision.Request{ID: "r1", Op: decision.OpGet, Key: []byte("k")}
	_, err = c.submit(ctx, req, "", nil)
	if err == nil {
		t.Fatal("should error")
	}
}

func TestRoundRobin(t *testing.T) {
	c := &Client{
		coordinatorAddrs: []string{"a:1", "b:2", "c:3"},
	}

	idx0 := c.rrCounter.Add(1) - 1
	idx1 := c.rrCounter.Add(1) - 1
	idx2 := c.rrCounter.Add(1) - 1

	addrs := c.coordinatorAddrs
	if addrs[idx0%3] != "a:1" {
		t.Errorf("first should be a:1, got %s", addrs[idx0%3])
	}
	if addrs[idx1%3] != "b:2" {
		t.Errorf("second should be b:2, got %s", addrs[idx1%3])
	}
	if addrs[idx2%3] != "c:3" {
		t.Errorf("third should be c:3, got %s", addrs[idx2%3])
	}
}

func generateTestNoiseKey() (noise.DHKey, error) {
	return noise.DH25519.GenerateKeypair(rand.Reader)
}

func newTestTransport(key noise.DHKey) *network.Transport {
	return network.NewTransport(key, nil)
}

func TestNew(t *testing.T) {
	addrs := []string{"addr1:9000", "addr2:9000"}
	c := New(nil, addrs)

	if c.timeout != DefaultTimeout {
		t.Errorf("expected default timeout %v, got %v", DefaultTimeout, c.timeout)
	}
	if len(c.coordinatorAddrs) != 2 {
		t.Errorf("expected 2 coordinator addrs, got %d", len(c.coordinatorAddrs))
	}
	if c.idPrefix == "" {
		t.Fatal("id prefix should be initialized")
	}
}
