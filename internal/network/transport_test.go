package network

import (
	"sync"
	"testing"
	"time"
)

func TestTransport_ConnectAndSend(t *testing.T) {
	keyA, err := GenerateStaticKey()
	if err != nil {
		t.Fatalf("generate key A: %v", err)
	}
	keyB, err := GenerateStaticKey()
	if err != nil {
		t.Fatalf("generate key B: %v", err)
	}

	var mu sync.Mutex
	var received []Message

	handlerB := func(peerKey []byte, msg Message) {
		mu.Lock()
		received = append(received, msg)
		mu.Unlock()
	}

	transportA := NewTransport(keyA, nil)
	transportB := NewTransport(keyB, handlerB)

	if err := transportA.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("listen A: %v", err)
	}
	defer transportA.Close()

	addrA := transportA.listener.Addr().String()

	if err := transportB.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("listen B: %v", err)
	}
	defer transportB.Close()

	addrB := transportB.listener.Addr().String()
	_ = addrA

	if err := transportA.Connect(addrB); err != nil {
		t.Fatalf("connect A->B: %v", err)
	}

	err = transportA.Send(addrB, Message{
		Type:    MsgClientRequest,
		Payload: []byte("hello from A"),
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 message, got %d", len(received))
	}
	if received[0].Type != MsgClientRequest {
		t.Errorf("expected type %d, got %d", MsgClientRequest, received[0].Type)
	}
	if string(received[0].Payload) != "hello from A" {
		t.Errorf("expected payload 'hello from A', got %q", received[0].Payload)
	}
}

func TestTransport_MutualAuthentication(t *testing.T) {
	keyA, _ := GenerateStaticKey()
	keyB, _ := GenerateStaticKey()

	var peerKeyAtB []byte
	var mu sync.Mutex

	handlerB := func(peerKey []byte, msg Message) {
		mu.Lock()
		peerKeyAtB = peerKey
		mu.Unlock()
	}

	transportA := NewTransport(keyA, nil)
	transportB := NewTransport(keyB, handlerB)

	if err := transportA.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("listen A: %v", err)
	}
	defer transportA.Close()

	if err := transportB.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("listen B: %v", err)
	}
	defer transportB.Close()

	addrB := transportB.listener.Addr().String()

	if err := transportA.Connect(addrB); err != nil {
		t.Fatalf("connect: %v", err)
	}

	_ = transportA.Send(addrB, Message{Type: MsgClientRequest, Payload: []byte("test")})
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(peerKeyAtB) == 0 {
		t.Fatal("B should have captured A's peer key")
	}

	if len(peerKeyAtB) != len(keyA.Public) {
		t.Fatalf("peer key length mismatch: got %d, want %d", len(peerKeyAtB), len(keyA.Public))
	}
	for i := range peerKeyAtB {
		if peerKeyAtB[i] != keyA.Public[i] {
			t.Fatal("peer key does not match A's static key")
		}
	}
}

func TestTransport_MultipleMessages(t *testing.T) {
	keyA, _ := GenerateStaticKey()
	keyB, _ := GenerateStaticKey()

	var mu sync.Mutex
	var received []Message

	handlerB := func(peerKey []byte, msg Message) {
		mu.Lock()
		received = append(received, msg)
		mu.Unlock()
	}

	transportA := NewTransport(keyA, nil)
	transportB := NewTransport(keyB, handlerB)

	transportA.Listen("127.0.0.1:0")
	defer transportA.Close()
	transportB.Listen("127.0.0.1:0")
	defer transportB.Close()

	addrB := transportB.listener.Addr().String()
	transportA.Connect(addrB)

	n := 10
	for i := 0; i < n; i++ {
		transportA.Send(addrB, Message{
			Type:    MsgBFTConsensus,
			Payload: []byte{byte(i)},
		})
	}

	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(received) != n {
		t.Fatalf("expected %d messages, got %d", n, len(received))
	}
}
