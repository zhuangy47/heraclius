// frame: [4B BE len | Noise(ChaChaPoly){ [1B type | payload] }]
package network

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/flynn/noise"
	"github.com/zhuangy47/heraclius/internal/fault"
)

type MessageType uint8

const (
	MsgBFTConsensus     MessageType = 1
	MsgBFTTransaction   MessageType = 2
	MsgClientRequest    MessageType = 3
	MsgClientResponse   MessageType = 4
	MsgCompactDecision  MessageType = 5
	MsgBFTConsensusR3   MessageType = 6 // r3 BFT pool, separate from r1
	MsgBFTTransactionR3 MessageType = 7
	MsgClearStore       MessageType = 8 // benchmark-only
)

type Message struct {
	Type    MessageType
	Payload []byte
}

// String is used by the fault injector for "msg_type" rule matching
func (t MessageType) String() string {
	switch t {
	case MsgBFTConsensus:
		return "BFTConsensus"
	case MsgBFTTransaction:
		return "BFTTransaction"
	case MsgClientRequest:
		return "ClientRequest"
	case MsgClientResponse:
		return "ClientResponse"
	case MsgCompactDecision:
		return "CompactDecision"
	case MsgBFTConsensusR3:
		return "BFTConsensusR3"
	case MsgBFTTransactionR3:
		return "BFTTransactionR3"
	case MsgClearStore:
		return "ClearStore"
	}
	return fmt.Sprintf("Unknown(%d)", t)
}

type Transport struct {
	staticKey noise.DHKey
	listener  net.Listener
	handler   func(peerKey []byte, msg Message)

	Injector *fault.Injector

	mu          sync.RWMutex
	conns       map[string][]*noiseConn // addr to pool of noise pipes
	connsByPeer map[string][]*noiseConn // string(peerKey) -> pool
	rr          map[string]*atomic.Uint64

	// nextSeq generates unique map keys for incoming connections,
	// peer opens multiple inbound conns from different ephemeral ports
	nextSeq atomic.Uint64

	// worker pool so a slow handler on one pipe doesn't block subsequent data
	workCh chan workItem
}

type workItem struct {
	peerKey []byte
	msg     Message
}

const numTransportWorkers = 256
const transportWorkQueueDepth = 16384

type noiseConn struct {
	conn    net.Conn
	send    *noise.CipherState
	recv    *noise.CipherState
	peerKey []byte
	addr    string
	mu      sync.Mutex // serializes writes
	scratch []byte     // reusable frame buffer, held under mu
}

func NewTransport(staticKey noise.DHKey, handler func(peerKey []byte, msg Message)) *Transport {
	t := &Transport{
		staticKey:   staticKey,
		handler:     handler,
		conns:       make(map[string][]*noiseConn),
		connsByPeer: make(map[string][]*noiseConn),
		rr:          make(map[string]*atomic.Uint64),
		workCh:      make(chan workItem, transportWorkQueueDepth),
	}
	for i := 0; i < numTransportWorkers; i++ {
		go t.worker()
	}
	return t
}

func (t *Transport) worker() {
	for w := range t.workCh {
		t.handler(w.peerKey, w.msg)
	}
}

func GenerateStaticKey() (noise.DHKey, error) {
	return noise.DH25519.GenerateKeypair(rand.Reader)
}

func cipherSuite() noise.CipherSuite {
	return noise.NewCipherSuite(noise.DH25519, noise.CipherChaChaPoly, noise.HashSHA256)
}

func (t *Transport) Listen(address string) error {
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", address, err)
	}
	t.listener = ln

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			go t.handleIncoming(conn)
		}
	}()

	return nil
}

func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.listener != nil {
		t.listener.Close()
	}
	for _, pool := range t.conns {
		for _, nc := range pool {
			nc.conn.Close()
		}
	}
	t.conns = make(map[string][]*noiseConn)
	t.connsByPeer = make(map[string][]*noiseConn)
	t.rr = make(map[string]*atomic.Uint64)
	return nil
}

func (t *Transport) handleIncoming(conn net.Conn) {
	cs := cipherSuite()
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite:   cs,
		Pattern:       noise.HandshakeXX,
		Initiator:     false,
		StaticKeypair: t.staticKey,
	})
	if err != nil {
		conn.Close()
		return
	}

	nc, err := t.performHandshake(conn, hs, false)
	if err != nil {
		conn.Close()
		return
	}

	// unique slot key so parallel inbound conns from the same peer coexist
	key := "in:" + conn.RemoteAddr().String() + "#" + strconv.FormatUint(t.nextSeq.Add(1), 10)
	nc.addr = key
	t.mu.Lock()
	t.conns[key] = []*noiseConn{nc}
	pk := string(nc.peerKey)
	t.connsByPeer[pk] = append(t.connsByPeer[pk], nc)
	t.mu.Unlock()

	t.readLoop(nc)
}

func (t *Transport) Connect(address string) error {
	t.mu.RLock()
	pool, ok := t.conns[address]
	t.mu.RUnlock()
	if ok && len(pool) > 0 {
		return nil
	}
	return t.dialOne(address)
}

// ConnectN ensures at least n parallel pipes to address so Send can round-robin
func (t *Transport) ConnectN(address string, n int) error {
	if n < 1 {
		n = 1
	}
	t.mu.RLock()
	have := len(t.conns[address])
	t.mu.RUnlock()
	for i := have; i < n; i++ {
		if err := t.dialOne(address); err != nil {
			return err
		}
	}
	return nil
}

func (t *Transport) dialOne(address string) error {
	conn, err := net.Dial("tcp", address)
	if err != nil {
		return fmt.Errorf("dial %s: %w", address, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		// nagle would hold small consensus msgs ~40ms
		_ = tc.SetNoDelay(true)
	}

	cs := cipherSuite()
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite:   cs,
		Pattern:       noise.HandshakeXX,
		Initiator:     true,
		StaticKeypair: t.staticKey,
	})
	if err != nil {
		conn.Close()
		return fmt.Errorf("handshake state: %w", err)
	}

	nc, err := t.performHandshake(conn, hs, true)
	if err != nil {
		conn.Close()
		return fmt.Errorf("handshake with %s: %w", address, err)
	}

	nc.addr = address
	t.mu.Lock()
	t.conns[address] = append(t.conns[address], nc)
	pk := string(nc.peerKey)
	t.connsByPeer[pk] = append(t.connsByPeer[pk], nc)
	if _, ok := t.rr[address]; !ok {
		t.rr[address] = &atomic.Uint64{}
	}
	t.mu.Unlock()

	go t.readLoop(nc)
	return nil
}

// performHandshake runs Noise XX (e; e,ee,s,es; s,se)
func (t *Transport) performHandshake(conn net.Conn, hs *noise.HandshakeState, initiator bool) (*noiseConn, error) {
	var cs0, cs1 *noise.CipherState

	if initiator {
		msg, _, _, err := hs.WriteMessage(nil, nil)
		if err != nil {
			return nil, fmt.Errorf("write msg 1: %w", err)
		}
		if err := writeFrame(conn, msg); err != nil {
			return nil, fmt.Errorf("send msg 1: %w", err)
		}

		msg2, err := readFrame(conn)
		if err != nil {
			return nil, fmt.Errorf("read msg 2: %w", err)
		}
		if _, _, _, err = hs.ReadMessage(nil, msg2); err != nil {
			return nil, fmt.Errorf("process msg 2: %w", err)
		}

		var msg3 []byte
		msg3, cs0, cs1, err = hs.WriteMessage(nil, nil)
		if err != nil {
			return nil, fmt.Errorf("write msg 3: %w", err)
		}
		if err := writeFrame(conn, msg3); err != nil {
			return nil, fmt.Errorf("send msg 3: %w", err)
		}

	} else {
		msg1, err := readFrame(conn)
		if err != nil {
			return nil, fmt.Errorf("read msg 1: %w", err)
		}
		if _, _, _, err = hs.ReadMessage(nil, msg1); err != nil {
			return nil, fmt.Errorf("process msg 1: %w", err)
		}

		msg2, _, _, err := hs.WriteMessage(nil, nil)
		if err != nil {
			return nil, fmt.Errorf("write msg 2: %w", err)
		}
		if err := writeFrame(conn, msg2); err != nil {
			return nil, fmt.Errorf("send msg 2: %w", err)
		}

		msg3, err := readFrame(conn)
		if err != nil {
			return nil, fmt.Errorf("read msg 3: %w", err)
		}
		if _, cs0, cs1, err = hs.ReadMessage(nil, msg3); err != nil {
			return nil, fmt.Errorf("process msg 3: %w", err)
		}
	}

	// cs0: initiator->responder; cs1: responder->initiator
	var send, recv *noise.CipherState
	if initiator {
		send, recv = cs0, cs1
	} else {
		send, recv = cs1, cs0
	}

	peerKey := make([]byte, len(hs.PeerStatic()))
	copy(peerKey, hs.PeerStatic())

	return &noiseConn{
		conn:    conn,
		send:    send,
		recv:    recv,
		peerKey: peerKey,
	}, nil
}

// Send round-robins over the connection pool; lazily reconnects once on miss
func (t *Transport) Send(address string, msg Message) error {
	t.mu.RLock()
	pool := t.conns[address]
	rr := t.rr[address]
	t.mu.RUnlock()
	if len(pool) == 0 {
		if err := t.Connect(address); err != nil {
			return fmt.Errorf("no connection to %s", address)
		}
		t.mu.RLock()
		pool = t.conns[address]
		rr = t.rr[address]
		t.mu.RUnlock()
		if len(pool) == 0 {
			return fmt.Errorf("no connection to %s", address)
		}
	}

	var nc *noiseConn
	if len(pool) == 1 {
		nc = pool[0]
	} else {
		idx := rr.Add(1) - 1
		nc = pool[idx%uint64(len(pool))]
	}
	return t.sendWithFaults(nc, address, msg)
}

// sendWithFaults applies drop/delay/corrupt/duplicate. Silent on drop
func (t *Transport) sendWithFaults(nc *noiseConn, target string, msg Message) error {
	inj := t.Injector
	if inj == nil {
		return nc.sendMessage(msg)
	}

	msgTypeName := msg.Type.String()

	if inj.ShouldDropNetwork(target, msgTypeName) {
		return nil
	}

	if delay := inj.NetworkDelay(target, msgTypeName); delay > 0 {
		// defer to goroutine; delayed errors are swallowed (mimics a dropped packet)
		payload := inj.MaybeCorrupt(target, msgTypeName, msg.Payload)
		extra := inj.ShouldDuplicate(target, msgTypeName)
		go func() {
			time.Sleep(delay)
			delivered := Message{Type: msg.Type, Payload: payload}
			_ = nc.sendMessage(delivered)
			for k := 0; k < extra; k++ {
				_ = nc.sendMessage(delivered)
			}
		}()
		return nil
	}

	delivered := Message{Type: msg.Type, Payload: inj.MaybeCorrupt(target, msgTypeName, msg.Payload)}
	if err := nc.sendMessage(delivered); err != nil {
		return err
	}
	for k, n := 0, inj.ShouldDuplicate(target, msgTypeName); k < n; k++ {
		_ = nc.sendMessage(delivered)
	}
	return nil
}

// sendMessage emits len+ciphertext in one Write so the kernel sees one frame per syscall
func (nc *noiseConn) sendMessage(msg Message) error {
	const hdr = 4
	plainLen := 1 + len(msg.Payload)

	plain := make([]byte, plainLen)
	plain[0] = byte(msg.Type)
	copy(plain[1:], msg.Payload)

	nc.mu.Lock()
	defer nc.mu.Unlock()

	need := hdr + plainLen + 32 // 32 = ChaChaPoly tag, generous
	if cap(nc.scratch) < need {
		nc.scratch = make([]byte, hdr, need*2)
	} else {
		nc.scratch = nc.scratch[:hdr]
	}
	frame, err := nc.send.Encrypt(nc.scratch, nil, plain)
	if err != nil {
		return fmt.Errorf("encrypt: %w", err)
	}
	binary.BigEndian.PutUint32(frame[:hdr], uint32(len(frame)-hdr))
	if _, err := nc.conn.Write(frame); err != nil {
		return err
	}
	nc.scratch = frame[:0]
	return nil
}

func (t *Transport) readLoop(nc *noiseConn) {
	defer func() {
		nc.conn.Close()
		t.mu.Lock()
		for addr, pool := range t.conns {
			for i, c := range pool {
				if c == nc {
					pool = append(pool[:i], pool[i+1:]...)
					if len(pool) == 0 {
						delete(t.conns, addr)
						delete(t.rr, addr)
					} else {
						t.conns[addr] = pool
					}
					break
				}
			}
		}
		pk := string(nc.peerKey)
		if pool, ok := t.connsByPeer[pk]; ok {
			for i, c := range pool {
				if c == nc {
					pool = append(pool[:i], pool[i+1:]...)
					if len(pool) == 0 {
						delete(t.connsByPeer, pk)
					} else {
						t.connsByPeer[pk] = pool
					}
					break
				}
			}
		}
		t.mu.Unlock()
	}()

	for {
		frame, err := readFrame(nc.conn)
		if err != nil {
			return
		}

		plain, err := nc.recv.Decrypt(nil, nil, frame)
		if err != nil {
			return
		}

		if len(plain) < 1 {
			return
		}

		// copy: Noise reuses its decode buffer across frames; dispatching
		// without copying would race with the next readFrame
		payload := make([]byte, len(plain)-1)
		copy(payload, plain[1:])
		msg := Message{
			Type:    MessageType(plain[0]),
			Payload: payload,
		}

		if t.handler != nil {
			t.workCh <- workItem{peerKey: nc.peerKey, msg: msg}
		}
	}
}

func writeFrame(w io.Writer, data []byte) error {
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, uint32(len(data)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header)
	if length > 16*1024*1024 {
		return nil, fmt.Errorf("frame too large: %d bytes", length)
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	return data, nil
}

func (t *Transport) GetPeerKey(address string) ([]byte, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	pool, ok := t.conns[address]
	if !ok || len(pool) == 0 {
		return nil, false
	}
	return pool[0].peerKey, true
}

func (t *Transport) SendToPeerKey(peerKey []byte, msg Message) error {
	t.mu.RLock()
	pool := t.connsByPeer[string(peerKey)]
	if len(pool) == 0 {
		t.mu.RUnlock()
		return fmt.Errorf("no connection for peer key %x", peerKey)
	}
	idx := int(t.nextSeq.Add(1)-1) % len(pool)
	nc := pool[idx]
	t.mu.RUnlock()
	return t.sendWithFaults(nc, nc.addr, msg)
}
