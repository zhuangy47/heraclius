package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhuangy47/heraclius/internal/decision"
	"github.com/zhuangy47/heraclius/internal/network"
)

const DefaultTimeout = 30 * time.Second

type Client struct {
	transport        *network.Transport
	coordinatorAddrs []string
	timeout          time.Duration

	pending sync.Map // requestID -> chan *decision.Response

	rrCounter atomic.Uint64

	// idPrefix + monotonic counter avoids crypto/rand on the hot path
	idCounter atomic.Uint64
	idPrefix  string
}

func New(transport *network.Transport, coordinatorAddrs []string) *Client {
	var rb [8]byte
	_, _ = rand.Read(rb[:])
	return &Client{
		transport:        transport,
		coordinatorAddrs: coordinatorAddrs,
		timeout:          DefaultTimeout,
		idPrefix:         hex.EncodeToString(rb[:]) + "-",
	}
}

func (c *Client) nextRequestID() string {
	return c.idPrefix + strconv.FormatUint(c.idCounter.Add(1), 36)
}

func (c *Client) SetTimeout(d time.Duration) {
	c.timeout = d
}

func (c *Client) Connect() error {
	return c.ConnectN(1)
}

// ConnectN opens connsPerCoord parallel Noise pipes per coordinator
func (c *Client) ConnectN(connsPerCoord int) error {
	if connsPerCoord < 1 {
		connsPerCoord = 1
	}
	for _, addr := range c.coordinatorAddrs {
		if err := c.transport.ConnectN(addr, connsPerCoord); err != nil {
			return fmt.Errorf("connect to coordinator %s: %w", addr, err)
		}
	}
	return nil
}

func (c *Client) CoordinatorAddrs() []string {
	return c.coordinatorAddrs
}

// Get round-robins across configured coordinators
func (c *Client) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	return c.GetFrom(ctx, "", key)
}

// GetFrom pins the GET to coord; "" round-robins
func (c *Client) GetFrom(ctx context.Context, coord string, key []byte) ([]byte, bool, error) {
	val, found, _, err := c.GetFromTimed(ctx, coord, key)
	return val, found, err
}

// GetFromTimed also returns wire RTT (post-Encrypt/Write to response delivery)
func (c *Client) GetFromTimed(ctx context.Context, coord string, key []byte) ([]byte, bool, time.Duration, error) {
	req := &decision.Request{
		ID:  c.nextRequestID(),
		Op:  decision.OpGet,
		Key: key,
	}

	var lat time.Duration
	resp, err := c.submit(ctx, req, coord, &lat)
	if err != nil {
		return nil, false, lat, err
	}
	if resp.Err != "" {
		return nil, false, lat, fmt.Errorf("server error: %s", resp.Err)
	}
	return resp.Value, resp.Found, lat, nil
}

func (c *Client) Put(ctx context.Context, key, value []byte) error {
	return c.PutTo(ctx, "", key, value)
}

// PutTo pins the PUT to coord; "" round-robins
func (c *Client) PutTo(ctx context.Context, coord string, key, value []byte) error {
	req := &decision.Request{
		ID:    c.nextRequestID(),
		Op:    decision.OpPut,
		Key:   key,
		Value: value,
	}

	resp, err := c.submit(ctx, req, coord, nil)
	if err != nil {
		return err
	}
	if resp.Err != "" {
		return fmt.Errorf("server error: %s", resp.Err)
	}
	return nil
}

// Clear fans MsgClearStore to all coordinators (bypasses BFT; bench-only)
func (c *Client) Clear(ctx context.Context) error {
	msg := network.Message{Type: network.MsgClearStore}
	var last error
	for _, addr := range c.coordinatorAddrs {
		if err := c.transport.Send(addr, msg); err != nil {
			last = err
		}
	}
	if last != nil {
		return last
	}
	select {
	case <-time.After(500 * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (c *Client) submit(ctx context.Context, req *decision.Request, addr string, wireLat *time.Duration) (*decision.Response, error) {
	if addr == "" {
		if len(c.coordinatorAddrs) == 0 {
			return nil, fmt.Errorf("no coordinator addresses configured")
		}
		idx := c.rrCounter.Add(1) - 1
		addr = c.coordinatorAddrs[idx%uint64(len(c.coordinatorAddrs))]
	}

	data, err := req.Serialize()
	if err != nil {
		return nil, fmt.Errorf("serialize request: %w", err)
	}

	ch := make(chan *decision.Response, 1)
	c.pending.Store(req.ID, ch)
	defer c.pending.Delete(req.ID)

	if err := c.transport.Send(addr, network.Message{
		Type:    network.MsgClientRequest,
		Payload: data,
	}); err != nil {
		return nil, fmt.Errorf("send to coordinator %s: %w", addr, err)
	}
	txTime := time.Now()

	finish := func(resp *decision.Response) *decision.Response {
		if wireLat != nil {
			*wireLat = time.Since(txTime)
		}
		return resp
	}

	_, hasDeadline := ctx.Deadline()
	if !hasDeadline && c.timeout > 0 {
		timer := time.NewTimer(c.timeout)
		defer timer.Stop()
		select {
		case resp := <-ch:
			return finish(resp), nil
		case <-timer.C:
			return nil, fmt.Errorf("request %s: timeout", req.ID)
		case <-ctx.Done():
			return nil, fmt.Errorf("request %s: %w", req.ID, ctx.Err())
		}
	}

	select {
	case resp := <-ch:
		return finish(resp), nil
	case <-ctx.Done():
		return nil, fmt.Errorf("request %s: %w", req.ID, ctx.Err())
	}
}

// HandleResponse routes a coordinator response to the pending channel
func (c *Client) HandleResponse(payload []byte) {
	resp, err := decision.DeserializeResponse(payload)
	if err != nil {
		return
	}
	v, ok := c.pending.Load(resp.RequestID)
	if !ok {
		return
	}
	select {
	case v.(chan *decision.Response) <- resp:
	default:
	}
}

func (c *Client) Close() error {
	return c.transport.Close()
}
