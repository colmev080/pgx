package pgxpool

import (
	"context"
	"sync"
	"sync/atomic"
)

type Conn struct{}

type conn struct{}

type Pool struct {
	maxConns      int32
	conns         []*conn
	inFlightConns int32
	mu            sync.Mutex
	cond          *sync.Cond
}

func NewPool(maxConns int32) *Pool {
	p := &Pool{
		maxConns: maxConns,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *Pool) createNewConn(ctx context.Context) (*Conn, error) {
	return &Conn{}, nil
}

func (p *Pool) waitForConn(ctx context.Context) (*Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		if len(p.conns)+int(atomic.LoadInt32(&p.inFlightConns)) < int(p.maxConns) {
			atomic.AddInt32(&p.inFlightConns, 1)
			p.mu.Unlock()
			conn, err := p.createNewConn(ctx)
			p.mu.Lock()
			atomic.AddInt32(&p.inFlightConns, -1)
			p.cond.Broadcast()
			if err != nil {
				return nil, err
			}
			return conn, nil
		}
		
		done := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				p.cond.Broadcast()
			case <-done:
			}
		}()

		p.cond.Wait()
		close(done)
		
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
}

func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	p.mu.Lock()

	// Check if we can create a new connection
	if len(p.conns)+int(atomic.LoadInt32(&p.inFlightConns)) < int(p.maxConns) {
		atomic.AddInt32(&p.inFlightConns, 1)
		p.mu.Unlock()

		conn, err := p.createNewConn(ctx)

		p.mu.Lock()
		atomic.AddInt32(&p.inFlightConns, -1)
		if p.cond != nil {
			p.cond.Broadcast()
		}
		p.mu.Unlock()

		if err != nil {
			return nil, err
		}
		return conn, nil
	}

	p.mu.Unlock()

	// Wait for existing connection or retry logic...
	return p.waitForConn(ctx)
}
