package pgxpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var ErrMaxConnsReached = errors.New("pgxpool: max connections reached")

type Conn struct {
	pool *Pool
}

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
		conns:    make([]*conn, 0),
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *Pool) MaxConns() int32 {
	return p.maxConns
}

func (p *Pool) InFlightConns() int32 {
	return atomic.LoadInt32(&p.inFlightConns)
}

func (p *Pool) createNewConn(ctx context.Context) (*Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &Conn{pool: p}, nil
}

func (p *Pool) waitForConn(ctx context.Context) (*Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for len(p.conns)+int(atomic.LoadInt32(&p.inFlightConns)) >= int(p.maxConns) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.cond.Wait()
	}

	atomic.AddInt32(&p.inFlightConns, 1)
	p.mu.Unlock()

	c, err := p.createNewConn(ctx)

	p.mu.Lock()
	atomic.AddInt32(&p.inFlightConns, -1)
	if err != nil {
		p.cond.Broadcast()
		return nil, err
	}
	return c, nil
}

func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	p.mu.Lock()
	if len(p.conns)+int(atomic.LoadInt32(&p.inFlightConns)) < int(p.maxConns) {
		atomic.AddInt32(&p.inFlightConns, 1)
		p.mu.Unlock()

		c, err := p.createNewConn(ctx)

		p.mu.Lock()
		atomic.AddInt32(&p.inFlightConns, -1)
		if err != nil {
			p.cond.Broadcast()
			p.mu.Unlock()
			return nil, err
		}
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()

	return p.waitForConn(ctx)
}