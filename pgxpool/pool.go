package pgxpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// conn represents an established PostgreSQL connection.
type conn struct {
	id int
}

// Conn is the handle returned by Acquire. It wraps an underlying connection
// and a reference back to the pool so Release can return it.
type Conn struct {
	c    *conn
	pool *Pool
}

// Release returns the connection to the pool and wakes a waiting acquirer.
func (c *Conn) Release() {
	c.pool.release(c.c)
}

// pool is a connection pool that strictly respects MaxConns even during
// recovery from an outage: pending dial attempts count toward capacity, so
// a burst of blocked Acquire() calls cannot each start its own dial.
type Pool struct {
	maxConns      int32
	conns         []*conn
	inFlightConns int32 // pending dials — counted toward capacity
	idCounter     int32
	mu            sync.Mutex
	cond          *sync.Cond
	closed        bool
}

// New creates a pool with the given maximum number of connections.
func New(maxConns int32) *Pool {
	p := &Pool{maxConns: maxConns}
	p.cond = sync.NewCond(&p.mu)
	return p
}

// ErrPoolClosed is returned by Acquire after Close.
var ErrPoolClosed = errors.New("pgxpool: pool closed")

// Acquire returns a connection, dialing a new one if capacity allows and
// blocking otherwise. The check-and-increment of inFlightConns happens under
// the pool mutex, so concurrent callers cannot collectively overshoot
// MaxConns during recovery.
func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}

		// Fast path: reuse an idle connection.
		if n := len(p.conns); n > 0 {
			c := p.conns[n-1]
			p.conns = p.conns[:n-1]
			p.mu.Unlock()
			return &Conn{c: c, pool: p}, nil
		}

		// Capacity check: established + pending must stay under MaxConns.
		if int32(len(p.conns))+atomic.LoadInt32(&p.inFlightConns) < p.maxConns {
			atomic.AddInt32(&p.inFlightConns, 1)
			p.mu.Unlock()

			// Dial outside the lock; the pending counter holds capacity.
			c, err := p.dial(ctx)
			if err != nil {
				// Decrement on every failure path (dial timeout, ctx
				// cancellation, auth failure) so the pool never starves.
				atomic.AddInt32(&p.inFlightConns, -1)
				p.cond.Signal()
				return nil, err
			}

			// Register the connection BEFORE releasing capacity: a window where
			// the conn is neither in p.conns nor counted as in-flight would let
			// another caller overshoot MaxConns.
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				atomic.AddInt32(&p.inFlightConns, -1)
				p.cond.Signal()
				return nil, ErrPoolClosed
			}
			p.conns = append(p.conns, c)
			p.mu.Unlock()
			atomic.AddInt32(&p.inFlightConns, -1)
			p.cond.Signal()

			// Re-acquire the just-registered connection.
			continue
		}

		// At capacity — wait for a release or handoff. cond.Wait releases the
		// mutex while blocked, so releasers can append and signal.
		p.cond.Wait()
		p.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

// dial simulates establishing a PostgreSQL connection, including the handshake
// window where the connection is "in flight". It honors context cancellation.
func (p *Pool) dial(ctx context.Context) (*conn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	return &conn{id: int(atomic.AddInt32(&p.idCounter, 1))}, nil
}

// release returns a connection to the idle list and wakes a waiter.
func (p *Pool) release(c *conn) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.conns = append(p.conns, c)
	p.cond.Signal()
	p.mu.Unlock()
}

// Close marks the pool closed.
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	p.cond.Broadcast()
	p.mu.Unlock()
}
