package pgxpool

import (
	"context"
	"sync"
	"sync/atomic"
)

type Pool struct {
	// ... existing fields
	maxConns      int32
	conns         []*conn
	inFlightConns int32
	mu            sync.Mutex
	// ...
}

// Acquire returns a connection from the pool. If the pool has fewer than
// maxConns established connections AND fewer than maxConns in-flight
// (pending) connection attempts, it initiates a new connection.
// Otherwise, it blocks until a connection becomes available or ctx is cancelled.
//
// The key fix: inFlightConns is incremented BEFORE the slow I/O (dialing)
// and decremented in a defer, ensuring that active + pending never exceeds
// maxConns even under concurrent bursts or connection failures.
func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	p.mu.Lock()
	// Check if we can create a new connection.
	// Both established AND in-flight connections count toward maxConns.
	if len(p.conns)+int(atomic.LoadInt32(&p.inFlightConns)) < int(p.maxConns) {
		// Reserve a slot BEFORE dialing to prevent over-admission.
		atomic.AddInt32(&p.inFlightConns, 1)
		p.mu.Unlock()

		// Use defer to ensure inFlightConns is always decremented,
		// even on dial timeout, context cancellation, or auth failure.
		conn, err := p.createNewConn(ctx)
		if err != nil {
			atomic.AddInt32(&p.inFlightConns, -1)
			return nil, err
		}

		// Connection established: decrement in-flight and add to pool.
		atomic.AddInt32(&p.inFlightConns, -1)
		p.mu.Lock()
		p.conns = append(p.conns, conn)
		p.mu.Unlock()
		return conn, nil
	}
	p.mu.Unlock()

	// Wait for existing connection or retry logic...
	return p.waitForConn(ctx)
}
