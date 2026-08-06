package pgxpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countDialer creates connections with an incrementing ID and tracks how
// many concurrent dials are in progress.
type countDialer struct {
	mu           sync.Mutex
	maxConcurrent int32      // highest number of concurrent dials observed
	current       int32      // dials currently in progress
	id            int32
	// slow indicates dials should take some time (simulates network latency)
	slow  time.Duration
}

func (d *countDialer) dial(ctx context.Context) (*conn, error) {
	cur := atomic.AddInt32(&d.current, 1)
	defer atomic.AddInt32(&d.current, -1)

	// Track the maximum concurrent dials ever observed
	for {
		max := atomic.LoadInt32(&d.maxConcurrent)
		if cur <= max || atomic.CompareAndSwapInt32(&d.maxConcurrent, max, cur) {
			break
		}
	}

	if d.slow > 0 {
		select {
		case <-time.After(d.slow):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	id := atomic.AddInt32(&d.id, 1)
	return &conn{id: id}, nil
}

func (d *countDialer) maxConcurrentObserved() int32 {
	return atomic.LoadInt32(&d.maxConcurrent)
}

func TestAcquireRespectsMaxConns(t *testing.T) {
	ctx := context.Background()
	maxConns := int32(5)
	dialer := &countDialer{slow: 50 * time.Millisecond}

	pool := NewPool(maxConns, dialer.dial)
	defer pool.Close()

	var wg sync.WaitGroup
	numGoroutines := 30

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Errorf("Acquire failed: %v", err)
				return
			}
			// Hold the connection briefly
			time.Sleep(20 * time.Millisecond)
			conn.Release()
		}()
	}

	wg.Wait()

	maxObserved := dialer.maxConcurrentObserved()
	if maxObserved > maxConns {
		t.Errorf("max concurrent dials = %d, want <= %d (MaxConns violation!)", maxObserved, maxConns)
	} else {
		t.Logf("max concurrent dials = %d (within MaxConns=%d ✓)", maxObserved, maxConns)
	}

	// All connections should be idle after releases
	time.Sleep(100 * time.Millisecond)
	if l := pool.Len(); l != int(maxConns) {
		t.Logf("idle connections = %d (expected %d)", l, maxConns)
	}
}

func TestAcquireBlocksWhenAtCapacity(t *testing.T) {
	ctx := context.Background()
	maxConns := int32(3)
	dialer := &countDialer{slow: 100 * time.Millisecond}

	pool := NewPool(maxConns, dialer.dial)
	defer pool.Close()

	// Acquire all connections
	conns := make([]*Conn, 0, maxConns)
	for i := int32(0); i < maxConns; i++ {
		c, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire %d failed: %v", i, err)
		}
		conns = append(conns, c)
	}

	// Verify pool is saturated
	stat := pool.Stat()
	if stat.ActiveConns != maxConns {
		t.Errorf("ActiveConns = %d, want %d", stat.ActiveConns, maxConns)
	}

	// Try to acquire another - should block
	acquired := make(chan struct{})
	go func() {
		c, err := pool.Acquire(ctx)
		if err != nil {
			t.Logf("blocked Acquire returned: %v", err)
		} else {
			c.Release()
		}
		close(acquired)
	}()

	// Should NOT acquire immediately
	select {
	case <-acquired:
		t.Error("Acquire should have blocked but returned immediately")
	case <-time.After(200 * time.Millisecond):
		t.Log("Acquire correctly blocked at capacity ✓")
	}

	// Release one connection - should unblock the waiter
	conns[0].Release()

	select {
	case <-acquired:
		t.Log("Acquire unblocked after release ✓")
	case <-time.After(2 * time.Second):
		t.Error("Acquire did not unblock after release")
	}

	// Release remaining
	for i := 1; i < len(conns); i++ {
		conns[i].Release()
	}
}

func TestPendingCounterDecrementedOnFailure(t *testing.T) {
	ctx := context.Background()
	maxConns := int32(2)

	// Dialer that fails for the first 3 attempts
	var failCount int32 = 3
	failingDialer := func(ctx context.Context) (*conn, error) {
		if atomic.AddInt32(&failCount, -1) >= 0 {
			return nil, fmt.Errorf("simulated dial failure")
		}
		return &conn{id: 99}, nil
	}

	pool := NewPool(maxConns, failingDialer)
	defer pool.Close()

	// First few acquires should fail but not deadlock the pool
	var successCount int32
	var wg sync.WaitGroup

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := pool.Acquire(ctx)
			if err == nil {
				atomic.AddInt32(&successCount, 1)
				time.Sleep(10 * time.Millisecond)
				conn.Release()
			}
		}()
	}

	wg.Wait()

	// After failures, the pool should still be functional
	if s := atomic.LoadInt32(&successCount); s < 1 {
		t.Errorf("expected at least 1 successful acquire, got %d", s)
	}

	stat := pool.Stat()
	t.Logf("Final stat: active=%d idle=%d inFlight=%d max=%d",
		stat.ActiveConns, stat.IdleConns, stat.InFlightConns, stat.MaxConns)
}

func TestContextCancellation(t *testing.T) {
	maxConns := int32(1)
	slowDialer := &countDialer{slow: 500 * time.Millisecond}

	pool := NewPool(maxConns, slowDialer.dial)
	defer pool.Close()

	// Saturate the pool
	c1, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("initial acquire failed: %v", err)
	}

	// Try to acquire with a short deadline
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err = pool.Acquire(ctx)
	if err == nil {
		t.Error("expected context.DeadlineExceeded but got nil")
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Logf("got error: %v (expected DeadlineExceeded)", err)
	}

	// Pool should still work after cancelled acquire
	c1.Release()
	c2, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after cancellation failed: %v", err)
	}
	c2.Release()
}

func TestConcurrentReleaseAndAcquire(t *testing.T) {
	ctx := context.Background()
	maxConns := int32(5)
	dialer := &countDialer{slow: 30 * time.Millisecond}

	pool := NewPool(maxConns, dialer.dial)
	defer pool.Close()

	var wg sync.WaitGroup
	iterations := 100
	goroutines := 10

	var totalAcquires int32

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				c, err := pool.Acquire(ctx)
				if err != nil {
					t.Errorf("Acquire failed: %v", err)
					return
				}
				atomic.AddInt32(&totalAcquires, 1)
				time.Sleep(time.Millisecond)
				c.Release()
			}
		}()
	}

	wg.Wait()

	total := atomic.LoadInt32(&totalAcquires)
	if total != int32(goroutines*iterations) {
		t.Errorf("total acquires = %d, want %d", total, goroutines*iterations)
	}

	maxObserved := dialer.maxConcurrentObserved()
	t.Logf("max concurrent dials = %d (MaxConns=%d)", maxObserved, maxConns)
	if maxObserved > maxConns {
		t.Errorf("max concurrent dials %d exceeded MaxConns %d", maxObserved, maxConns)
	}
}

func TestPoolClose(t *testing.T) {
	pool := NewPool(1, func(ctx context.Context) (*conn, error) {
		return &conn{id: 1}, nil
	})

	c, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	c.Release()

	pool.Close()

	_, err = pool.Acquire(context.Background())
	if err == nil {
		t.Error("expected error after Close()")
	}
}
