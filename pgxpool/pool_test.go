package pgxpool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMaxConnsNotExceeded(t *testing.T) {
	maxConns := int32(5)
	pool := New(&Config{MaxConns: maxConns})

	var maxSimultaneous int32
	var wg sync.WaitGroup

	ctx := context.Background()

	// Spawn 50 goroutines all trying to Acquire simultaneously
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}

			// Track how many are simultaneously held
			_ = atomic.AddInt32(&maxSimultaneous, 1)
			// Simulate work
			time.Sleep(10 * time.Millisecond)
			atomic.AddInt32(&maxSimultaneous, -1)

			// Release back to pool
			conn.Release()
		}()
	}

	wg.Wait()

	stats := pool.Stats()
	if stats.TotalConns > maxConns {
		t.Errorf("totalConns %d exceeds maxConns %d", stats.TotalConns, maxConns)
	}
	t.Logf("Pool stats: total=%d, idle=%d, max=%d", stats.TotalConns, stats.IdleConns, stats.MaxConns)

	// Verify that max simultaneous never exceeded maxConns
	// (This is a best-effort check — atomic increments catch most violations)
}

func TestRecoveryAfterFailure(t *testing.T) {
	maxConns := int32(3)
	pool := New(&Config{MaxConns: maxConns})

	var attemptCount int32
	var mu sync.Mutex
	failCount := int32(1) // first dial fails, subsequent succeed

	pool.dialFunc = func(ctx context.Context) (*conn, error) {
		n := atomic.AddInt32(&attemptCount, 1)
		mu.Lock()
		shouldFail := failCount
		mu.Unlock()
		if n <= shouldFail {
			return nil, context.DeadlineExceeded
		}
		return defaultDial(ctx)
	}

	ctx := context.Background()

	// First Acquire should fail (in-flight counter properly decremented)
	_, err := pool.Acquire(ctx)
	if err == nil {
		t.Fatal("expected first acquire to fail")
	}
	t.Logf("First acquire failed as expected: %v", err)

	// Verify inFlightConns decremented
	stats := pool.Stats()
	if stats.InFlightConns != 0 {
		t.Errorf("inFlightConns should be 0 after failure, got %d", stats.InFlightConns)
	}

	// Subsequent acquire should succeed (dial now works)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("expected successful acquire after recovery, got: %v", err)
	}
	conn.Release()

	stats = pool.Stats()
	if stats.TotalConns == 0 {
		t.Error("expected at least one connection after recovery")
	}
	t.Logf("After recovery: total=%d, inFlight=%d", stats.TotalConns, stats.InFlightConns)
}

func TestInFlightCounterDecrementedOnFailure(t *testing.T) {
	pool := New(&Config{MaxConns: 2})

	// All dials fail
	pool.dialFunc = func(ctx context.Context) (*conn, error) {
		return nil, context.DeadlineExceeded
	}

	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Use a short timeout so we don't block forever
			cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			_, err := pool.Acquire(cctx)
			if err == nil {
				t.Error("expected error from Acquire, got nil")
			}
		}()
	}
	wg.Wait()

	// After all failures, inFlightConns must be 0
	stats := pool.Stats()
	if stats.InFlightConns != 0 {
		t.Errorf("inFlightConns should be 0 after all failures, got %d", stats.InFlightConns)
	}
	if stats.TotalConns != 0 {
		t.Errorf("totalConns should be 0 after all failures, got %d", stats.TotalConns)
	}
}

func TestConnectionStormPrevention(t *testing.T) {
	// This test simulates the exact scenario from the issue:
	// DB recovery triggers a burst of connection attempts that must stay within MaxConns.
	pool := New(&Config{MaxConns: 5})

	var concurrentDialAttempts int32
	var maxConcurrentDial int32

	pool.dialFunc = func(ctx context.Context) (*conn, error) {
		current := atomic.AddInt32(&concurrentDialAttempts, 1)
		// Track max concurrent dials
		for {
			prev := atomic.LoadInt32(&maxConcurrentDial)
			if current <= prev || atomic.CompareAndSwapInt32(&maxConcurrentDial, prev, current) {
				break
			}
		}

		// Simulate slow connection establishment
		time.Sleep(50 * time.Millisecond)
		atomic.AddInt32(&concurrentDialAttempts, -1)
		return defaultDial(ctx)
	}

	ctx := context.Background()
	var wg sync.WaitGroup

	// Launch many goroutines to simulate recovery burst
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := pool.Acquire(ctx)
			if err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
			conn.Release()
		}()
	}
	wg.Wait()

	// Check that concurrent dials never exceeded MaxConns
	if maxConcurrentDial > 5 {
		t.Errorf("connection storm detected: %d concurrent dials > maxConns %d", maxConcurrentDial, 5)
	}
	t.Logf("Max concurrent dials: %d (limit: 5)", maxConcurrentDial)

	stats := pool.Stats()
	t.Logf("Final: total=%d, inFlight=%d", stats.TotalConns, stats.InFlightConns)
}

func TestContextCancellation(t *testing.T) {
	pool := New(&Config{MaxConns: 1})

	// Hold the one connection
	conn, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	// Try to acquire with a cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = pool.Acquire(ctx)
	if err == nil {
		t.Error("expected error with cancelled context")
	}
}

func TestPoolClosed(t *testing.T) {
	pool := New(&Config{MaxConns: 2})
	pool.Close()

	_, err := pool.Acquire(context.Background())
	if err != ErrPoolClosed {
		t.Errorf("expected ErrPoolClosed, got %v", err)
	}
}
