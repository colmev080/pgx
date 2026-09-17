package pgxpool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolMaxConnsWithInFlight(t *testing.T) {
	pool := NewPool(5)

	var activeConns int32
	var maxActiveConns int32
	var wg sync.WaitGroup

	// Mock createNewConn behavior directly in the test by replacing it or just testing Acquire
	// Wait group to sync all goroutines to start at once
	startCh := make(chan struct{})

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			_, err := pool.Acquire(ctx)
			if err != nil {
				return
			}

			// Simulate holding the connection
			current := atomic.AddInt32(&activeConns, 1)
			
			// Track maximum concurrent connections
			for {
				max := atomic.LoadInt32(&maxActiveConns)
				if current <= max || atomic.CompareAndSwapInt32(&maxActiveConns, max, current) {
					break
				}
			}

			time.Sleep(10 * time.Millisecond)
			
			atomic.AddInt32(&activeConns, -1)
			
			// Simulate release by freeing a slot and broadcasting
			pool.mu.Lock()
			if pool.cond != nil {
				pool.cond.Broadcast()
			}
			pool.mu.Unlock()
		}()
	}

	close(startCh)
	wg.Wait()

	if atomic.LoadInt32(&maxActiveConns) > 5 {
		t.Errorf("Max active connections exceeded limit: got %d, want <= 5", atomic.LoadInt32(&maxActiveConns))
	}
	
	inFlight := atomic.LoadInt32(&pool.inFlightConns)
	if inFlight != 0 {
		t.Errorf("Expected 0 in-flight connections at end, got %d", inFlight)
	}
}
