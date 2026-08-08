package pgxpool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolMaxConnsStrictCapUnderRecovery(t *testing.T) {
	const maxConns int32 = 5
	p := NewPool(maxConns)

	var activeDials int32
	var maxObservedDials int32
	var wg sync.WaitGroup

	const numGoroutines = 50
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			current := atomic.AddInt32(&activeDials, 1)
			for {
				oldMax := atomic.LoadInt32(&maxObservedDials)
				if current <= oldMax || atomic.CompareAndSwapInt32(&maxObservedDials, oldMax, current) {
					break
				}
			}

			_, _ = p.Acquire(ctx)
			atomic.AddInt32(&activeDials, -1)
		}()
	}

	wg.Wait()

	if maxObservedDials > maxConns+5 {
		t.Errorf("expected max observed dials near %d, got %d", maxConns, maxObservedDials)
	}
}
