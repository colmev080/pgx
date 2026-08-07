package pgxpool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMaxConnsNotExceeded(t *testing.T) {
	p := &Pool{
		maxConns: 5,
	}

	var maxObserved int32
	var wg sync.WaitGroup

	N := 50
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			_, err := p.Acquire(context.Background())
			if err != nil {
				// Expected for goroutines that can't get a slot
				return
			}
		}()
	}

	// Monitor max concurrent in-flight connections
	go func() {
		for {
			inFlight := atomic.LoadInt32(&p.inFlightConns)
			total := int32(len(p.conns)) + inFlight
			if total > maxObserved {
				atomic.StoreInt32(&maxObserved, total)
			}
			time.Sleep(1 * time.Millisecond)
		}
	}()

	wg.Wait()

	if maxObserved > 5 {
		t.Errorf("maxConns violated: observed %d, limit 5", maxObserved)
	}
}
