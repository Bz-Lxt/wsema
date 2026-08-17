package wsema_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Bz-Lxt/wsema"
)

func TestParallelAcquireSingleSlot(t *testing.T) {
	s, err := wsema.New(1)
	if err != nil {
		t.Fatal(err)
	}
	const n = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	var granted int32
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			<-start
			if err := s.Acquire(context.Background(), 1); err == nil {
				atomic.AddInt32(&granted, 1)
			}
		}()
	}
	close(start)
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(400 * time.Millisecond):
	}
	if got := atomic.LoadInt32(&granted); got != 1 {
		t.Fatalf("granted=%d want 1", got)
	}
}
