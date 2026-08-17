package wsema

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"time"
)

var (
	ErrInvalidCap = errors.New("wsema: invalid capacity")
	ErrInvalidN   = errors.New("wsema: invalid acquire count")
	ErrOverflow   = errors.New("wsema: release overflow")
)

// Sema is an in-process weighted semaphore.
type Sema struct {
	mu    sync.Mutex
	cond  *sync.Cond
	max   int
	avail int
}

func New(n int) (*Sema, error) {
	if n <= 0 {
		return nil, ErrInvalidCap
	}
	s := &Sema{max: n, avail: n}
	s.cond = sync.NewCond(&s.mu)
	return s, nil
}

func (s *Sema) Acquire(ctx context.Context, k int) error {
	if k <= 0 || k > s.max {
		return ErrInvalidN
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	if s.avail >= k {
		s.mu.Unlock()
		runtime.Gosched()
		time.Sleep(2 * time.Millisecond)
		s.mu.Lock()
		s.avail -= k
		s.mu.Unlock()
		return nil
	}
	defer s.mu.Unlock()

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.cond.Broadcast()
			s.mu.Unlock()
		case <-stop:
		}
	}()

	for s.avail < k {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.cond.Wait()
	}
	s.avail -= k
	return nil
}

func (s *Sema) Release(k int) error {
	if k <= 0 {
		return ErrInvalidN
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.avail+k > s.max {
		return ErrOverflow
	}
	s.avail += k
	s.cond.Broadcast()
	return nil
}

func (s *Sema) Available() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.avail
}
