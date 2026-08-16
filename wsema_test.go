package wsema

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestNewInvalidCap(t *testing.T) {
	_, err := New(0)
	if !errors.Is(err, ErrInvalidCap) {
		t.Fatalf("want ErrInvalidCap, got %v", err)
	}
	_, err = New(-1)
	if !errors.Is(err, ErrInvalidCap) {
		t.Fatalf("want ErrInvalidCap, got %v", err)
	}
}

func TestAcquireAndAvailable(t *testing.T) {
	s, err := New(3)
	if err != nil {
		t.Fatal(err)
	}
	if s.Available() != 3 {
		t.Fatalf("avail=%d", s.Available())
	}
	if err := s.Acquire(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	if s.Available() != 1 {
		t.Fatalf("avail=%d", s.Available())
	}
}

func TestAcquireBlocksUntilRelease(t *testing.T) {
	s, err := New(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Acquire(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- s.Acquire(context.Background(), 2)
	}()
	select {
	case err := <-done:
		t.Fatalf("Acquire should wait, got %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if err := s.Release(1); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Acquire did not resume")
	}
	if s.Available() != 0 {
		t.Fatalf("avail=%d", s.Available())
	}
}

func TestAcquireCancelLeavesAvailable(t *testing.T) {
	s, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Acquire(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		done <- s.Acquire(ctx, 1)
	}()
	<-started
	time.Sleep(20 * time.Millisecond)
	before := s.Available()
	cancel()
	got := <-done
	if !errors.Is(got, context.Canceled) {
		t.Fatalf("want Canceled, got %v", got)
	}
	if s.Available() != before {
		t.Fatalf("Available changed %d -> %d", before, s.Available())
	}
}

func TestAcquireAlreadyCanceled(t *testing.T) {
	s, err := New(3)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	before := s.Available()
	got := s.Acquire(ctx, 1)
	if !errors.Is(got, context.Canceled) {
		t.Fatalf("want Canceled, got %v", got)
	}
	if s.Available() != before {
		t.Fatalf("Available changed %d -> %d", before, s.Available())
	}
}

func TestAcquireInvalidN(t *testing.T) {
	s, err := New(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Acquire(context.Background(), 0); !errors.Is(err, ErrInvalidN) {
		t.Fatalf("want ErrInvalidN, got %v", err)
	}
	if err := s.Acquire(context.Background(), 4); !errors.Is(err, ErrInvalidN) {
		t.Fatalf("want ErrInvalidN, got %v", err)
	}
}

func TestReleaseOverflow(t *testing.T) {
	s, err := New(3)
	if err != nil {
		t.Fatal(err)
	}
	before := s.Available()
	err = s.Release(1)
	if !errors.Is(err, ErrOverflow) {
		t.Fatalf("want ErrOverflow, got %v", err)
	}
	if s.Available() != before {
		t.Fatalf("state changed, avail=%d", s.Available())
	}
}

func TestConcurrentAcquireRelease(t *testing.T) {
	s, err := New(5)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.Acquire(context.Background(), 1); err != nil {
				t.Error(err)
				return
			}
			if err := s.Release(1); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if s.Available() != 5 {
		t.Fatalf("avail=%d", s.Available())
	}
}
